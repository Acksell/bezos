package ddbgen

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// GenerateOptions configures code generation behavior.
type GenerateOptions struct {
	// Dir is the output directory for generated code.
	Dir string
	// Output is the output file name for generated Go code.
	Output string
	// PackageName is the Go package name for generated code.
	PackageName string
}

// Generate produces generated code from all registered PrimaryIndex definitions.
// Call this from a gen/main.go after importing the package that registers indexes.
//
// Example:
//
//	package main
//
//	import (
//	    _ "myapp/entities"  // side-effect import populates registry
//	    "github.com/acksell/bezos/dynamodb/ddbgen"
//	)
//
//	func main() {
//	    ddbgen.Generate(ddbgen.GenerateOptions{
//	        Dir:         ".",
//	        PackageName: "entities",
//	    })
//	}
func Generate(opts GenerateOptions) error {
	if opts.Dir == "" {
		opts.Dir = "."
	}
	if opts.Output == "" {
		opts.Output = "index_gen.go"
	}
	if opts.PackageName == "" {
		opts.PackageName = "main"
	}

	entries := indices.All()
	if len(entries) == 0 {
		fmt.Fprintf(os.Stderr, "ddbgen: no registered indexes found\n")
		fmt.Fprintf(os.Stderr, "\n")
		fmt.Fprintf(os.Stderr, "Register indexes in your package using indices.Add:\n")
		fmt.Fprintf(os.Stderr, "\n")
		fmt.Fprintf(os.Stderr, "  var _ = indices.Add[MyEntity]({...})\n")
		return nil
	}

	// Convert registry entries to indexInfo using reflection.
	indexInfos := make([]indexInfo, 0, len(entries))
	for _, entry := range entries {
		info, err := entryToindexInfo(entry)
		if err != nil {
			return fmt.Errorf("PrimaryIndex of %s: %w", entry.EntityType.Name(), err)
		}
		indexInfos = append(indexInfos, info)
	}
	if err := checkTableDefinitions(indexInfos); err != nil {
		return err
	}

	if err := checkUndeclaredGSIs(indexInfos); err != nil {
		return err
	}

	warnings, err := checkKeyOverlaps(indexInfos)
	for _, w := range warnings {
		fmt.Fprint(os.Stderr, w)
	}
	if err != nil {
		return err
	}

	// Generate code.
	code, err := generateCode(opts.PackageName, indexInfos)
	if err != nil {
		return fmt.Errorf("generating code: %w", err)
	}

	// Write output.
	outputPath := filepath.Join(opts.Dir, opts.Output)
	absOutput, err := filepath.Abs(outputPath)
	if err != nil {
		return fmt.Errorf("resolving output path: %w", err)
	}

	if err := os.WriteFile(absOutput, code, 0644); err != nil {
		return fmt.Errorf("writing output: %w", err)
	}
	fmt.Printf("ddbgen: generated %s (%d indexes)\n", absOutput, len(indexInfos))

	return nil
}

// todo (ae): wtf, do we really need reflection here? Perhaps isolate that to the indices API instead with a Fields().
// entryToindexInfo converts an indices.Entry to indexInfo using reflection.
// All the heavy reflection work happens here, keeping the indices package minimal.
func entryToindexInfo(entry indices.Entry) (indexInfo, error) {
	entityType := entry.EntityType
	entityName := entityType.Name()

	if v, ok := entry.Index.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return indexInfo{}, err
		}
	}

	// Extract PrimaryIndex fields via reflection.
	rv := reflect.ValueOf(entry.Index)
	if rv.Kind() == reflect.Ptr {
		rv = rv.Elem()
	}

	tableField := rv.FieldByName("Table")
	pkField := rv.FieldByName("PartitionKey")
	skField := rv.FieldByName("SortKey")
	secondaryField := rv.FieldByName("Secondary")
	discriminator, _ := rv.FieldByName("Discriminator").Interface().(*index.Discriminator)
	allowAmbiguousKeys := rv.FieldByName("AllowAmbiguousKeys").Bool()
	tagKey := rv.FieldByName("TagKey").String()
	fieldTag := tagKey
	if fieldTag == "" {
		fieldTag = index.DefaultTagKey
	}

	tbl, ok := tableField.Interface().(table.TableDefinition)
	if !ok {
		return indexInfo{}, fmt.Errorf("Table field is not table.TableDefinition")
	}

	pk, ok := pkField.Interface().(keyfmt.ValDef)
	if !ok {
		return indexInfo{}, fmt.Errorf("PartitionKey field is not keyfmt.ValDef")
	}

	var sk *keyfmt.ValDef
	if !skField.IsNil() {
		skVal, ok := skField.Interface().(*keyfmt.ValDef)
		if !ok {
			return indexInfo{}, fmt.Errorf("SortKey field is not *keyfmt.ValDef")
		}
		sk = skVal
	}

	// Build GSI info.
	var gsis []gsiInfo
	if secondaryField.IsValid() && secondaryField.Kind() == reflect.Slice && secondaryField.Len() > 0 {
		for i := 0; i < secondaryField.Len(); i++ {
			sec := secondaryField.Index(i).Interface().(index.SecondaryIndex)
			// A key of the GSI that is a key attribute of the table is
			// built as the PrimaryIndex says.
			partition, sort := sec.Partition, sec.Sort
			if idx, ok := entry.Index.(interface {
				SecondaryKeys(index.SecondaryIndex) (keyfmt.ValDef, *keyfmt.ValDef)
			}); ok {
				partition, sort = idx.SecondaryKeys(sec)
			}
			gsis = append(gsis, gsiInfo{
				Name:      sec.GSI.Name,
				Index:     i,
				Keys:      sec.GSI.KeyDefinitions,
				PKPattern: partition,
				SKPattern: sort,
			})
		}
	}

	// Extract entity struct fields with their tags (dynamodbav, or the
	// index's TagKey).
	var fields []fieldInfo
	if entityType.Kind() == reflect.Struct {
		for i := 0; i < entityType.NumField(); i++ {
			f := entityType.Field(i)
			tag := f.Tag.Get(fieldTag)
			if tag == "" || tag == "-" {
				continue
			}
			tag, options, _ := strings.Cut(tag, ",")
			fields = append(fields, fieldInfo{
				Name: f.Name,
				Tag:  tag,
				Type: reflectTypeString(f.Type),
				Kind: keyKindOf(f.Type),

				AsString: slices.Contains(strings.Split(options, ","), "string"),
			})
		}
	}

	discriminatorSet, err := discriminatorSetter(discriminator, entityType, fieldTag)
	if err != nil {
		return indexInfo{}, err
	}

	// Check if entity implements VersionedDynamoEntity.
	isVersioned := false
	zeroVal := reflect.New(entityType).Interface()
	if _, ok := zeroVal.(ddbsdk.VersionedDynamoEntity); ok {
		isVersioned = true
	}

	return indexInfo{
		VarName:      entityName + "Index",
		EntityType:   entityName,
		Table:        tbl,
		TableName:    tbl.Name,
		PKDefName:    tbl.KeyDefinitions.PartitionKey.Name,
		SKDefName:    tbl.KeyDefinitions.SortKey.Name,
		PartitionKey: pk,
		SortKey:      sk,
		GSIs:         gsis,
		IsVersioned:  isVersioned,
		Fields:       fields,

		UndeclaredGSIs: undeclaredGSIs(tbl, gsis, entityType, fieldTag),

		Discriminator:      discriminator,
		DiscriminatorSet:   discriminatorSet,
		AllowAmbiguousKeys: allowAmbiguousKeys,
		TagKey:             tagKey,
		FieldTag:           fieldTag,
	}, nil
}

// undeclaredGSIs returns the GSIs of the table that are not among declared,
// and whose key attributes the entity's items have, with at least one stored
// in a field of the entity's own.
func undeclaredGSIs(tbl table.TableDefinition, declared []gsiInfo, entityType reflect.Type, fieldTag string) []undeclaredGSI {
	if entityType.Kind() != reflect.Struct {
		return nil
	}
	tableKey := func(attr string) bool {
		return attr == tbl.KeyDefinitions.PartitionKey.Name || attr == tbl.KeyDefinitions.SortKey.Name
	}
	var out []undeclaredGSI
	for _, gsi := range tbl.GSIs {
		if slices.ContainsFunc(declared, func(d gsiInfo) bool { return d.Name == gsi.Name }) {
			continue
		}
		attrs := []string{gsi.KeyDefinitions.PartitionKey.Name}
		if sk := gsi.KeyDefinitions.SortKey.Name; sk != "" {
			attrs = append(attrs, sk)
		}
		// An item is in the GSI only when it has all its key attributes.
		// The generated puts write the key attributes of the table.
		stored := !slices.ContainsFunc(attrs, func(attr string) bool {
			_, ok := lookupAttribute(entityType, attr, fieldTag)
			return !ok && !tableKey(attr)
		})
		// A GSI with only key attributes of the table has every item, whatever
		// the struct stores.
		field := slices.IndexFunc(attrs, func(attr string) bool { return !tableKey(attr) })
		if stored && field >= 0 {
			out = append(out, undeclaredGSI{Name: gsi.Name, Attributes: attrs, Field: attrs[field]})
		}
	}
	return out
}

// discriminatorRoot stands for the entity variable in the code that
// discriminatorSetter returns.
const discriminatorRoot = "${entity}"

// discriminatorSetter returns the Go statement that sets the field of the
// entity stored in the discriminator attribute to its value, with
// discriminatorRoot for the entity variable. The entity must have that
// field. A nested attribute such as "meta.type" is followed through struct
// fields, pointers to structs and, last, a map; nil ones on the way are
// allocated by helpers in the generated file.
func discriminatorSetter(d *index.Discriminator, entityType reflect.Type, fieldTag string) (string, error) {
	if d == nil {
		return "", nil
	}
	var hops []attributeHop
	t := entityType
	for i, name := range d.Path() {
		if i > 0 {
			last := hops[len(hops)-1]
			if last.mapKey {
				return "", fmt.Errorf("discriminator %q: %s holds a map in %q, which can only hold the attribute itself, not a nested one",
					d.Attribute, entityType.Name(), strings.Join(d.Path()[:i], "."))
			}
			t = last.typ
			if t.Kind() == reflect.Pointer {
				t = t.Elem()
			}
		}
		if t.Kind() == reflect.Interface {
			return "", fmt.Errorf("discriminator %q: %s holds %q in a field of type %s, which the generated code cannot set a nested attribute in",
				d.Attribute, entityType.Name(), strings.Join(d.Path()[:i], "."), t)
		}
		next, ok := lookupAttribute(t, name, fieldTag)
		if !ok {
			example := ". "
			if len(d.Path()) == 1 {
				goType := "string"
				if d.IsNumber() {
					goType = "int"
				}
				example = fmt.Sprintf(", such as\n  Type %s `%s:\"%s\"`\n", goType, fieldTag, name)
			}
			return "", fmt.Errorf("%s has no field stored in %q, the attribute of its discriminator: add one%s"+
				"The generated puts set it, so the entity always carries the value it is stored with",
				entityType.Name(), strings.Join(d.Path()[:i+1], "."), example)
		}
		hops = append(hops, next...)
	}

	expr := discriminatorRoot
	for i, h := range hops {
		if i == len(hops)-1 {
			break
		}
		if h.mapKey {
			continue // only the last hop can be a map key
		}
		sel := expr + "." + h.name
		switch {
		case h.typ.Kind() == reflect.Pointer && h.typ.Elem().Kind() == reflect.Struct:
			expr = "ddbgenAlloc(&" + sel + ")"
		case h.typ.Kind() == reflect.Map:
			expr = "ddbgenMap(&" + sel + ")"
		case h.typ.Kind() == reflect.Struct:
			expr = sel
		default:
			return "", fmt.Errorf("discriminator %q: the field %s of %s is of type %s, which the generated code cannot set a nested attribute in",
				d.Attribute, h.name, entityType.Name(), h.typ)
		}
	}

	last := hops[len(hops)-1]
	target := expr + "." + last.name
	if last.mapKey {
		target = expr + "[" + strconv.Quote(last.name) + "]"
	}
	t = last.typ
	isPointer := t.Kind() == reflect.Pointer
	if isPointer {
		t = t.Elem()
	}
	k := t.Kind()
	isString := k == reflect.String
	isInt := k >= reflect.Int && k <= reflect.Uint64
	if k != reflect.Interface && (d.IsNumber() && !isInt || !d.IsNumber() && !isString) {
		return "", fmt.Errorf("discriminator %q = %v cannot be stored in the field of %s, of type %s",
			d.Attribute, d.Equals, entityType.Name(), last.typ)
	}
	if isInt {
		if err := fitsInteger(d, t); err != nil {
			return "", fmt.Errorf("discriminator %q: %w", d.Attribute, err)
		}
	}
	// An integer field takes the untyped constant, whatever its named type;
	// an interface field needs a type for a number beyond int64.
	value := discriminatorLiteral(d)
	if isInt {
		value = d.Text()
	}
	if isInt && last.asString {
		return "", fmt.Errorf("discriminator %q: the field %s of %s is tagged \",string\", so it is stored as a string and the generated queries, which compare a number, would not find it",
			d.Attribute, last.name, entityType.Name())
	}
	if isPointer {
		if last.mapKey {
			return "", fmt.Errorf("discriminator %q: %s holds it in a map of pointers, which the generated code does not set",
				d.Attribute, entityType.Name())
		}
		return "ddbgenSet(&" + target + ", " + value + ")", nil
	}
	return target + " = " + value, nil
}

// discriminatorLiteral returns the value of d as a Go literal. A number
// beyond int64 gets the type uint64, which an untyped constant would not.
func discriminatorLiteral(d *index.Discriminator) string {
	if !d.IsNumber() {
		return strconv.Quote(d.Text())
	}
	if _, err := strconv.ParseInt(d.Text(), 10, 64); err != nil {
		return "uint64(" + d.Text() + ")"
	}
	return d.Text()
}

// fitsInteger reports an error when the number of d does not fit the
// integer type t.
func fitsInteger(d *index.Discriminator, t reflect.Type) error {
	v := reflect.New(t).Elem()
	if v.CanInt() {
		n, err := strconv.ParseInt(d.Text(), 10, 64)
		if err != nil || v.OverflowInt(n) {
			return fmt.Errorf("%s does not fit the field's type %s", d.Text(), t)
		}
		return nil
	}
	n, err := strconv.ParseUint(d.Text(), 10, 64)
	if err != nil || v.OverflowUint(n) {
		return fmt.Errorf("%s does not fit the field's type %s", d.Text(), t)
	}
	return nil
}

// An attributeHop is one step from a Go value to an attribute stored in it:
// a struct field, or the key of a map.
type attributeHop struct {
	name     string // the Go field name, or the map key
	mapKey   bool
	typ      reflect.Type // the type of the field, or of the map's values
	asString bool         // the field is tagged ",string"
}

// lookupAttribute returns the steps from a value of type t to the attribute
// name stored in it, the way the AWS SDK's attributevalue package names
// fields: by the struct tag fieldTag, else by the field name, with untagged
// embedded structs flattened into their parent. A field of the struct itself
// wins over one of an embedded struct, as it does for the encoder.
func lookupAttribute(t reflect.Type, name, fieldTag string) ([]attributeHop, bool) {
	return lookupAttributeIn(t, name, fieldTag, map[reflect.Type]bool{})
}

func lookupAttributeIn(t reflect.Type, name, fieldTag string, visited map[reflect.Type]bool) ([]attributeHop, bool) {
	switch t.Kind() {
	case reflect.Map:
		if t.Key().Kind() == reflect.String {
			return []attributeHop{{name: name, mapKey: true, typ: t.Elem()}}, true
		}
		return nil, false
	case reflect.Struct:
	default:
		return nil, false
	}
	if visited[t] {
		return nil, false
	}
	visited[t] = true
	var embedded []reflect.StructField
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag, opts, _ := strings.Cut(f.Tag.Get(fieldTag), ",")
		if tag == "-" {
			continue
		}
		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if f.Anonymous && tag == "" && ft.Kind() == reflect.Struct {
			embedded = append(embedded, f)
			continue
		}
		if !f.IsExported() {
			continue
		}
		fieldName := tag
		if fieldName == "" {
			fieldName = f.Name
		}
		if fieldName == name {
			options := strings.Split(opts, ",")
			return []attributeHop{{
				name:     f.Name,
				typ:      f.Type,
				asString: slices.Contains(options, "string"),
			}}, true
		}
	}
	for _, f := range embedded {
		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if rest, ok := lookupAttributeIn(ft, name, fieldTag, visited); ok {
			return append([]attributeHop{{name: f.Name, typ: f.Type}}, rest...), true
		}
	}
	return nil, false
}

// keyKindOf is the type of key attribute that holds a value of the Go type t
// as it is: S for a string, N for an integer or a float, B for a []byte. It
// is empty for any other type.
func keyKindOf(t reflect.Type) table.KeyKind {
	switch t.Kind() {
	case reflect.String:
		return table.KeyKindS
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return table.KeyKindN
	case reflect.Slice:
		if t.Elem() == reflect.TypeFor[byte]() {
			return table.KeyKindB
		}
	}
	return ""
}

// reflectTypeString returns a string representation of a reflect.Type.
func reflectTypeString(t reflect.Type) string {
	switch t.Kind() {
	case reflect.Ptr:
		return "*" + reflectTypeString(t.Elem())
	case reflect.Slice:
		return "[]" + reflectTypeString(t.Elem())
	case reflect.Map:
		return "map[" + reflectTypeString(t.Key()) + "]" + reflectTypeString(t.Elem())
	default:
		if t.PkgPath() == "time" && t.Name() == "Time" {
			return "time.Time"
		}
		if t.PkgPath() != "" {
			return t.Name()
		}
		return t.String()
	}
}

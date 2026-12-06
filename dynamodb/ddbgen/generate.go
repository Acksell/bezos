package ddbgen

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/val"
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
		fmt.Fprintf(os.Stderr, "  var _ = indices.Add(index.PrimaryIndex[MyEntity]{...})\n")
		return nil
	}

	// Convert registry entries to indexInfo using reflection.
	indexInfos := make([]indexInfo, 0, len(entries))
	for _, entry := range entries {
		info, err := entryToindexInfo(entry)
		if err != nil {
			return fmt.Errorf("processing %s: %w", entry.EntityType.Name(), err)
		}
		indexInfos = append(indexInfos, info)
	}

	if err := checkKeyOverlaps(indexInfos); err != nil {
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

	pk, ok := pkField.Interface().(val.ValDef)
	if !ok {
		return indexInfo{}, fmt.Errorf("PartitionKey field is not val.ValDef")
	}

	var sk *val.ValDef
	if !skField.IsNil() {
		skVal, ok := skField.Interface().(*val.ValDef)
		if !ok {
			return indexInfo{}, fmt.Errorf("SortKey field is not *val.ValDef")
		}
		sk = skVal
	}

	// Build GSI info.
	var gsis []gsiInfo
	if secondaryField.IsValid() && secondaryField.Kind() == reflect.Slice && secondaryField.Len() > 0 {
		for i := 0; i < secondaryField.Len(); i++ {
			sec := secondaryField.Index(i).Interface().(index.SecondaryIndex)
			gsis = append(gsis, gsiInfo{
				Name:      sec.GSI.Name,
				Index:     i,
				PKDef:     sec.GSI.KeyDefinitions.PartitionKey.Name,
				PKPattern: sec.Partition,
				SKDef:     sec.GSI.KeyDefinitions.SortKey.Name,
				SKPattern: sec.Sort,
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
			if commaIdx := strings.IndexByte(tag, ','); commaIdx != -1 {
				tag = tag[:commaIdx]
			}
			fields = append(fields, fieldInfo{
				Name: f.Name,
				Tag:  tag,
				Type: reflectTypeString(f.Type),
			})
		}
	}

	if err := checkDiscriminatorField(discriminator, entityType, fieldTag); err != nil {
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
		TableName:    tbl.Name,
		PKDefName:    tbl.KeyDefinitions.PartitionKey.Name,
		SKDefName:    tbl.KeyDefinitions.SortKey.Name,
		PartitionKey: pk,
		SortKey:      sk,
		GSIs:         gsis,
		IsVersioned:  isVersioned,
		Fields:       fields,

		Discriminator:      discriminator,
		AllowAmbiguousKeys: allowAmbiguousKeys,
		TagKey:             tagKey,
		FieldTag:           fieldTag,
	}, nil
}

// checkDiscriminatorField checks that an entity field stored in the
// discriminator attribute, if the entity has one, can hold its value. The
// entity needs no such field: the SDK writes the value itself.
func checkDiscriminatorField(d *index.Discriminator, entityType reflect.Type, fieldTag string) error {
	if d == nil || entityType.Kind() != reflect.Struct || len(d.Path()) != 1 {
		return nil
	}
	for i := 0; i < entityType.NumField(); i++ {
		f := entityType.Field(i)
		tag := f.Tag.Get(fieldTag)
		if commaIdx := strings.IndexByte(tag, ','); commaIdx != -1 {
			tag = tag[:commaIdx]
		}
		if tag != d.Attribute {
			continue
		}
		k := f.Type.Kind()
		isString := k == reflect.String
		isInt := k >= reflect.Int && k <= reflect.Uint64
		if d.IsNumber() && !isInt || !d.IsNumber() && !isString {
			return fmt.Errorf("discriminator %q = %v cannot be stored in field %s of type %s",
				d.Attribute, d.Equals, f.Name, f.Type)
		}
	}
	return nil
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

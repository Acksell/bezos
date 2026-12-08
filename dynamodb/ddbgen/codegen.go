package ddbgen

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"go/format"
	"os"
	"strings"
	"text/template"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
)

// =============================================================================
// Conversion expression generation
// =============================================================================

type conversionResult struct {
	Expr        string
	UsesFmt     bool
	UsesStrconv bool
	UsesTime    bool
}

func generateConversionExpr(p val.SpecPart, fieldExpr string, fieldType string) (conversionResult, error) {
	if fieldType == "string" {
		if p.PrintfSpec != "" {
			return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s)", p.PrintfSpec, fieldExpr), UsesFmt: true}, nil
		}
		return conversionResult{Expr: fieldExpr}, nil
	}
	if isIntegerType(fieldType) {
		if p.PrintfSpec != "" {
			return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s)", p.PrintfSpec, fieldExpr), UsesFmt: true}, nil
		}
		if isSignedIntegerType(fieldType) {
			if fieldType == "int64" {
				return conversionResult{Expr: fmt.Sprintf("strconv.FormatInt(%s, 10)", fieldExpr), UsesStrconv: true}, nil
			}
			return conversionResult{Expr: fmt.Sprintf("strconv.FormatInt(int64(%s), 10)", fieldExpr), UsesStrconv: true}, nil
		}
		if fieldType == "uint64" {
			return conversionResult{Expr: fmt.Sprintf("strconv.FormatUint(%s, 10)", fieldExpr), UsesStrconv: true}, nil
		}
		return conversionResult{Expr: fmt.Sprintf("strconv.FormatUint(uint64(%s), 10)", fieldExpr), UsesStrconv: true}, nil
	}
	if isFloatType(fieldType) {
		format := p.Format()
		if p.PrintfSpec == "" && format == "" {
			return conversionResult{}, fmt.Errorf("float type %s requires explicit format", fieldType)
		}
		spec := p.PrintfSpec
		if spec == "" {
			spec = format
		}
		return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s)", spec, fieldExpr), UsesFmt: true}, nil
	}
	if isTimeType(fieldType) {
		format := p.Format()
		if format == "" {
			return conversionResult{}, fmt.Errorf("time.Time field requires explicit format")
		}
		timeExpr := fieldExpr
		if p.HasModifier("utc") {
			timeExpr = fmt.Sprintf("%s.UTC()", fieldExpr)
		}
		switch format {
		case "unix":
			if p.PrintfSpec != "" {
				return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s.Unix())", p.PrintfSpec, timeExpr), UsesFmt: true}, nil
			}
			return conversionResult{Expr: fmt.Sprintf("strconv.FormatInt(%s.Unix(), 10)", timeExpr), UsesStrconv: true}, nil
		case "unixmilli":
			if p.PrintfSpec != "" {
				return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s.UnixMilli())", p.PrintfSpec, timeExpr), UsesFmt: true}, nil
			}
			return conversionResult{Expr: fmt.Sprintf("strconv.FormatInt(%s.UnixMilli(), 10)", timeExpr), UsesStrconv: true}, nil
		case "unixnano":
			if p.PrintfSpec != "" {
				return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(%q, %s.UnixNano())", p.PrintfSpec, timeExpr), UsesFmt: true}, nil
			}
			return conversionResult{Expr: fmt.Sprintf("strconv.FormatInt(%s.UnixNano(), 10)", timeExpr), UsesStrconv: true}, nil
		case "rfc3339":
			return conversionResult{Expr: fmt.Sprintf("%s.Format(time.RFC3339)", timeExpr), UsesTime: true}, nil
		case "rfc3339fixed":
			return conversionResult{Expr: fmt.Sprintf("%s.Format(%q)", timeExpr, "2006-01-02T15:04:05.000000000Z07:00")}, nil
		case "rfc3339nano":
			return conversionResult{Expr: fmt.Sprintf("%s.Format(time.RFC3339Nano)", timeExpr), UsesTime: true}, nil
		case "utc":
			return conversionResult{}, fmt.Errorf("time.Time field with :utc modifier requires a format")
		default:
			return conversionResult{Expr: fmt.Sprintf("%s.Format(%q)", timeExpr, format)}, nil
		}
	}
	return conversionResult{Expr: fmt.Sprintf("fmt.Sprintf(\"%%v\", %s)", fieldExpr), UsesFmt: true}, nil
}

func sortKeyWarning(p val.SpecPart, fieldType string, entityType string) string {
	if isIntegerType(fieldType) && !hasPadding(p.PrintfSpec) {
		return fmt.Sprintf("warning: %s sort key uses %s without padding format.\n"+
			"  String comparison treats \"9\" > \"10\". For correct ordering either:\n"+
			"  - Use DynamoDB Number type for the sort key\n"+
			"  - Add zero-padding: {field:%%020d}\n", entityType, fieldType)
	}
	if isFloatType(fieldType) && !hasPadding(p.PrintfSpec) {
		spec := p.PrintfSpec
		if spec == "" {
			spec = p.Format()
		}
		return fmt.Sprintf("warning: %s sort key uses %s format %q without total width padding.\n"+
			"  For correct string sorting, specify total width: {field:%%020.2f}\n", entityType, fieldType, spec)
	}
	format := p.Format()
	if isTimeType(fieldType) {
		switch format {
		case "unix":
			if !hasPadding(p.PrintfSpec) {
				return fmt.Sprintf("warning: %s sort key uses \"unix\" timestamp without padding.\n"+
					"  Unix timestamps change digit count (9 digits before 2001-09-09, 10 after).\n"+
					"  For correct string sorting, add padding: {field:unix:%%011d}\n", entityType)
			}
		case "unixmilli":
			if !hasPadding(p.PrintfSpec) {
				return fmt.Sprintf("warning: %s sort key uses \"unixmilli\" timestamp without padding.\n"+
					"  Unix millisecond timestamps change digit count (12 digits before 2001-09-09, 13 after).\n"+
					"  For correct string sorting, add padding: {field:unixmilli:%%014d}\n", entityType)
			}
		case "unixnano":
			if !hasPadding(p.PrintfSpec) {
				return fmt.Sprintf("warning: %s sort key uses \"unixnano\" timestamp without padding.\n"+
					"  Unix nanosecond timestamps change digit count (18 digits before 2001-09-09, 19 after).\n"+
					"  For correct string sorting, add padding: {field:unixnano:%%020d}\n", entityType)
			}
		case "rfc3339":
			return fmt.Sprintf("warning: %s sort key uses \"rfc3339\" time format.\n"+
				"  RFC3339 has variable-width timezone offsets (+00:00 vs Z vs +05:30), making\n"+
				"  string comparison unreliable for ordering across timezones.\n"+
				"  For correct string ordering, prefer:\n"+
				"  - unix, unixmilli, or unixnano with padding (numeric, timezone-independent)\n"+
				"  - {field:utc:rfc3339fixed} to normalize to UTC with constant length\n", entityType)
		case "rfc3339fixed":
			if !p.HasModifier("utc") {
				return fmt.Sprintf("warning: %s sort key uses \"rfc3339fixed\" without :utc modifier.\n"+
					"  While rfc3339fixed has constant length, different timezone offsets still\n"+
					"  cause incorrect string ordering (e.g., \"...+05:00\" > \"...Z\").\n"+
					"  For correct ordering, either:\n"+
					"  - Use {field:utc:rfc3339fixed} to normalize to UTC\n"+
					"  - Use unix/unixmilli/unixnano with padding (timezone-independent)\n", entityType)
			}
		case "rfc3339nano":
			return fmt.Sprintf("warning: %s sort key uses \"rfc3339nano\" time format.\n"+
				"  RFC3339Nano has variable length (trailing zeros stripped) and timezone issues.\n"+
				"  For correct string ordering, prefer:\n"+
				"  - unix, unixmilli, or unixnano with padding\n"+
				"  - {field:utc:rfc3339fixed} (constant length, UTC-normalized)\n", entityType)
		}
	}
	return ""
}

// errNoField is returned when a key pattern names a field the entity has no
// tag for.
var errNoField = errors.New("no struct field found with tag")

// =============================================================================
// Index data building
// =============================================================================

func buildIndexData(idx indexInfo) (indexData, error) {
	tagMap := make(map[string]fieldInfo)
	for _, f := range idx.Fields {
		tagMap[f.Tag] = f
	}

	pkData, err := buildKeyData(idx.PartitionKey, tagMap, false, idx.EntityType)
	if err != nil {
		return indexData{}, fmt.Errorf("partition key: %w", err)
	}

	data := indexData{
		HasTagKey:    idx.TagKey != "",
		Name:         idx.EntityType,
		IndexVarName: idx.VarName,
		EntityType:   idx.EntityType,
		PartitionKey: pkData,
		IsVersioned:  idx.IsVersioned,

		Discriminator:      idx.Discriminator,
		DiscriminatorSet:   idx.DiscriminatorSet,
		AllowAmbiguousKeys: idx.AllowAmbiguousKeys,
	}

	if idx.SortKey != nil && !idx.SortKey.IsZero() {
		skData, err := buildKeyData(*idx.SortKey, tagMap, true, idx.EntityType)
		if err != nil {
			return indexData{}, fmt.Errorf("sort key: %w", err)
		}
		data.HasSortKey = true
		data.SortKey = &skData
	}

	for _, gsi := range idx.GSIs {
		gd, err := buildGSIData(gsi, tagMap, idx.EntityType)
		if err != nil {
			return indexData{}, fmt.Errorf("GSI %s: %w", gsi.Name, err)
		}
		data.GSIs = append(data.GSIs, gd)
	}

	return data, nil
}

func buildGSIData(gsi gsiInfo, tagMap map[string]fieldInfo, entityType string) (gsiData, error) {
	pkData, err := buildKeyData(gsi.PKPattern, tagMap, false, entityType)
	if err != nil {
		return gsiData{}, fmt.Errorf("partition key: %w", err)
	}

	data := gsiData{
		Name:         gsi.Name,
		Index:        gsi.Index,
		PartitionKey: pkData,
	}

	if gsi.SKPattern != nil && !gsi.SKPattern.IsZero() {
		skData, err := buildKeyData(*gsi.SKPattern, tagMap, true, entityType)
		if err != nil {
			return gsiData{}, fmt.Errorf("sort key: %w", err)
		}
		data.HasSortKey = true
		data.SortKey = &skData
	}

	return data, nil
}

func buildKeyData(vd val.ValDef, tagMap map[string]fieldInfo, isSortKey bool, entityType string) (keyData, error) {
	// Handle constant values
	if vd.Const != nil {
		kind := vd.Const.Kind
		var formatExpr string
		var constVal string
		switch kind {
		case val.SpecKindB:
			// After JSON round-trip, []byte becomes a base64 string
			// todo verify this, potential ai slop (well, more than it already is)
			switch v := vd.Const.Value.(type) {
			case []byte:
				formatExpr = formatByteLiteral(v)
				constVal = base64.StdEncoding.EncodeToString(v)
			case string:
				decoded, err := base64.StdEncoding.DecodeString(v)
				if err != nil {
					return keyData{}, fmt.Errorf("invalid base64 for bytes constant: %w", err)
				}
				formatExpr = formatByteLiteral(decoded)
				constVal = v
			default:
				return keyData{}, fmt.Errorf("unexpected type %T for bytes constant", vd.Const.Value)
			}
		case val.SpecKindN:
			constVal = fmt.Sprintf("%v", vd.Const.Value)
			formatExpr = constVal // Number constants are just literals
		default: // SpecKindS
			constVal = fmt.Sprintf("%v", vd.Const.Value)
			formatExpr = fmt.Sprintf("%q", constVal)
		}
		return keyData{
			FormatExpr:       formatExpr,
			EntityFormatExpr: formatExpr,
			IsConstant:       true,
			LiteralPrefix:    constVal,
		}, nil
	}

	// Handle FromField - direct field reference
	if vd.FromField != "" {
		field, ok := tagMap[vd.FromField]
		if !ok {
			return keyData{}, fmt.Errorf("%w %q", errNoField, vd.FromField)
		}
		pName := vd.FromField
		pType := goParamType(field.Type)
		kd := keyData{
			Params:        []paramData{{Name: pName, Type: pType, FieldType: field.Type, Field: field.Name}},
			parts:         []keyPart{{spec: &val.SpecPart{Value: vd.FromField}}},
			FieldRefNames: []string{pName},
			UsesTime:      pType == "time.Time",
		}
		if err := kd.setExprs(); err != nil {
			return keyData{}, err
		}
		return kd, nil
	}

	// Handle Format pattern
	if vd.Format == nil {
		return keyData{}, fmt.Errorf("ValDef has no value source")
	}
	spec := vd.Format

	if spec.IsConstant() {
		formatExpr := fmt.Sprintf("%q", spec.Raw)
		if spec.Kind == val.SpecKindB {
			decoded, err := base64.StdEncoding.DecodeString(spec.Raw)
			if err != nil {
				return keyData{}, fmt.Errorf("invalid base64 for bytes key: %w", err)
			}
			formatExpr = formatByteLiteral(decoded)
		}
		return keyData{
			FormatExpr:       formatExpr,
			EntityFormatExpr: formatExpr,
			IsConstant:       true,
			LiteralPrefix:    spec.Raw,
		}, nil
	}

	kd := keyData{LiteralPrefix: spec.LiteralPrefix()}
	for _, part := range spec.Parts {
		if part.IsLiteral {
			kd.parts = append(kd.parts, keyPart{literal: part.Value})
			continue
		}
		field, ok := tagMap[part.Value]
		if !ok {
			return keyData{}, fmt.Errorf("%w %q", errNoField, part.Value)
		}
		pName := part.ParamName()
		pType := goParamType(field.Type)
		if pType == "time.Time" {
			kd.UsesTime = true
		}
		kd.parts = append(kd.parts, keyPart{spec: &part, param: len(kd.Params)})
		kd.Params = append(kd.Params, paramData{
			Name: pName, Type: pType, FieldType: field.Type, Field: field.Name,
			Formats: part.Formats, PrintfSpec: part.PrintfSpec,
		})
		kd.FieldRefNames = append(kd.FieldRefNames, pName)
		if isSortKey {
			if w := sortKeyWarning(part, field.Type, entityType); w != "" {
				fmt.Fprint(os.Stderr, w)
			}
		}
	}
	if err := kd.setExprs(); err != nil {
		return keyData{}, err
	}
	return kd, nil
}

// expr is the Go expression that builds the key from its parts. name gives
// the Go expression of the value of each param. Everything that builds a
// key of the entity goes through it: the key functions, the key of an
// entity, and the bounds of range conditions.
func (kd keyData) expr(name func(p paramData) string) (conversionResult, error) {
	var out conversionResult
	var exprs []string
	for _, part := range kd.parts {
		if part.spec == nil {
			exprs = append(exprs, fmt.Sprintf("%q", part.literal))
			continue
		}
		p := kd.Params[part.param]
		res, err := generateConversionExpr(*part.spec, name(p), p.FieldType)
		if err != nil {
			return conversionResult{}, fmt.Errorf("field %q: %w", part.spec.Value, err)
		}
		exprs = append(exprs, res.Expr)
		out.UsesFmt = out.UsesFmt || res.UsesFmt
		out.UsesStrconv = out.UsesStrconv || res.UsesStrconv
		out.UsesTime = out.UsesTime || res.UsesTime
	}
	out.Expr = joinExprParts(exprs)
	return out, nil
}

// setExprs sets the expressions that build the key from the params of a
// function, and from the fields of an entity e.
func (kd *keyData) setExprs() error {
	fromParams, err := kd.expr(func(p paramData) string { return p.Name })
	if err != nil {
		return err
	}
	fromEntity, err := kd.expr(func(p paramData) string { return "e." + p.Field })
	if err != nil {
		return err
	}
	kd.FormatExpr = fromParams.Expr
	kd.EntityFormatExpr = fromEntity.Expr
	kd.UsesFmt = kd.UsesFmt || fromParams.UsesFmt || fromEntity.UsesFmt
	kd.UsesStrconv = kd.UsesStrconv || fromParams.UsesStrconv || fromEntity.UsesStrconv
	kd.UsesTime = kd.UsesTime || fromParams.UsesTime || fromEntity.UsesTime
	return nil
}

func joinExprParts(parts []string) string {
	if len(parts) == 0 {
		return `""`
	}
	if len(parts) == 1 {
		return parts[0]
	}
	return strings.Join(parts, " + ")
}

func formatByteLiteral(data []byte) string {
	if len(data) == 0 {
		return "[]byte{}"
	}
	var parts []string
	for _, b := range data {
		parts = append(parts, fmt.Sprintf("0x%02x", b))
	}
	return "[]byte{" + strings.Join(parts, ", ") + "}"
}

// otherEntitiesDoc ends a sentence about a query that reads only the sort
// keys of its entity: what that means for the items of other entities.
func otherEntitiesDoc(discriminated, ambiguous bool) string {
	switch {
	case discriminated:
		return "and its discriminator filters out the items of other entities among them."
	case ambiguous:
		return "and returns the items of other entities among them too, as AllowAmbiguousKeys accepts."
	}
	return "so items of other entities stored in the same partition are not returned."
}

// lastRune is the last character there is. DynamoDB orders strings by their
// UTF-8 bytes, so prefix+lastRune sorts after every string that begins with
// prefix and goes on with any other character.
const lastRune = "\U0010FFFF"

// HasRangePrefix reports whether every sort key built from kd begins with
// the same literal text, and the rest varies. Range conditions on such a
// key are kept inside that text.
func (kd keyData) HasRangePrefix() bool {
	return !kd.IsConstant && kd.LiteralPrefix != ""
}

// buildSKBoundExpr is the Go expression of a sort key built from the params
// of kd, each named with suffix: the bound of a range condition.
func buildSKBoundExpr(kd keyData, suffix string) (string, error) {
	if len(kd.Params) == 0 {
		return kd.FormatExpr, nil
	}
	res, err := kd.expr(func(p paramData) string { return p.Name + suffix })
	return res.Expr, err
}

// =============================================================================
// Import detection
// =============================================================================

func needsFmtImport(idx indexData) bool {
	if idx.PartitionKey.UsesFmt {
		return true
	}
	if idx.SortKey != nil && idx.SortKey.UsesFmt {
		return true
	}
	for _, gsi := range idx.GSIs {
		if gsi.PartitionKey.UsesFmt {
			return true
		}
		if gsi.SortKey != nil && gsi.SortKey.UsesFmt {
			return true
		}
	}
	return false
}

func needsStrconvImport(idx indexData) bool {
	if idx.PartitionKey.UsesStrconv {
		return true
	}
	if idx.SortKey != nil && idx.SortKey.UsesStrconv {
		return true
	}
	for _, gsi := range idx.GSIs {
		if gsi.PartitionKey.UsesStrconv {
			return true
		}
		if gsi.SortKey != nil && gsi.SortKey.UsesStrconv {
			return true
		}
	}
	return false
}

func needsTimeImport(idx indexData) bool {
	if idx.PartitionKey.UsesTime {
		return true
	}
	if idx.SortKey != nil && idx.SortKey.UsesTime {
		return true
	}
	for _, gsi := range idx.GSIs {
		if gsi.PartitionKey.UsesTime {
			return true
		}
		if gsi.SortKey != nil && gsi.SortKey.UsesTime {
			return true
		}
	}
	return false
}

// =============================================================================
// Template functions and code generation
// =============================================================================

var tmplFuncs = template.FuncMap{
	// resultType is what a read on the index decodes its items into.
	"resultType": func(idx indexData) string {
		if idx.HasEntity() {
			return idx.EntityType
		}
		return "map[string]types.AttributeValue"
	},
	// entityCondition is the sort key condition that limits a query of a
	// whole partition to the entity of the index: the constant sort key, or
	// the literal text every sort key of the entity starts with. It is empty
	// when the sort key has neither, and then nothing tells the entity apart
	// from others in the partition.
	"entityCondition": func(kd *keyData) string {
		switch {
		case kd == nil:
			return ""
		case kd.IsConstant:
			return fmt.Sprintf("ddbsdk.Equals(%s)", kd.FormatExpr)
		case kd.LiteralPrefix != "":
			return fmt.Sprintf("ddbsdk.BeginsWith(%q)", kd.LiteralPrefix)
		}
		return ""
	},
	// discriminatorValue is the value of d as a Go literal.
	"discriminatorValue": discriminatorLiteral,
	// discriminatorFilter is the filter of a query on d.
	"discriminatorFilter": func(d *index.Discriminator) string {
		return fmt.Sprintf("expression.Name(%q).Equal(expression.Value(%s))", d.Attribute, discriminatorLiteral(d))
	},
	// setDiscriminator is the statement setting the discriminator on the
	// entity variable entity. The variable comes first in the statement,
	// before the value.
	"setDiscriminator": func(code, entity string) string {
		return strings.Replace(code, discriminatorRoot, entity, 1)
	},
	// entityConditionDoc explains, as comment lines, which items a query of a
	// whole partition returns; see entityCondition.
	"entityConditionDoc": func(kd *keyData, entity string, discriminated, ambiguous bool) string {
		others := otherEntitiesDoc(discriminated, ambiguous)
		var text string
		switch {
		case kd == nil && !discriminated:
			return ""
		case kd == nil:
			text = fmt.Sprintf("The discriminator of %s filters out the items of other entities stored in the partition. Filtered items still consume read capacity.", entity)
		case kd.IsConstant:
			text = fmt.Sprintf("The query reads only the constant sort key of %s, %s", entity, others)
		case kd.LiteralPrefix != "":
			text = fmt.Sprintf("The query reads only sort keys that begin with %q, which every %s sort key does, %s", kd.LiteralPrefix, entity, others)
		case discriminated:
			text = fmt.Sprintf("The query reads every item of the partition, since the sort key of %s does not begin with fixed text, and its discriminator filters out the items of other entities. Filtered items still consume read capacity.", entity)
		default:
			text = fmt.Sprintf("The query returns every item of the partition: the sort key of %s does not begin with fixed text that would tell its items apart from other entities stored there.", entity)
		}
		return commentLines(text)
	},
	"allParams": func(idx indexData) string {
		var parts []string
		for _, p := range idx.PartitionKey.Params {
			parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
		}
		if idx.SortKey != nil {
			for _, p := range idx.SortKey.Params {
				parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
			}
		}
		return strings.Join(parts, ", ")
	},
	"allArgs": func(idx indexData) string {
		var args []string
		for _, p := range idx.PartitionKey.Params {
			args = append(args, p.Name)
		}
		if idx.SortKey != nil {
			for _, p := range idx.SortKey.Params {
				args = append(args, p.Name)
			}
		}
		return strings.Join(args, ", ")
	},
	"gsiAllParams": func(gsi gsiData) string {
		var parts []string
		for _, p := range gsi.PartitionKey.Params {
			parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
		}
		if gsi.SortKey != nil {
			for _, p := range gsi.SortKey.Params {
				parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
			}
		}
		return strings.Join(parts, ", ")
	},
	"gsiAllArgs": func(gsi gsiData) string {
		var args []string
		for _, p := range gsi.PartitionKey.Params {
			args = append(args, p.Name)
		}
		if gsi.SortKey != nil {
			for _, p := range gsi.SortKey.Params {
				args = append(args, p.Name)
			}
		}
		return strings.Join(args, ", ")
	},
	"pkParams": func(kd keyData) string {
		var parts []string
		for _, p := range kd.Params {
			parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
		}
		return strings.Join(parts, ", ")
	},
	"pkArgs": func(kd keyData) string {
		var args []string
		for _, p := range kd.Params {
			args = append(args, p.Name)
		}
		return strings.Join(args, ", ")
	},
	"skPrefix": func(kd keyData) string {
		if len(kd.FieldRefNames) == 1 {
			name := kd.FieldRefNames[0]
			if len(name) == 0 {
				return "SK"
			}
			return strings.ToUpper(name[:1]) + name[1:]
		}
		return "SK"
	},
	"skEqualsFormatExpr": func(kd keyData) string { return kd.FormatExpr },
	"skBeginsWithExpr": func(kd keyData) string {
		if kd.LiteralPrefix != "" {
			return fmt.Sprintf("%q + prefix", kd.LiteralPrefix)
		}
		return "prefix"
	},
	"skBetweenStartExpr": func(kd keyData) (string, error) { return buildSKBoundExpr(kd, "Start") },
	"skBetweenEndExpr":   func(kd keyData) (string, error) { return buildSKBoundExpr(kd, "End") },
	// skFromCondition is the sort key condition of GreaterThanOrEqual. When
	// every sort key of the entity begins with literal text, it ends at the
	// last sort key that begins with that text, so the query does not read
	// the items of other entities that sort after them.
	"skFromCondition": func(kd keyData) string {
		if !kd.HasRangePrefix() {
			return fmt.Sprintf("ddbsdk.GreaterThanOrEqual(%s)", kd.FormatExpr)
		}
		return fmt.Sprintf("ddbsdk.Between(%s, %q)", kd.FormatExpr, kd.LiteralPrefix+lastRune)
	},
	// skUpToCondition is the sort key condition of LessThanOrEqual. When
	// every sort key of the entity begins with literal text, it starts at
	// that text, so the query does not read the items of other entities
	// that sort before them.
	"skUpToCondition": func(kd keyData) string {
		if !kd.HasRangePrefix() {
			return fmt.Sprintf("ddbsdk.LessThanOrEqual(%s)", kd.FormatExpr)
		}
		return fmt.Sprintf("ddbsdk.Between(%q, %s)", kd.LiteralPrefix, kd.FormatExpr)
	},
	// skAfterCondition is the sort key condition of GreaterThan. It is
	// skFromCondition without the item at the bound itself: DynamoDB has no
	// condition for that inside a prefix, so the SDK leaves the item out.
	"skAfterCondition": func(kd keyData) string {
		if !kd.HasRangePrefix() {
			return fmt.Sprintf("ddbsdk.GreaterThan(%s)", kd.FormatExpr)
		}
		return fmt.Sprintf("ddbsdk.BetweenExcludingStart(%s, %q)", kd.FormatExpr, kd.LiteralPrefix+lastRune)
	},
	// skBeforeCondition is the sort key condition of LessThan: skUpToCondition
	// without the item at the bound itself.
	"skBeforeCondition": func(kd keyData) string {
		if !kd.HasRangePrefix() {
			return fmt.Sprintf("ddbsdk.LessThan(%s)", kd.FormatExpr)
		}
		return fmt.Sprintf("ddbsdk.BetweenExcludingEnd(%q, %s)", kd.LiteralPrefix, kd.FormatExpr)
	},
	// rangeDoc explains, as comment lines, that a range condition stays
	// inside the sort keys of the entity. It is empty when it does not.
	"rangeDoc": func(kd keyData, discriminated, ambiguous bool) string {
		if !kd.HasRangePrefix() {
			return ""
		}
		return commentLines(fmt.Sprintf("The query still reads only sort keys that begin with %q, %s", kd.LiteralPrefix, otherEntitiesDoc(discriminated, ambiguous)))
	},
	"skBeginsWithParams": func(kd keyData) string { return "prefix string" },
	"skEqualsParams": func(kd keyData) string {
		var parts []string
		for _, p := range kd.Params {
			parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
		}
		return strings.Join(parts, ", ")
	},
	"skBetweenParams": func(kd keyData) string {
		var parts []string
		for _, p := range kd.Params {
			parts = append(parts, fmt.Sprintf("%sStart %s, %sEnd %s", p.Name, p.Type, p.Name, p.Type))
		}
		return strings.Join(parts, ", ")
	},
	"skSingleValueParams": func(kd keyData) string {
		var parts []string
		for _, p := range kd.Params {
			parts = append(parts, fmt.Sprintf("%s %s", p.Name, p.Type))
		}
		return strings.Join(parts, ", ")
	},
}

// generateCode transforms index info into Go source code using the index template.
func generateCode(packageName string, indexes []indexInfo) ([]byte, error) {
	var idxDataList []indexData
	needsFmt, needsStrconv, needsTime := false, false, false

	for _, idx := range indexes {
		data, err := buildIndexData(idx)
		if errors.Is(err, errNoField) {
			return nil, fmt.Errorf("building data for %s: %w (fields are matched by their %q tag; set TagKey on the index to use another)",
				idx.VarName, err, idx.FieldTag)
		}
		if err != nil {
			return nil, fmt.Errorf("building data for %s: %w", idx.VarName, err)
		}
		idxDataList = append(idxDataList, data)
		if needsFmtImport(data) {
			needsFmt = true
		}
		if needsStrconvImport(data) {
			needsStrconv = true
		}
		if needsTimeImport(data) {
			needsTime = true
		}
	}

	imports := []string{
		`"sync"`,
		`"github.com/acksell/bezos/dynamodb/ddbsdk"`,
		`"github.com/acksell/bezos/dynamodb/index"`,
		`"github.com/acksell/bezos/dynamodb/index/indices"`,
		`"github.com/acksell/bezos/dynamodb/table"`,
		`"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"`,
	}
	if needsFmt {
		imports = append([]string{`"fmt"`}, imports...)
	}
	if needsStrconv {
		imports = append([]string{`"strconv"`}, imports...)
	}
	if needsTime {
		imports = append([]string{`"time"`}, imports...)
	}
	if len(idxDataList) > 0 {
		imports = append(imports, `"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"`)
	}

	hasDiscriminators := false
	for _, d := range idxDataList {
		hasDiscriminators = hasDiscriminators || d.Discriminator != nil
	}

	tmplData := struct {
		Package           string
		Imports           []string
		Indexes           []indexData
		HasDiscriminators bool
	}{packageName, imports, idxDataList, hasDiscriminators}

	tmpl, err := template.New("index.tmpl").Funcs(tmplFuncs).ParseFS(templates, "template/index.tmpl")
	if err != nil {
		return nil, fmt.Errorf("parsing template: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, tmplData); err != nil {
		return nil, fmt.Errorf("executing template: %w", err)
	}

	formatted, err := format.Source(buf.Bytes())
	if err != nil {
		return buf.Bytes(), fmt.Errorf("formatting generated code: %w\n%s", err, buf.String())
	}
	return formatted, nil
}

// commentLines wraps text into "// " comment lines of at most 80 columns.
func commentLines(text string) string {
	var lines []string
	line := "//"
	for _, word := range strings.Fields(text) {
		if len(line)+1+len(word) > 80 && line != "//" {
			lines = append(lines, line)
			line = "//"
		}
		line += " " + word
	}
	return strings.Join(append(lines, line), "\n")
}

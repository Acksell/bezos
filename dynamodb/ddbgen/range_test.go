package ddbgen

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index/val"
)

func rangeTestKey(t *testing.T, vd val.ValDef) keyData {
	t.Helper()
	fields := map[string]fieldInfo{
		"id":   {Name: "ID", Tag: "id", Type: "string"},
		"line": {Name: "Line", Tag: "line", Type: "string"},
	}
	kd, err := buildKeyData(vd, fields, false, "Order")
	if err != nil {
		t.Fatalf("buildKeyData: %v", err)
	}
	return kd
}

// The conditions of GreaterThanOrEqual and LessThanOrEqual stay inside the
// literal text every sort key of the entity begins with.
func TestRangeConditionsOfASortKey(t *testing.T) {
	from := tmplFuncs["skFromCondition"].(func(keyData) string)
	upTo := tmplFuncs["skUpToCondition"].(func(keyData) string)

	for _, tc := range []struct {
		name       string
		key        val.ValDef
		prefixed   bool
		from, upTo string
	}{
		{
			name:     "literal text, then a field",
			key:      val.Fmt("ORDER#{id}"),
			prefixed: true,
			from:     `ddbsdk.Between("ORDER#" + id, "ORDER#\U0010ffff")`,
			upTo:     `ddbsdk.Between("ORDER#", "ORDER#" + id)`,
		},
		{
			name:     "literal text between and after the fields",
			key:      val.Fmt("ORDER#{id}#LINE#{line}#END"),
			prefixed: true,
			from:     `ddbsdk.Between("ORDER#" + id + "#LINE#" + line + "#END", "ORDER#\U0010ffff")`,
			upTo:     `ddbsdk.Between("ORDER#", "ORDER#" + id + "#LINE#" + line + "#END")`,
		},
		{
			name: "a field, then literal text",
			key:  val.Fmt("{id}#ORDER"),
			from: `ddbsdk.GreaterThanOrEqual(id + "#ORDER")`,
			upTo: `ddbsdk.LessThanOrEqual(id + "#ORDER")`,
		},
		{
			name: "only a field",
			key:  val.Fmt("{id}"),
			from: `ddbsdk.GreaterThanOrEqual(id)`,
			upTo: `ddbsdk.LessThanOrEqual(id)`,
		},
		{
			name: "the field itself",
			key:  val.FromField("id"),
			from: `ddbsdk.GreaterThanOrEqual(id)`,
			upTo: `ddbsdk.LessThanOrEqual(id)`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kd := rangeTestKey(t, tc.key)
			if kd.HasRangePrefix() != tc.prefixed {
				t.Errorf("HasRangePrefix() = %t, want %t", kd.HasRangePrefix(), tc.prefixed)
			}
			if got := from(kd); got != tc.from {
				t.Errorf(">= condition:\n got %s\nwant %s", got, tc.from)
			}
			if got := upTo(kd); got != tc.upTo {
				t.Errorf("<= condition:\n got %s\nwant %s", got, tc.upTo)
			}
		})
	}
}

// A constant sort key has no range: it is the whole key, not the beginning
// of one.
func TestConstantSortKeyHasNoRangePrefix(t *testing.T) {
	for _, vd := range []val.ValDef{val.Fmt("PROFILE"), val.String("PROFILE")} {
		if kd := rangeTestKey(t, vd); kd.HasRangePrefix() {
			t.Errorf("HasRangePrefix() is true for the constant %q", kd.LiteralPrefix)
		}
	}
}

// The bounds of a between condition are built like the key, with the
// literal text between its fields.
func TestBetweenBoundsKeepTheLiteralText(t *testing.T) {
	kd := rangeTestKey(t, val.Fmt("ORDER#{id}#LINE#{line}"))
	bound := func(suffix string) string {
		t.Helper()
		expr, err := buildSKBoundExpr(kd, suffix)
		if err != nil {
			t.Fatal(err)
		}
		return expr
	}
	if got, want := bound("Start"), `"ORDER#" + idStart + "#LINE#" + lineStart`; got != want {
		t.Errorf("start bound:\n got %s\nwant %s", got, want)
	}
	if got, want := bound("End"), `"ORDER#" + idEnd + "#LINE#" + lineEnd`; got != want {
		t.Errorf("end bound:\n got %s\nwant %s", got, want)
	}
	if got := bound(""); got != kd.FormatExpr {
		t.Errorf("a bound without a suffix is %s, want the key itself, %s", got, kd.FormatExpr)
	}
}

// lastRune must sort after every other character in UTF-8 bytes, which is
// how DynamoDB orders strings.
func TestLastRuneSortsAfterEveryCharacter(t *testing.T) {
	for _, r := range []rune{0, 'a', '~', 0x7f, 0x80, 'é', 0x7ff, 0x800, 0xd7ff, 0xe000, 'Ａ', 0xffff, 0x10000, '😀', 0x10fffe} {
		if s := string(r); strings.Compare(s, lastRune) >= 0 {
			t.Errorf("%U does not sort before the last character", r)
		}
		if s := string(r) + "zzz"; strings.Compare(s, lastRune) >= 0 {
			t.Errorf("%U followed by text does not sort before the last character", r)
		}
	}
	if lastRune != string(rune(0x10FFFF)) {
		t.Errorf("lastRune is %+q, want U+10FFFF", lastRune)
	}
}

func rangeTestIndex(entity string, sortKey val.ValDef) indexInfo {
	return indexInfo{
		VarName:      entity + "Index",
		EntityType:   entity,
		TableName:    "t",
		PKDefName:    "pk",
		SKDefName:    "sk",
		PartitionKey: val.Fmt("TENANT#{tenant}"),
		SortKey:      &sortKey,
		Fields: []fieldInfo{
			{Name: "Tenant", Tag: "tenant", Type: "string"},
			{Name: "ID", Tag: "id", Type: "string"},
		},
	}
}

// A strict bound cannot be kept inside a sort key prefix, so GreaterThan
// and LessThan are generated only for a sort key without one.
func TestStrictRangeMethodsOnlyWithoutAPrefix(t *testing.T) {
	code, err := generateCode("example", []indexInfo{
		rangeTestIndex("Order", val.Fmt("ORDER#{id}")),
		rangeTestIndex("Plain", val.Fmt("{id}")),
	})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)

	for _, method := range []string{
		"func (q OrderPrimaryQuery) IdEquals(",
		"func (q OrderPrimaryQuery) IdBeginsWith(",
		"func (q OrderPrimaryQuery) IdBetween(",
		"func (q OrderPrimaryQuery) IdGreaterThanOrEqual(",
		"func (q OrderPrimaryQuery) IdLessThanOrEqual(",
		"func (q PlainPrimaryQuery) IdEquals(",
		"func (q PlainPrimaryQuery) IdBeginsWith(",
		"func (q PlainPrimaryQuery) IdBetween(",
		"func (q PlainPrimaryQuery) IdGreaterThan(",
		"func (q PlainPrimaryQuery) IdGreaterThanOrEqual(",
		"func (q PlainPrimaryQuery) IdLessThan(",
		"func (q PlainPrimaryQuery) IdLessThanOrEqual(",
	} {
		if !strings.Contains(src, method) {
			t.Errorf("the generated code lacks %s", method)
		}
	}
	for _, method := range []string{
		"func (q OrderPrimaryQuery) IdGreaterThan(",
		"func (q OrderPrimaryQuery) IdLessThan(",
	} {
		if strings.Contains(src, method) {
			t.Errorf("the generated code has %s, which cannot stay inside the prefix", method)
		}
	}

	// No plain range condition is left on the prefixed sort key.
	for _, cond := range []string{
		`ddbsdk.GreaterThan("ORDER#"`,
		`ddbsdk.GreaterThanOrEqual("ORDER#"`,
		`ddbsdk.LessThan("ORDER#"`,
		`ddbsdk.LessThanOrEqual("ORDER#"`,
	} {
		if strings.Contains(src, cond) {
			t.Errorf("the generated code has the condition %s..., which reads past the prefix", cond)
		}
	}
	for _, cond := range []string{
		`ddbsdk.Between("ORDER#"+id, "ORDER#\U0010ffff")`,
		`ddbsdk.Between("ORDER#", "ORDER#"+id)`,
		`ddbsdk.Between("ORDER#"+idStart, "ORDER#"+idEnd)`,
		`ddbsdk.BeginsWith("ORDER#" + prefix)`,
		`ddbsdk.Equals("ORDER#" + id)`,
		`ddbsdk.GreaterThanOrEqual(id)`,
		`ddbsdk.LessThanOrEqual(id)`,
	} {
		if !strings.Contains(src, cond) {
			t.Errorf("the generated code lacks the condition %s", cond)
		}
	}
}

package ddbgen

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

func rangeTestKey(t *testing.T, vd val.ValDef) keyData {
	t.Helper()
	fields := map[string]fieldInfo{
		"id":    {Name: "ID", Tag: "id", Type: "string"},
		"line":  {Name: "Line", Tag: "line", Type: "string"},
		"at":    {Name: "At", Tag: "at", Type: "time.Time"},
		"build": {Name: "Build", Tag: "build", Type: "string"},
	}
	kd, err := buildKeyData(vd, table.KeyDef{Name: "sk", Kind: table.KeyKindS}, fields, false, "Order")
	if err != nil {
		t.Fatalf("buildKeyData: %v", err)
	}
	return kd
}

func rangeTestSteps(t *testing.T, vd val.ValDef) []sortKeyStep {
	t.Helper()
	kd := rangeTestKey(t, vd)
	steps, err := sortKeySteps(&kd, "OrderPrimary", "Order", "", false, false)
	if err != nil {
		t.Fatalf("sortKeySteps: %v", err)
	}
	return steps
}

// stepConditions are the sort key conditions of the methods of one step.
type stepConditions struct {
	equals, beginsWith, between string
	from, upTo, after, before   string
}

func conditionsOf(s sortKeyStep) stepConditions {
	return stepConditions{
		equals:     s.EqualsCond,
		beginsWith: s.BeginsWithCond,
		between:    s.BetweenCond,
		from:       s.GreaterThanOrEqualCond,
		upTo:       s.LessThanOrEqualCond,
		after:      s.GreaterThanCond,
		before:     s.LessThanCond,
	}
}

// The conditions of a sort key with one field stay inside the literal text
// every sort key of the entity begins with. GreaterThan and LessThan read
// the same range as GreaterThanOrEqual and LessThanOrEqual, without the
// item at the bound. A sort key that begins with no literal text has
// nothing to stay inside, and its conditions are sent as they are.
func TestConditionsOfASortKeyWithOneField(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  val.ValDef
		want stepConditions
	}{
		{
			name: "literal text, then a field",
			key:  val.Fmt("ORDER#{id}").ValDef,
			want: stepConditions{
				equals:     `ddbsdk.Equals("ORDER#" + id)`,
				beginsWith: `ddbsdk.BeginsWith("ORDER#" + prefix)`,
				between:    `ddbsdk.Between("ORDER#" + idStart, "ORDER#" + idEnd)`,
				from:       `ddbsdk.Between("ORDER#" + id, "ORDER#\U0010ffff")`,
				upTo:       `ddbsdk.Between("ORDER#", "ORDER#" + id)`,
				after:      `ddbsdk.BetweenExcludingStart("ORDER#" + id, "ORDER#\U0010ffff")`,
				before:     `ddbsdk.BetweenExcludingEnd("ORDER#", "ORDER#" + id)`,
			},
		},
		{
			name: "literal text before and after the field",
			key:  val.Fmt("ORDER#{id}#END").ValDef,
			want: stepConditions{
				equals:     `ddbsdk.Equals("ORDER#" + id + "#END")`,
				beginsWith: `ddbsdk.BeginsWith("ORDER#" + prefix)`,
				between:    `ddbsdk.Between("ORDER#" + idStart + "#END", "ORDER#" + idEnd + "#END")`,
				from:       `ddbsdk.Between("ORDER#" + id + "#END", "ORDER#\U0010ffff")`,
				upTo:       `ddbsdk.Between("ORDER#", "ORDER#" + id + "#END")`,
				after:      `ddbsdk.BetweenExcludingStart("ORDER#" + id + "#END", "ORDER#\U0010ffff")`,
				before:     `ddbsdk.BetweenExcludingEnd("ORDER#", "ORDER#" + id + "#END")`,
			},
		},
		{
			name: "a field, then literal text",
			key:  val.Fmt("{id}#ORDER").ValDef,
			want: stepConditions{
				equals:     `ddbsdk.Equals(id + "#ORDER")`,
				beginsWith: `ddbsdk.BeginsWith(prefix)`,
				between:    `ddbsdk.Between(idStart + "#ORDER", idEnd + "#ORDER")`,
				from:       `ddbsdk.GreaterThanOrEqual(id + "#ORDER")`,
				upTo:       `ddbsdk.LessThanOrEqual(id + "#ORDER")`,
				after:      `ddbsdk.GreaterThan(id + "#ORDER")`,
				before:     `ddbsdk.LessThan(id + "#ORDER")`,
			},
		},
		{
			name: "only a field",
			key:  val.Fmt("{id}").ValDef,
			want: stepConditions{
				equals:     `ddbsdk.Equals(id)`,
				beginsWith: `ddbsdk.BeginsWith(prefix)`,
				between:    `ddbsdk.Between(idStart, idEnd)`,
				from:       `ddbsdk.GreaterThanOrEqual(id)`,
				upTo:       `ddbsdk.LessThanOrEqual(id)`,
				after:      `ddbsdk.GreaterThan(id)`,
				before:     `ddbsdk.LessThan(id)`,
			},
		},
		{
			name: "the field itself",
			key:  val.FromField("id").ValDef,
			want: stepConditions{
				equals:     `ddbsdk.Equals(id)`,
				beginsWith: `ddbsdk.BeginsWith(prefix)`,
				between:    `ddbsdk.Between(idStart, idEnd)`,
				from:       `ddbsdk.GreaterThanOrEqual(id)`,
				upTo:       `ddbsdk.LessThanOrEqual(id)`,
				after:      `ddbsdk.GreaterThan(id)`,
				before:     `ddbsdk.LessThan(id)`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := rangeTestSteps(t, tc.key)
			if len(steps) != 1 {
				t.Fatalf("got %d steps, want 1", len(steps))
			}
			step := steps[0]
			if !step.First || !step.Last || step.Type != "OrderPrimaryQuery" || step.Next != "" {
				t.Errorf("the step is %+v, want the first and last one, on OrderPrimaryQuery", step)
			}
			if got := conditionsOf(step); got != tc.want {
				t.Errorf("conditions:\n got %+v\nwant %+v", got, tc.want)
			}
		})
	}
}

// A sort key with several fields has one step per field. Setting a field
// gives the sort key up to the next field. A range on a field stays inside
// the fields set before it and leaves the fields after it open: its bounds
// are the first and the last sort key a value of the field can have.
func TestConditionsOfASortKeyWithSeveralFields(t *testing.T) {
	steps := rangeTestSteps(t, val.Fmt("ORDER#{id}#LINE#{line}#AT#{at:2006-01-02}#END").ValDef)
	if len(steps) != 3 {
		t.Fatalf("got %d steps, want 3", len(steps))
	}

	id, line, at := steps[0], steps[1], steps[2]
	for _, tc := range []struct {
		step            sortKeyStep
		typ, name, next string
		first, last     bool
		nextPrefix      string
		want            stepConditions
	}{
		{
			step: id, typ: "OrderPrimaryQuery", name: "Id", next: "OrderPrimaryIdQuery", first: true,
			nextPrefix: `"ORDER#" + id + "#LINE#"`,
			want: stepConditions{
				beginsWith: `ddbsdk.BeginsWith("ORDER#" + prefix)`,
				between:    `ddbsdk.Between("ORDER#" + idStart, "ORDER#" + idEnd + "#LINE#\U0010ffff")`,
				from:       `ddbsdk.Between("ORDER#" + id, "ORDER#\U0010ffff")`,
				upTo:       `ddbsdk.Between("ORDER#", "ORDER#" + id + "#LINE#\U0010ffff")`,
				after:      `ddbsdk.BetweenExcludingStart("ORDER#" + id + "#LINE#\U0010ffff", "ORDER#\U0010ffff")`,
				before:     `ddbsdk.BetweenExcludingEnd("ORDER#", "ORDER#" + id + "#LINE#")`,
			},
		},
		{
			step: line, typ: "OrderPrimaryIdQuery", name: "Line", next: "OrderPrimaryLineQuery",
			nextPrefix: `q.skPrefix + line + "#AT#"`,
			want: stepConditions{
				beginsWith: `ddbsdk.BeginsWith(q.skPrefix + prefix)`,
				between:    `ddbsdk.Between(q.skPrefix + lineStart, q.skPrefix + lineEnd + "#AT#\U0010ffff")`,
				from:       `ddbsdk.Between(q.skPrefix + line, q.skPrefix + "\U0010ffff")`,
				upTo:       `ddbsdk.Between(q.skPrefix, q.skPrefix + line + "#AT#\U0010ffff")`,
				after:      `ddbsdk.BetweenExcludingStart(q.skPrefix + line + "#AT#\U0010ffff", q.skPrefix + "\U0010ffff")`,
				before:     `ddbsdk.BetweenExcludingEnd(q.skPrefix, q.skPrefix + line + "#AT#")`,
			},
		},
		{
			step: at, typ: "OrderPrimaryLineQuery", name: "At", last: true,
			want: stepConditions{
				equals:     `ddbsdk.Equals(q.skPrefix + at.Format("2006-01-02") + "#END")`,
				beginsWith: `ddbsdk.BeginsWith(q.skPrefix + prefix)`,
				between:    `ddbsdk.Between(q.skPrefix + atStart.Format("2006-01-02") + "#END", q.skPrefix + atEnd.Format("2006-01-02") + "#END")`,
				from:       `ddbsdk.Between(q.skPrefix + at.Format("2006-01-02") + "#END", q.skPrefix + "\U0010ffff")`,
				upTo:       `ddbsdk.Between(q.skPrefix, q.skPrefix + at.Format("2006-01-02") + "#END")`,
				after:      `ddbsdk.BetweenExcludingStart(q.skPrefix + at.Format("2006-01-02") + "#END", q.skPrefix + "\U0010ffff")`,
				before:     `ddbsdk.BetweenExcludingEnd(q.skPrefix, q.skPrefix + at.Format("2006-01-02") + "#END")`,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.step
			if s.Type != tc.typ || s.Name != tc.name || s.Next != tc.next || s.First != tc.first || s.Last != tc.last {
				t.Errorf("the step is %+v", s)
			}
			if s.NextPrefix != tc.nextPrefix {
				t.Errorf("sort key up to the next field:\n got %s\nwant %s", s.NextPrefix, tc.nextPrefix)
			}
			if got := conditionsOf(s); got != tc.want {
				t.Errorf("conditions:\n got %+v\nwant %+v", got, tc.want)
			}
		})
	}
}

// The first field of a sort key that begins with no literal text has
// nothing to stay inside, so its ranges are sent as they are. A later field
// stays inside the fields set before it.
func TestConditionsOfASortKeyWithSeveralFieldsAndNoLiteralStart(t *testing.T) {
	steps := rangeTestSteps(t, val.Fmt("{id}#{line}").ValDef)
	if len(steps) != 2 {
		t.Fatalf("got %d steps, want 2", len(steps))
	}
	want := stepConditions{
		beginsWith: `ddbsdk.BeginsWith(prefix)`,
		between:    `ddbsdk.Between(idStart, idEnd + "#\U0010ffff")`,
		from:       `ddbsdk.GreaterThanOrEqual(id)`,
		upTo:       `ddbsdk.LessThanOrEqual(id + "#\U0010ffff")`,
		after:      `ddbsdk.GreaterThan(id + "#\U0010ffff")`,
		before:     `ddbsdk.LessThan(id + "#")`,
	}
	if got := conditionsOf(steps[0]); got != want {
		t.Errorf("conditions of the first field:\n got %+v\nwant %+v", got, want)
	}
	want = stepConditions{
		equals:     `ddbsdk.Equals(q.skPrefix + line)`,
		beginsWith: `ddbsdk.BeginsWith(q.skPrefix + prefix)`,
		between:    `ddbsdk.Between(q.skPrefix + lineStart, q.skPrefix + lineEnd)`,
		from:       `ddbsdk.Between(q.skPrefix + line, q.skPrefix + "\U0010ffff")`,
		upTo:       `ddbsdk.Between(q.skPrefix, q.skPrefix + line)`,
		after:      `ddbsdk.BetweenExcludingStart(q.skPrefix + line, q.skPrefix + "\U0010ffff")`,
		before:     `ddbsdk.BetweenExcludingEnd(q.skPrefix, q.skPrefix + line)`,
	}
	if got := conditionsOf(steps[1]); got != want {
		t.Errorf("conditions of the second field:\n got %+v\nwant %+v", got, want)
	}
}

// A constant sort key has no fields to set, so no steps.
func TestConstantSortKeyHasNoSteps(t *testing.T) {
	for _, vd := range []val.ValDef{val.Fmt("PROFILE").ValDef, val.String("PROFILE").ValDef} {
		if steps := rangeTestSteps(t, vd); len(steps) != 0 {
			t.Errorf("the constant sort key has %d steps, want none", len(steps))
		}
	}
}

// Every method of a step ends in what it compares with. So the methods of a
// field named like a method every query has, such as Build, are not that
// method.
func TestFieldNamedLikeAQueryMethod(t *testing.T) {
	code, err := generateCode("example", []indexInfo{rangeTestIndex("Order", val.Fmt("BUILD#{id}#{build}").ValDef)})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)
	for _, decl := range []string{
		"func (q OrderPrimaryIdQuery) BuildEquals(",
		"func (q OrderPrimaryIdQuery) BuildBetween(",
		"func (q OrderPrimaryIdQuery) Build() ",
	} {
		if !strings.Contains(src, decl) {
			t.Errorf("the generated code lacks %s", decl)
		}
	}
	if strings.Contains(src, "func (q OrderPrimaryIdQuery) Build(build") {
		t.Errorf("the generated code names the method that sets the field Build, like the method every query has")
	}
}

// A field whose name begins with a letter outside ASCII gets methods that
// begin with its capital letter.
func TestFieldNamedWithALetterOutsideASCII(t *testing.T) {
	idx := rangeTestIndex("Order", val.Fmt("YEAR#{år}#ID#{id}").ValDef)
	idx.Fields = append(idx.Fields, fieldInfo{Name: "Year", Tag: "år", Type: "string"})
	code, err := generateCode("example", []indexInfo{idx})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)
	for _, decl := range []string{
		"func (q OrderPrimaryQuery) ÅrEquals(",
		"func (q OrderPrimaryQuery) ÅrBetween(",
		"func (q OrderPrimaryÅrQuery) IdEquals(",
	} {
		if !strings.Contains(src, decl) {
			t.Errorf("the generated code lacks %s", decl)
		}
	}
}

// A field named skPrefix, like the field of a query type that holds the sort
// key set so far, gets an Equals method whose body declares no local of
// that name. Such a local would not compile next to the param.
func TestFieldNamedSkPrefix(t *testing.T) {
	idx := rangeTestIndex("Order", val.Fmt("BUILD#{skPrefix}#ID#{id}").ValDef)
	idx.Fields = append(idx.Fields, fieldInfo{Name: "SKPrefix", Tag: "skPrefix", Type: "string"})
	code, err := generateCode("example", []indexInfo{idx})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)
	want := `func (q OrderPrimaryQuery) SkPrefixEquals(skPrefix string) OrderPrimarySkPrefixQuery {
	return OrderPrimarySkPrefixQuery{qd: q.qd.WithSKCondition(ddbsdk.BeginsWith("BUILD#" + skPrefix + "#ID#")), skPrefix: "BUILD#" + skPrefix + "#ID#"}
}`
	if !strings.Contains(src, want) {
		t.Errorf("the generated code lacks\n%s", want)
	}
	if strings.Contains(src, "skPrefix :=") {
		t.Errorf("the generated code declares a local named skPrefix")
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
		VarName:    entity + "Index",
		EntityType: entity,
		Table: table.TableDefinition{Name: "t", KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		}},
		TableName:    "t",
		PKDefName:    "pk",
		SKDefName:    "sk",
		PartitionKey: val.Fmt("TENANT#{tenant}").ValDef,
		SortKey:      &sortKey,
		Fields: []fieldInfo{
			{Name: "Tenant", Tag: "tenant", Type: "string"},
			{Name: "ID", Tag: "id", Type: "string"},
			{Name: "Build", Tag: "build", Type: "string"},
		},
	}
}

// Every range method is generated for a sort key with a prefix and for one
// without, and none of a prefixed sort key reads past its prefix.
func TestRangeMethodsOfTheGeneratedCode(t *testing.T) {
	code, err := generateCode("example", []indexInfo{
		rangeTestIndex("Order", val.Fmt("ORDER#{id}").ValDef),
		rangeTestIndex("Plain", val.Fmt("{id}").ValDef),
	})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)

	for _, entity := range []string{"Order", "Plain"} {
		for _, method := range []string{"IdEquals", "IdBeginsWith", "IdBetween", "IdGreaterThan", "IdGreaterThanOrEqual", "IdLessThan", "IdLessThanOrEqual"} {
			if decl := "func (q " + entity + "PrimaryQuery) " + method + "("; !strings.Contains(src, decl) {
				t.Errorf("the generated code lacks %s", decl)
			}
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
		`ddbsdk.BetweenExcludingStart("ORDER#"+id, "ORDER#\U0010ffff")`,
		`ddbsdk.BetweenExcludingEnd("ORDER#", "ORDER#"+id)`,
		`ddbsdk.Between("ORDER#"+idStart, "ORDER#"+idEnd)`,
		`ddbsdk.BeginsWith("ORDER#" + prefix)`,
		`ddbsdk.Equals("ORDER#" + id)`,
		`ddbsdk.GreaterThan(id)`,
		`ddbsdk.GreaterThanOrEqual(id)`,
		`ddbsdk.LessThan(id)`,
		`ddbsdk.LessThanOrEqual(id)`,
	} {
		if !strings.Contains(src, cond) {
			t.Errorf("the generated code lacks the condition %s", cond)
		}
	}
}

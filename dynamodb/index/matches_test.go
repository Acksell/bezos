package index

import (
	"regexp"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }
func b(v string) types.AttributeValue { return &types.AttributeValueMemberB{Value: []byte(v)} }

func TestPatternFits(t *testing.T) {
	tests := []struct {
		pattern, key string
		want         bool
	}{
		{"PROFILE", "PROFILE", true},
		{"PROFILE", "PROFILES", false},
		{"PROFILE", "", false},
		{"USER#{id}", "USER#7", true},
		{"USER#{id}", "USER#", true}, // a field can be empty
		{"USER#{id}", "USER", false},
		{"USER#{id}", "USERS#7", false},
		{"USER#{id}", "user#7", false},
		{"{id}", "", true},
		{"{id}", "anything", true},
		{"{id}#USER", "7#USER", true},
		{"{id}#USER", "7#ORDER", false},
		{"{id}#USER", "#USER", true},
		{"ORDER#{id}#LINE#{n}", "ORDER#7#LINE#2", true},
		{"ORDER#{id}#LINE#{n}", "ORDER#7", false},
		{"ORDER#{id}#LINE#{n}", "ORDER##LINE#", true},
		{"ORDER#{id}#LINE#{n}", "ORDER#7#NOTE#2", false},
		// The id of an order can itself hold "#LINE#".
		{"ORDER#{id}#LINE#{n}", "ORDER#a#LINE#b#LINE#2", true},
		{"A#{x}#B", "A#B", false}, // "A#" and "#B" do not share the "#"
		{"A#{x}#B", "A##B", true},
		{"A#{x}#B#{y}#C", "A#1#B#2#C", true},
		{"A#{x}#B#{y}#C", "A#1#C", false},
		{"A#{x}#B#{y}#C", "A#1#B#2", false},
		{"{a}{b}", "anything", true},
		{"{a}#{b}", "no separator", false},
		{"EVENT#{ts:unixnano:%020d}", "EVENT#00000000001700000000", true},
		// A field fits any text, also text its format never writes.
		{"EVENT#{ts:unixnano:%020d}", "EVENT#yesterday", true},
		{"DAY#{day:2006-01-02}#ID#{id}", "DAY#2026-12-09#ID#d1", true},
		{"DAY#{day:2006-01-02}#ID#{id}", "DAY#2026-12-09", false},
		{"USER#{user.id}", "USER#7", true},
		// The text before the first field and the text after the last one
		// do not share characters of the key.
		{"A{x}A", "A", false},
		{"A{x}A", "AA", true},
		{"A{x}A", "AAA", true},
		{"AB{x}BA", "ABA", false},
		{"AB{x}BA", "ABBA", true},
		// Neither does the text between fields.
		{"{a}#X#{b}#X#{c}", "1#X#2#X#3", true},
		{"{a}#X#{b}#X#{c}", "1#X#X#3", false},
		{"{a}#X#{b}#X#{c}", "#X##X#", true},
		{"{a}#{b}#{c}", "##", true},
		{"{a}#{b}#{c}", "#", false},
		{"{a}#{b}#{c}", "a#b#c#d", true},
		{"A#{x}#A#{y}", "A#A#", false},
		{"A#{x}#A#{y}", "A##A#", true},
		// Keys with characters of several bytes, line breaks and braces.
		{"KUND#{id}", "KUND#åäö", true},
		{"ÅR#{year}#DAG#{day}", "ÅR#2026#DAG#343", true},
		{"ÅR#{year}", "AR#2026", false},
		{"{id}#é", "7#e", false},
		{"NOTE#{id}#END", "NOTE#line one\nline two#END", true},
		{"USER#{id}", "USER#{id}", true},
	}
	for _, tt := range tests {
		spec := keyfmt.String(tt.pattern).Format
		if got := patternFits(spec.Parts, tt.key); got != tt.want {
			t.Errorf("patternFits(%q, %q) = %v, want %v", tt.pattern, tt.key, got, tt.want)
		}
	}
}

// sequences returns every way to write up to max of the given pieces in a
// row, the empty one first.
func sequences(pieces []string, max int) []string {
	all := []string{""}
	last := []string{""}
	for range max {
		var next []string
		for _, s := range last {
			for _, p := range pieces {
				next = append(next, s+p)
			}
		}
		all = append(all, next...)
		last = next
	}
	return all
}

// Every pattern of up to five pieces, against every key of up to seven
// characters. A regular expression with ".*" for each field says what the
// answer is.
func TestPatternFitsAgreesWithARegularExpression(t *testing.T) {
	patterns := sequences([]string{"A", "#", "{f}"}, 5)[1:]
	keys := sequences([]string{"A", "#", "B"}, 7)
	for _, pattern := range patterns {
		parts := keyfmt.String(pattern).Format.Parts
		// patternFits relies on this.
		for i := 1; i < len(parts); i++ {
			if parts[i-1].IsLiteral && parts[i].IsLiteral {
				t.Fatalf("keyfmt.String(%q) has two literals next to each other", pattern)
			}
		}
		var expr strings.Builder
		expr.WriteString("(?s)^")
		for _, part := range parts {
			if part.IsLiteral {
				expr.WriteString(regexp.QuoteMeta(part.Value))
			} else {
				expr.WriteString(".*")
			}
		}
		expr.WriteString("$")
		re := regexp.MustCompile(expr.String())
		for _, key := range keys {
			if got, want := patternFits(parts, key), re.MatchString(key); got != want {
				t.Fatalf("patternFits(%q, %q) = %v, want %v", pattern, key, got, want)
			}
		}
	}
}

type matchEntity struct{}

type matchKind string

type matchVersion int

func TestPrimaryIndexMatches(t *testing.T) {
	tbl := func(skKind table.KeyKind) table.TableDefinition {
		def := table.TableDefinition{Name: "t", KeyDefinitions: {
			PartitionKey: {Name: "pk", Kind: table.KeyKindS},
		}}
		if skKind != "" {
			def.KeyDefinitions.SortKey = table.KeyDef{Name: "sk", Kind: skKind}
		}
		return def
	}
	item := func(kv ...any) map[string]types.AttributeValue {
		m := map[string]types.AttributeValue{}
		for i := 0; i < len(kv); i += 2 {
			m[kv[i].(string)] = kv[i+1].(types.AttributeValue)
		}
		return m
	}
	nested := func(name string, inner map[string]types.AttributeValue) types.AttributeValue {
		return &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{name: &types.AttributeValueMemberM{Value: inner}}}
	}

	order := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("TENANT#{tenant}"),
		SortKey:      keyfmt.String("ORDER#{id}").Ptr(),
	}
	profile := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("USER#{id}"),
		SortKey:      keyfmt.String("PROFILE").Ptr(),
	}
	constant := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("USER#{id}"),
		SortKey:      keyfmt.String("SETTINGS").Ptr(),
	}
	numbered := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindN),
		PartitionKey: keyfmt.String("USER#{id}"),
		SortKey:      keyfmt.Number(100).Ptr(),
	}
	binary := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindB),
		PartitionKey: keyfmt.String("world"),
		SortKey:      keyfmt.Bytes("SGVsbG8=").Ptr(), // "Hello"
	}
	fromField := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindN),
		PartitionKey: keyfmt.FromField("id"),
		SortKey:      keyfmt.FromField("version").Ptr(),
	}
	noSortPattern := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("USER#{id}"),
	}
	noSortKey := PrimaryIndex[matchEntity]{
		Table:        tbl(""),
		PartitionKey: keyfmt.String("USER#{id}"),
	}
	post := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  keyfmt.String("{id}"),
		SortKey:       keyfmt.String("{created}").Ptr(),
		Discriminator: {Attribute: "type", Equals: "post"},
	}
	versioned := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  keyfmt.String("{id}"),
		SortKey:       keyfmt.String("{created}").Ptr(),
		Discriminator: {Attribute: "kind", Equals: 7},
	}
	archived := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  keyfmt.String("{id}"),
		SortKey:       keyfmt.String("{created}").Ptr(),
		Discriminator: {Attribute: "meta.info.kind", Equals: "archived"},
	}

	settings := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("SETTINGS"),
		SortKey:      keyfmt.String("{name}").Ptr(),
	}
	negative := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindN),
		PartitionKey: keyfmt.String("USER#{id}"),
		SortKey:      keyfmt.Number(-1.5).Ptr(),
	}
	binaryAsText := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindB),
		PartitionKey: keyfmt.String("world"),
		SortKey:      &keyfmt.ValDef{Const: &keyfmt.ConstValue{Kind: keyfmt.SpecKindB, Value: "SGVsbG8="}}, // "Hello"
	}
	binaryNotBase64 := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindB),
		PartitionKey: keyfmt.String("world"),
		SortKey:      &keyfmt.ValDef{Const: &keyfmt.ConstValue{Kind: keyfmt.SpecKindB, Value: "not base64"}},
	}
	binaryFromField := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindB),
		PartitionKey: keyfmt.String("world"),
		SortKey:      keyfmt.FromField("hash").Ptr(),
	}
	session := PrimaryIndex[matchEntity]{
		Table:         tbl(""),
		PartitionKey:  keyfmt.String("{id}"),
		Discriminator: {Attribute: "type", Equals: "session"},
	}
	namedKind := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  keyfmt.String("{id}"),
		SortKey:       keyfmt.String("{created}").Ptr(),
		Discriminator: {Attribute: "type", Equals: matchKind("post")},
	}
	namedVersion := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  keyfmt.String("{id}"),
		SortKey:       keyfmt.String("{created}").Ptr(),
		Discriminator: {Attribute: "kind", Equals: matchVersion(7)},
	}

	// The literal text of the partition key ends in "é" as one code point,
	// U+00E9.
	accented := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: keyfmt.String("CAF\u00e9#{id}"),
		SortKey:      keyfmt.String("{created}").Ptr(),
	}

	tests := []struct {
		name string
		idx  PrimaryIndex[matchEntity]
		item map[string]types.AttributeValue
		want bool
	}{
		{"literal text in other letter case", order, item("pk", s("tenant#t1"), "sk", s("ORDER#7")), false},
		{"literal text with an accent, encoded the same way", accented, item("pk", s("CAF\u00e9#7"), "sk", s("2026")), true},
		{"literal text with an accent, encoded as a letter and a combining accent", accented, item("pk", s("CAFe\u0301#7"), "sk", s("2026")), false},
		{"number constant, other in the 37th digit", numbered, item("pk", s("USER#7"), "sk", n("100.0000000000000000000000000000000001")), false},
		{"number constant, written with 38 digits", numbered, item("pk", s("USER#7"), "sk", n("100.00000000000000000000000000000000000")), true},

		{"both keys fit", order, item("pk", s("TENANT#t1"), "sk", s("ORDER#7")), true},
		{"other sort key", order, item("pk", s("TENANT#t1"), "sk", s("NOTE#7")), false},
		{"other partition key", order, item("pk", s("USER#t1"), "sk", s("ORDER#7")), false},
		{"sort key missing", order, item("pk", s("TENANT#t1")), false},
		{"partition key missing", order, item("sk", s("ORDER#7")), false},
		{"sort key of another type", order, item("pk", s("TENANT#t1"), "sk", n("7")), false},
		{"empty item", order, item(), false},
		{"no item", order, nil, false},
		{"partition key of another type", order, item("pk", n("1"), "sk", s("ORDER#7")), false},
		{"partition key that is null", order, item("pk", &types.AttributeValueMemberNULL{Value: true}, "sk", s("ORDER#7")), false},
		{"keys under other attribute names", order, item("PK", s("TENANT#t1"), "SK", s("ORDER#7")), false},
		{"more attributes than the keys", order, item("pk", s("TENANT#t1"), "sk", s("ORDER#7"), "amount", n("5"), "type", s("note")), true},

		{"constant pattern", profile, item("pk", s("USER#7"), "sk", s("PROFILE")), true},
		{"constant pattern, longer key", profile, item("pk", s("USER#7"), "sk", s("PROFILE#2")), false},
		{"string constant", constant, item("pk", s("USER#7"), "sk", s("SETTINGS")), true},
		{"string constant, other value", constant, item("pk", s("USER#7"), "sk", s("PROFILE")), false},
		{"string constant, the same text as bytes", constant, item("pk", s("USER#7"), "sk", b("SETTINGS")), false},
		{"string constant, a value of a type no key has", constant, item("pk", s("USER#7"), "sk", &types.AttributeValueMemberBOOL{Value: true}), false},
		{"number constant", numbered, item("pk", s("USER#7"), "sk", n("100")), true},
		{"number constant, other notation", numbered, item("pk", s("USER#7"), "sk", n("1e2")), true},
		{"number constant, other number", numbered, item("pk", s("USER#7"), "sk", n("101")), false},
		{"number constant, a string", numbered, item("pk", s("USER#7"), "sk", s("100")), false},
		{"binary constant", binary, item("pk", s("world"), "sk", b("Hello")), true},
		{"binary constant, other bytes", binary, item("pk", s("world"), "sk", b("hello")), false},
		{"binary constant, a string", binary, item("pk", s("world"), "sk", s("Hello")), false},
		{"binary constant given as base64 text", binaryAsText, item("pk", s("world"), "sk", b("Hello")), true},
		{"binary constant given as base64 text, other bytes", binaryAsText, item("pk", s("world"), "sk", b("SGVsbG8=")), false},
		{"binary constant given as text that is not base64", binaryNotBase64, item("pk", s("world"), "sk", b("not base64")), false},
		{"string constant as the partition key", settings, item("pk", s("SETTINGS"), "sk", s("theme")), true},
		{"string constant as the partition key, longer key", settings, item("pk", s("SETTINGS#2"), "sk", s("theme")), false},
		{"number constant, with a fraction of zero", numbered, item("pk", s("USER#7"), "sk", n("100.0")), true},
		{"number constant, the negative number", numbered, item("pk", s("USER#7"), "sk", n("-100")), false},
		{"number constant, not a number", numbered, item("pk", s("USER#7"), "sk", n("")), false},
		{"negative number constant with a fraction", negative, item("pk", s("USER#7"), "sk", n("-1.5")), true},
		{"negative number constant with a fraction, other notation", negative, item("pk", s("USER#7"), "sk", n("-15e-1")), true},
		{"negative number constant with a fraction, rounded", negative, item("pk", s("USER#7"), "sk", n("-1")), false},

		{"keys copied from fields fit anything", fromField, item("pk", s("x"), "sk", n("3")), true},
		{"keys copied from fields still need the attributes", fromField, item("pk", s("x")), false},
		{"binary key copied from a field", binaryFromField, item("pk", s("world"), "sk", b("\x00\xff")), true},
		{"no sort key pattern fits any sort key", noSortPattern, item("pk", s("USER#7"), "sk", s("whatever")), true},
		{"table without a sort key", noSortKey, item("pk", s("USER#7")), true},
		{"table without a sort key, item with an attribute named like one", noSortKey, item("pk", s("USER#7"), "sk", n("3")), true},
		{"table without a sort key, other partition key", noSortKey, item("pk", s("ORDER#7")), false},

		{"discriminator held", post, item("pk", s("p1"), "sk", s("2026"), "type", s("post")), true},
		{"discriminator of another entity", post, item("pk", s("p1"), "sk", s("2026"), "type", s("comment")), false},
		{"discriminator missing", post, item("pk", s("p1"), "sk", s("2026")), false},
		{"discriminator of another type", post, item("pk", s("p1"), "sk", s("2026"), "type", n("1")), false},
		{"discriminator held, keys do not fit", post, item("pk", s("p1"), "type", s("post")), false},
		{"number discriminator", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", n("7")), true},
		{"number discriminator, as a string", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", s("7")), false},
		{"number discriminator, other number", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", n("8")), false},
		{"number discriminator, other notation", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", n("7.0")), true},
		{"discriminator that is a bool", post, item("pk", s("p1"), "sk", s("2026"), "type", &types.AttributeValueMemberBOOL{Value: true}), false},
		{"discriminator that is null", post, item("pk", s("p1"), "sk", s("2026"), "type", &types.AttributeValueMemberNULL{Value: true}), false},
		{"discriminator with other letter case", post, item("pk", s("p1"), "sk", s("2026"), "type", s("Post")), false},
		{"discriminator on a table without a sort key", session, item("pk", s("s1"), "type", s("session")), true},
		{"discriminator on a table without a sort key, missing", session, item("pk", s("s1")), false},
		{"discriminator of a named string type", namedKind, item("pk", s("p1"), "sk", s("2026"), "type", s("post")), true},
		{"discriminator of a named string type, other value", namedKind, item("pk", s("p1"), "sk", s("2026"), "type", s("comment")), false},
		{"discriminator of a named integer type", namedVersion, item("pk", s("p1"), "sk", s("2026"), "kind", n("7")), true},
		{"discriminator of a named integer type, other number", namedVersion, item("pk", s("p1"), "sk", s("2026"), "kind", n("8")), false},
		{"nested discriminator", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", nested("info", map[string]types.AttributeValue{"kind": s("archived")})), true},
		{"nested discriminator, other value", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", nested("info", map[string]types.AttributeValue{"kind": s("tagged")})), false},
		{"nested discriminator, not a map on the way", archived, item("pk", s("p1"), "sk", s("2026"), "meta", s("archived")), false},
		{"nested discriminator, nothing on the way", archived, item("pk", s("p1"), "sk", s("2026")), false},
		{"nested discriminator, one map short", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"kind": s("archived")}}), false},
		{"nested discriminator, a map where the value should be", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", nested("info", map[string]types.AttributeValue{"kind": &types.AttributeValueMemberM{}})), false},
		{"nested discriminator, at the top instead", archived, item("pk", s("p1"), "sk", s("2026"), "kind", s("archived")), false},
		{"nested discriminator, an attribute with the path as its name", archived, item("pk", s("p1"), "sk", s("2026"), "meta.info.kind", s("archived")), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.idx.Matches(tt.item); got != tt.want {
				t.Errorf("Matches = %v, want %v", got, tt.want)
			}
		})
	}
}

// The examples in the comment of patternFits.
func TestPatternFitsExamplesOfItsComment(t *testing.T) {
	parts := keyfmt.String("ORDER#{id}#LINE#{line}").Format.Parts
	for key, want := range map[string]bool{
		"ORDER#7#LINE#2":        true,
		"ORDER##LINE#":          true,
		"ORDER#a#LINE#b#LINE#c": true,
		"ORDER#7":               false,
		"X#ORDER#7#LINE#2":      false,
	} {
		if got := patternFits(parts, key); got != want {
			t.Errorf("patternFits(%q) = %v, want %v", key, got, want)
		}
	}
}

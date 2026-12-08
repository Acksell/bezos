package index

import (
	"testing"

	"github.com/acksell/bezos/dynamodb/index/val"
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
	}
	for _, tt := range tests {
		spec := val.Fmt(tt.pattern).Format
		if got := patternFits(spec.Parts, tt.key); got != tt.want {
			t.Errorf("patternFits(%q, %q) = %v, want %v", tt.pattern, tt.key, got, tt.want)
		}
	}
}

type matchEntity struct{}

func TestPrimaryIndexMatches(t *testing.T) {
	tbl := func(skKind table.KeyKind) table.TableDefinition {
		def := table.TableDefinition{Name: "t", KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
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
		PartitionKey: val.Fmt("TENANT#{tenant}"),
		SortKey:      val.Fmt("ORDER#{id}").Ptr(),
	}
	profile := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: val.Fmt("USER#{id}"),
		SortKey:      val.Fmt("PROFILE").Ptr(),
	}
	constant := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: val.Fmt("USER#{id}"),
		SortKey:      val.String("SETTINGS").Ptr(),
	}
	numbered := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindN),
		PartitionKey: val.Fmt("USER#{id}"),
		SortKey:      val.Number(100).Ptr(),
	}
	binary := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindB),
		PartitionKey: val.Fmt("world"),
		SortKey:      val.Bytes("SGVsbG8=").Ptr(), // "Hello"
	}
	fromField := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindN),
		PartitionKey: val.FromField("id"),
		SortKey:      val.FromField("version").Ptr(),
	}
	noSortPattern := PrimaryIndex[matchEntity]{
		Table:        tbl(table.KeyKindS),
		PartitionKey: val.Fmt("USER#{id}"),
	}
	noSortKey := PrimaryIndex[matchEntity]{
		Table:        tbl(""),
		PartitionKey: val.Fmt("USER#{id}"),
	}
	post := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  val.Fmt("{id}"),
		SortKey:       val.Fmt("{created}").Ptr(),
		Discriminator: &Discriminator{Attribute: "type", Equals: "post"},
	}
	versioned := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  val.Fmt("{id}"),
		SortKey:       val.Fmt("{created}").Ptr(),
		Discriminator: &Discriminator{Attribute: "kind", Equals: 7},
	}
	archived := PrimaryIndex[matchEntity]{
		Table:         tbl(table.KeyKindS),
		PartitionKey:  val.Fmt("{id}"),
		SortKey:       val.Fmt("{created}").Ptr(),
		Discriminator: &Discriminator{Attribute: "meta.info.kind", Equals: "archived"},
	}

	tests := []struct {
		name string
		idx  PrimaryIndex[matchEntity]
		item map[string]types.AttributeValue
		want bool
	}{
		{"both keys fit", order, item("pk", s("TENANT#t1"), "sk", s("ORDER#7")), true},
		{"other sort key", order, item("pk", s("TENANT#t1"), "sk", s("NOTE#7")), false},
		{"other partition key", order, item("pk", s("USER#t1"), "sk", s("ORDER#7")), false},
		{"sort key missing", order, item("pk", s("TENANT#t1")), false},
		{"partition key missing", order, item("sk", s("ORDER#7")), false},
		{"sort key of another type", order, item("pk", s("TENANT#t1"), "sk", n("7")), false},
		{"empty item", order, item(), false},

		{"constant pattern", profile, item("pk", s("USER#7"), "sk", s("PROFILE")), true},
		{"constant pattern, longer key", profile, item("pk", s("USER#7"), "sk", s("PROFILE#2")), false},
		{"string constant", constant, item("pk", s("USER#7"), "sk", s("SETTINGS")), true},
		{"string constant, other value", constant, item("pk", s("USER#7"), "sk", s("PROFILE")), false},
		{"number constant", numbered, item("pk", s("USER#7"), "sk", n("100")), true},
		{"number constant, other notation", numbered, item("pk", s("USER#7"), "sk", n("1e2")), true},
		{"number constant, other number", numbered, item("pk", s("USER#7"), "sk", n("101")), false},
		{"number constant, a string", numbered, item("pk", s("USER#7"), "sk", s("100")), false},
		{"binary constant", binary, item("pk", s("world"), "sk", b("Hello")), true},
		{"binary constant, other bytes", binary, item("pk", s("world"), "sk", b("hello")), false},
		{"binary constant, a string", binary, item("pk", s("world"), "sk", s("Hello")), false},

		{"keys copied from fields fit anything", fromField, item("pk", s("x"), "sk", n("3")), true},
		{"keys copied from fields still need the attributes", fromField, item("pk", s("x")), false},
		{"no sort key pattern fits any sort key", noSortPattern, item("pk", s("USER#7"), "sk", s("whatever")), true},
		{"table without a sort key", noSortKey, item("pk", s("USER#7")), true},

		{"discriminator held", post, item("pk", s("p1"), "sk", s("2026"), "type", s("post")), true},
		{"discriminator of another entity", post, item("pk", s("p1"), "sk", s("2026"), "type", s("comment")), false},
		{"discriminator missing", post, item("pk", s("p1"), "sk", s("2026")), false},
		{"discriminator of another type", post, item("pk", s("p1"), "sk", s("2026"), "type", n("1")), false},
		{"discriminator held, keys do not fit", post, item("pk", s("p1"), "type", s("post")), false},
		{"number discriminator", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", n("7")), true},
		{"number discriminator, as a string", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", s("7")), false},
		{"number discriminator, other number", versioned, item("pk", s("p1"), "sk", s("2026"), "kind", n("8")), false},
		{"nested discriminator", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", nested("info", map[string]types.AttributeValue{"kind": s("archived")})), true},
		{"nested discriminator, other value", archived, item("pk", s("p1"), "sk", s("2026"),
			"meta", nested("info", map[string]types.AttributeValue{"kind": s("tagged")})), false},
		{"nested discriminator, not a map on the way", archived, item("pk", s("p1"), "sk", s("2026"), "meta", s("archived")), false},
		{"nested discriminator, at the top instead", archived, item("pk", s("p1"), "sk", s("2026"), "kind", s("archived")), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.idx.Matches(tt.item); got != tt.want {
				t.Errorf("Matches = %v, want %v", got, tt.want)
			}
		})
	}
}

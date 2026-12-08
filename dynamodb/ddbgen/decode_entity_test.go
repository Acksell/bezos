package ddbgen

import (
	"reflect"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
)

// decodeTestEntity is an index of an entity with the one field id.
func decodeTestEntity(name, table, pk, sk string, d *index.Discriminator) indexInfo {
	info := indexInfo{
		VarName:       name + "Index",
		EntityType:    name,
		TableName:     table,
		PKDefName:     "pk",
		PartitionKey:  val.Fmt(pk),
		Fields:        []fieldInfo{{Name: "ID", Tag: "id", Type: "string"}},
		Discriminator: d,
	}
	if sk != "" {
		info.SKDefName = "sk"
		info.SortKey = ptr(val.Fmt(sk))
	}
	if d != nil {
		info.DiscriminatorSet = discriminatorRoot + ".ID = \"x\""
	}
	return info
}

func TestBuildDecodeTables(t *testing.T) {
	post := &index.Discriminator{Attribute: "type", Equals: "post"}

	tests := []struct {
		name  string
		infos []indexInfo
		want  []decodeTable
	}{
		{
			name: "entities with a prefix of their own",
			infos: []indexInfo{
				decodeTestEntity("Order", "t", "TENANT#{id}", "ORDER#{id}", nil),
				decodeTestEntity("Note", "t", "TENANT#{id}", "NOTE#{id}", nil),
			},
			want: []decodeTable{{Entities: []string{"Order", "Note"}}},
		},
		{
			name: "tables in the order of their first entity",
			infos: []indexInfo{
				decodeTestEntity("Order", "orders", "{id}", "", nil),
				decodeTestEntity("User", "users", "{id}", "", nil),
				decodeTestEntity("Refund", "orders", "REFUND#{id}", "", nil),
			},
			want: []decodeTable{
				{Entities: []string{"Order", "Refund"}, Ambiguous: [][2]string{{"Order", "Refund"}}},
				{Entities: []string{"User"}},
			},
		},
		{
			// An item that holds the discriminator is a Post, whatever
			// else its key fits.
			name: "entities with a discriminator come first",
			infos: []indexInfo{
				decodeTestEntity("Draft", "feed", "{id}", "", nil),
				decodeTestEntity("Post", "feed", "{id}", "", post),
			},
			want: []decodeTable{{Entities: []string{"Post", "Draft"}}},
		},
		{
			name: "keys that can coincide, without discriminators",
			infos: []indexInfo{
				decodeTestEntity("Draft", "feed", "{id}", "", nil),
				decodeTestEntity("Note", "feed", "NOTE#{id}", "", nil),
				decodeTestEntity("Memo", "feed", "MEMO#{id}", "", nil),
			},
			want: []decodeTable{{
				Entities:  []string{"Draft", "Note", "Memo"},
				Ambiguous: [][2]string{{"Draft", "Note"}, {"Draft", "Memo"}},
			}},
		},
		{
			name: "an index without an entity",
			infos: []indexInfo{
				{VarName: "RawIndex", TableName: "t", PartitionKey: val.Fmt("{id}")},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := buildDecodeTables(tt.infos); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got  %+v\nwant %+v", got, tt.want)
			}
		})
	}
}

func TestGeneratedDecodeEntity(t *testing.T) {
	post := &index.Discriminator{Attribute: "id", Equals: "post"}
	code, err := generateCode("entities", []indexInfo{
		decodeTestEntity("Draft", "feed", "{id}", "", nil),
		decodeTestEntity("Note", "feed", "NOTE#{id}", "", nil),
		decodeTestEntity("Post", "feed", "{id}", "", post),
	})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	src := string(code)

	// The order of the cases decides which entity an item is decoded into.
	cases := []string{
		`case tableName == DraftIndex.Definition().Table.Name && DraftIndex.Definition().Matches(item) && NoteIndex.Definition().Matches(item):`,
		`return nil, fmt.Errorf("an item of table %q fits both Draft and Note: their keys can coincide and neither has a discriminator", tableName)`,
		`case tableName == PostIndex.Definition().Table.Name && PostIndex.Definition().Matches(item):`,
		`return PostIndex.Decode(item)`,
		`case tableName == DraftIndex.Definition().Table.Name && DraftIndex.Definition().Matches(item):`,
		`return DraftIndex.Decode(item)`,
		`case tableName == NoteIndex.Definition().Table.Name && NoteIndex.Definition().Matches(item):`,
		`return NoteIndex.Decode(item)`,
		`return nil, fmt.Errorf("the item fits no entity of table %q", tableName)`,
	}
	at := strings.Index(src, "func DecodeEntity(tableName string, item map[string]types.AttributeValue) (any, error) {")
	if at < 0 {
		t.Fatalf("no DecodeEntity in the generated code:\n%s", src)
	}
	for _, want := range cases {
		next := strings.Index(src[at:], want)
		if next < 0 {
			t.Fatalf("DecodeEntity lacks, after what came before:\n%s\n\n%s", want, src[strings.Index(src, "func DecodeEntity"):])
		}
		at += next + len(want)
	}
	if !strings.Contains(src, "or that fits two\n// entities which nothing tells apart.") {
		t.Error("the comment of DecodeEntity does not say that an item which fits two entities is an error")
	}
}

func TestNoDecodeEntityWithoutEntities(t *testing.T) {
	code, err := generateCode("entities", nil)
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	if strings.Contains(string(code), "DecodeEntity") {
		t.Error("DecodeEntity is generated for a package without entities")
	}
}

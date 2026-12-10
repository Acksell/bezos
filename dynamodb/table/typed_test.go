package table

import (
	"reflect"
	"testing"
)

func TestNewBuildsTheTableDefinition(t *testing.T) {
	byDigest := NewGSI("ByDigest", BinaryKey("gsi1pk"), NumberKey("gsi1sk"))
	byOwner := NewGSI("ByOwner", StringKey("gsi2pk"), NoSortKey)
	got := New("revisions", StringKey("pk"), NumberKey("sk")).
		WithGSIs(byDigest, byOwner).
		WithTimeToLiveKey("expiresAt")

	want := TableDefinition{
		Name: "revisions",
		KeyDefinitions: PrimaryKeyDefinition{
			PartitionKey: KeyDef{Name: "pk", Kind: KeyKindS},
			SortKey:      KeyDef{Name: "sk", Kind: KeyKindN},
		},
		TimeToLiveKey: "expiresAt",
		GSIs: []GSIDefinition{
			{Name: "ByDigest", KeyDefinitions: PrimaryKeyDefinition{
				PartitionKey: KeyDef{Name: "gsi1pk", Kind: KeyKindB},
				SortKey:      KeyDef{Name: "gsi1sk", Kind: KeyKindN},
			}},
			{Name: "ByOwner", KeyDefinitions: PrimaryKeyDefinition{
				PartitionKey: KeyDef{Name: "gsi2pk", Kind: KeyKindS},
			}},
		},
	}
	if !reflect.DeepEqual(got.TableDefinition, want) {
		t.Errorf("got  %+v\nwant %+v", got.TableDefinition, want)
	}
}

// A table and a table definition both go where any table is taken.
func TestCreateTableInputsTakesTablesAndDefinitions(t *testing.T) {
	typed := New("feed", StringKey("pk"), NoSortKey)
	plain := TableDefinition{Name: "plain", KeyDefinitions: PrimaryKeyDefinition{PartitionKey: KeyDef{Name: "pk", Kind: KeyKindS}}}
	inputs := CreateTableInputs(typed, plain)
	if len(inputs) != 2 || *inputs[0].TableName != "feed" || *inputs[1].TableName != "plain" {
		t.Fatalf("got %d inputs", len(inputs))
	}
	if n := len(inputs[0].KeySchema); n != 1 {
		t.Errorf("the table with no sort key has %d key attributes, want 1", n)
	}
}

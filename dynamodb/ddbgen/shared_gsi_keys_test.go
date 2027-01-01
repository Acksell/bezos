package ddbgen

import (
	"reflect"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

type sharedKeyMembership struct {
	UserID  string `dynamodbav:"userID"`
	GroupID string `dynamodbav:"groupID"`
	Role    string `dynamodbav:"role"`
}

var sharedKeyTable = table.TableDefinition{
	Name: "members",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
	GSIs: []table.GSIDefinition{
		{Name: "Inverted", KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "sk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		}},
		{Name: "ByRole", KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		}},
	},
}

func sharedKeyEntry(secondary ...index.SecondaryIndex) indices.Entry {
	return indices.Entry{
		EntityType: reflect.TypeFor[sharedKeyMembership](),
		Index: &index.PrimaryIndex[sharedKeyMembership]{
			Table:        sharedKeyTable,
			PartitionKey: keyfmt.String("USER#{userID}"),
			SortKey:      keyfmt.String("GROUP#{groupID}").Ptr(),
			Secondary:    secondary,
		},
	}
}

// A key of a GSI that is a key attribute of the table is generated from
// the pattern of the PrimaryIndex.
func TestGSIKeysOfTheTableUseThePatternsOfThePrimaryIndex(t *testing.T) {
	info, err := entryToindexInfo(sharedKeyEntry(
		index.SecondaryIndex{GSI: sharedKeyTable.GSIs[0]},
		index.SecondaryIndex{GSI: sharedKeyTable.GSIs[1], Partition: keyfmt.String("ROLE#{role}")},
	))
	if err != nil {
		t.Fatalf("entryToindexInfo: %v", err)
	}
	want := [][2]string{
		{"GROUP#{groupID}", "USER#{userID}"},
		{"ROLE#{role}", "GROUP#{groupID}"},
	}
	if len(info.GSIs) != len(want) {
		t.Fatalf("got %d GSIs, want %d", len(info.GSIs), len(want))
	}
	for i, gsi := range info.GSIs {
		if gsi.SKPattern == nil {
			t.Fatalf("GSI %s has no sort key pattern", gsi.Name)
		}
		if got := [2]string{gsi.PKPattern.Format.Raw, gsi.SKPattern.Format.Raw}; got != want[i] {
			t.Errorf("GSI %s is built as %q, want %q", gsi.Name, got, want[i])
		}
	}

	code, err := generateCode("example", []indexInfo{info})
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	for _, decl := range []string{
		"func (idx *sharedKeyMembershipIndexUtil) InvertedKey(groupID string, userID string) table.PrimaryKey",
		"func (idx sharedKeyMembershipIndexInvertedUtil) Partition(groupID string) sharedKeyMembershipInvertedQuery",
		"func (q sharedKeyMembershipInvertedQuery) UserIDEquals(userID string)",
		"func (idx sharedKeyMembershipIndexByRoleUtil) Partition(role string) sharedKeyMembershipByRoleQuery",
		"func (q sharedKeyMembershipByRoleQuery) GroupIDEquals(groupID string)",
	} {
		if !strings.Contains(string(code), decl) {
			t.Errorf("the generated code lacks %s", decl)
		}
	}
}

// ddb gen fails when a SecondaryIndex gives a pattern for a key attribute
// of the table.
func TestGSIKeyOfTheTableWithAPatternFails(t *testing.T) {
	_, err := entryToindexInfo(sharedKeyEntry(
		index.SecondaryIndex{GSI: sharedKeyTable.GSIs[1], Partition: keyfmt.String("ROLE#{role}"), Sort: keyfmt.String("GROUP#{groupID}").Ptr()},
	))
	want := `GSI "ByRole" uses the table's sort key "sk" as its sort key.` + "\n" +
		`The PrimaryIndex already says how "sk" is built, in SortKey. Remove Sort from the GSI.`
	if err == nil || err.Error() != want {
		t.Fatalf("entryToindexInfo: %v, want the error:\n%s", err, want)
	}
}

// An inverted index holds every item of the table, so the overlap check
// counts the entities that do not declare it too. Memberships and invites
// never share a partition of the table. In the inverted index they share
// the partition of a group, and the sort keys of both begin with "U#".
func TestOverlapInAnInvertedIndexWithAnEntityThatDoesNotDeclareIt(t *testing.T) {
	entity := func(name, pk string, declares bool) indexInfo {
		info := indexInfo{
			EntityType:   name,
			TableName:    "members",
			PKDefName:    "pk",
			SKDefName:    "sk",
			PartitionKey: keyfmt.String(pk),
			SortKey:      ptr(keyfmt.String("GROUP#{groupID}")),
		}
		if declares {
			info.GSIs = []gsiInfo{{Name: "Inverted", Keys: {PartitionKey: table.String("sk"), SortKey: table.String("pk")}, PKPattern: *info.SortKey, SKPattern: &info.PartitionKey}}
		}
		return info
	}

	_, err := checkKeyOverlaps([]indexInfo{
		entity("Membership", "U#{userID}#M", true),
		entity("Invite", "U#{userID}#I", false),
	})
	want := `GSI "Inverted"`
	if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "Invite") {
		t.Fatalf("checkKeyOverlaps: %v, want an error about Invite in %s", err, want)
	}

	// Only Membership has queries of the index, so its discriminator is
	// enough. Invite needs none.
	marked := entity("Membership", "U#{userID}#M", true)
	marked.Discriminator = &index.Discriminator{Attribute: "type", Equals: "membership"}
	warnings, err := checkKeyOverlaps([]indexInfo{marked, entity("Invite", "U#{userID}#I", false)})
	if err != nil {
		t.Fatalf("checkKeyOverlaps: unexpected error: %v", err)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "query of Membership") {
		t.Fatalf("checkKeyOverlaps: got the warnings %q, want one about the queries of Membership", warnings)
	}

	// With keys that begin differently, nothing meets.
	if _, err := checkKeyOverlaps([]indexInfo{
		entity("Membership", "USER#{userID}", true),
		entity("Invite", "INVITE#{userID}", false),
	}); err != nil {
		t.Fatalf("checkKeyOverlaps: unexpected error: %v", err)
	}

	// A GSI with a key of its own holds only the items that have it.
	byRole := entity("Membership", "U#{userID}#M", false)
	byRole.GSIs = []gsiInfo{{Name: "ByRole", Keys: {PartitionKey: table.String("gsi1pk"), SortKey: table.String("pk")}, PKPattern: keyfmt.String("ROLE#{role}"), SKPattern: &byRole.PartitionKey}}
	if _, err := checkKeyOverlaps([]indexInfo{byRole, entity("Invite", "U#{userID}#I", false)}); err != nil {
		t.Fatalf("checkKeyOverlaps: unexpected error: %v", err)
	}
}

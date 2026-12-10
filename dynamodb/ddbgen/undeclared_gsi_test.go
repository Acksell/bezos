package ddbgen

import (
	"reflect"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

var (
	gsiTestByEmail = table.GSIDefinition{
		Name: "GSI1",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
		},
	}
	gsiTestByOwner = table.GSIDefinition{
		Name: "ByOwner",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "owner", Kind: table.KeyKindS},
		},
	}
	// gsiTestByStatus shares its partition key attribute with the table.
	gsiTestByStatus = table.GSIDefinition{
		Name: "ByStatus",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "status", Kind: table.KeyKindS},
		},
	}
	// gsiTestInverted has only key attributes of the table, so it has every
	// item of the table.
	gsiTestInverted = table.GSIDefinition{
		Name: "Inverted",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "sk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		},
	}
	gsiTestTable = table.TableDefinition{
		Name: "app",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{gsiTestByEmail, gsiTestByOwner, gsiTestByStatus, gsiTestInverted},
	}
	gsiTestOtherTable = table.TableDefinition{
		Name: "other",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
	}
)

// gsiTestInfo loads an index of E as Generate does.
func gsiTestInfo[E any](t *testing.T, idx index.PrimaryIndex[E]) indexInfo {
	t.Helper()
	info, err := entryToindexInfo(indices.Entry{EntityType: reflect.TypeFor[E](), Index: &idx})
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// gsiTestIndex is an index of E on tbl, with the secondary indexes given.
func gsiTestIndex[E any](tbl table.TableDefinition, prefix string, secondary ...index.SecondaryIndex) index.PrimaryIndex[E] {
	return index.PrimaryIndex[E]{
		Table:        tbl,
		PartitionKey: val.Fmt("TENANT#{id}"),
		SortKey:      val.Fmt(prefix + "#{id}").Ptr(),
		Secondary:    secondary,
	}
}

type gsiTestUser struct {
	ID    string `dynamodbav:"id"`
	Email string `dynamodbav:"email"`
}

// gsiTestAuditLog fills the key attributes of GSI1 by hand.
type gsiTestAuditLog struct {
	ID     string `dynamodbav:"id"`
	GSI1PK string `dynamodbav:"gsi1pk"`
	GSI1SK string `dynamodbav:"gsi1sk,omitempty"`
}

// gsiTestHalf has one of the two key attributes of GSI1, so its items are
// never in it.
type gsiTestHalf struct {
	ID     string `dynamodbav:"id"`
	GSI1PK string `dynamodbav:"gsi1pk"`
}

// gsiTestDocument has the key attribute of ByOwner, a GSI without a sort
// key.
type gsiTestDocument struct {
	ID    string `dynamodbav:"id"`
	Owner string `dynamodbav:"owner"`
}

type gsiTestKeys struct {
	GSI1PK string `dynamodbav:"gsi1pk"`
	GSI1SK string `dynamodbav:"gsi1sk"`
}

// gsiTestEmbedding gets the key attributes of GSI1 from an embedded struct.
type gsiTestEmbedding struct {
	gsiTestKeys
	ID string `dynamodbav:"id"`
}

// gsiTestTicket stores the sort key attribute of ByStatus. The generated
// puts write its partition key attribute, the one of the table.
type gsiTestTicket struct {
	ID     string `dynamodbav:"id"`
	Status string `dynamodbav:"status"`
}

// gsiTestNotStored has the fields, but does not store them.
type gsiTestNotStored struct {
	ID     string `dynamodbav:"id"`
	GSI1PK string `dynamodbav:"-"`
	GSI1SK string `dynamodbav:"gsi1sk"`
}

// gsiTestJSON names its attributes with json tags.
type gsiTestJSON struct {
	ID     string `json:"id" dynamodbav:"id"`
	Owner  string `json:"owner" dynamodbav:"holder"`
	Holder string `json:"holder" dynamodbav:"-"`
}

// gsiTestUntagged stores Owner under the name of the field.
type gsiTestUntagged struct {
	ID    string `dynamodbav:"id"`
	owner string
	Owner string `dynamodbav:"proprietor"`
}

func TestCheckUndeclaredGSIs(t *testing.T) {
	userGSI1 := index.SecondaryIndex{
		GSI:       gsiTestByEmail,
		Partition: val.Fmt("EMAIL#{email}"),
		Sort:      val.Fmt("USER#{id}").Ptr(),
	}
	fromFields := index.SecondaryIndex{
		GSI:       gsiTestByEmail,
		Partition: val.FromField("gsi1pk"),
		Sort:      val.FromField("gsi1sk").Ptr(),
	}
	jsonIndex := gsiTestIndex[gsiTestJSON](gsiTestTable, "JSON")
	jsonIndex.TagKey = "json"

	tests := []struct {
		name    string
		infos   []indexInfo
		wantErr []string // substrings of the error; nil means no error
	}{
		{
			name: "an entity that declares the GSI",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestUser](gsiTestTable, "USER", userGSI1)),
			},
		},
		{
			name: "key attributes of a GSI as plain fields",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestUser](gsiTestTable, "USER", userGSI1)),
				gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestTable, "AUDIT")),
			},
			wantErr: []string{
				`gsiTestAuditLog stores "gsi1pk" and "gsi1sk", the key attributes of GSI "GSI1" of table "app"`,
				`To keep a field as the key, use val.FromField, such as val.FromField("gsi1pk").`,
			},
		},
		{
			name: "the same fields when no other entity declares the GSI",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestTable, "AUDIT")),
			},
			wantErr: []string{`gsiTestAuditLog stores "gsi1pk" and "gsi1sk"`},
		},
		{
			name: "the same fields, with the GSI declared from them",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestTable, "AUDIT", fromFields)),
			},
		},
		{
			name: "one of the two key attributes",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestHalf](gsiTestTable, "HALF")),
			},
		},
		{
			name: "the key attribute of a GSI without a sort key",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestDocument](gsiTestTable, "DOC")),
			},
			wantErr: []string{
				`gsiTestDocument stores "owner", the partition key attribute of GSI "ByOwner" of table "app"`,
				`such as val.FromField("owner")`,
			},
		},
		{
			name: "a key attribute of the table and one of its own",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestTicket](gsiTestTable, "TICKET")),
			},
			wantErr: []string{
				`gsiTestTicket stores "pk" and "status", the key attributes of GSI "ByStatus" of table "app"`,
				`such as val.FromField("status")`,
			},
		},
		{
			name: "a GSI with only key attributes of the table",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestUser](gsiTestTable, "USER")),
			},
		},
		{
			name: "key attributes from an embedded struct",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestEmbedding](gsiTestTable, "EMB")),
			},
			wantErr: []string{`gsiTestEmbedding stores "gsi1pk" and "gsi1sk"`},
		},
		{
			name: "a field that is not stored",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestNotStored](gsiTestTable, "NOT")),
			},
		},
		{
			name: "attributes named by the TagKey of the index",
			infos: []indexInfo{
				gsiTestInfo(t, jsonIndex),
			},
			wantErr: []string{`gsiTestJSON stores "owner", the partition key attribute of GSI "ByOwner"`},
		},
		{
			name: "the same attributes under the default tag",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestJSON](gsiTestTable, "JSON")),
			},
		},
		{
			name: "an unexported field and a field stored under another name",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestUntagged](gsiTestTable, "UNTAGGED")),
			},
		},
		{
			name: "the same fields on a table without the GSI",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestOtherTable, "AUDIT")),
				gsiTestInfo(t, gsiTestIndex[gsiTestDocument](gsiTestOtherTable, "DOC")),
			},
		},
		{
			name: "every entity is reported",
			infos: []indexInfo{
				gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestTable, "AUDIT")),
				gsiTestInfo(t, gsiTestIndex[gsiTestDocument](gsiTestTable, "DOC")),
			},
			wantErr: []string{`gsiTestAuditLog stores "gsi1pk" and "gsi1sk"`, `gsiTestDocument stores "owner"`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkUndeclaredGSIs(tt.infos)
			if len(tt.wantErr) == 0 {
				if err != nil {
					t.Fatalf("unexpected error:\n%v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("no error")
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error does not contain %q:\n%v", want, err)
				}
			}
		})
	}
}

// Once the GSI is declared, the overlap check sees the entity's keys in it:
// keys taken from fields as they are can be anything, so the query of
// another entity on that GSI can read them.
func TestDeclaringTheGSIBringsItIntoTheOverlapCheck(t *testing.T) {
	infos := []indexInfo{
		gsiTestInfo(t, gsiTestIndex[gsiTestUser](gsiTestTable, "USER", index.SecondaryIndex{
			GSI:       gsiTestByEmail,
			Partition: val.Fmt("EMAIL#{email}"),
			Sort:      val.Fmt("USER#{id}").Ptr(),
		})),
		gsiTestInfo(t, gsiTestIndex[gsiTestAuditLog](gsiTestTable, "AUDIT", index.SecondaryIndex{
			GSI:       gsiTestByEmail,
			Partition: val.FromField("gsi1pk"),
			Sort:      val.FromField("gsi1sk").Ptr(),
		})),
	}
	if err := checkUndeclaredGSIs(infos); err != nil {
		t.Fatalf("unexpected error:\n%v", err)
	}
	code, err := generateCode("entities", infos)
	if err != nil {
		t.Fatalf("generateCode: %v", err)
	}
	if want := "PartitionKey: e.GSI1PK,"; !strings.Contains(string(code), want) {
		t.Errorf("the generated GSI key of gsiTestAuditLog is not taken from its field: no %q in the code", want)
	}
	_, err = checkKeyOverlaps(infos)
	if err == nil {
		t.Fatal("no error from checkKeyOverlaps")
	}
	for _, want := range []string{`GSI "GSI1" of table "app"`, "gsiTestUser", "gsiTestAuditLog"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not contain %q:\n%v", want, err)
		}
	}
}

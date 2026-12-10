package index

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

type TestEntity struct {
	ID    string `dynamodbav:"id"`
	Email string `dynamodbav:"email"`
}

func TestPrimaryIndex_Validate(t *testing.T) {
	tests := []struct {
		name    string
		idx     PrimaryIndex[TestEntity]
		wantErr bool
	}{
		{
			name: "valid index with sort key",
			idx: PrimaryIndex[TestEntity]{
				Table: table.TableDefinition{
					Name: "TestTable",
					KeyDefinitions: table.PrimaryKeyDefinition{
						PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
						SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
					},
				},
				PartitionKey: val.Fmt("USER#{id}"),
				SortKey:      val.Fmt("PROFILE").Ptr(),
			},
			wantErr: false,
		},
		{
			name: "valid index without sort key",
			idx: PrimaryIndex[TestEntity]{
				Table: table.TableDefinition{
					Name: "TestTable",
					KeyDefinitions: table.PrimaryKeyDefinition{
						PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
					},
				},
				PartitionKey: val.Fmt("USER#{id}"),
			},
			wantErr: false,
		},
		{
			name: "missing table name",
			idx: PrimaryIndex[TestEntity]{
				PartitionKey: val.Fmt("USER#{id}"),
			},
			wantErr: true,
		},
		{
			name: "missing partition key",
			idx: PrimaryIndex[TestEntity]{
				Table: table.TableDefinition{Name: "TestTable"},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.idx.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestPrimaryIndex_ValidateDiscriminator(t *testing.T) {
	tbl := table.TableDefinition{
		Name: "TestTable",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		},
		TimeToLiveKey: "ttl",
		GSIs: []table.GSIDefinition{{
			Name: "GSI1",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
			},
		}, {
			Name: "GSI2",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi2pk", Kind: table.KeyKindS},
			},
		}},
	}
	tests := []struct {
		name    string
		d       Discriminator
		wantErr bool
	}{
		{"string", Discriminator{Attribute: "type", Equals: "order"}, false},
		{"integer", Discriminator{Attribute: "type", Equals: 3}, false},
		{"nested path", Discriminator{Attribute: "meta.type", Equals: "order"}, false},
		{"no attribute", Discriminator{Equals: "order"}, true},
		{"empty path component", Discriminator{Attribute: "meta..type", Equals: "order"}, true},
		{"no value", Discriminator{Attribute: "type"}, true},
		{"empty string", Discriminator{Attribute: "type", Equals: ""}, true},
		{"float", Discriminator{Attribute: "type", Equals: 1.5}, true},
		{"bool", Discriminator{Attribute: "type", Equals: true}, true},
		{"table key", Discriminator{Attribute: "pk", Equals: "order"}, true},
		{"GSI key", Discriminator{Attribute: "gsi1sk", Equals: "order"}, true},
		{"GSI partition key", Discriminator{Attribute: "gsi1pk", Equals: "order"}, true},
		{"key of the GSI the index declares", Discriminator{Attribute: "gsi2pk", Equals: "order"}, true},
		{"named string type", Discriminator{Attribute: "type", Equals: testKind("order")}, false},
		{"named integer type", Discriminator{Attribute: "type", Equals: testLevel(2)}, false},
		{"TTL attribute", Discriminator{Attribute: "ttl", Equals: "order"}, true},
		{"empty named string", Discriminator{Attribute: "type", Equals: testKind("")}, true},
		{"zero", Discriminator{Attribute: "type", Equals: 0}, true},
		{"zero unsigned", Discriminator{Attribute: "type", Equals: uint8(0)}, true},
		{"brackets", Discriminator{Attribute: "kind[0]", Equals: "order"}, true},
		{"brackets in a nested path", Discriminator{Attribute: "meta.a]", Equals: "order"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := PrimaryIndex[TestEntity]{
				Table:         tbl,
				PartitionKey:  val.Fmt("{id}"),
				Discriminator: &tt.d,
				Secondary: []SecondaryIndex{{
					GSI:       tbl.GSIs[1],
					Partition: val.Fmt("{id}"),
				}},
			}
			err := idx.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

type testKind string

type testLevel uint8

func TestDiscriminator_Same(t *testing.T) {
	a := Discriminator{Attribute: "type", Equals: "1"}
	if a.Same(Discriminator{Attribute: "type", Equals: 1}) {
		t.Error("the string \"1\" and the number 1 are different values")
	}
	if !a.Same(Discriminator{Attribute: "type", Equals: "1"}) {
		t.Error("equal discriminators should be the same")
	}
	if a.Same(Discriminator{Attribute: "kind", Equals: "1"}) {
		t.Error("different attributes are not the same")
	}
	if !(Discriminator{Attribute: "type", Equals: int64(7)}).Same(Discriminator{Attribute: "type", Equals: uint8(7)}) {
		t.Error("the same number of different Go types should be the same")
	}
}

func TestPrimaryIndex_TableName(t *testing.T) {
	idx := PrimaryIndex[TestEntity]{
		Table: table.TableDefinition{Name: "MyTable"},
	}
	if got := idx.TableName(); got != "MyTable" {
		t.Errorf("TableName() = %q, want %q", got, "MyTable")
	}
}

func TestSecondaryIndex_Validate(t *testing.T) {
	tests := []struct {
		name    string
		gsi     SecondaryIndex
		wantErr bool
	}{
		{
			name: "valid GSI",
			gsi: SecondaryIndex{
				GSI: table.GSIDefinition{
					Name: "ByEmail",
					KeyDefinitions: table.PrimaryKeyDefinition{
						PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
					},
				},
				Partition: val.Fmt("EMAIL#{email}"),
			},
			wantErr: false,
		},
		{
			name: "valid GSI with sort key",
			gsi: SecondaryIndex{
				GSI: table.GSIDefinition{
					Name: "ByEmail",
					KeyDefinitions: table.PrimaryKeyDefinition{
						PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
						SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
					},
				},
				Partition: val.Fmt("EMAIL#{email}"),
				Sort:      val.Fmt("USER#{id}").Ptr(),
			},
			wantErr: false,
		},
		{
			name:    "missing name",
			gsi:     SecondaryIndex{},
			wantErr: true,
		},
		{
			name: "missing partition key def name",
			gsi: SecondaryIndex{
				GSI: table.GSIDefinition{
					Name: "ByEmail",
				},
				Partition: val.Fmt("EMAIL#{email}"),
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.gsi.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestSecondaryIndex_KeyDefinition(t *testing.T) {
	gsi := SecondaryIndex{
		GSI: table.GSIDefinition{
			Name: "ByEmail",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindN},
			},
		},
		Partition: val.Fmt("EMAIL#{email}"),
		Sort:      val.FromField("timestamp").Ptr(),
	}

	keyDef := gsi.KeyDefinition()
	if keyDef.PartitionKey.Name != "gsi1pk" {
		t.Errorf("PartitionKey.Name = %q, want %q", keyDef.PartitionKey.Name, "gsi1pk")
	}
	if keyDef.SortKey.Name != "gsi1sk" {
		t.Errorf("SortKey.Name = %q, want %q", keyDef.SortKey.Name, "gsi1sk")
	}
	if keyDef.SortKey.Kind != table.KeyKindN {
		t.Errorf("SortKey.Kind = %q, want %q", keyDef.SortKey.Kind, table.KeyKindN)
	}
}

// A secondary index must be one of the GSIs of its table.
func TestPrimaryIndex_ValidateSecondaryIsAGSIOfTheTable(t *testing.T) {
	gsi := func(name, pk, sk string) table.GSIDefinition {
		def := table.GSIDefinition{Name: name, KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: pk, Kind: table.KeyKindS},
		}}
		if sk != "" {
			def.KeyDefinitions.SortKey = table.KeyDef{Name: sk, Kind: table.KeyKindS}
		}
		return def
	}
	tbl := table.TableDefinition{
		Name: "app",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{gsi("GSI1", "gsi1pk", "gsi1sk"), gsi("ByOwner", "owner", "")},
	}
	numbered := gsi("GSI1", "gsi1pk", "gsi1sk")
	unusedKind := gsi("ByOwner", "owner", "")
	unusedKind.KeyDefinitions.SortKey.Kind = table.KeyKindN
	numbered.KeyDefinitions.SortKey.Kind = table.KeyKindN

	tests := []struct {
		name    string
		gsi     table.GSIDefinition
		wantErr string // a substring of the error; empty means no error
	}{
		{"a GSI of the table", tbl.GSIs[0], ""},
		{"another GSI of the table", tbl.GSIs[1], ""},
		{"a copy of a GSI of the table", gsi("GSI1", "gsi1pk", "gsi1sk"), ""},
		{"a type for a sort key the GSI does not have", unusedKind, ""},
		{"a name the table does not have", gsi("GSI9", "gsi1pk", "gsi1sk"), `GSI "GSI9": table "app" has no GSI of that name`},
		{"a name in other letters", gsi("gsi1", "gsi1pk", "gsi1sk"), `GSI "gsi1": table "app" has no GSI of that name`},
		{"other key attributes", gsi("GSI1", "gsi2pk", "gsi2sk"),
			`GSI "GSI1": the secondary index has the key attributes gsi2pk (S) and gsi2sk (S), but the GSI of that name on table "app" has gsi1pk (S) and gsi1sk (S)`},
		{"no sort key where the table's GSI has one", gsi("GSI1", "gsi1pk", ""),
			`the secondary index has the key attributes gsi1pk (S), but the GSI of that name on table "app" has gsi1pk (S) and gsi1sk (S)`},
		{"a sort key where the table's GSI has none", gsi("ByOwner", "owner", "created"),
			`the secondary index has the key attributes owner (S) and created (S), but the GSI of that name on table "app" has owner (S)`},
		{"a key attribute of another type", numbered,
			`the secondary index has the key attributes gsi1pk (S) and gsi1sk (N), but the GSI of that name on table "app" has gsi1pk (S) and gsi1sk (S)`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := PrimaryIndex[TestEntity]{
				Table:        tbl,
				PartitionKey: val.Fmt("{id}"),
				Secondary:    []SecondaryIndex{{GSI: tt.gsi, Partition: val.Fmt("{id}")}},
			}
			err := idx.Validate()
			switch {
			case tt.wantErr == "" && err != nil:
				t.Errorf("unexpected error: %v", err)
			case tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)):
				t.Errorf("got %v, want an error with %q", err, tt.wantErr)
			}
		})
	}

	// A table without GSIs has none to declare.
	idx := PrimaryIndex[TestEntity]{
		Table:        table.TableDefinition{Name: "plain", KeyDefinitions: tbl.KeyDefinitions},
		PartitionKey: val.Fmt("{id}"),
		Secondary:    []SecondaryIndex{{GSI: tbl.GSIs[0], Partition: val.Fmt("{id}")}},
	}
	if err := idx.Validate(); err == nil || !strings.Contains(err.Error(), `table "plain" has no GSI of that name`) {
		t.Errorf("got %v, want an error that table plain has no such GSI", err)
	}
}

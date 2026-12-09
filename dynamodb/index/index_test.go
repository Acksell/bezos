package index

import (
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
		{"key of a GSI not on the table", Discriminator{Attribute: "gsi2pk", Equals: "order"}, true},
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
					GSI: table.GSIDefinition{
						Name: "GSI2",
						KeyDefinitions: table.PrimaryKeyDefinition{
							PartitionKey: table.KeyDef{Name: "gsi2pk", Kind: table.KeyKindS},
						},
					},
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

// A GSI can use a key attribute of the table as one of its keys. The
// PrimaryIndex says how that attribute is built, so its SecondaryIndex
// gives no pattern for it.
func TestSecondaryIndexOnAKeyAttributeOfTheTable(t *testing.T) {
	gsi := func(name, pk, sk string) table.GSIDefinition {
		def := table.GSIDefinition{Name: name, KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: pk, Kind: table.KeyKindS},
		}}
		if sk != "" {
			def.KeyDefinitions.SortKey = table.KeyDef{Name: sk, Kind: table.KeyKindS}
		}
		return def
	}
	inverted := gsi("Inverted", "sk", "pk")
	byStatus := gsi("ByStatus", "status", "sk")
	byDay := gsi("ByDay", "pk", "day")
	plain := gsi("ByEmail", "gsi1pk", "gsi1sk")
	tbl := table.TableDefinition{
		Name: "orders",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{inverted, byStatus, byDay, plain},
	}
	tenant, order := val.Fmt("TENANT#{tenant}"), val.Fmt("ORDER#{id}")
	status, day := val.Fmt("STATUS#{status}"), val.Fmt("DAY#{day}")

	tests := []struct {
		name string
		si   SecondaryIndex
		// wantErr is the error of Validate, or "" for none.
		wantErr string
		// wantPartition and wantSort are the patterns of the keys of the
		// GSI, when Validate passes.
		wantPartition, wantSort string
	}{
		{name: "inverted index", si: SecondaryIndex{GSI: inverted},
			wantPartition: "ORDER#{id}", wantSort: "TENANT#{tenant}"},
		{name: "inverted index with a Partition", si: SecondaryIndex{GSI: inverted, Partition: order},
			wantErr: `GSI "Inverted" uses the table's sort key "sk" as its partition key.` + "\n" +
				`The PrimaryIndex already says how "sk" is built, in SortKey. Remove Partition from the GSI.`},
		{name: "inverted index with a Sort", si: SecondaryIndex{GSI: inverted, Sort: tenant.Ptr()},
			wantErr: `GSI "Inverted" uses the table's partition key "pk" as its sort key.` + "\n" +
				`The PrimaryIndex already says how "pk" is built, in PartitionKey. Remove Sort from the GSI.`},

		{name: "sort key of the table as the sort key", si: SecondaryIndex{GSI: byStatus, Partition: status},
			wantPartition: "STATUS#{status}", wantSort: "ORDER#{id}"},
		{name: "sort key of the table as the sort key, with a Sort", si: SecondaryIndex{GSI: byStatus, Partition: status, Sort: order.Ptr()},
			wantErr: `GSI "ByStatus" uses the table's sort key "sk" as its sort key.` + "\n" +
				`The PrimaryIndex already says how "sk" is built, in SortKey. Remove Sort from the GSI.`},
		{name: "sort key of the table as the sort key, without a Partition", si: SecondaryIndex{GSI: byStatus},
			wantErr: `GSI "ByStatus": partition key value source (Fmt, FromField, or Const) is required for GSI "ByStatus"`},

		{name: "partition key of the table as the partition key", si: SecondaryIndex{GSI: byDay, Sort: day.Ptr()},
			wantPartition: "TENANT#{tenant}", wantSort: "DAY#{day}"},
		{name: "partition key of the table as the partition key, with a Partition", si: SecondaryIndex{GSI: byDay, Partition: tenant, Sort: day.Ptr()},
			wantErr: `GSI "ByDay" uses the table's partition key "pk" as its partition key.` + "\n" +
				`The PrimaryIndex already says how "pk" is built, in PartitionKey. Remove Partition from the GSI.`},

		{name: "keys of its own", si: SecondaryIndex{GSI: plain, Partition: status, Sort: day.Ptr()},
			wantPartition: "STATUS#{status}", wantSort: "DAY#{day}"},
		{name: "keys of its own, without a Sort", si: SecondaryIndex{GSI: plain, Partition: status},
			wantPartition: "STATUS#{status}"},
		{name: "keys of its own, without a Partition", si: SecondaryIndex{GSI: plain, Sort: day.Ptr()},
			wantErr: `GSI "ByEmail": partition key value source (Fmt, FromField, or Const) is required for GSI "ByEmail"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			idx := PrimaryIndex[TestEntity]{Table: tbl, PartitionKey: tenant, SortKey: order.Ptr(), Secondary: []SecondaryIndex{tt.si}}
			err := idx.Validate()
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("Validate() = %v, want the error:\n%s", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() = %v, want no error", err)
			}
			partition, sort := idx.SecondaryKeys(tt.si)
			if got := partition.Format.Raw; got != tt.wantPartition {
				t.Errorf("the partition key of the GSI is built as %q, want %q", got, tt.wantPartition)
			}
			gotSort := ""
			if sort != nil {
				gotSort = sort.Format.Raw
			}
			if gotSort != tt.wantSort {
				t.Errorf("the sort key of the GSI is built as %q, want %q", gotSort, tt.wantSort)
			}
		})
	}

	t.Run("sort key of the table as the partition key, PrimaryIndex without a SortKey", func(t *testing.T) {
		idx := PrimaryIndex[TestEntity]{Table: tbl, PartitionKey: tenant, Secondary: []SecondaryIndex{{GSI: inverted}}}
		want := `GSI "Inverted" uses the table's sort key "sk" as its partition key, and the PrimaryIndex does not say how "sk" is built. Set SortKey on the PrimaryIndex.`
		if err := idx.Validate(); err == nil || err.Error() != want {
			t.Fatalf("Validate() = %v, want the error:\n%s", err, want)
		}
	})
}

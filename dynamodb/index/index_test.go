package index

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index/keyfmt"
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
					KeyDefinitions: {
						PartitionKey: {Name: "pk", Kind: table.KeyKindS},
						SortKey:      {Name: "sk", Kind: table.KeyKindS},
					},
				},
				PartitionKey: keyfmt.String("USER#{id}"),
				SortKey:      keyfmt.String("PROFILE").Ptr(),
			},
			wantErr: false,
		},
		{
			name: "valid index without sort key",
			idx: PrimaryIndex[TestEntity]{
				Table: table.TableDefinition{
					Name: "TestTable",
					KeyDefinitions: {
						PartitionKey: {Name: "pk", Kind: table.KeyKindS},
					},
				},
				PartitionKey: keyfmt.String("USER#{id}"),
			},
			wantErr: false,
		},
		{
			name: "missing table name",
			idx: PrimaryIndex[TestEntity]{
				PartitionKey: keyfmt.String("USER#{id}"),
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
		KeyDefinitions: {
			PartitionKey: {Name: "pk", Kind: table.KeyKindS},
		},
		TimeToLiveKey: "ttl",
		GSIs: {{
			Name: "GSI1",
			KeyDefinitions: {
				PartitionKey: {Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      {Name: "gsi1sk", Kind: table.KeyKindS},
			},
		}, {
			Name: "GSI2",
			KeyDefinitions: {
				PartitionKey: {Name: "gsi2pk", Kind: table.KeyKindS},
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
				PartitionKey:  keyfmt.String("{id}"),
				Discriminator: &tt.d,
				Secondary: {{
					GSI:       tbl.GSIs[1],
					Partition: keyfmt.String("{id}"),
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
				GSI: {
					Name: "ByEmail",
					KeyDefinitions: {
						PartitionKey: {Name: "gsi1pk", Kind: table.KeyKindS},
					},
				},
				Partition: keyfmt.String("EMAIL#{email}"),
			},
			wantErr: false,
		},
		{
			name: "valid GSI with sort key",
			gsi: SecondaryIndex{
				GSI: {
					Name: "ByEmail",
					KeyDefinitions: {
						PartitionKey: {Name: "gsi1pk", Kind: table.KeyKindS},
						SortKey:      {Name: "gsi1sk", Kind: table.KeyKindS},
					},
				},
				Partition: keyfmt.String("EMAIL#{email}"),
				Sort:      keyfmt.String("USER#{id}").Ptr(),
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
				GSI: {
					Name: "ByEmail",
				},
				Partition: keyfmt.String("EMAIL#{email}"),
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
		GSI: {
			Name: "ByEmail",
			KeyDefinitions: {
				PartitionKey: {Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      {Name: "gsi1sk", Kind: table.KeyKindN},
			},
		},
		Partition: keyfmt.String("EMAIL#{email}"),
		Sort:      keyfmt.FromField("timestamp").Ptr(),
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
		def := table.GSIDefinition{Name: name, KeyDefinitions: {
			PartitionKey: {Name: pk, Kind: table.KeyKindS},
		}}
		if sk != "" {
			def.KeyDefinitions.SortKey = table.KeyDef{Name: sk, Kind: table.KeyKindS}
		}
		return def
	}
	tbl := table.TableDefinition{
		Name: "app",
		KeyDefinitions: {
			PartitionKey: {Name: "pk", Kind: table.KeyKindS},
		},
		GSIs: {gsi("GSI1", "gsi1pk", "gsi1sk"), gsi("ByOwner", "owner", "")},
	}
	numbered := gsi("GSI1", "gsi1pk", "gsi1sk")
	numbered.KeyDefinitions.SortKey.Kind = table.KeyKindN

	tests := []struct {
		name    string
		gsi     table.GSIDefinition
		wantErr string // a substring of the error; empty means no error
	}{
		{"a GSI of the table", tbl.GSIs[0], ""},
		{"another GSI of the table", tbl.GSIs[1], ""},
		{"a copy of a GSI of the table", gsi("GSI1", "gsi1pk", "gsi1sk"), ""},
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
				PartitionKey: keyfmt.String("{id}"),
				Secondary:    {{GSI: tt.gsi, Partition: keyfmt.String("{id}")}},
			}
			if tt.gsi.KeyDefinitions.SortKey.Name != "" {
				idx.Secondary[0].Sort = keyfmt.String("{id}").Ptr()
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
		PartitionKey: keyfmt.String("{id}"),
		Secondary:    {{GSI: tbl.GSIs[0], Partition: keyfmt.String("{id}")}},
	}
	if err := idx.Validate(); err == nil || !strings.Contains(err.Error(), `table "plain" has no GSI of that name`) {
		t.Errorf("got %v, want an error that table plain has no such GSI", err)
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
	unsorted := gsi("ByOwner", "owner", "")
	tbl := table.TableDefinition{
		Name: "orders",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{inverted, byStatus, byDay, plain, unsorted},
	}
	tenant, order := keyfmt.String("TENANT#{tenant}"), keyfmt.String("ORDER#{id}")
	status, day := keyfmt.String("STATUS#{status}"), keyfmt.String("DAY#{day}")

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
			wantErr: `GSI "ByStatus": partition key value source (String, FromField, Number, or Bytes) is required for GSI "ByStatus"`},

		{name: "partition key of the table as the partition key", si: SecondaryIndex{GSI: byDay, Sort: day.Ptr()},
			wantPartition: "TENANT#{tenant}", wantSort: "DAY#{day}"},
		{name: "partition key of the table as the partition key, with a Partition", si: SecondaryIndex{GSI: byDay, Partition: tenant, Sort: day.Ptr()},
			wantErr: `GSI "ByDay" uses the table's partition key "pk" as its partition key.` + "\n" +
				`The PrimaryIndex already says how "pk" is built, in PartitionKey. Remove Partition from the GSI.`},

		{name: "keys of its own", si: SecondaryIndex{GSI: plain, Partition: status, Sort: day.Ptr()},
			wantPartition: "STATUS#{status}", wantSort: "DAY#{day}"},
		{name: "keys of its own, without a Sort", si: SecondaryIndex{GSI: plain, Partition: status},
			wantErr: `GSI "ByEmail" has the sort key "gsi1sk", and its SecondaryIndex does not say how "gsi1sk" is built. Set Sort on the SecondaryIndex.`},
		{name: "no sort key", si: SecondaryIndex{GSI: unsorted, Partition: status},
			wantPartition: "STATUS#{status}"},
		{name: "keys of its own, without a Partition", si: SecondaryIndex{GSI: plain, Sort: day.Ptr()},
			wantErr: `GSI "ByEmail": partition key value source (String, FromField, Number, or Bytes) is required for GSI "ByEmail"`},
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

	t.Run("sort key of the table as the sort key, PrimaryIndex without a SortKey", func(t *testing.T) {
		idx := PrimaryIndex[TestEntity]{Table: tbl, PartitionKey: tenant, Secondary: []SecondaryIndex{{GSI: byStatus, Partition: status}}}
		want := `GSI "ByStatus" uses the table's sort key "sk" as its sort key, and the PrimaryIndex does not say how "sk" is built. Set SortKey on the PrimaryIndex.`
		if err := idx.Validate(); err == nil || err.Error() != want {
			t.Fatalf("Validate() = %v, want the error:\n%s", err, want)
		}
	})

	t.Run("sort key of the table as the partition key, PrimaryIndex without a SortKey", func(t *testing.T) {
		idx := PrimaryIndex[TestEntity]{Table: tbl, PartitionKey: tenant, Secondary: []SecondaryIndex{{GSI: inverted}}}
		want := `GSI "Inverted" uses the table's sort key "sk" as its partition key, and the PrimaryIndex does not say how "sk" is built. Set SortKey on the PrimaryIndex.`
		if err := idx.Validate(); err == nil || err.Error() != want {
			t.Fatalf("Validate() = %v, want the error:\n%s", err, want)
		}
	})
}

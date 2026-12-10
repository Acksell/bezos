package ddbgen

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

func TestPatternsIntersect(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{"USER#{id}", "USER#{id}", true},
		{"USER#{id}", "ORDER#{id}", false},
		{"PROFILE", "PROFILE", true},
		{"PROFILE", "SETTINGS", false},
		{"{id}", "ORDER#{id}", true},
		{"{id}", "PROFILE", true},
		// The id of an order could itself hold "#ITEM#".
		{"ORDER#{id}", "ORDER#{id}#ITEM#{n}", true},
		{"ORDER#{id}", "ORDERS#{id}", false},
		{"ORDER#{id}#A", "ORDER#{id}#B", false},
		{"A#{x}#B", "{y}#C", false},
		{"A#{x}", "{y}#B", true},
		{"EVENT#{ts:unixnano:%020d}", "EVENT#{id}", true},
		{"EVENT#{id}", "INVOICE#{id}", false},
	}
	for _, tt := range tests {
		got := patternsIntersect(tokensOf(ptr(val.Fmt(tt.a))), tokensOf(ptr(val.Fmt(tt.b))))
		if got != tt.want {
			t.Errorf("patternsIntersect(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.want)
		}
		if back := patternsIntersect(tokensOf(ptr(val.Fmt(tt.b))), tokensOf(ptr(val.Fmt(tt.a)))); back != got {
			t.Errorf("patternsIntersect is not symmetric for %q and %q", tt.a, tt.b)
		}
	}
}

func TestPatternsIntersectConstantsAndMissingKeys(t *testing.T) {
	if !patternsIntersect(tokensOf(ptr(val.String("PROFILE"))), tokensOf(ptr(val.Fmt("PROFILE")))) {
		t.Error("a constant and the same literal pattern should intersect")
	}
	if patternsIntersect(tokensOf(ptr(val.String("PROFILE"))), tokensOf(ptr(val.Fmt("ORDER#{id}")))) {
		t.Error("PROFILE and ORDER#{id} should not intersect")
	}
	if !patternsIntersect(tokensOf(ptr(val.Number(1e6))), tokensOf(ptr(val.Number(1000000)))) {
		t.Error("1e6 and 1000000 are the same number")
	}
	if patternsIntersect(tokensOf(ptr(val.Number(1.5))), tokensOf(ptr(val.Number(15)))) {
		t.Error("1.5 and 15 are different numbers")
	}
	if !patternsIntersect(tokensOf(nil), tokensOf(ptr(val.Fmt("PROFILE")))) {
		t.Error("a missing sort key pattern should intersect anything")
	}
	if !patternsIntersect(tokensOf(ptr(val.FromField("id"))), tokensOf(ptr(val.Fmt("X")))) {
		t.Error("a key copied from a field should intersect anything")
	}
}

func TestCheckKeyOverlaps(t *testing.T) {
	order := &index.Discriminator{Attribute: "type", Equals: "order"}
	note := &index.Discriminator{Attribute: "type", Equals: "note"}
	other := &index.Discriminator{Attribute: "kind", Equals: "note"}

	entity := func(name, table, pk, sk string, d *index.Discriminator, allow bool) indexInfo {
		info := indexInfo{
			EntityType:         name,
			TableName:          table,
			PartitionKey:       val.Fmt(pk),
			Discriminator:      d,
			AllowAmbiguousKeys: allow,
		}
		if sk != "" {
			info.SortKey = ptr(val.Fmt(sk))
		}
		return info
	}

	tests := []struct {
		name     string
		infos    []indexInfo
		wantErr  []string // substrings of the error; nil means no error
		notInErr []string
		wantWarn []string // substrings of the warnings; nil means none
	}{
		{
			name: "distinct sort key prefixes",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}", nil, false),
				entity("Note", "t", "TENANT#{id}", "NOTE#{noteID}", nil, false),
			},
		},
		{
			name: "same keys on different tables",
			infos: []indexInfo{
				entity("Order", "orders", "{id}", "", nil, false),
				entity("Note", "notes", "{id}", "", nil, false),
			},
		},
		{
			name: "id-only keys without discriminators",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", nil, false),
				entity("Note", "t", "{id}", "", nil, false),
			},
			wantErr: []string{`table "t": the keys of Order and Note can coincide`, "the typed reads of Order and Note cannot tell"},
		},
		{
			name: "id-only keys with discriminators",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", note, false),
			},
			wantWarn: []string{
				"a partition query of Order reads every item of the partition, which can include items of Note",
				"a partition query of Note reads every item of the partition, which can include items of Order",
				"still consume read capacity",
			},
		},
		{
			// Order's filter tells its items apart; Note's reads cannot.
			name: "one discriminator",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", nil, false),
			},
			wantErr:  []string{"the typed reads of Note cannot tell"},
			notInErr: []string{"reads of Order"},
			wantWarn: []string{"a partition query of Order reads every item of the partition, which can include items of Note"},
		},
		{
			name: "one discriminator, the other entity acknowledges",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", nil, true),
			},
			wantWarn: []string{"a partition query of Order reads every item of the partition, which can include items of Note"},
		},
		{
			name: "both acknowledge",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", nil, true),
				entity("Note", "t", "{id}", "", nil, true),
			},
		},
		{
			name: "discriminators on different attributes",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", other, false),
			},
			wantWarn: []string{
				"a partition query of Order reads every item of the partition, which can include items of Note",
				"a partition query of Note reads every item of the partition, which can include items of Order",
			},
		},
		{
			name: "the same discriminator",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, true),
				entity("Note", "t", "{id}", "", order, true),
			},
			wantErr: []string{"Order and Note use the same discriminator, type = order, and their keys can coincide"},
		},
		{
			name: "a sort key that is a prefix of another",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}", nil, false),
				entity("Line", "t", "TENANT#{id}", "ORDER#{orderID}#LINE#{n}", nil, false),
			},
			wantErr: []string{"the keys of Order and Line can coincide (TENANT#{id} / ORDER#{orderID} and TENANT#{id} / ORDER#{orderID}#LINE#{n})"},
		},
		{
			// The keys never coincide, but a query of an order partition
			// reads the sort keys that begin with "ORDER#".
			name: "a shared sort key prefix",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}#HEAD", nil, false),
				entity("Summary", "t", "TENANT#{id}", "ORDER#SUMMARY", nil, false),
			},
			wantErr: []string{
				`a partition query of Order reads the sort keys that begin with "ORDER#", which can include items of Summary (TENANT#{id} / ORDER#SUMMARY)`,
				"1. Give its keys a beginning of their own",
			},
			// The query of a summary reads its constant sort key only.
			notInErr: []string{"coincide", "a partition query of Summary"},
		},
		{
			name: "a shared sort key prefix and a discriminator",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}#HEAD", order, false),
				entity("Summary", "t", "TENANT#{id}", "ORDER#SUMMARY", nil, false),
			},
			// Summary needs no discriminator: its queries never reach an order.
			wantWarn: []string{`a partition query of Order reads the sort keys that begin with "ORDER#", which can include items of Summary`},
		},
		{
			name: "a shared sort key prefix and two discriminators",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}#HEAD", order, false),
				entity("Summary", "t", "TENANT#{id}", "ORDER#SUMMARY", &index.Discriminator{Attribute: "type", Equals: "summary"}, false),
			},
			wantWarn: []string{`a partition query of Order reads the sort keys that begin with "ORDER#", which can include items of Summary`},
		},
		{
			// The flag accepts ambiguity; it does not hide the read cost.
			name: "a shared sort key prefix, two discriminators, acknowledged",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}#HEAD", order, true),
				entity("Summary", "t", "TENANT#{id}", "ORDER#SUMMARY", &index.Discriminator{Attribute: "type", Equals: "summary"}, false),
			},
			wantWarn: []string{"a partition query of Order reads the sort keys that begin with \"ORDER#\""},
		},
		{
			name: "a shared sort key prefix, acknowledged",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}#HEAD", nil, true),
				entity("Summary", "t", "TENANT#{id}", "ORDER#SUMMARY", nil, false),
			},
		},
		{
			name: "different partitions",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "{orderID}", nil, false),
				entity("Note", "t", "USER#{id}", "{noteID}", nil, false),
			},
		},
		{
			name: "overlap on a GSI only",
			infos: []indexInfo{
				func() indexInfo {
					i := entity("Order", "t", "ORDER#{id}", "", nil, false)
					i.GSIs = []gsiInfo{{Name: "GSI1", PKPattern: val.Fmt("TENANT#{tenantID}"), SKPattern: ptr(val.Fmt("{id}"))}}
					return i
				}(),
				func() indexInfo {
					i := entity("Note", "t", "NOTE#{id}", "", nil, false)
					i.GSIs = []gsiInfo{{Name: "GSI1", PKPattern: val.Fmt("TENANT#{tenantID}"), SKPattern: ptr(val.Fmt("{id}"))}}
					return i
				}(),
			},
			wantErr:  []string{`GSI "GSI1" of table "t": the keys of Order and Note`},
			notInErr: []string{`  table "t"`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			warnings, err := checkKeyOverlaps(tt.infos)
			warned := strings.Join(warnings, "")
			if tt.wantWarn == nil && len(warnings) > 0 {
				t.Errorf("unexpected warnings:\n%s", warned)
			}
			for _, want := range tt.wantWarn {
				if !strings.Contains(warned, want) {
					t.Errorf("warnings do not contain %q:\n%s", want, warned)
				}
			}
			if tt.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected an error")
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error does not contain %q:\n%v", want, err)
				}
			}
			for _, not := range tt.notInErr {
				if strings.Contains(err.Error(), not) {
					t.Errorf("error should not contain %q:\n%v", not, err)
				}
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

func TestCheckTableDefinitions(t *testing.T) {
	keys := table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	}
	gsi := table.GSIDefinition{Name: "GSI1", KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
	}}
	app := table.TableDefinition{Name: "app", KeyDefinitions: keys, GSIs: []table.GSIDefinition{gsi}}

	otherKeys := app
	otherKeys.KeyDefinitions.SortKey = table.KeyDef{}
	otherKind := app
	otherKind.KeyDefinitions.SortKey.Kind = table.KeyKindN
	noGSI := app
	noGSI.GSIs = nil
	otherGSI := app
	otherGSI.GSIs = []table.GSIDefinition{{Name: "GSI1", KeyDefinitions: keys}}
	withTTL := app
	withTTL.TimeToLiveKey = "expires"
	// The same definition, written out a second time.
	again := table.TableDefinition{Name: "app", KeyDefinitions: keys, GSIs: []table.GSIDefinition{gsi}}
	other := table.TableDefinition{Name: "other", KeyDefinitions: otherKeys.KeyDefinitions}
	// Definitions that differ only in ways that do not change the table.
	plain := table.TableDefinition{Name: "app", KeyDefinitions: keys}
	plainEmptyGSIs := plain
	plainEmptyGSIs.GSIs = []table.GSIDefinition{}
	byOwner := table.GSIDefinition{Name: "ByOwner", KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "owner", Kind: table.KeyKindS},
	}}
	twoGSIs := app
	twoGSIs.GSIs = []table.GSIDefinition{gsi, byOwner}
	twoGSIsReversed := app
	twoGSIsReversed.GSIs = []table.GSIDefinition{byOwner, gsi}
	unusedKind := app
	unusedKind.GSIs = []table.GSIDefinition{gsi}
	unusedKind.GSIs[0].KeyDefinitions.SortKey.Kind = table.KeyKindN

	entity := func(name string, def table.TableDefinition) indexInfo {
		return indexInfo{EntityType: name, Table: def, TableName: def.Name, PartitionKey: val.Fmt(name + "#{id}")}
	}
	differ := `table "app": the indexes of User and Order use table definitions of that name that differ`

	tests := []struct {
		name    string
		infos   []indexInfo
		wantErr []string // substrings of the error; nil means no error
	}{
		{"one definition", []indexInfo{entity("User", app), entity("Order", app)}, nil},
		{"the same definition twice", []indexInfo{entity("User", app), entity("Order", again)}, nil},
		{"no GSIs, as nil and as an empty list", []indexInfo{entity("User", plain), entity("Order", plainEmptyGSIs)}, nil},
		{"the GSIs in another order", []indexInfo{entity("User", twoGSIs), entity("Order", twoGSIsReversed)}, nil},
		{"a type for a sort key the GSI does not have", []indexInfo{entity("User", app), entity("Order", unusedKind)}, nil},
		{"tables of other names", []indexInfo{entity("User", app), entity("Order", other)}, nil},
		{"other key attributes", []indexInfo{entity("User", app), entity("Order", otherKeys)}, []string{differ}},
		{"a key attribute of another type", []indexInfo{entity("User", app), entity("Order", otherKind)}, []string{differ}},
		{"without the GSI", []indexInfo{entity("User", app), entity("Order", noGSI)}, []string{differ}},
		{"the GSI with other keys", []indexInfo{entity("User", app), entity("Order", otherGSI)}, []string{differ}},
		{"another TTL attribute", []indexInfo{entity("User", app), entity("Order", withTTL)}, []string{differ}},
		{
			name:  "every entity that differs from the first is reported",
			infos: []indexInfo{entity("User", app), entity("Order", noGSI), entity("Note", app), entity("Memo", withTTL)},
			wantErr: []string{
				differ,
				`table "app": the indexes of User and Memo use table definitions of that name that differ`,
				"Use one table definition for all the entities of a table",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkTableDefinitions(tt.infos)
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
			if strings.Contains(err.Error(), "Note") {
				t.Errorf("the error names Note, whose table definition is the first one:\n%v", err)
			}
		})
	}
}

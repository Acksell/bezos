package ddbgen

import (
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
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
			wantErr: []string{`table "t": Order and Note`, "so Order and Note need a discriminator"},
		},
		{
			name: "id-only keys with discriminators",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", note, false),
			},
		},
		{
			name: "one discriminator covers only its own entity",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", nil, false),
			},
			wantErr:  []string{"so Note needs a discriminator"},
			notInErr: []string{"so Order"},
		},
		{
			name: "the other entity acknowledges",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, false),
				entity("Note", "t", "{id}", "", nil, true),
			},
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
			wantErr: []string{"so Order and Note need a discriminator"},
		},
		{
			name: "the same discriminator",
			infos: []indexInfo{
				entity("Order", "t", "{id}", "", order, true),
				entity("Note", "t", "{id}", "", order, true),
			},
			wantErr: []string{"both use the discriminator type = order"},
		},
		{
			name: "a sort key that is a prefix of another",
			infos: []indexInfo{
				entity("Order", "t", "TENANT#{id}", "ORDER#{orderID}", nil, false),
				entity("Line", "t", "TENANT#{id}", "ORDER#{orderID}#LINE#{n}", nil, false),
			},
			wantErr: []string{"Order and Line have keys that can coincide (TENANT#{id} / ORDER#{orderID} and TENANT#{id} / ORDER#{orderID}#LINE#{n})"},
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
			wantErr:  []string{`GSI "GSI1" of table "t": Order and Note`},
			notInErr: []string{`  table "t"`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkKeyOverlaps(tt.infos)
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

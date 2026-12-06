package ddbgen

import (
	"reflect"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
)

type discNone struct {
	ID string `dynamodbav:"id"`
}

type discTagged struct {
	ID   string `dynamodbav:"id"`
	Kind string `dynamodbav:"type,omitempty"`
}

type discUntagged struct {
	Type string
}

type discBase struct {
	Type string `dynamodbav:"type"`
}

type discEmbedded struct {
	discBase
}

type discEmbeddedPointer struct {
	*discBase
}

type discSkipped struct {
	Type string `dynamodbav:"-"`
}

type kind string

type discNamed struct {
	Type kind `dynamodbav:"type"`
}

type discPointer struct {
	Type *kind `dynamodbav:"type"`
}

type discAny struct {
	Type any `dynamodbav:"type"`
}

type discNumber struct {
	Kind uint8 `dynamodbav:"kind"`
}

type discKind string

type discOmitted struct {
	Kind int `dynamodbav:"kind,omitempty"`
}

type discBig uint64

type discNamedUnsigned struct {
	Kind discBig `dynamodbav:"kind"`
}

type discSmall struct {
	Kind int8 `dynamodbav:"kind"`
}

type discUnsigned struct {
	Kind uint64 `dynamodbav:"kind"`
}

type discShadowed struct {
	discBase
	Kind string `dynamodbav:"type"`
}

type discNode struct {
	*discNode
	Kind string `dynamodbav:"type"`
}

type discNodeWithout struct {
	*discNodeWithout
	ID string
}

type discNumberAsString struct {
	Kind int `dynamodbav:"kind,omitempty,string"`
}

type discMeta struct {
	Type string `dynamodbav:"type"`
}

type discNested struct {
	Meta discMeta `dynamodbav:"meta"`
}

type discNestedPointer struct {
	Meta *discMeta `dynamodbav:"meta"`
}

type discNestedMap struct {
	Meta map[string]string `dynamodbav:"meta"`
}

type discNestedMapOfMaps struct {
	Meta map[string]map[string]string `dynamodbav:"meta"`
}

type discNestedAny struct {
	Meta any `dynamodbav:"meta"`
}

type discNestedWithout struct {
	Meta struct {
		Version int `dynamodbav:"version"`
	} `dynamodbav:"meta"`
}

func TestDiscriminatorSetter(t *testing.T) {
	typ := &index.Discriminator{Attribute: "type", Equals: "order"}
	metaType := &index.Discriminator{Attribute: "meta.type", Equals: "order"}
	num := &index.Discriminator{Attribute: "kind", Equals: 3}

	tests := []struct {
		name    string
		d       *index.Discriminator
		entity  any
		want    string // the statement, with e for the entity
		wantErr string
	}{
		{name: "no discriminator", d: nil, entity: discNone{}, want: ""},
		{name: "tagged field", d: typ, entity: discTagged{}, want: `e.Kind = "order"`},
		// attributevalue stores an untagged field under its Go name.
		{name: "untagged field", d: &index.Discriminator{Attribute: "Type", Equals: "order"}, entity: discUntagged{}, want: `e.Type = "order"`},
		{name: "untagged field, other case", d: typ, entity: discUntagged{}, wantErr: `no field stored in "type"`},
		{name: "embedded field", d: typ, entity: discEmbedded{}, want: `e.discBase.Type = "order"`},
		{name: "embedded pointer", d: typ, entity: discEmbeddedPointer{}, want: `ddbgenAlloc(&e.discBase).Type = "order"`},
		{name: "skipped field", d: typ, entity: discSkipped{}, wantErr: `no field stored in "type"`},
		{name: "named string type", d: typ, entity: discNamed{}, want: `e.Type = "order"`},
		{name: "pointer field", d: typ, entity: discPointer{}, want: `ddbgenSet(&e.Type, "order")`},
		{name: "any field", d: typ, entity: discAny{}, want: `e.Type = "order"`},
		{name: "number field", d: num, entity: discNumber{}, want: `e.Kind = 3`},
		{name: "omitempty", d: num, entity: discOmitted{}, want: `e.Kind = 3`},
		{name: "too big for the field", d: &index.Discriminator{Attribute: "kind", Equals: 300}, entity: discSmall{}, wantErr: "does not fit"},
		{name: "negative in an unsigned field", d: &index.Discriminator{Attribute: "kind", Equals: -1}, entity: discNumber{}, wantErr: "does not fit"},
		{name: "beyond int64", d: &index.Discriminator{Attribute: "kind", Equals: uint64(1 << 63)}, entity: discUnsigned{}, want: `e.Kind = 9223372036854775808`},
		{name: "beyond int64, named type", d: &index.Discriminator{Attribute: "kind", Equals: uint64(1 << 63)}, entity: discNamedUnsigned{}, want: `e.Kind = 9223372036854775808`},
		{name: "beyond int64, any field", d: &index.Discriminator{Attribute: "type", Equals: uint64(1 << 63)}, entity: discAny{}, want: `e.Type = uint64(9223372036854775808)`},
		{name: "own field over an embedded one", d: typ, entity: discShadowed{}, want: `e.Kind = "order"`},
		{name: "recursive embedding", d: typ, entity: discNode{}, want: `e.Kind = "order"`},
		{name: "recursive embedding, no field", d: typ, entity: discNodeWithout{}, wantErr: `no field stored in "type"`},
		{name: "number stored as a string", d: num, entity: discNumberAsString{}, wantErr: `tagged ",string"`},
		{name: "named string value", d: &index.Discriminator{Attribute: "type", Equals: discKind("order")}, entity: discTagged{}, want: `e.Kind = "order"`},
		{name: "number value in a string field", d: &index.Discriminator{Attribute: "type", Equals: 3}, entity: discTagged{}, wantErr: "cannot be stored"},
		{name: "string value in a number field", d: &index.Discriminator{Attribute: "kind", Equals: "x"}, entity: discNumber{}, wantErr: "cannot be stored"},
		{name: "nested struct", d: metaType, entity: discNested{}, want: `e.Meta.Type = "order"`},
		{name: "nested pointer", d: metaType, entity: discNestedPointer{}, want: `ddbgenAlloc(&e.Meta).Type = "order"`},
		{name: "nested map", d: metaType, entity: discNestedMap{}, want: `ddbgenMap(&e.Meta)["type"] = "order"`},
		{name: "map of maps", d: &index.Discriminator{Attribute: "meta.a.type", Equals: "order"}, entity: discNestedMapOfMaps{}, wantErr: "can only hold the attribute itself"},
		{name: "nested any", d: metaType, entity: discNestedAny{}, wantErr: "cannot set a nested attribute"},
		{name: "nested, no field", d: metaType, entity: discNestedWithout{}, wantErr: `no field stored in "meta.type"`},
		{name: "nested, no parent", d: metaType, entity: discTagged{}, wantErr: `no field stored in "meta"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, err := discriminatorSetter(tt.d, reflect.TypeOf(tt.entity), "dynamodbav")
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %q, %v, want an error containing %q", code, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := strings.Replace(code, discriminatorRoot, "e", 1); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

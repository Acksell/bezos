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
	ID   string `dynamodbav:"id"`
	Type string
}

type discBase struct {
	Type string `dynamodbav:"type"`
}

type discEmbedded struct {
	discBase
	ID string `dynamodbav:"id"`
}

type discSkipped struct {
	Type string `dynamodbav:"-"`
}

type discNumber struct {
	Kind int `dynamodbav:"kind"`
}

type discMeta struct {
	Type string `dynamodbav:"type"`
}

type discNested struct {
	Meta *discMeta `dynamodbav:"meta"`
}

type discNestedMap struct {
	Meta map[string]string `dynamodbav:"meta"`
}

type discNestedWithout struct {
	Meta struct {
		Version int `dynamodbav:"version"`
	} `dynamodbav:"meta"`
}

func TestCheckDiscriminatorField(t *testing.T) {
	typ := &index.Discriminator{Attribute: "type", Equals: "order"}
	metaType := &index.Discriminator{Attribute: "meta.type", Equals: "order"}
	kind := &index.Discriminator{Attribute: "kind", Equals: 3}

	tests := []struct {
		name    string
		d       *index.Discriminator
		entity  any
		wantErr string
	}{
		{name: "no discriminator", d: nil, entity: discNone{}},
		{name: "no field", d: typ, entity: discNone{}, wantErr: "discNone has no field stored in \"type\""},
		{name: "tagged field", d: typ, entity: discTagged{}},
		// attributevalue stores an untagged field under its Go name.
		{name: "untagged field", d: &index.Discriminator{Attribute: "Type", Equals: "order"}, entity: discUntagged{}},
		{name: "untagged field, other case", d: typ, entity: discUntagged{}, wantErr: "no field stored in \"type\""},
		{name: "embedded field", d: typ, entity: discEmbedded{}},
		{name: "skipped field", d: typ, entity: discSkipped{}, wantErr: "no field stored in \"type\""},
		{name: "number field", d: kind, entity: discNumber{}},
		{name: "number value in a string field", d: kind, entity: discTagged{}, wantErr: "no field stored in \"kind\""},
		{name: "nested field", d: metaType, entity: discNested{}},
		{name: "nested map", d: metaType, entity: discNestedMap{}},
		{name: "nested, no field", d: metaType, entity: discNestedWithout{}, wantErr: "no field stored in \"meta.type\""},
		{name: "nested, no parent", d: metaType, entity: discTagged{}, wantErr: "no field stored in \"meta\""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkDiscriminatorField(tt.d, reflect.TypeOf(tt.entity), "dynamodbav")
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}

	type wrongType struct {
		Type int `dynamodbav:"type"`
	}
	err := checkDiscriminatorField(typ, reflect.TypeOf(wrongType{}), "dynamodbav")
	if err == nil || !strings.Contains(err.Error(), "cannot be stored") {
		t.Fatalf("string value in an int field: got %v", err)
	}
}

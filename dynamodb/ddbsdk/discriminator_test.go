package ddbsdk

import (
	"errors"
	"testing"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }
func m(v Item) types.AttributeValue   { return &types.AttributeValueMemberM{Value: v} }

func TestFillDiscriminator(t *testing.T) {
	order := &index.Discriminator{Attribute: "type", Equals: "order"}
	nested := &index.Discriminator{Attribute: "meta.type", Equals: "order"}
	number := &index.Discriminator{Attribute: "kind", Equals: 3}

	tests := []struct {
		name    string
		d       *index.Discriminator
		item    Item
		path    []string
		want    types.AttributeValue
		wantErr bool
	}{
		{name: "missing", d: order, item: Item{}, path: []string{"type"}, want: s("order")},
		{name: "empty string", d: order, item: Item{"type": s("")}, path: []string{"type"}, want: s("order")},
		{name: "NULL", d: order, item: Item{"type": &types.AttributeValueMemberNULL{Value: true}}, path: []string{"type"}, want: s("order")},
		{name: "already right", d: order, item: Item{"type": s("order")}, path: []string{"type"}, want: s("order")},
		{name: "another value", d: order, item: Item{"type": s("note")}, wantErr: true},
		{name: "a number where a string is declared", d: order, item: Item{"type": n("1")}, wantErr: true},
		{name: "number", d: number, item: Item{}, path: []string{"kind"}, want: n("3")},
		// The zero value of a number field is a value like any other.
		{name: "zero number", d: number, item: Item{"kind": n("0")}, wantErr: true},
		{name: "nested, no parent", d: nested, item: Item{}, path: []string{"meta", "type"}, want: s("order")},
		{name: "nested, parent exists", d: nested, item: Item{"meta": m(Item{"v": n("1")})}, path: []string{"meta", "type"}, want: s("order")},
		{name: "nested, parent not a map", d: nested, item: Item{"meta": s("x")}, wantErr: true},
		{name: "nested, another value", d: nested, item: Item{"meta": m(Item{"type": s("note")})}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fillDiscriminator(tt.item, tt.d)
			if tt.wantErr {
				if !errors.Is(err, ErrDiscriminatorMismatch) {
					t.Fatalf("got %v, want ErrDiscriminatorMismatch", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got, ok := lookupPath(tt.item, tt.path)
			if !ok || !isAttrEqual(got, tt.want) {
				t.Fatalf("item holds %#v at %v, want %#v", got, tt.path, tt.want)
			}
		})
	}
}

func TestCheckDiscriminator(t *testing.T) {
	order := &index.Discriminator{Attribute: "meta.type", Equals: "order"}
	if err := checkDiscriminator(Item{"meta": m(Item{"type": s("order")})}, order); err != nil {
		t.Fatalf("matching item: %v", err)
	}
	for name, item := range map[string]Item{
		"missing":       {},
		"another value": {"meta": m(Item{"type": s("note")})},
		"not a map":     {"meta": s("order")},
	} {
		if err := checkDiscriminator(item, order); !errors.Is(err, ErrOtherEntity) {
			t.Errorf("%s: got %v, want ErrOtherEntity", name, err)
		}
	}
	if err := checkDiscriminator(Item{}, nil); err != nil {
		t.Fatalf("no discriminator: %v", err)
	}
}

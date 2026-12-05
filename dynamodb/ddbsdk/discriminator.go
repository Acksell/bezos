package ddbsdk

import (
	"errors"
	"fmt"

	"github.com/acksell/bezos/dynamodb/index"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ErrOtherEntity is returned by a typed lookup that finds an item whose
// discriminator does not hold the value of the entity looked up: the item
// belongs to another entity, or was written without the discriminator.
var ErrOtherEntity = errors.New("ddbsdk: the item is not the entity looked up")

// ErrDiscriminatorMismatch is returned by a put of an entity that already
// holds a value for the discriminator attribute, and that value is not the
// one its index declares.
var ErrDiscriminatorMismatch = errors.New("ddbsdk: the entity holds another discriminator value")

// discriminatorAttr is the value d declares, as DynamoDB stores it.
func discriminatorAttr(d *index.Discriminator) types.AttributeValue {
	if d.IsNumber() {
		return &types.AttributeValueMemberN{Value: d.Text()}
	}
	return &types.AttributeValueMemberS{Value: d.Text()}
}

// discriminatorCondition is true for the items that hold the value d declares.
func discriminatorCondition(d *index.Discriminator) expression2.ConditionBuilder {
	return expression2.Name(d.Attribute).Equal(expression2.Value(d.Equals))
}

// lookupPath returns the attribute at path in item, following nested maps.
func lookupPath(item Item, path []string) (types.AttributeValue, bool) {
	m := item
	for i, name := range path {
		v, ok := m[name]
		if !ok {
			return nil, false
		}
		if i == len(path)-1 {
			return v, true
		}
		nested, ok := v.(*types.AttributeValueMemberM)
		if !ok {
			return nil, false
		}
		m = nested.Value
	}
	return nil, false
}

// checkDiscriminator returns [ErrOtherEntity] unless item holds the value d
// declares.
func checkDiscriminator(item Item, d *index.Discriminator) error {
	if d == nil {
		return nil
	}
	got, ok := lookupPath(item, d.Path())
	if !ok {
		return fmt.Errorf("%w: attribute %q is missing, want %v", ErrOtherEntity, d.Attribute, d.Equals)
	}
	if !isAttrEqual(got, discriminatorAttr(d)) {
		return fmt.Errorf("%w: attribute %q is %s, want %v", ErrOtherEntity, d.Attribute, describeAttr(got), d.Equals)
	}
	return nil
}

// fillDiscriminator writes the value d declares into item, the marshalled
// entity of a put. An attribute that is missing, NULL or an empty string is
// filled in; any other value must already be the declared one.
func fillDiscriminator(item Item, d *index.Discriminator) error {
	if d == nil {
		return nil
	}
	path := d.Path()
	m := item
	for _, name := range path[:len(path)-1] {
		v, ok := m[name]
		if !ok || isEmptyAttr(v) {
			nested := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}}
			m[name] = nested
			m = nested.Value
			continue
		}
		nested, ok := v.(*types.AttributeValueMemberM)
		if !ok {
			return fmt.Errorf("%w: discriminator %q needs %q to be a map, but the entity holds %s",
				ErrDiscriminatorMismatch, d.Attribute, name, describeAttr(v))
		}
		m = nested.Value
	}
	last := path[len(path)-1]
	want := discriminatorAttr(d)
	if got, ok := m[last]; ok && !isEmptyAttr(got) && !isAttrEqual(got, want) {
		return fmt.Errorf("%w: attribute %q is %s, the index declares %v",
			ErrDiscriminatorMismatch, d.Attribute, describeAttr(got), d.Equals)
	}
	m[last] = want
	return nil
}

func isEmptyAttr(v types.AttributeValue) bool {
	switch v := v.(type) {
	case *types.AttributeValueMemberNULL:
		return true
	case *types.AttributeValueMemberS:
		return v.Value == ""
	}
	return false
}

func describeAttr(v types.AttributeValue) string {
	switch v := v.(type) {
	case *types.AttributeValueMemberS:
		return fmt.Sprintf("%q", v.Value)
	case *types.AttributeValueMemberN:
		return v.Value
	case *types.AttributeValueMemberNULL:
		return "NULL"
	}
	return fmt.Sprintf("a %T", v)
}

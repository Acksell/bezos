package ddbsdk

import (
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ErrAttributeMismatch is returned when an item, or an entity to be put, holds
// another value for an attribute fixed with WithFixedAttribute.
var ErrAttributeMismatch = errors.New("ddbsdk: the attribute does not hold its fixed value")

// ErrItemNotFound is returned by an update of an item that does not exist.
// An update creates no item unless it is made with
// [UnsafeUpdate.WithAllowItemCreation].
var ErrItemNotFound = errors.New("ddbsdk: the item does not exist")

// fixedAttribute is an attribute that must hold one value. Path names a
// top-level attribute, or a nested one with dots, such as "meta.type".
type fixedAttribute struct {
	path  string
	value any
}

func (f fixedAttribute) names() ([]string, error) {
	names := strings.Split(f.path, ".")
	for _, n := range names {
		if n == "" {
			return nil, fmt.Errorf("fixed attribute %q: the path has an empty name", f.path)
		}
	}
	return names, nil
}

func (f fixedAttribute) attributeValue() (types.AttributeValue, error) {
	v, err := attributevalue.Marshal(f.value)
	if err != nil {
		return nil, fmt.Errorf("fixed attribute %q: %w", f.path, err)
	}
	return v, nil
}

// condition is true for the items whose attribute holds the value.
func (f fixedAttribute) condition() expression2.ConditionBuilder {
	return expression2.Name(f.path).Equal(expression2.Value(f.value))
}

// allConditions is true for the items that hold every value of fixed.
func allConditions(fixed []fixedAttribute) expression2.ConditionBuilder {
	var c expression2.ConditionBuilder
	for i, f := range fixed {
		if i == 0 {
			c = f.condition()
		} else {
			c = c.And(f.condition())
		}
	}
	return c
}

// andCondition returns a AND b, where either may be unset.
func andCondition(a, b expression2.ConditionBuilder) expression2.ConditionBuilder {
	switch {
	case !a.IsSet():
		return b
	case !b.IsSet():
		return a
	}
	return a.And(b)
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

// checkFixed returns [ErrAttributeMismatch] unless item holds every value of
// fixed.
func checkFixed(item Item, fixed []fixedAttribute) error {
	for _, f := range fixed {
		names, err := f.names()
		if err != nil {
			return err
		}
		want, err := f.attributeValue()
		if err != nil {
			return err
		}
		got, ok := lookupPath(item, names)
		if !ok {
			return fmt.Errorf("%w: attribute %q is missing, want %s", ErrAttributeMismatch, f.path, describeAttr(want))
		}
		if !isAttrEqual(got, want) {
			return fmt.Errorf("%w: attribute %q is %s, want %s", ErrAttributeMismatch, f.path, describeAttr(got), describeAttr(want))
		}
	}
	return nil
}

// fillFixed writes the values of fixed into item, the marshalled entity of a
// put. An attribute that is missing, NULL or an empty string is filled in;
// any other value must already be the fixed one.
func fillFixed(item Item, fixed []fixedAttribute) error {
	for _, f := range fixed {
		if err := fillOne(item, f); err != nil {
			return err
		}
	}
	return nil
}

func fillOne(item Item, f fixedAttribute) error {
	names, err := f.names()
	if err != nil {
		return err
	}
	want, err := f.attributeValue()
	if err != nil {
		return err
	}
	m := item
	for _, name := range names[:len(names)-1] {
		v, ok := m[name]
		if !ok || isEmptyAttr(v) {
			nested := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}}
			m[name] = nested
			m = nested.Value
			continue
		}
		nested, ok := v.(*types.AttributeValueMemberM)
		if !ok {
			return fmt.Errorf("%w: attribute %q needs %q to be a map, but the entity holds %s",
				ErrAttributeMismatch, f.path, name, describeAttr(v))
		}
		m = nested.Value
	}
	last := names[len(names)-1]
	if got, ok := m[last]; ok && !isEmptyAttr(got) && !isAttrEqual(got, want) {
		return fmt.Errorf("%w: attribute %q is %s, want %s",
			ErrAttributeMismatch, f.path, describeAttr(got), describeAttr(want))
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

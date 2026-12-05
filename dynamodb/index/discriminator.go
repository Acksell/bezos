package index

import (
	"fmt"
	"strconv"
	"strings"
)

// Discriminator tells the items of one entity apart from the items of other
// entities whose keys can look the same. It names an attribute of the
// stored item and the value that attribute has for this entity:
//
//	index.PrimaryIndex[Order]{
//	    Table:         SingleTable,
//	    PartitionKey:  val.Fmt("TENANT#{tenantID}"),
//	    SortKey:       val.Fmt("{orderID}").Ptr(),
//	    Discriminator: &index.Discriminator{Attribute: "type", Equals: "order"},
//	}
//
// The item of an order is then stored as
//
//	{"pk": "TENANT#t1", "sk": "o1", "type": "order", ...}
//
// The SDK writes the value on every put and update of the entity, unless
// the entity already holds it, and refuses a write whose entity holds
// another value. Typed queries return only the items that hold the value,
// and a typed lookup of an item that holds another value, or none, fails.
//
// A discriminator is only needed where the keys of two entities of one
// table or index can coincide. The code generator finds those and fails
// until each of the entities has a discriminator, or acknowledges the
// overlap with [PrimaryIndex.AllowAmbiguousKeys].
type Discriminator struct {
	// Attribute is the name of the attribute, or a path to a nested one
	// such as "meta.type".
	Attribute string
	// Equals is the value of the attribute for this entity: a string or a
	// number.
	Equals any
}

// Path returns the attribute path split into its parts.
func (d Discriminator) Path() []string {
	return strings.Split(d.Attribute, ".")
}

// Validate checks that the discriminator names an attribute and a value of a
// type DynamoDB can compare.
func (d Discriminator) Validate() error {
	if d.Attribute == "" {
		return fmt.Errorf("discriminator attribute is required")
	}
	for _, part := range d.Path() {
		if part == "" {
			return fmt.Errorf("discriminator attribute %q has an empty path component", d.Attribute)
		}
	}
	if _, _, err := d.value(); err != nil {
		return err
	}
	return nil
}

// IsNumber reports whether the value is a number rather than a string.
func (d Discriminator) IsNumber() bool {
	isNumber, _, _ := d.value()
	return isNumber
}

// Text returns the value as DynamoDB writes it: the string itself, or the
// number in decimal.
func (d Discriminator) Text() string {
	_, text, _ := d.value()
	return text
}

func (d Discriminator) value() (isNumber bool, text string, err error) {
	switch v := d.Equals.(type) {
	case string:
		if v == "" {
			return false, "", fmt.Errorf("discriminator %q: value cannot be empty", d.Attribute)
		}
		return false, v, nil
	case int:
		return true, strconv.FormatInt(int64(v), 10), nil
	case int8:
		return true, strconv.FormatInt(int64(v), 10), nil
	case int16:
		return true, strconv.FormatInt(int64(v), 10), nil
	case int32:
		return true, strconv.FormatInt(int64(v), 10), nil
	case int64:
		return true, strconv.FormatInt(v, 10), nil
	case uint:
		return true, strconv.FormatUint(uint64(v), 10), nil
	case uint8:
		return true, strconv.FormatUint(uint64(v), 10), nil
	case uint16:
		return true, strconv.FormatUint(uint64(v), 10), nil
	case uint32:
		return true, strconv.FormatUint(uint64(v), 10), nil
	case uint64:
		return true, strconv.FormatUint(v, 10), nil
	case nil:
		return false, "", fmt.Errorf("discriminator %q: value is required", d.Attribute)
	}
	return false, "", fmt.Errorf("discriminator %q: value must be a string or an integer, got %T", d.Attribute, d.Equals)
}

// Same reports whether two discriminators would mark items the same way:
// the same attribute holding the same value.
func (d Discriminator) Same(other Discriminator) bool {
	return d.Attribute == other.Attribute && d.IsNumber() == other.IsNumber() && d.Text() == other.Text()
}

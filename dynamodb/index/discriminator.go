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
// The entity must have a field stored in the attribute, which may be nested
// in structs or end in a map; the code generator fails otherwise. The
// generated puts set that field to the value, and the generated queries
// return only the items that hold it, with a filter. Lookups and updates use
// the whole key and do not look at it. An update that creates an item writes
// only what it sets: add the generated SetDiscriminator op to it.
//
// A discriminator is only needed where the typed reads of an entity can come
// across the items of another: their keys can coincide, or a query of a
// partition reads sort keys the other's items can have. The code generator
// finds those and fails until each such entity has a discriminator, or
// acknowledges it with [PrimaryIndex.AllowAmbiguousKeys]. It recommends
// keys with a beginning of their own first, since a discriminator filters
// the other items out only after reading them, and it warns where that
// happens.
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

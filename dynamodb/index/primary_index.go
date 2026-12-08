package index

import (
	"fmt"

	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

// PrimaryIndex represents the main table index with its key formats and associated GSIs.
// The type parameter E is the entity type, used by code generators for type inference.
//
// Example:
//
//	var UsersIndex = index.PrimaryIndex[User]{
//	    Table:        UsersTable,
//	    PartitionKey: val.Fmt("USER#{id}"),
//	    SortKey:      val.Fmt("PROFILE").Ptr(),
//	}
type PrimaryIndex[E any] struct {
	// Table is the underlying table definition (contains key definitions)
	Table table.TableDefinition
	// PartitionKey is the value definition for the partition key
	PartitionKey val.ValDef
	// SortKey is the value definition for the sort key (nil if no sort key)
	SortKey *val.ValDef
	// Secondary are the Global Secondary Indexes (GSIs) of the table that
	// the items of this entity are in, with the keys they have there.
	//
	// DynamoDB puts every item that has the key attributes of a GSI in
	// that GSI. The code generator fails on an entity that stores the key
	// attributes of a GSI in fields of its own without declaring the GSI
	// here. Declare it with the keys as the entity builds them. The
	// generated puts then write them, and the entity no longer needs the
	// fields. [val.FromField] keeps a field as the key.
	Secondary []SecondaryIndex

	// Discriminator, when set, marks the items of this entity with an
	// attribute, so that they can be told apart from other entities whose
	// keys can look the same. See [Discriminator].
	Discriminator *Discriminator

	// AllowAmbiguousKeys acknowledges that the typed reads of this entity
	// can come across the items of another entity in the same table or
	// index, and that nothing tells them apart: their keys can coincide, or
	// a query of one of this entity's partitions reads sort keys the other
	// entity's items can have. The code generator fails on that unless the
	// entity has a [Discriminator] or sets this.
	//
	// With it, typed reads of this entity decode whatever item they find:
	// a query of a partition may return another entity's items as this
	// one, as far as they decode.
	//
	// It does not cover two entities with the same discriminator: the code
	// generator fails on those whenever their keys meet.
	AllowAmbiguousKeys bool

	// TagKey is the struct tag that names the attributes of the entity's
	// fields, such as "json". The default is "dynamodbav". The code
	// generator reads it to find the fields of key patterns, and the SDK
	// encodes and decodes the entity with it.
	TagKey string
}

// DefaultTagKey is the struct tag used when an index sets no TagKey: the
// one the AWS SDK reads by default.
const DefaultTagKey = "dynamodbav"

// EffectiveTagKey returns TagKey, or [DefaultTagKey] when it is empty.
func (pi *PrimaryIndex[E]) EffectiveTagKey() string {
	if pi.TagKey == "" {
		return DefaultTagKey
	}
	return pi.TagKey
}

// TableName returns the table name.
func (pi *PrimaryIndex[E]) TableName() string {
	return pi.Table.Name
}

// Validate checks that the PrimaryIndex is properly configured.
func (pi *PrimaryIndex[E]) Validate() error {
	if pi.Table.Name == "" {
		return fmt.Errorf("table name is required")
	}
	if pi.PartitionKey.IsZero() {
		return fmt.Errorf("partition key format is required")
	}

	if pi.Discriminator != nil {
		if err := pi.Discriminator.Validate(); err != nil {
			return err
		}
		if pi.isKeyAttribute(pi.Discriminator.Path()[0]) {
			return fmt.Errorf("discriminator attribute %q is a key attribute", pi.Discriminator.Attribute)
		}
		if pi.Discriminator.Path()[0] == pi.Table.TimeToLiveKey {
			return fmt.Errorf("discriminator attribute %q is the table's TTL attribute", pi.Discriminator.Attribute)
		}
	}

	for _, gsi := range pi.Secondary {
		if err := gsi.Validate(); err != nil {
			return fmt.Errorf("GSI %q: %w", gsi.Name(), err)
		}
	}

	return nil
}

// isKeyAttribute reports whether name is a key attribute of the table or of
// one of its GSIs.
func (pi *PrimaryIndex[E]) isKeyAttribute(name string) bool {
	defs := []table.PrimaryKeyDefinition{pi.Table.KeyDefinitions}
	for _, gsi := range pi.Table.GSIs {
		defs = append(defs, gsi.KeyDefinitions)
	}
	for _, si := range pi.Secondary {
		defs = append(defs, si.GSI.KeyDefinitions)
	}
	for _, d := range defs {
		if d.PartitionKey.Name == name || (d.SortKey.Name != "" && d.SortKey.Name == name) {
			return true
		}
	}
	return false
}

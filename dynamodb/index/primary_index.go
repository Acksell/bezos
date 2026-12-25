package index

import (
	"fmt"

	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// PrimaryIndex represents the main table index with its key formats and associated GSIs.
// The type parameter E is the entity type, used by code generators for type inference.
//
// Example:
//
//	var UsersIndex = index.PrimaryIndex[User]{
//	    Table:        UsersTable,
//	    PartitionKey: keyfmt.String("USER#{id}"),
//	    SortKey:      keyfmt.String("PROFILE").Ptr(),
//	}
type PrimaryIndex[E any] struct {
	// Table is the underlying table definition (contains key definitions)
	Table table.TableDefinition
	// PartitionKey is the value definition for the partition key
	PartitionKey keyfmt.ValDef
	// SortKey is the value definition for the sort key (nil if no sort key)
	SortKey *keyfmt.ValDef
	// Secondary are the Global Secondary Indexes (GSIs) of the table that
	// the items of this entity are in, with the keys they have there.
	//
	// DynamoDB puts every item that has the key attributes of a GSI in
	// that GSI. The code generator fails on an entity that stores the key
	// attributes of a GSI in fields of its own without declaring the GSI
	// here. Declare it with the keys as the entity builds them. The
	// generated puts then write those keys, so the struct no longer needs
	// fields for them. [keyfmt.FromField] keeps a field as the key.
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
		if err := pi.checkGSIOfTable(gsi.GSI); err != nil {
			return err
		}
	}

	return nil
}

// checkGSIOfTable checks that g is one of the GSIs of the table: a secondary
// index of another GSI would write and query key attributes that the table
// does not index.
func (pi *PrimaryIndex[E]) checkGSIOfTable(g table.GSIDefinition) error {
	for _, of := range pi.Table.GSIs {
		if of.Name != g.Name {
			continue
		}
		if of.KeyDefinitions != g.KeyDefinitions {
			return fmt.Errorf("GSI %q: the secondary index has the key attributes %s, but the GSI of that name on table %q has %s",
				g.Name, keyAttributes(g.KeyDefinitions), pi.Table.Name, keyAttributes(of.KeyDefinitions))
		}
		return nil
	}
	return fmt.Errorf("GSI %q: table %q has no GSI of that name; a secondary index must use one of the GSIs of its table",
		g.Name, pi.Table.Name)
}

// keyAttributes describes the key attributes of d, such as "gsi1pk (S)
// and gsi1sk (S)".
func keyAttributes(d table.PrimaryKeyDefinition) string {
	s := fmt.Sprintf("%s (%s)", d.PartitionKey.Name, d.PartitionKey.Kind)
	if d.SortKey.Name != "" {
		s += fmt.Sprintf(" and %s (%s)", d.SortKey.Name, d.SortKey.Kind)
	}
	return s
}

// isKeyAttribute reports whether name is a key attribute of the table or of
// one of its GSIs.
func (pi *PrimaryIndex[E]) isKeyAttribute(name string) bool {
	defs := []table.PrimaryKeyDefinition{pi.Table.KeyDefinitions}
	for _, gsi := range pi.Table.GSIs {
		defs = append(defs, gsi.KeyDefinitions)
	}
	for _, d := range defs {
		if d.PartitionKey.Name == name || (d.SortKey.Name != "" && d.SortKey.Name == name) {
			return true
		}
	}
	return false
}

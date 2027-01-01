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
		if err := pi.checkSecondaryKeys(gsi); err != nil {
			return err
		}
	}

	return nil
}

// SecondaryKeys returns how this entity builds the partition key and the
// sort key of the GSI of si. A key of the GSI that is a key attribute of
// the table is built as PartitionKey or SortKey says. Any other key is
// built as si says.
func (pi *PrimaryIndex[E]) SecondaryKeys(si SecondaryIndex) (partition keyfmt.ValDef, sort *keyfmt.ValDef) {
	partition, sort = si.Partition, si.Sort
	if of, _, ok := pi.tableKey(si.GSI.KeyDefinitions.PartitionKey.Name); ok {
		partition = keyfmt.ValDef{}
		if of != nil {
			partition = *of
		}
	}
	if of, _, ok := pi.tableKey(si.GSI.KeyDefinitions.SortKey.Name); ok {
		sort = of
	}
	return partition, sort
}

// tableKey reports whether attribute is a key attribute of the table. If
// it is, tableKey returns the pattern of the PrimaryIndex for it, and the
// field of the PrimaryIndex that holds the pattern.
func (pi *PrimaryIndex[E]) tableKey(attribute string) (pattern *keyfmt.ValDef, field string, ok bool) {
	keys := pi.Table.KeyDefinitions
	switch {
	case attribute == "":
		return nil, "", false
	case attribute == keys.PartitionKey.Name:
		return &pi.PartitionKey, "PartitionKey", true
	case attribute == keys.SortKey.Name:
		return pi.SortKey, "SortKey", true
	}
	return nil, "", false
}

// checkSecondaryKeys checks the patterns of si: one for each key of the
// GSI that is not a key attribute of the table, and none for a key that
// is.
func (pi *PrimaryIndex[E]) checkSecondaryKeys(si SecondaryIndex) error {
	keys := si.GSI.KeyDefinitions
	if err := pi.checkSharedKey(si, keys.PartitionKey.Name, "partition key", "Partition", si.Partition.HasValueSource()); err != nil {
		return err
	}
	if err := pi.checkSharedKey(si, keys.SortKey.Name, "sort key", "Sort", si.Sort != nil && si.Sort.HasValueSource()); err != nil {
		return err
	}
	partition, sort := pi.SecondaryKeys(si)
	if !partition.HasValueSource() {
		if _, field, ok := pi.tableKey(keys.PartitionKey.Name); ok {
			return fmt.Errorf("GSI %q uses the table's sort key %q as its partition key, and the PrimaryIndex does not say how %q is built. Set %s on the PrimaryIndex.",
				si.Name(), keys.PartitionKey.Name, keys.PartitionKey.Name, field)
		}
		return fmt.Errorf("GSI %q: partition key value source (String, FromField, Number, or Bytes) is required for GSI %q", si.Name(), si.Name())
	}
	// A put writes every key of the GSI, so it needs the sort key too.
	if keys.SortKey.Name != "" && (sort == nil || !sort.HasValueSource()) {
		if _, field, ok := pi.tableKey(keys.SortKey.Name); ok {
			return fmt.Errorf("GSI %q uses the table's sort key %q as its sort key, and the PrimaryIndex does not say how %q is built. Set %s on the PrimaryIndex.",
				si.Name(), keys.SortKey.Name, keys.SortKey.Name, field)
		}
		return fmt.Errorf("GSI %q has the sort key %q, and its SecondaryIndex does not say how %q is built. Set Sort on the SecondaryIndex.",
			si.Name(), keys.SortKey.Name, keys.SortKey.Name)
	}
	return nil
}

// checkSharedKey fails when si gives a pattern for a key of its GSI that
// is a key attribute of the table. attribute is the name of the key, role
// is "partition key" or "sort key", and field is the field of si that
// holds the pattern.
func (pi *PrimaryIndex[E]) checkSharedKey(si SecondaryIndex, attribute, role, field string, hasPattern bool) error {
	_, tableField, ok := pi.tableKey(attribute)
	if !ok || !hasPattern {
		return nil
	}
	tableRole := "partition key"
	if tableField == "SortKey" {
		tableRole = "sort key"
	}
	return fmt.Errorf("GSI %q uses the table's %s %q as its %s.\nThe PrimaryIndex already says how %q is built, in %s. Remove %s from the GSI.",
		si.Name(), tableRole, attribute, role, attribute, tableField, field)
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

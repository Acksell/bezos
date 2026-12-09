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
	// Secondary are the Global Secondary Indexes associated with this table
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
func (pi *PrimaryIndex[E]) SecondaryKeys(si SecondaryIndex) (partition val.ValDef, sort *val.ValDef) {
	partition, sort = si.Partition, si.Sort
	if of, _, ok := pi.tableKey(si.GSI.KeyDefinitions.PartitionKey.Name); ok {
		partition = val.ValDef{}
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
func (pi *PrimaryIndex[E]) tableKey(attribute string) (pattern *val.ValDef, field string, ok bool) {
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
	if partition, _ := pi.SecondaryKeys(si); !partition.HasValueSource() {
		if _, field, ok := pi.tableKey(keys.PartitionKey.Name); ok {
			return fmt.Errorf("GSI %q uses the table's sort key %q as its partition key, and the PrimaryIndex does not say how %q is built. Set %s on the PrimaryIndex.",
				si.Name(), keys.PartitionKey.Name, keys.PartitionKey.Name, field)
		}
		return fmt.Errorf("GSI %q: partition key value source (Fmt, FromField, or Const) is required for GSI %q", si.Name(), si.Name())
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

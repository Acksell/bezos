package index

import (
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

// Primary declares the PrimaryIndex of the entity E on a table: the value
// of its partition key, then the value of its sort key.
//
//	var _ = indices.Add(index.Primary[User](UserTable,
//		val.Fmt("USER#{id}"),
//		val.Fmt("PROFILE"),
//	))
//
// A key value must have the type of its key attribute in the table. The
// compiler checks that: val.Fmt gives a string, so it does not compile as
// the value of a number key attribute. A value copied from a field with
// val.FromField is checked by ddb gen, which knows the type of the field.
//
// An index on a table with no sort key takes val.NoSortKey as its sort key.
func Primary[E any, PK, SK any, P val.For[PK], S val.For[SK]](t table.Table[PK, SK], partitionKey P, sortKey S) PrimaryIndex[E] {
	return PrimaryIndex[E]{
		Table:        t.TableDefinition,
		PartitionKey: partitionKey.Def(),
		SortKey:      optional(sortKey.Def()),
	}
}

// Secondary declares how an entity writes the keys of a GSI of its table:
// the value of the partition key of the GSI, then the value of its sort
// key. Add it to the PrimaryIndex of the entity with
// [PrimaryIndex.WithGSIs].
//
// The key values are checked as those of [Primary] are.
func Secondary[PK, SK any, P val.For[PK], S val.For[SK]](gsi table.GSI[PK, SK], partitionKey P, sortKey S) SecondaryIndex {
	return SecondaryIndex{
		GSI:       gsi.GSIDefinition,
		Partition: partitionKey.Def(),
		Sort:      optional(sortKey.Def()),
	}
}

// optional is a pointer to vd, or nil when vd is val.NoSortKey.
func optional(vd val.ValDef) *val.ValDef {
	if vd.IsZero() {
		return nil
	}
	return &vd
}

// WithGSIs returns the index with the secondary indexes added: the GSIs of
// the table that the entity writes keys for.
func (pi PrimaryIndex[E]) WithGSIs(gsis ...SecondaryIndex) PrimaryIndex[E] {
	all := make([]SecondaryIndex, 0, len(pi.Secondary)+len(gsis))
	pi.Secondary = append(append(all, pi.Secondary...), gsis...)
	return pi
}

// WithDiscriminator returns the index with a [Discriminator]: the items of
// the entity have the attribute with the value equals.
func (pi PrimaryIndex[E]) WithDiscriminator(attribute string, equals any) PrimaryIndex[E] {
	pi.Discriminator = &Discriminator{Attribute: attribute, Equals: equals}
	return pi
}

// WithAllowAmbiguousKeys returns the index with AllowAmbiguousKeys set; see
// that field.
func (pi PrimaryIndex[E]) WithAllowAmbiguousKeys() PrimaryIndex[E] {
	pi.AllowAmbiguousKeys = true
	return pi
}

// WithStructTagKey returns the index with TagKey set: the struct tag that
// names the attributes of the entity's fields, such as "json".
func (pi PrimaryIndex[E]) WithStructTagKey(tagKey string) PrimaryIndex[E] {
	pi.TagKey = tagKey
	return pi
}

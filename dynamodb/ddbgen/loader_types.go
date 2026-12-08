package ddbgen

import (
	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/val"
)

// =============================================================================
// Index info types (used by code generation)
// =============================================================================

// indexInfo holds the data extracted from a PrimaryIndex variable.
// Used by code generation to build type-safe accessor functions.
type indexInfo struct {
	VarName      string
	EntityType   string
	TableName    string
	PKDefName    string
	SKDefName    string
	PartitionKey val.ValDef
	SortKey      *val.ValDef
	GSIs         []gsiInfo
	IsVersioned  bool
	Fields       []fieldInfo

	Discriminator *index.Discriminator
	// DiscriminatorSet is the Go statement that sets the entity's field for
	// the discriminator; see discriminatorSetter.
	DiscriminatorSet   string
	AllowAmbiguousKeys bool
	// TagKey is the index's TagKey as written, empty for the default.
	TagKey string
	// FieldTag is the struct tag the fields were read with.
	FieldTag string
}

// gsiInfo holds GSI data extracted from a SecondaryIndex.
type gsiInfo struct {
	Name      string
	Index     int
	PKDef     string
	PKPattern val.ValDef
	SKDef     string
	SKPattern *val.ValDef
}

// fieldInfo holds metadata about an entity struct field.
type fieldInfo struct {
	Name string
	Tag  string
	Type string
}

// =============================================================================
// Code generation types (template-ready data)
// =============================================================================

// indexData is the template-ready data for one index, transformed from indexInfo.
type indexData struct {
	Name         string
	IndexVarName string
	EntityType   string
	PartitionKey keyData
	SortKey      *keyData
	HasSortKey   bool
	GSIs         []gsiData
	IsVersioned  bool

	// Discriminator is the discriminator the index declares, or nil. The
	// generated puts set it and the generated queries filter on it.
	Discriminator *index.Discriminator
	// DiscriminatorSet is the Go statement that sets it on the entity, with
	// discriminatorRoot for the entity variable.
	DiscriminatorSet string
	// AllowAmbiguousKeys is set when the index accepts that its typed reads
	// may return the items of other entities.
	AllowAmbiguousKeys bool

	// HasTagKey is true when the index sets a TagKey, which the generated
	// reads and writes then pass to the SDK.
	HasTagKey bool
}

// decodeTable is one table of the generated DecodeEntity.
type decodeTable struct {
	// Entities are the entities stored in the table, in the order
	// DecodeEntity tries them: the ones with a discriminator first, since
	// their discriminator tells their items from the items of the others.
	Entities []string
	// Ambiguous are the pairs of entities whose keys can coincide while
	// neither has a discriminator. An item that fits both cannot be told
	// to be one of them.
	Ambiguous [][2]string
}

// HasDiscriminator is true when the index declares a discriminator.
func (d indexData) HasDiscriminator() bool { return d.Discriminator != nil }

// HasEntity returns true if an entity type is associated with this index.
func (d indexData) HasEntity() bool { return d.EntityType != "" }

// keyData is the template-ready data for one key (partition or sort).
type keyData struct {
	Params           []paramData
	FormatExpr       string
	EntityFormatExpr string
	IsConstant       bool
	LiteralPrefix    string
	FieldRefNames    []string
	UsesFmt          bool
	UsesStrconv      bool
	UsesTime         bool
}

// paramData is one parameter in a key function signature.
type paramData struct {
	Name       string
	Type       string
	FieldType  string
	Formats    []string
	PrintfSpec string
}

// gsiData is the template-ready GSI data.
type gsiData struct {
	Name         string
	Index        int
	PartitionKey keyData
	SortKey      *keyData
	HasSortKey   bool
}

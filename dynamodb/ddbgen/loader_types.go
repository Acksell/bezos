package ddbgen

import (
	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

// =============================================================================
// Index info types (used by code generation)
// =============================================================================

// indexInfo holds the data extracted from a PrimaryIndex variable.
// Used by code generation to build type-safe accessor functions.
type indexInfo struct {
	VarName    string
	EntityType string
	// Table is the table definition of the index; TableName is its name.
	Table        table.TableDefinition
	TableName    string
	PKDefName    string
	SKDefName    string
	PartitionKey keyfmt.ValDef
	SortKey      *keyfmt.ValDef
	GSIs         []gsiInfo
	// UndeclaredGSIs are the GSIs of the table that the entity's items are
	// in although the index does not declare them; see undeclaredGSI.
	UndeclaredGSIs []undeclaredGSI
	IsVersioned    bool
	Fields         []fieldInfo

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
	Name  string
	Index int
	// Keys are the key attributes of the GSI, as the table defines them.
	Keys      table.PrimaryKeyDefinition
	PKPattern keyfmt.ValDef
	SKPattern *keyfmt.ValDef
}

// undeclaredGSI is a GSI of an entity's table that the entity's index does
// not declare in Secondary, while the entity's items have the GSI's key
// attributes: in fields of the entity's own, or as key attributes of the
// table. DynamoDB puts every item that has the key attributes of a GSI in
// that GSI, so the entity's items are in it.
type undeclaredGSI struct {
	Name string
	// Attributes are the key attributes of the GSI: its partition key and,
	// when it has one, its sort key.
	Attributes []string
	// Field is a key attribute of the GSI that the entity stores in a field
	// of its own.
	Field string
}

// fieldInfo holds metadata about an entity struct field.
type fieldInfo struct {
	Name string
	Tag  string
	Type string
	// Kind is the type of key attribute that holds the value of the field
	// as it is: a string (S), a number (N) or binary data (B). It is empty
	// for a field of any other type, such as a time or a pointer.
	Kind table.KeyKind
	// AsString is set for a field that is tagged ",string": the SDK stores
	// its number as a string.
	AsString bool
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
	// Discriminated are the entities of the table with a discriminator.
	// DecodeEntity tries them first: an item that holds the discriminator
	// of one is that entity, whatever else its key fits.
	Discriminated []string
	// Ambiguous are the pairs of entities whose keys can coincide while
	// neither has a discriminator. An item that fits both cannot be told
	// to be one of them.
	Ambiguous [][2]string
	// Plain are the entities of the table without a discriminator.
	Plain []string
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
	// parts are the pieces the key is built from, in order. It is nil for
	// a constant key.
	parts []keyPart
	// asIs is true when the key is the value of its one field as it is, and
	// not text built from it. The key of a number or binary key attribute
	// that is copied from a field is.
	asIs        bool
	UsesFmt     bool
	UsesStrconv bool
	UsesTime    bool
}

// keyPart is one piece of a key that is built from fields: literal text,
// or the value of a field.
type keyPart struct {
	literal string
	// spec is the field reference of the pattern, nil for literal text.
	spec *keyfmt.SpecPart
	// param is the index of the field's param in keyData.Params.
	param int
}

// paramData is one parameter in a key function signature.
type paramData struct {
	Name string
	Type string
	// Field is the name of the entity's Go field the param stands for.
	Field      string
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

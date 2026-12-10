package table

// String, Number and Binary are the types a key attribute can have: S, N
// and B in DynamoDB. NoSort is the type of the sort key of a table or GSI
// that has none.
//
// They are only type arguments, such as in Table[String, Number]. Go infers
// them, so they are not written out. The compiler names them in its error
// when a key value does not have the type of its key attribute.
type (
	String struct{}
	Number struct{}
	Binary struct{}
	NoSort struct{}
)

// Key is a key attribute of the type K.
type Key[K any] struct {
	KeyDef
}

// StringKey is a key attribute that holds a string.
func StringKey(name string) Key[String] {
	return Key[String]{KeyDef{Name: name, Kind: KeyKindS}}
}

// NumberKey is a key attribute that holds a number.
func NumberKey(name string) Key[Number] {
	return Key[Number]{KeyDef{Name: name, Kind: KeyKindN}}
}

// BinaryKey is a key attribute that holds binary data.
func BinaryKey(name string) Key[Binary] {
	return Key[Binary]{KeyDef{Name: name, Kind: KeyKindB}}
}

// NoSortKey is the sort key of a table or GSI that has none.
var NoSortKey = Key[NoSort]{}

// Table is a table whose partition key has the type PK and whose sort key
// has the type SK. Create one with [New].
//
// It holds a [TableDefinition], which is what the SDK takes:
//
//	query := ddbsdk.PartitionQuery(UserTable.TableDefinition, "USER#1")
type Table[PK, SK any] struct {
	TableDefinition
}

// New defines a table by its name and key attributes:
//
//	var UserTable = table.New("users", table.StringKey("pk"), table.StringKey("sk"))
//
// A table with no sort key takes [NoSortKey]:
//
//	var FeedTable = table.New("feed", table.StringKey("pk"), table.NoSortKey)
func New[PK, SK any](name string, partitionKey Key[PK], sortKey Key[SK]) Table[PK, SK] {
	return Table[PK, SK]{TableDefinition{
		Name: name,
		KeyDefinitions: PrimaryKeyDefinition{
			PartitionKey: partitionKey.KeyDef,
			SortKey:      sortKey.KeyDef,
		},
	}}
}

// GSI is a global secondary index whose partition key has the type PK and
// whose sort key has the type SK. Create one with [NewGSI].
type GSI[PK, SK any] struct {
	GSIDefinition
}

// NewGSI defines a GSI by its name and key attributes. Add it to its table
// with [Table.WithGSIs]:
//
//	var ByEmail = table.NewGSI("ByEmail", table.StringKey("gsi1pk"), table.StringKey("gsi1sk"))
//
//	var UserTable = table.New("users", table.StringKey("pk"), table.StringKey("sk")).
//		WithGSIs(ByEmail)
func NewGSI[PK, SK any](name string, partitionKey Key[PK], sortKey Key[SK]) GSI[PK, SK] {
	return GSI[PK, SK]{GSIDefinition{
		Name: name,
		KeyDefinitions: PrimaryKeyDefinition{
			PartitionKey: partitionKey.KeyDef,
			SortKey:      sortKey.KeyDef,
		},
	}}
}

// AnyGSI is a [GSI] with keys of any types, or a [GSIDefinition].
type AnyGSI interface {
	Definition() GSIDefinition
}

// Definition returns g. With it a GSIDefinition and a [GSI] are both an
// [AnyGSI].
func (g GSIDefinition) Definition() GSIDefinition { return g }

// AnyTable is a [Table] with keys of any types, or a [TableDefinition].
type AnyTable interface {
	Definition() TableDefinition
}

// Definition returns t. With it a TableDefinition and a [Table] are both an
// [AnyTable].
func (t TableDefinition) Definition() TableDefinition { return t }

// WithGSIs returns the table with the GSIs added.
func (t Table[PK, SK]) WithGSIs(gsis ...AnyGSI) Table[PK, SK] {
	all := make([]GSIDefinition, 0, len(t.GSIs)+len(gsis))
	all = append(all, t.GSIs...)
	for _, g := range gsis {
		all = append(all, g.Definition())
	}
	t.GSIs = all
	return t
}

// WithTimeToLiveKey returns the table with name as its TTL attribute.
func (t Table[PK, SK]) WithTimeToLiveKey(name string) Table[PK, SK] {
	t.TimeToLiveKey = name
	return t
}

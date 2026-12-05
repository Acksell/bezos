package ddbstore

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The store keeps its own minimal view of a table's key schema. It is built
// from the AWS SDK's CreateTableInput, so the public surface of this package
// is expressed purely in AWS SDK types.

// keyKind is the DynamoDB scalar type of a key attribute (S, N or B).
type keyKind = types.ScalarAttributeType

const (
	keyKindS = types.ScalarAttributeTypeS
	keyKindN = types.ScalarAttributeTypeN
	keyKindB = types.ScalarAttributeTypeB
)

type keyDef struct {
	Name string
	Kind keyKind
}

// keySchema describes the partition key and optional sort key of a table or
// index. A zero SortKey (empty Name) means there is no sort key.
type keySchema struct {
	PartitionKey keyDef
	SortKey      keyDef
}

type keyValues struct {
	PartitionKey any
	SortKey      any
}

// primaryKey is the key of one item, in a table or in an index.
type primaryKey struct {
	Definition keySchema
	Values     keyValues
}

type tableDefinition struct {
	Name           string
	KeyDefinitions keySchema
	GSIs           []gsiDefinition
}

type gsiDefinition struct {
	Name           string
	KeyDefinitions keySchema
}

func (t tableDefinition) ExtractPrimaryKey(doc map[string]types.AttributeValue) (primaryKey, error) {
	return t.KeyDefinitions.ExtractPrimaryKey(doc)
}

func (g gsiDefinition) ExtractPrimaryKey(doc map[string]types.AttributeValue) (primaryKey, error) {
	return g.KeyDefinitions.ExtractPrimaryKey(doc)
}

// ExtractPrimaryKey extracts the key values from a document and checks that
// their types match the key schema.
func (k keySchema) ExtractPrimaryKey(doc map[string]types.AttributeValue) (primaryKey, error) {
	part, ok := doc[k.PartitionKey.Name]
	if !ok {
		return primaryKey{}, fmt.Errorf("partition key %q not found", k.PartitionKey.Name)
	}
	if err := attributeMatchesKind(k.PartitionKey.Kind, part); err != nil {
		return primaryKey{}, fmt.Errorf("document key %q kind does not match definition: %w", k.PartitionKey.Name, err)
	}
	pk := primaryKey{
		Definition: k,
		Values:     keyValues{PartitionKey: keyValueFromAV(part)},
	}
	if k.SortKey.Name == "" {
		return pk, nil
	}
	sort, ok := doc[k.SortKey.Name]
	if !ok {
		return primaryKey{}, fmt.Errorf("sort key %q not found on document", k.SortKey.Name)
	}
	if err := attributeMatchesKind(k.SortKey.Kind, sort); err != nil {
		return primaryKey{}, fmt.Errorf("sort key %q kind does not match definition: %w", k.SortKey.Name, err)
	}
	pk.Values.SortKey = keyValueFromAV(sort)
	return pk, nil
}

func attributeMatchesKind(want keyKind, v types.AttributeValue) error {
	var got keyKind
	switch v.(type) {
	case *types.AttributeValueMemberS:
		got = keyKindS
	case *types.AttributeValueMemberN:
		got = keyKindN
	case *types.AttributeValueMemberB:
		got = keyKindB
	default:
		return fmt.Errorf("unexpected key attribute type %T", v)
	}
	if got != want {
		return fmt.Errorf("got key type %q want %q", got, want)
	}
	return nil
}

// keyValueFromAV must only be called after attributeMatchesKind succeeded.
func keyValueFromAV(av types.AttributeValue) any {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		return v.Value
	case *types.AttributeValueMemberN:
		return v.Value
	case *types.AttributeValueMemberB:
		return v.Value
	default:
		panic(fmt.Sprintf("unsupported attribute value %T for dynamodb keys", v))
	}
}

// newTableSchema builds the store's view of a table from a CreateTableInput.
func newTableSchema(params *dynamodb.CreateTableInput) (*tableSchema, error) {
	if params == nil {
		return nil, fmt.Errorf("params is required")
	}
	if params.TableName == nil || *params.TableName == "" {
		return nil, fmt.Errorf("TableName is required")
	}
	if len(params.KeySchema) == 0 {
		return nil, fmt.Errorf("KeySchema is required")
	}
	if len(params.AttributeDefinitions) == 0 {
		return nil, fmt.Errorf("AttributeDefinitions is required")
	}

	// Build attribute type lookup from AttributeDefinitions.
	attrTypes := make(map[string]keyKind, len(params.AttributeDefinitions))
	for _, ad := range params.AttributeDefinitions {
		if ad.AttributeName == nil {
			continue
		}
		switch ad.AttributeType {
		case keyKindS, keyKindN, keyKindB:
		default:
			return nil, fmt.Errorf("unsupported attribute type: %s", ad.AttributeType)
		}
		if prev, ok := attrTypes[*ad.AttributeName]; ok && prev != ad.AttributeType {
			return nil, fmt.Errorf("attribute %q is defined with conflicting types %s and %s", *ad.AttributeName, prev, ad.AttributeType)
		}
		attrTypes[*ad.AttributeName] = ad.AttributeType
	}

	keyDefs, err := parseKeySchema(params.KeySchema, attrTypes)
	if err != nil {
		return nil, err
	}

	def := tableDefinition{
		Name:           *params.TableName,
		KeyDefinitions: keyDefs,
	}
	schema := &tableSchema{
		gsis: make(map[string]*gsiSchema),
	}
	for _, gsi := range params.GlobalSecondaryIndexes {
		if gsi.IndexName == nil {
			continue
		}
		if _, exists := schema.gsis[*gsi.IndexName]; exists {
			return nil, fmt.Errorf("duplicate index name: %s", *gsi.IndexName)
		}
		gsiKeyDefs, err := parseKeySchema(gsi.KeySchema, attrTypes)
		if err != nil {
			return nil, fmt.Errorf("GSI %s: %w", *gsi.IndexName, err)
		}
		gsiDef := gsiDefinition{
			Name:           *gsi.IndexName,
			KeyDefinitions: gsiKeyDefs,
		}
		def.GSIs = append(def.GSIs, gsiDef)
		schema.gsis[gsiDef.Name] = &gsiSchema{
			tableName:  def.Name,
			definition: gsiDef,
		}
	}
	schema.definition = def
	return schema, nil
}

// parseKeySchema converts AWS SDK KeySchemaElements into a keySchema.
func parseKeySchema(ks []types.KeySchemaElement, attrTypes map[string]keyKind) (keySchema, error) {
	var def keySchema
	for _, elem := range ks {
		if elem.AttributeName == nil {
			continue
		}
		kind, ok := attrTypes[*elem.AttributeName]
		if !ok {
			return def, fmt.Errorf("attribute %q in KeySchema not found in AttributeDefinitions", *elem.AttributeName)
		}
		switch elem.KeyType {
		case types.KeyTypeHash:
			def.PartitionKey = keyDef{Name: *elem.AttributeName, Kind: kind}
		case types.KeyTypeRange:
			def.SortKey = keyDef{Name: *elem.AttributeName, Kind: kind}
		default:
			return def, fmt.Errorf("unknown key type: %s", elem.KeyType)
		}
	}
	if def.PartitionKey.Name == "" {
		return def, fmt.Errorf("HASH key is required in KeySchema")
	}
	return def, nil
}

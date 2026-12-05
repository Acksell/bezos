package ddbstore

import (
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

// attributes returns the key attributes in key order: the partition key,
// then the sort key if there is one.
func (k keySchema) attributes() []keyDef {
	if k.SortKey.Name == "" {
		return []keyDef{k.PartitionKey}
	}
	return []keyDef{k.PartitionKey, k.SortKey}
}

func (k keySchema) has(attribute string) bool {
	return attribute == k.PartitionKey.Name || (k.SortKey.Name != "" && attribute == k.SortKey.Name)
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

// newTableSchema builds the store's view of a table from a CreateTableInput.
func newTableSchema(params *dynamodb.CreateTableInput) (*tableSchema, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	if params.TableName == nil || *params.TableName == "" {
		return nil, validationErrorf("TableName is required")
	}
	if !validTableName(*params.TableName) {
		return nil, validationErrorf("TableName must be 3 to 255 characters from a-z, A-Z, 0-9, '_', '-' and '.': %q", *params.TableName)
	}
	if len(params.KeySchema) == 0 {
		return nil, validationErrorf("KeySchema is required")
	}
	if len(params.AttributeDefinitions) == 0 {
		return nil, validationErrorf("AttributeDefinitions is required")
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
			return nil, validationErrorf("unsupported attribute type: %s", ad.AttributeType)
		}
		if prev, ok := attrTypes[*ad.AttributeName]; ok && prev != ad.AttributeType {
			return nil, validationErrorf("attribute %q is defined with conflicting types %s and %s", *ad.AttributeName, prev, ad.AttributeType)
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
		if !validTableName(*gsi.IndexName) {
			return nil, validationErrorf("IndexName must be 3 to 255 characters from a-z, A-Z, 0-9, '_', '-' and '.': %q", *gsi.IndexName)
		}
		if _, exists := schema.gsis[*gsi.IndexName]; exists {
			return nil, validationErrorf("duplicate index name: %s", *gsi.IndexName)
		}
		gsiKeyDefs, err := parseKeySchema(gsi.KeySchema, attrTypes)
		if err != nil {
			return nil, validationErrorf("GSI %s: %v", *gsi.IndexName, err)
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
			return def, validationErrorf("attribute %q in KeySchema not found in AttributeDefinitions", *elem.AttributeName)
		}
		switch elem.KeyType {
		case types.KeyTypeHash:
			def.PartitionKey = keyDef{Name: *elem.AttributeName, Kind: kind}
		case types.KeyTypeRange:
			def.SortKey = keyDef{Name: *elem.AttributeName, Kind: kind}
		default:
			return def, validationErrorf("unknown key type: %s", elem.KeyType)
		}
	}
	if def.PartitionKey.Name == "" {
		return def, validationErrorf("HASH key is required in KeySchema")
	}
	return def, nil
}

// validTableName reports whether name is allowed as a table or index name.
func validTableName(name string) bool {
	if len(name) < 3 || len(name) > 255 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-', c == '.':
		default:
			return false
		}
	}
	return true
}

package table

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// CreateTableInput returns the AWS SDK request that creates this table.
//
// The same value works against real DynamoDB, DynamoDB Local and any
// in-memory implementation of the DynamoDB API, which makes it the bridge
// between a TableDefinition and whatever backend a test or tool runs against.
//
// The table is created with on-demand billing, and every GSI projects all
// attributes. The definition is translated as it is, without validation:
// mistakes such as two GSIs with the same name are reported by the backend
// when the table is created. TimeToLiveKey is not part of table creation in DynamoDB (it is
// enabled separately with UpdateTimeToLive), so it is not included here.
func (t TableDefinition) CreateTableInput() *dynamodb.CreateTableInput {
	attrs := &attributeDefinitions{seen: make(map[KeyDef]struct{})}

	input := &dynamodb.CreateTableInput{
		TableName:   aws.String(t.Name),
		BillingMode: types.BillingModePayPerRequest,
		KeySchema:   t.KeyDefinitions.keySchema(attrs),
	}
	for _, gsi := range t.GSIs {
		input.GlobalSecondaryIndexes = append(input.GlobalSecondaryIndexes, types.GlobalSecondaryIndex{
			IndexName:  aws.String(gsi.Name),
			KeySchema:  gsi.KeyDefinitions.keySchema(attrs),
			Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
		})
	}
	input.AttributeDefinitions = attrs.defs
	return input
}

// CreateTableInputs converts several table definitions at once.
func CreateTableInputs(defs ...AnyTable) []*dynamodb.CreateTableInput {
	inputs := make([]*dynamodb.CreateTableInput, 0, len(defs))
	for _, def := range defs {
		inputs = append(inputs, def.Definition().CreateTableInput())
	}
	return inputs
}

// attributeDefinitions collects the distinct key attributes of a table and
// its indexes, in the order they are first seen.
//
// An attribute is identified by its name and kind together. If a definition
// uses one name with two different kinds, both are emitted, so the invalid
// request is rejected by the backend instead of one kind silently winning.
type attributeDefinitions struct {
	seen map[KeyDef]struct{}
	defs []types.AttributeDefinition
}

func (a *attributeDefinitions) add(k KeyDef) {
	if _, ok := a.seen[k]; ok {
		return
	}
	a.seen[k] = struct{}{}
	a.defs = append(a.defs, types.AttributeDefinition{
		AttributeName: aws.String(k.Name),
		AttributeType: types.ScalarAttributeType(k.Kind),
	})
}

func (k PrimaryKeyDefinition) keySchema(attrs *attributeDefinitions) []types.KeySchemaElement {
	attrs.add(k.PartitionKey)
	schema := []types.KeySchemaElement{
		{AttributeName: aws.String(k.PartitionKey.Name), KeyType: types.KeyTypeHash},
	}
	if k.SortKey.Name != "" {
		attrs.add(k.SortKey)
		schema = append(schema, types.KeySchemaElement{
			AttributeName: aws.String(k.SortKey.Name), KeyType: types.KeyTypeRange,
		})
	}
	return schema
}

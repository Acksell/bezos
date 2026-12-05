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
// attributes. TimeToLiveKey is not part of table creation in DynamoDB (it is
// enabled separately with UpdateTimeToLive), so it is not included here.
func (t TableDefinition) CreateTableInput() *dynamodb.CreateTableInput {
	attrs := &attributeDefinitions{seen: make(map[string]struct{})}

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
func CreateTableInputs(defs ...TableDefinition) []*dynamodb.CreateTableInput {
	inputs := make([]*dynamodb.CreateTableInput, 0, len(defs))
	for _, def := range defs {
		inputs = append(inputs, def.CreateTableInput())
	}
	return inputs
}

// attributeDefinitions collects the distinct key attributes of a table and
// its indexes, in the order they are first seen.
type attributeDefinitions struct {
	seen map[string]struct{}
	defs []types.AttributeDefinition
}

func (a *attributeDefinitions) add(k KeyDef) {
	if _, ok := a.seen[k.Name]; ok {
		return
	}
	a.seen[k.Name] = struct{}{}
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

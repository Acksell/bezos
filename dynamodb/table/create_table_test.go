package table

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func TestCreateTableInput(t *testing.T) {
	def := TableDefinition{
		Name: "orders",
		KeyDefinitions: PrimaryKeyDefinition{
			PartitionKey: KeyDef{Name: "pk", Kind: KeyKindS},
			SortKey:      KeyDef{Name: "sk", Kind: KeyKindN},
		},
		GSIs: []GSIDefinition{
			{
				Name: "by-email",
				KeyDefinitions: PrimaryKeyDefinition{
					PartitionKey: KeyDef{Name: "email", Kind: KeyKindS},
					// Reuses the table's partition key as the index sort key.
					SortKey: KeyDef{Name: "pk", Kind: KeyKindS},
				},
			},
			{
				Name: "by-blob",
				KeyDefinitions: PrimaryKeyDefinition{
					PartitionKey: KeyDef{Name: "blob", Kind: KeyKindB},
				},
			},
		},
	}

	in := def.CreateTableInput()

	require.Equal(t, "orders", *in.TableName)
	require.Equal(t, types.BillingModePayPerRequest, in.BillingMode)
	require.Equal(t, []types.KeySchemaElement{
		{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
		{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
	}, in.KeySchema)

	// Each key attribute is declared exactly once, even when shared.
	require.Equal(t, []types.AttributeDefinition{
		{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
		{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeN},
		{AttributeName: aws.String("email"), AttributeType: types.ScalarAttributeTypeS},
		{AttributeName: aws.String("blob"), AttributeType: types.ScalarAttributeTypeB},
	}, in.AttributeDefinitions)

	require.Len(t, in.GlobalSecondaryIndexes, 2)
	require.Equal(t, "by-email", *in.GlobalSecondaryIndexes[0].IndexName)
	require.Equal(t, []types.KeySchemaElement{
		{AttributeName: aws.String("email"), KeyType: types.KeyTypeHash},
		{AttributeName: aws.String("pk"), KeyType: types.KeyTypeRange},
	}, in.GlobalSecondaryIndexes[0].KeySchema)
	require.Equal(t, types.ProjectionTypeAll, in.GlobalSecondaryIndexes[0].Projection.ProjectionType)
	require.Equal(t, []types.KeySchemaElement{
		{AttributeName: aws.String("blob"), KeyType: types.KeyTypeHash},
	}, in.GlobalSecondaryIndexes[1].KeySchema)
}

func TestCreateTableInput_NoGSIs(t *testing.T) {
	def := TableDefinition{
		Name:           "simple",
		KeyDefinitions: PrimaryKeyDefinition{PartitionKey: KeyDef{Name: "id", Kind: KeyKindS}},
	}
	in := def.CreateTableInput()
	require.Empty(t, in.GlobalSecondaryIndexes)
	require.Len(t, in.KeySchema, 1)
	require.Len(t, in.AttributeDefinitions, 1)
}

// A key name declared with two kinds is a mistake in the definition. Both
// declarations must reach the backend so that it can reject the request,
// rather than one of them silently winning.
func TestCreateTableInput_ConflictingKeyKindsAreNotHidden(t *testing.T) {
	def := TableDefinition{
		Name:           "conflict",
		KeyDefinitions: PrimaryKeyDefinition{PartitionKey: KeyDef{Name: "pk", Kind: KeyKindS}},
		GSIs: []GSIDefinition{{
			Name:           "gsi",
			KeyDefinitions: PrimaryKeyDefinition{PartitionKey: KeyDef{Name: "pk", Kind: KeyKindN}},
		}},
	}
	require.Equal(t, []types.AttributeDefinition{
		{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
		{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeN},
	}, def.CreateTableInput().AttributeDefinitions)
}

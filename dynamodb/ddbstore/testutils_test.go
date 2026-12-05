package ddbstore

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// The store implements the same method set as the AWS SDK client for the
// operations below, so either can be injected behind one interface.
type dynamoAPI interface {
	BatchGetItem(ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	BatchWriteItem(ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	TransactGetItems(ctx context.Context, params *dynamodb.TransactGetItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
	TransactWriteItems(ctx context.Context, params *dynamodb.TransactWriteItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	Query(ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, params *dynamodb.ScanInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)

	CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
	ListTables(ctx context.Context, params *dynamodb.ListTablesInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ListTablesOutput, error)
	UpdateTable(ctx context.Context, params *dynamodb.UpdateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateTableOutput, error)
	UpdateTimeToLive(ctx context.Context, params *dynamodb.UpdateTimeToLiveInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateTimeToLiveOutput, error)
}

var (
	_ dynamoAPI = (*Store)(nil)
	_ dynamoAPI = (*dynamodb.Client)(nil)
)

// testTable is a table fixture: its name, plus the CreateTableInput a user
// would send to real DynamoDB to create it.
type testTable struct {
	Name  string
	Input *dynamodb.CreateTableInput
}

func stringKey(name string, keyType types.KeyType) types.KeySchemaElement {
	return types.KeySchemaElement{AttributeName: aws.String(name), KeyType: keyType}
}

func attr(name string, typ types.ScalarAttributeType) types.AttributeDefinition {
	return types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
}

// Test table definitions
var singleTableDesign = testTable{
	Name: "test-table",
	Input: &dynamodb.CreateTableInput{
		TableName:   aws.String("test-table"),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			attr("pk", types.ScalarAttributeTypeS),
			attr("sk", types.ScalarAttributeTypeS),
			attr("gsi1pk", types.ScalarAttributeTypeS),
			attr("gsi1sk", types.ScalarAttributeTypeS),
		},
		KeySchema: []types.KeySchemaElement{
			stringKey("pk", types.KeyTypeHash),
			stringKey("sk", types.KeyTypeRange),
		},
		GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
			{
				IndexName: aws.String("gsi1"),
				KeySchema: []types.KeySchemaElement{
					stringKey("gsi1pk", types.KeyTypeHash),
					stringKey("gsi1sk", types.KeyTypeRange),
				},
				Projection: &types.Projection{ProjectionType: types.ProjectionTypeAll},
			},
		},
	},
}

var numericSortKeyTable = testTable{
	Name: "numeric-sk-table",
	Input: &dynamodb.CreateTableInput{
		TableName:   aws.String("numeric-sk-table"),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			attr("pk", types.ScalarAttributeTypeS),
			attr("sk", types.ScalarAttributeTypeN),
		},
		KeySchema: []types.KeySchemaElement{
			stringKey("pk", types.KeyTypeHash),
			stringKey("sk", types.KeyTypeRange),
		},
	},
}

var noSortKeyTable = testTable{
	Name: "no-sk-table",
	Input: &dynamodb.CreateTableInput{
		TableName:   aws.String("no-sk-table"),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			attr("pk", types.ScalarAttributeTypeS),
		},
		KeySchema: []types.KeySchemaElement{
			stringKey("pk", types.KeyTypeHash),
		},
	},
}

func newTestStore(t *testing.T, tables ...testTable) *Store {
	inputs := make([]*dynamodb.CreateTableInput, 0, len(tables))
	for _, tbl := range tables {
		inputs = append(inputs, tbl.Input)
	}
	store, err := New(StoreOptions{InMemory: true}, inputs...)
	require.NoError(t, err)
	t.Cleanup(func() {
		store.Close()
	})
	return store
}

func ptrStr(s string) *string {
	return &s
}

package ddbstore

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func TestStore_DeleteTable(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, singleTableDesign, noSortKeyTable)

	put := func(table string, item map[string]types.AttributeValue) {
		t.Helper()
		_, err := store.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: item})
		require.NoError(t, err)
	}
	indexed := map[string]types.AttributeValue{
		"pk":     &types.AttributeValueMemberS{Value: "p"},
		"sk":     &types.AttributeValueMemberS{Value: "s"},
		"gsi1pk": &types.AttributeValueMemberS{Value: "g"},
		"gsi1sk": &types.AttributeValueMemberS{Value: "g"},
	}
	put(singleTableDesign.Name, indexed)
	put(noSortKeyTable.Name, map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: "p"}})

	out, err := store.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &singleTableDesign.Name})
	require.NoError(t, err)
	require.Equal(t, singleTableDesign.Name, *out.TableDescription.TableName)

	t.Run("the table is gone", func(t *testing.T) {
		_, err := store.Scan(ctx, &dynamodb.ScanInput{TableName: &singleTableDesign.Name})
		var notFound *types.ResourceNotFoundException
		require.ErrorAs(t, err, &notFound)
		_, err = store.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &singleTableDesign.Name})
		require.ErrorAs(t, err, &notFound)
	})

	t.Run("other tables keep their items", func(t *testing.T) {
		scan, err := store.Scan(ctx, &dynamodb.ScanInput{TableName: &noSortKeyTable.Name})
		require.NoError(t, err)
		require.Len(t, scan.Items, 1)
	})

	t.Run("a new table of the same name starts empty", func(t *testing.T) {
		_, err := store.CreateTable(ctx, singleTableDesign.Input)
		require.NoError(t, err)
		scan, err := store.Scan(ctx, &dynamodb.ScanInput{TableName: &singleTableDesign.Name})
		require.NoError(t, err)
		require.Empty(t, scan.Items)
		gsi := "gsi1"
		scan, err = store.Scan(ctx, &dynamodb.ScanInput{TableName: &singleTableDesign.Name, IndexName: &gsi})
		require.NoError(t, err)
		require.Empty(t, scan.Items, "index entries of the old table must not survive")
	})
}

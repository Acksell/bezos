package ddbstore

import (
	"context"
	"fmt"
	"sync"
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

func TestStore_DeleteTable_EmptyName(t *testing.T) {
	store := newTestStore(t, singleTableDesign)
	empty := ""
	_, err := store.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: &empty})
	require.ErrorContains(t, err, "ValidationException")
}

// A write that is under way when its table is deleted must not leave items
// behind for a later table of the same name.
func TestStore_DeleteTable_WhileWriting(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, singleTableDesign)

	for round := 0; round < 20; round++ {
		stop := make(chan struct{})
		var writers sync.WaitGroup
		for w := 0; w < 4; w++ {
			writers.Add(1)
			go func(w int) {
				defer writers.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					// The table may be gone; that error is expected.
					_, _ = store.PutItem(ctx, &dynamodb.PutItemInput{
						TableName: &singleTableDesign.Name,
						Item: map[string]types.AttributeValue{
							"pk": &types.AttributeValueMemberS{Value: fmt.Sprintf("w%d", w)},
							"sk": &types.AttributeValueMemberS{Value: fmt.Sprintf("%d", i)},
						},
					})
				}
			}(w)
		}

		_, err := store.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: &singleTableDesign.Name})
		require.NoError(t, err)
		close(stop)
		writers.Wait()

		_, err = store.CreateTable(ctx, singleTableDesign.Input)
		require.NoError(t, err)
		scan, err := store.Scan(ctx, &dynamodb.ScanInput{TableName: &singleTableDesign.Name})
		require.NoError(t, err)
		require.Empty(t, scan.Items, "round %d: items of the deleted table survived", round)
	}
}

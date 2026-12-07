package ddbtest_test

import (
	"context"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

type user struct {
	ID   string `dynamodbav:"id"`
	Name string `dynamodbav:"name"`
}

func (u *user) IsValid() error { return nil }

var usersTable = table.TableDefinition{
	Name: "users",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

func userKey(id string) table.PrimaryKey {
	return table.PrimaryKey{
		Definition: usersTable.KeyDefinitions,
		Values:     table.PrimaryKeyValues{PartitionKey: "USER#" + id, SortKey: "PROFILE"},
	}
}

// roundTrip writes a user through the client and reads it back.
func roundTrip(t *testing.T, db *ddbsdk.Client) {
	t.Helper()
	ctx := context.Background()

	require.NoError(t, db.PutItem(ctx, ddbsdk.NewUnsafePut(usersTable, userKey("1"), &user{ID: "1", Name: "Alice"})))

	item, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: usersTable, Key: userKey("1")})
	require.NoError(t, err)

	var got user
	require.NoError(t, attributevalue.UnmarshalMap(item, &got))
	require.Equal(t, user{ID: "1", Name: "Alice"}, got)
}

func TestNewMemoryClient(t *testing.T) {
	roundTrip(t, ddbtest.NewMemoryClient(usersTable))
}

func getUser(t *testing.T, db *ddbsdk.Client, id string) map[string]types.AttributeValue {
	t.Helper()
	item, err := db.GetItem(context.Background(), ddbsdk.GetItemRequest{Table: usersTable, Key: userKey(id)})
	require.NoError(t, err)
	return item
}

func TestNewDiskClient(t *testing.T) {
	db, closeStore := ddbtest.NewDiskClient(t.TempDir(), usersTable)
	defer closeStore()
	roundTrip(t, db)
}

func TestNewDiskClient_ReopenAfterClose(t *testing.T) {
	path := t.TempDir()

	db, closeStore := ddbtest.NewDiskClient(path, usersTable)
	roundTrip(t, db)
	require.NoError(t, closeStore())

	// Closing released the path, and the item written before is still there.
	reopened, closeReopened := ddbtest.NewDiskClient(path, usersTable)
	defer closeReopened()
	require.NotEmpty(t, getUser(t, reopened, "1"))
}

func TestNewMemoryClient_InvalidTablePanics(t *testing.T) {
	duplicateGSIs := usersTable
	gsi := table.GSIDefinition{
		Name:           "by-name",
		KeyDefinitions: table.PrimaryKeyDefinition{PartitionKey: table.KeyDef{Name: "name", Kind: table.KeyKindS}},
	}
	duplicateGSIs.GSIs = []table.GSIDefinition{gsi, gsi}

	require.Panics(t, func() { ddbtest.NewMemoryClient(duplicateGSIs) })
}

func TestNewMemoryClient_ClientsAreIsolated(t *testing.T) {
	roundTrip(t, ddbtest.NewMemoryClient(usersTable))

	other := ddbtest.NewMemoryClient(usersTable)
	require.Empty(t, getUser(t, other, "1"), "a new memory client must not see another client's items")
}

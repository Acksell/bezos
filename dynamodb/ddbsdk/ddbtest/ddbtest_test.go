package ddbtest_test

import (
	"context"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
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

	item, err := db.NewLookup().GetItem(ctx, ddbsdk.GetItemRequest{Table: usersTable, Key: userKey("1")})
	require.NoError(t, err)

	var got user
	require.NoError(t, attributevalue.UnmarshalMap(item, &got))
	require.Equal(t, user{ID: "1", Name: "Alice"}, got)
}

func TestNewMemoryClient(t *testing.T) {
	roundTrip(t, ddbtest.NewMemoryClient(usersTable))
}

func TestNewDiskClient(t *testing.T) {
	roundTrip(t, ddbtest.NewDiskClient(t.TempDir(), usersTable))
}

func TestNewMemoryClient_ClientsAreIsolated(t *testing.T) {
	roundTrip(t, ddbtest.NewMemoryClient(usersTable))

	other := ddbtest.NewMemoryClient(usersTable)
	item, err := other.NewLookup().GetItem(context.Background(), ddbsdk.GetItemRequest{Table: usersTable, Key: userKey("1")})
	require.NoError(t, err)
	require.Empty(t, item, "a new memory client must not see another client's items")
}

package example

import (
	"context"
	"strings"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// A batch read of posts and comments, which share the feed table and are
// told apart by their discriminators.
func TestDecodeEntityOfABatchRead(t *testing.T) {
	db := seedFeed(t)

	res, err := db.GetItemsBatch(context.Background(), PostIndex.Get("p1"), CommentIndex.Get("c1"), PostIndex.Get("p2"))
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}
	var titles, texts []string
	for _, it := range res.Items {
		e, err := DecodeEntity(FeedTable, it.Item)
		if err != nil {
			t.Fatalf("DecodeEntity failed: %v", err)
		}
		switch e := e.(type) {
		case Post:
			titles = append(titles, e.Title)
		case Comment:
			texts = append(texts, e.Text)
		default:
			t.Fatalf("DecodeEntity returned a %T", e)
		}
	}
	if len(titles) != 2 || len(texts) != 1 || texts[0] != "Nice" {
		t.Errorf("got the posts %q and the comments %q, want Hello and Again, and Nice", titles, texts)
	}
}

// Entities on different tables, told apart by the table and by their key
// patterns. The items of a batch name their table, so the caller looks up
// its definition.
func TestDecodeEntityOverTwoTables(t *testing.T) {
	db := seed(t)

	res, err := db.GetItemsBatch(context.Background(), UserIndex.Get("Ninja123"), OrderIndex.Get("t1", "2026-01-01"))
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}
	tables := map[string]table.TableDefinition{UserTable.Name: UserTable, OrderTable.Name: OrderTable}
	var users, orders int
	for _, it := range res.Items {
		e, err := DecodeEntity(tables[it.Table], it.Item)
		if err != nil {
			t.Fatalf("DecodeEntity failed: %v", err)
		}
		switch e := e.(type) {
		case User:
			users++
			if e.Name != "Ninja" {
				t.Errorf("user %+v, want Ninja", e)
			}
		case Order:
			orders++
			if e.Amount != 10 {
				t.Errorf("order %+v, want the one of amount 10", e)
			}
		default:
			t.Fatalf("DecodeEntity returned a %T", e)
		}
	}
	if users != 1 || orders != 1 {
		t.Errorf("got %d users and %d orders, want 1 of each", users, orders)
	}
}

// Discriminators nested in a struct and in a map, and a query of a whole
// partition that holds both entities.
func TestDecodeEntityWithNestedDiscriminators(t *testing.T) {
	db := ddbtest.NewMemoryClient(NotesTable)
	ctx := context.Background()
	for _, put := range []*ddbsdk.Put{
		ArchivedIndex.UnsafePut(&Archived{Owner: "o", ID: "a1"}),
		TaggedIndex.UnsafePut(&Tagged{Owner: "o", ID: "t1"}),
	} {
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("put failed: %v", err)
		}
	}

	res, err := db.NewQuery(ddbsdk.PartitionQuery(NotesTable, "o")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	var got []string
	for _, item := range res.Items {
		e, err := DecodeEntity(NotesTable, item)
		if err != nil {
			t.Fatalf("DecodeEntity failed: %v", err)
		}
		switch e := e.(type) {
		case Archived:
			got = append(got, "archived "+e.ID)
		case Tagged:
			got = append(got, "tagged "+e.ID)
		default:
			t.Fatalf("DecodeEntity returned a %T", e)
		}
	}
	if strings.Join(got, ", ") != "archived a1, tagged t1" {
		t.Errorf("got %q, want archived a1 and tagged t1", got)
	}
}

func TestDecodeEntityFailsForAnItemOfNoEntity(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	// The stranger lives in a tenant's partition under a sort key that is
	// not an order's.
	stranger, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: OrderTable, Key: table.PrimaryKey{
		Definition: OrderTable.KeyDefinitions,
		Values:     table.PrimaryKeyValues{PartitionKey: "TENANT#t1", SortKey: "SETTINGS"},
	}})
	if err != nil || stranger == nil {
		t.Fatalf("GetItem: %v, %v", stranger, err)
	}
	order, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: OrderTable, Key: OrderIndex.PrimaryKey("t1", "2026-01-01")})
	if err != nil || order == nil {
		t.Fatalf("GetItem: %v, %v", order, err)
	}

	tests := []struct {
		name  string
		table table.TableDefinition
		item  map[string]types.AttributeValue
		want  string
	}{
		{"a key that fits no entity of the table", OrderTable, stranger, `the item fits no entity of table "orders"`},
		{"an item of another table", UserTable, order, `the item fits no entity of table "users"`},
		{"a feed item without a discriminator", FeedTable, map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: "p9"},
		}, `the item fits no entity of table "feed"`},
		{"a table that stores no entity", table.TableDefinition{Name: "elsewhere"}, order, `the item fits no entity of table "elsewhere"`},
		{"an empty item", OrderTable, nil, `the item fits no entity of table "orders"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, err := DecodeEntity(tt.table, tt.item)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, %v, want an error with %q", e, err, tt.want)
			}
			if e != nil {
				t.Errorf("got the entity %v with the error", e)
			}
		})
	}
}

// An item that fits the keys of its entity but does not decode into it.
func TestDecodeEntityReturnsTheDecodeError(t *testing.T) {
	_, err := DecodeEntity(OrderTable, map[string]types.AttributeValue{
		"pk":     &types.AttributeValueMemberS{Value: "TENANT#t1"},
		"sk":     &types.AttributeValueMemberS{Value: "ORDER#1"},
		"amount": &types.AttributeValueMemberS{Value: "not a number"},
	})
	if err == nil {
		t.Fatal("no error for an order whose amount is a string")
	}
}

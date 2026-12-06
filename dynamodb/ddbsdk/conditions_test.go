package ddbsdk

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// putTyped puts e with the attribute "type" set to kind.
func putTyped(t *testing.T, db *Client, e *testEntity, kind string) {
	t.Helper()
	update := NewUnsafeUpdate(clientTestTable, testKey(e.PK, e.SK)).
		AddOp(SetFieldOp("name", e.Name)).
		AddOp(SetFieldOp("type", kind)).
		WithAllowItemCreation()
	if err := db.UpdateItem(context.Background(), update); err != nil {
		t.Fatalf("put %s: %v", e.PK, err)
	}
}

func TestQueryDefFilter(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	putTyped(t, db, &testEntity{PK: "p", SK: "1", Name: "first"}, "order")
	putTyped(t, db, &testEntity{PK: "p", SK: "2", Name: "a note"}, "note")
	putTyped(t, db, &testEntity{PK: "p", SK: "3", Name: "second"}, "order")

	q := PartitionQueryOf[testEntity](clientTestTable, "p").
		WithFilter(expression.Name("type").Equal(expression.Value("order")))
	res, err := db.NewQuery(q).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 2 || res.Items[0].Name != "first" || res.Items[1].Name != "second" {
		t.Fatalf("got %+v, want the two orders", res.Items)
	}

	// A filter of the querier's applies as well.
	res, err = db.NewQuery(q).Filter(expression.Name("name").Equal(expression.Value("second"))).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 1 || res.Items[0].Name != "second" {
		t.Fatalf("got %+v, want the second order", res.Items)
	}

	// Both filters apply: the note matches the querier's filter only.
	res, err = db.NewQuery(q).Filter(expression.Name("name").Equal(expression.Value("a note"))).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 0 {
		t.Fatalf("got %+v, want nothing", res.Items)
	}
}

func TestUpdateOfAMissingItem(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	key := testKey("a", "x")

	err := db.UpdateItem(ctx, NewUnsafeUpdate(clientTestTable, key).AddOp(SetFieldOp("name", "A")))
	if !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("got %v, want ErrItemNotFound", err)
	}
	if item, _ := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: key}); item != nil {
		t.Fatalf("the update created %v", item)
	}

	err = db.UpdateItem(ctx, NewUnsafeUpdate(clientTestTable, key).AddOp(SetFieldOp("name", "A")).WithAllowItemCreation())
	if err != nil {
		t.Fatalf("update with item creation: %v", err)
	}
	if item, _ := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: key}); item == nil {
		t.Fatal("the update with item creation created nothing")
	}
	if err := db.UpdateItem(ctx, NewUnsafeUpdate(clientTestTable, key).AddOp(SetFieldOp("name", "B"))); err != nil {
		t.Fatalf("update of the existing item: %v", err)
	}
}

func TestUpdateWithAFailedConditionOfTheCallers(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	putTyped(t, db, &testEntity{PK: "a", SK: "x", Name: "A"}, "order")
	notA := expression.Name("name").Equal(expression.Value("other"))

	for name, update := range map[string]*UnsafeUpdate{
		"existing item": NewUnsafeUpdate(clientTestTable, testKey("a", "x")).AddOp(SetFieldOp("name", "B")).WithCondition(notA),
		"creation allowed": NewUnsafeUpdate(clientTestTable, testKey("b", "x")).AddOp(SetFieldOp("name", "B")).
			WithCondition(expression.Name("name").AttributeExists()).WithAllowItemCreation(),
	} {
		err := db.UpdateItem(ctx, update)
		var failed *types.ConditionalCheckFailedException
		if !errors.As(err, &failed) || errors.Is(err, ErrItemNotFound) {
			t.Errorf("%s: got %v, want only the failed condition", name, err)
		}
	}
}

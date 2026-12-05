package example

import (
	"context"
	"errors"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// stranger is some other entity that lives in the partition of a tenant's
// orders, under a sort key that is not an order's.
type stranger struct {
	Note string `dynamodbav:"note"`
}

func (s *stranger) IsValid() error { return nil }

func seed(t *testing.T) *ddbsdk.Client {
	t.Helper()
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(UserTable, OrderTable)

	batch := db.NewWriteBatch(ddbsdk.WithMaxRetries(1))
	batch.AddAction(
		UserIndex.UnsafePut(&User{UserID: "Ninja123", Email: "ninja@example.com", Name: "Ninja"}),
		OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: "2025-12-31", Amount: 5}),
		OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: "2026-01-01", Amount: 10}),
		OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: "2026-01-02", Amount: 20}),
		OrderIndex.UnsafePut(&Order{TenantID: "t2", OrderID: "2026-01-03", Amount: 30}),
		ddbsdk.NewUnsafePut(OrderTable, table.PrimaryKey{
			Definition: OrderTable.KeyDefinitions,
			Values:     table.PrimaryKeyValues{PartitionKey: "TENANT#t1", SortKey: "SETTINGS"},
		}, &stranger{Note: "not an order"}),
	)
	if err := batch.ExecAll(ctx); err != nil {
		t.Fatalf("seeding failed: %v", err)
	}
	return db
}

func TestGetReturnsTheEntity(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	user, err := db.Get(ctx, UserIndex.Get("Ninja123")) // *User
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if user == nil || user.Name != "Ninja" || user.Email != "ninja@example.com" {
		t.Fatalf("got %+v, want the user Ninja", user)
	}

	missing, err := db.Get(ctx, UserIndex.Get("Nobody"))
	if err != nil {
		t.Fatalf("Get of a missing user failed: %v", err)
	}
	if missing != nil {
		t.Fatalf("got %+v for a missing user, want nil", missing)
	}

	order, err := db.Get(ctx, OrderIndex.Get("t1", "2026-01-02").Project("amount"))
	if err != nil {
		t.Fatalf("Get with a projection failed: %v", err)
	}
	if order == nil || order.Amount != 20 || order.OrderID != "" {
		t.Fatalf("got %+v, want only the amount 20", order)
	}
}

func TestQueryReturnsEntities(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	res, err := db.NewQuery(OrderIndex.Partition("t1").OrderIDBeginsWith("2026")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	var orders []Order = res.Items
	if len(orders) != 2 || orders[0].Amount != 10 || orders[1].Amount != 20 {
		t.Fatalf("got %+v, want the two orders of 2026", orders)
	}

	page, err := db.NewQuery(OrderIndex.Partition("t1")).Descending().PageSize(1).Next(ctx)
	if err != nil {
		t.Fatalf("paged query failed: %v", err)
	}
	if len(page.Items) != 1 || page.Items[0].OrderID != "2026-01-02" || page.IsDone {
		t.Fatalf("got %+v (done=%v), want the latest order and more to come", page.Items, page.IsDone)
	}
}

func TestQueryOfAPartitionLeavesOtherEntitiesOut(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	res, err := db.NewQuery(OrderIndex.Partition("t1")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 3 {
		t.Fatalf("got %d items %+v, want the 3 orders of t1 and not the settings item", len(res.Items), res.Items)
	}
	for _, o := range res.Items {
		if o.TenantID != "t1" || o.OrderID == "" {
			t.Fatalf("got %+v, which is not an order of t1", o)
		}
	}

	// The same partition read raw holds four items.
	raw, err := db.NewQuery(ddbsdk.QueryPartition(OrderTable, "TENANT#t1")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("raw query failed: %v", err)
	}
	var items []ddbsdk.Item = raw.Items
	if len(items) != 4 {
		t.Fatalf("got %d raw items, want 4", len(items))
	}
}

func TestQueryOnAGlobalSecondaryIndexReturnsEntities(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	res, err := db.NewQuery(UserIndexGSI1.EventuallyConsistent().Partition("ninja@example.com")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 1 || res.Items[0].UserID != "Ninja123" {
		t.Fatalf("got %+v, want the user Ninja123", res.Items)
	}
}

func TestLookupsOfDifferentEntitiesInOneBatch(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	items, err := db.GetItemsBatch(ctx,
		UserIndex.Get("Ninja123").Request(),
		OrderIndex.Get("t2", "2026-01-03").Request(),
	)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("got %d items, want 2", len(items))
	}
}

func TestEventuallyConsistentReadsComeFromTheIndex(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	// The index describes strongly consistent reads, and its
	// EventuallyConsistent() the same reads as eventually consistent ones.
	if UserIndex.Get("Ninja123").EventuallyConsistent {
		t.Fatal("a lookup from the index itself must be strongly consistent")
	}
	if !UserIndex.EventuallyConsistent().Get("Ninja123").EventuallyConsistent {
		t.Fatal("a lookup from EventuallyConsistent() must be eventually consistent")
	}
	if OrderIndex.Partition("t1").Build().EventuallyConsistent {
		t.Fatal("a query from the index itself must be strongly consistent")
	}
	if !OrderIndex.EventuallyConsistent().Partition("t1").OrderIDBeginsWith("2026").EventuallyConsistent {
		t.Fatal("a query from EventuallyConsistent() must stay eventually consistent after a sort key condition")
	}

	user, err := db.Get(ctx, UserIndex.EventuallyConsistent().Get("Ninja123"))
	if err != nil || user == nil || user.Name != "Ninja" {
		t.Fatalf("got %+v, %v, want the user Ninja", user, err)
	}
	res, err := db.NewQuery(OrderIndex.EventuallyConsistent().Partition("t1")).QueryAll(ctx)
	if err != nil || len(res.Items) != 3 {
		t.Fatalf("got %d orders, %v, want 3", len(res.Items), err)
	}
}

func TestBatchRefusesMixedConsistencyOnOneTable(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	_, err := db.GetItemsBatch(ctx,
		OrderIndex.Get("t1", "2026-01-01").Request(),
		OrderIndex.EventuallyConsistent().Get("t1", "2026-01-02").Request(),
	)
	if !errors.Is(err, ddbsdk.ErrMixedConsistency) {
		t.Fatalf("got %v, want ErrMixedConsistency", err)
	}

	// Different tables may differ.
	items, err := db.GetItemsBatch(ctx,
		OrderIndex.Get("t1", "2026-01-01").Request(),
		UserIndex.EventuallyConsistent().Get("Ninja123").Request(),
	)
	if err != nil || len(items) != 2 {
		t.Fatalf("got %d items, %v, want 2", len(items), err)
	}
}

func seedFeed(t *testing.T) *ddbsdk.Client {
	t.Helper()
	db := ddbtest.NewMemoryClient(FeedTable)
	batch := db.NewWriteBatch(ddbsdk.WithMaxRetries(1))
	batch.AddAction(
		PostIndex.UnsafePut(&Post{ID: "p1", Author: "ann", Title: "Hello"}),
		PostIndex.UnsafePut(&Post{ID: "p2", Author: "ann", Title: "Again"}),
		CommentIndex.UnsafePut(&Comment{ID: "c1", Author: "ann", Text: "Nice"}),
		CommentIndex.UnsafePut(&Comment{ID: "c2", Author: "bob", Text: "Agreed"}),
	)
	if err := batch.ExecAll(context.Background()); err != nil {
		t.Fatalf("seeding failed: %v", err)
	}
	return db
}

func TestPutWritesTheDiscriminator(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	post, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: FeedTable, Key: PostIndex.PrimaryKey("p1")})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	if got := post["type"]; !isString(got, "post") {
		t.Fatalf("stored post has type %#v, want \"post\"", got)
	}

	comment, err := db.Get(ctx, CommentIndex.Get("c1"))
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if comment == nil || comment.Type != "comment" {
		t.Fatalf("got %+v, want a comment whose Type was filled in", comment)
	}

	err = db.PutItem(ctx, CommentIndex.UnsafePut(&Comment{ID: "c3", Type: "post"}))
	if !errors.Is(err, ddbsdk.ErrDiscriminatorMismatch) {
		t.Fatalf("put of a comment holding type \"post\": got %v, want ErrDiscriminatorMismatch", err)
	}
}

func TestGetOfAnotherEntityFails(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	post, err := db.Get(ctx, PostIndex.Get("c1"))
	if !errors.Is(err, ddbsdk.ErrOtherEntity) {
		t.Fatalf("Get of a comment as a post: got %+v, %v, want ErrOtherEntity", post, err)
	}

	// The check needs the discriminator even when the caller projects
	// other attributes only.
	_, err = db.Get(ctx, PostIndex.Get("c1").Project("title"))
	if !errors.Is(err, ddbsdk.ErrOtherEntity) {
		t.Fatalf("projected Get of a comment as a post: got %v, want ErrOtherEntity", err)
	}
	found, err := db.Get(ctx, PostIndex.Get("p1").Project("title"))
	if err != nil || found == nil || found.Title != "Hello" {
		t.Fatalf("projected Get of a post: got %+v, %v", found, err)
	}
}

func TestQueryReturnsOnlyItsOwnEntity(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	posts, err := db.NewQuery(PostIndexByAuthor.EventuallyConsistent().Partition("ann")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	var titles []string
	for _, p := range posts.Items {
		titles = append(titles, p.Title)
	}
	if len(titles) != 2 || titles[0] != "Hello" || titles[1] != "Again" {
		t.Fatalf("got posts %q, want [Hello Again] and no comment", titles)
	}

	comments, err := db.NewQuery(CommentIndexByAuthor.EventuallyConsistent().Partition("ann")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(comments.Items) != 1 || comments.Items[0].Text != "Nice" {
		t.Fatalf("got comments %+v, want only Nice", comments.Items)
	}

	// A filter of the caller's own applies on top of the discriminator.
	again, err := db.NewQuery(PostIndexByAuthor.EventuallyConsistent().Partition("ann")).
		Filter(expression.Name("title").Equal(expression.Value("Again"))).QueryAll(ctx)
	if err != nil || len(again.Items) != 1 || again.Items[0].ID != "p2" {
		t.Fatalf("filtered query: got %+v, %v, want only p2", again, err)
	}

	raw, err := db.NewQuery(ddbsdk.QueryPartition(FeedTable, "AUTHOR#ann").OnIndex("ByAuthor").WithEventualConsistency()).QueryAll(ctx)
	if err != nil {
		t.Fatalf("raw query failed: %v", err)
	}
	if len(raw.Items) != 3 {
		t.Fatalf("raw query returned %d items, want all 3 of ann", len(raw.Items))
	}
}

func TestUpdateWritesTheDiscriminator(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	// An update of a post that does not exist creates it, as a post.
	if err := db.UpdateItem(ctx, PostIndex.UnsafeUpdate("p9").AddOp(ddbsdk.SetFieldOp("title", "New"))); err != nil {
		t.Fatalf("update failed: %v", err)
	}
	post, err := db.Get(ctx, PostIndex.Get("p9"))
	if err != nil || post == nil || post.Title != "New" {
		t.Fatalf("got %+v, %v, want the post created by the update", post, err)
	}

	// An update of a comment through the index of posts is refused.
	err = db.UpdateItem(ctx, PostIndex.UnsafeUpdate("c1").AddOp(ddbsdk.SetFieldOp("title", "Hijacked")))
	if err == nil {
		t.Fatal("update of a comment as a post succeeded")
	}
	comment, err := db.Get(ctx, CommentIndex.Get("c1"))
	if err != nil || comment == nil || comment.Text != "Nice" {
		t.Fatalf("comment changed: %+v, %v", comment, err)
	}
}

func isString(v types.AttributeValue, want string) bool {
	s, ok := v.(*types.AttributeValueMemberS)
	return ok && s.Value == want
}

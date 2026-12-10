package example

import (
	"context"
	"errors"
	"slices"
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
		ddbsdk.NewUnsafePut(OrderTable.TableDefinition, table.PrimaryKey{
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

	order, err := db.Get(ctx, OrderIndex.Get("t1", "2026-01-02").Projection[OrderAmount]())
	if err != nil {
		t.Fatalf("Get with a projection failed: %v", err)
	}
	if order == nil || order.Amount != 20 {
		t.Fatalf("got %+v, want the amount 20", order)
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

	q := db.NewQuery(OrderIndex.Partition("t1")).Descending().PageSize(1)
	var ids []string
	for {
		page, err := q.Next(ctx)
		if err != nil {
			t.Fatalf("paged query failed: %v", err)
		}
		if len(page.Items) > 1 {
			t.Fatalf("got %d items on a page of size 1", len(page.Items))
		}
		for _, o := range page.Items {
			ids = append(ids, o.OrderID)
		}
		if page.IsDone {
			break
		}
	}
	if !slices.Equal(ids, []string{"2026-01-02", "2026-01-01", "2025-12-31"}) {
		t.Fatalf("got %v over the pages, want the three orders of t1, latest first", ids)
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
	raw, err := db.NewQuery(ddbsdk.PartitionQuery(OrderTable.TableDefinition, "TENANT#t1")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("raw query failed: %v", err)
	}
	var items []map[string]types.AttributeValue = raw.Items
	if len(items) != 4 {
		t.Fatalf("got %d raw items, want 4", len(items))
	}
}

func TestQueryOnAGlobalSecondaryIndexReturnsEntities(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	res, err := db.EventuallyConsistent().NewQuery(UserIndexGSI1.Partition("ninja@example.com")).QueryAll(ctx)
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

	user := UserIndex.Get("Ninja123")
	order := OrderIndex.Get("t2", "2026-01-03")
	res, err := db.GetItemsBatch(ctx, user, order)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}
	if u, err := user.Find(res.Items); err != nil || u == nil {
		t.Fatalf("user: got %+v, %v", u, err)
	}
	if o, err := order.Find(res.Items); err != nil || o == nil {
		t.Fatalf("order: got %+v, %v", o, err)
	}
}

func TestEventuallyConsistentReadsSayItInTheCall(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	// The same descriptions as for the strongly consistent reads.
	user, err := db.EventuallyConsistent().Get(ctx, UserIndex.Get("Ninja123"))
	if err != nil || user == nil || user.Name != "Ninja" {
		t.Fatalf("got %+v, %v, want the user Ninja", user, err)
	}
	res, err := db.EventuallyConsistent().NewQuery(OrderIndex.Partition("t1")).QueryAll(ctx)
	if err != nil || len(res.Items) != 3 {
		t.Fatalf("got %d orders, %v, want 3", len(res.Items), err)
	}
	if res, err := db.EventuallyConsistent().GetItemsBatch(ctx, OrderIndex.Get("t1", "2026-01-01"), UserIndex.Get("Ninja123")); err != nil || len(res.Items) != 2 || !res.Done() {
		t.Fatalf("got %+v, %v, want both items", res, err)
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

	post, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: FeedTable.TableDefinition, Key: PostIndex.PrimaryKey("p1")})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	if got := post["type"]; !isString(got, "post") {
		t.Fatalf("stored post has type %#v, want \"post\"", got)
	}

	// The put sets the field on the entity passed in, too.
	c := &Comment{ID: "c3"}
	if err := db.PutItem(ctx, CommentIndex.UnsafePut(c)); err != nil {
		t.Fatalf("put failed: %v", err)
	}
	if c.Type != "comment" {
		t.Fatalf("Type = %q, want \"comment\"", c.Type)
	}
}

func TestNestedDiscriminators(t *testing.T) {
	db := ddbtest.NewMemoryClient(NotesTable)
	ctx := context.Background()

	// A nil pointer or map on the path is allocated; one that is set keeps
	// its other fields.
	puts := []*ddbsdk.Put{
		ArchivedIndex.UnsafePut(&Archived{Owner: "o", ID: "a1"}),
		ArchivedIndex.UnsafePut(&Archived{Owner: "o", ID: "a2", Meta: &ArchiveMeta{Reason: "old"}}),
		TaggedIndex.UnsafePut(&Tagged{Owner: "o", ID: "t1"}),
		TaggedIndex.UnsafePut(&Tagged{Owner: "o", ID: "t2", Labels: map[string]string{"color": "red"}}),
	}
	for _, p := range puts {
		if err := db.PutItem(ctx, p); err != nil {
			t.Fatalf("put failed: %v", err)
		}
	}

	archived, err := db.NewQuery(ArchivedIndex.Partition("o")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(archived.Items) != 2 || archived.Items[0].Meta.Kind != "archived" ||
		*archived.Items[1].Meta != (ArchiveMeta{Kind: "archived", Reason: "old"}) {
		t.Fatalf("got %+v, want both archived notes with their kind", archived.Items)
	}

	tagged, err := db.NewQuery(TaggedIndex.Partition("o")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(tagged.Items) != 2 || tagged.Items[0].Labels["kind"] != "tagged" ||
		tagged.Items[1].Labels["kind"] != "tagged" || tagged.Items[1].Labels["color"] != "red" {
		t.Fatalf("got %+v, want both tagged notes with their kind", tagged.Items)
	}

	// The update op sets the nested attribute on an existing item.
	err = db.UpdateItem(ctx, ArchivedIndex.UnsafeUpdate("o", "a1").AddOp(ddbsdk.RemoveFieldOp("meta.kind")))
	if err != nil {
		t.Fatalf("removing the kind failed: %v", err)
	}
	err = db.UpdateItem(ctx, ArchivedIndex.UnsafeUpdate("o", "a1").AddOp(ArchivedIndex.SetDiscriminator()))
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	item, err := db.GetItem(ctx, ddbsdk.GetItemRequest{Table: NotesTable.TableDefinition, Key: ArchivedIndex.PrimaryKey("o", "a1")})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	meta, ok := item["meta"].(*types.AttributeValueMemberM)
	if !ok || !isString(meta.Value["kind"], "archived") {
		t.Fatalf("got meta %#v, want kind = archived", item["meta"])
	}
}

func TestQueryReturnsOnlyItsOwnEntity(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	posts, err := db.EventuallyConsistent().NewQuery(PostIndexByAuthor.Partition("ann")).QueryAll(ctx)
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

	comments, err := db.EventuallyConsistent().NewQuery(CommentIndexByAuthor.Partition("ann")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(comments.Items) != 1 || comments.Items[0].Text != "Nice" {
		t.Fatalf("got comments %+v, want only Nice", comments.Items)
	}

	// A filter of the caller's own applies on top of the discriminator.
	again, err := db.EventuallyConsistent().NewQuery(PostIndexByAuthor.Partition("ann")).
		Filter(expression.Name("title").Equal(expression.Value("Again"))).QueryAll(ctx)
	if err != nil || len(again.Items) != 1 || again.Items[0].ID != "p2" {
		t.Fatalf("filtered query: got %+v, %v, want only p2", again, err)
	}

	raw, err := db.EventuallyConsistent().NewQuery(ddbsdk.PartitionQuery(FeedTable.TableDefinition, "AUTHOR#ann").OnIndex("ByAuthor")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("raw query failed: %v", err)
	}
	if len(raw.Items) != 3 {
		t.Fatalf("raw query returned %d items, want all 3 of ann", len(raw.Items))
	}
}

func TestUpdatesThatCreateItems(t *testing.T) {
	db := seedFeed(t)
	ctx := context.Background()

	// An update of a post that does not exist fails...
	err := db.UpdateItem(ctx, PostIndex.UnsafeUpdate("p9").AddOp(ddbsdk.SetFieldOp("title", "New")))
	if !errors.Is(err, ddbsdk.ErrItemNotFound) {
		t.Fatalf("update of a missing post: got %v, want ErrItemNotFound", err)
	}

	// ...unless it may create the item. The update writes only what it
	// sets, so typed queries miss the item it creates...
	err = db.UpdateItem(ctx, PostIndex.UnsafeUpdate("p9").AddOp(ddbsdk.SetFieldOp("title", "New")).WithAllowItemCreation())
	if err != nil {
		t.Fatalf("update with item creation failed: %v", err)
	}
	posts, err := db.NewQuery(PostIndex.Partition("p9")).QueryAll(ctx)
	if err != nil || len(posts.Items) != 0 {
		t.Fatalf("got %+v, %v, want no post", posts, err)
	}

	// ...until it sets the discriminator too.
	err = db.UpdateItem(ctx, PostIndex.UnsafeUpdate("p9").AddOp(PostIndex.SetDiscriminator()))
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	posts, err = db.NewQuery(PostIndex.Partition("p9")).QueryAll(ctx)
	if err != nil || len(posts.Items) != 1 || posts.Items[0].Title != "New" || posts.Items[0].Type != "post" {
		t.Fatalf("got %+v, %v, want the post", posts, err)
	}
}

func isString(v types.AttributeValue, want string) bool {
	s, ok := v.(*types.AttributeValueMemberS)
	return ok && s.Value == want
}

func TestEntityWithJSONTags(t *testing.T) {
	db := ddbtest.NewMemoryClient(BookmarkTable)
	ctx := context.Background()

	b := &Bookmark{UserID: "u1", URL: "example.com", Title: "Example"}
	if err := db.PutItem(ctx, BookmarkIndex.UnsafePut(b)); err != nil {
		t.Fatalf("put failed: %v", err)
	}

	// Stored under the json names, not the Go field names.
	raw, err := db.GetItem(ctx, BookmarkIndex.Get("u1", "example.com"))
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	if !isString(raw["title"], "Example") || !isString(raw["url"], "example.com") {
		t.Fatalf("stored item %v, want the attributes title and url", raw)
	}
	if _, ok := raw["Title"]; ok {
		t.Fatalf("stored item %v has the Go field name Title", raw)
	}

	got, err := db.Get(ctx, BookmarkIndex.Get("u1", "example.com"))
	if err != nil || got == nil || *got != *b {
		t.Fatalf("Get: got %+v, %v, want %+v", got, err, b)
	}

	res, err := db.NewQuery(BookmarkIndex.Partition("u1")).QueryAll(ctx)
	if err != nil || len(res.Items) != 1 || res.Items[0] != *b {
		t.Fatalf("query: got %+v, %v, want the bookmark", res, err)
	}
}

// OrderAmount is a projection of Order: some of its attributes, with the
// same names and types.
type OrderAmount struct {
	OrderID string `dynamodbav:"orderID"`
	Amount  int    `dynamodbav:"amount"`
}

// PostTitle is a projection of Post.
type PostTitle struct {
	ID    string `dynamodbav:"id"`
	Title string `dynamodbav:"title"`
}

// Checked when the test binary starts.
var _ = ddbsdk.MustBeProjectionOf[Order, OrderAmount]()

func TestProjectedQuery(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	res, err := db.NewQuery(OrderIndex.Partition("t1").Projection[OrderAmount]()).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 3 || res.Items[0] != (OrderAmount{OrderID: "2025-12-31", Amount: 5}) {
		t.Fatalf("got %+v, want the three amounts of t1", res.Items)
	}

	// After a sort key condition, too.
	res, err = db.NewQuery(OrderIndex.Partition("t1").OrderIDBeginsWith("2026").Projection[OrderAmount]()).QueryAll(ctx)
	if err != nil || len(res.Items) != 2 {
		t.Fatalf("got %+v, %v, want the two amounts of 2026", res, err)
	}
}

func TestFindEachItemOfABatch(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	amount := OrderIndex.Get("t1", "2026-01-01").Projection[OrderAmount]()
	whole := OrderIndex.Get("t1", "2026-01-02")
	user := UserIndex.Get("Ninja123")
	missing := UserIndex.Get("Nobody")

	res, err := db.GetItemsBatch(ctx, amount, whole, user, missing)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	a, err := amount.Find(res.Items)
	if err != nil || a == nil || a.Amount != 10 {
		t.Fatalf("amount: got %+v, %v", a, err)
	}
	o, err := whole.Find(res.Items)
	if err != nil || o == nil || *o != (Order{TenantID: "t1", OrderID: "2026-01-02", Amount: 20}) {
		t.Fatalf("whole order: got %+v, %v", o, err)
	}
	u, err := user.Find(res.Items)
	if err != nil || u == nil || u.Name != "Ninja" {
		t.Fatalf("user: got %+v, %v", u, err)
	}
	m, err := missing.Find(res.Items)
	if err != nil || m != nil {
		t.Fatalf("missing user: got %+v, %v, want nil", m, err)
	}
}

func TestDecodeManyOfOneEntityFromABatch(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	days := []string{"2026-01-01", "2026-01-02", "2099-01-01"}
	lookups := make([]ddbsdk.Lookup, len(days))
	for i, day := range days {
		lookups[i] = OrderIndex.Get("t1", day)
	}

	res, err := db.GetItemsBatch(ctx, lookups...)
	if err != nil || !res.Done() {
		t.Fatalf("read failed: %v, done %v", err, res.Done())
	}
	orders, err := OrderIndex.DecodeMany(res.Items)
	if err != nil || len(orders) != 2 {
		t.Fatalf("got %+v, %v, want the two orders that exist", orders, err)
	}
	total := 0
	for _, o := range orders {
		total += o.Amount
	}
	if total != 30 {
		t.Fatalf("got a total of %d, want 30", total)
	}
}

func TestFindEachItemOfATransaction(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	amount := OrderIndex.Get("t1", "2026-01-01").Projection[OrderAmount]()
	user := UserIndex.Get("Ninja123")
	missing := UserIndex.Get("Nobody")

	items, err := db.GetItemsTx(ctx, amount, user, missing)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	a, err := amount.Find(items)
	if err != nil || a == nil || a.Amount != 10 {
		t.Fatalf("amount: got %+v, %v", a, err)
	}
	u, err := user.Find(items)
	if err != nil || u == nil || u.Name != "Ninja" {
		t.Fatalf("user: got %+v, %v", u, err)
	}
	m, err := missing.Find(items)
	if err != nil || m != nil {
		t.Fatalf("missing user: got %+v, %v, want nil", m, err)
	}
}

// NotAnOrder has an attribute Order does not have.
type NotAnOrder struct {
	Amount int    `dynamodbav:"amount"`
	Note   string `dynamodbav:"note"`
}

// WrongType has Order's amount as a string.
type WrongType struct {
	Amount string `dynamodbav:"amount"`
}

func TestProjectionMustBeASubsetOfTheEntity(t *testing.T) {
	db := seed(t)
	ctx := context.Background()

	_, err := db.Get(ctx, OrderIndex.Get("t1", "2026-01-01").Projection[NotAnOrder]())
	if !errors.Is(err, ddbsdk.ErrNotAProjection) {
		t.Fatalf("got %v, want ErrNotAProjection", err)
	}
	_, err = db.NewQuery(OrderIndex.Partition("t1").Projection[WrongType]()).Next(ctx)
	if !errors.Is(err, ddbsdk.ErrNotAProjection) {
		t.Fatalf("got %v, want ErrNotAProjection", err)
	}
	_, err = db.GetItemsBatch(ctx, OrderIndex.Get("t1", "2026-01-01").Projection[WrongType]())
	if !errors.Is(err, ddbsdk.ErrNotAProjection) {
		t.Fatalf("got %v, want ErrNotAProjection", err)
	}
	if err := ddbsdk.CheckProjection[Order, NotAnOrder](); !errors.Is(err, ddbsdk.ErrNotAProjection) {
		t.Fatalf("CheckProjection: got %v, want ErrNotAProjection", err)
	}
}

func TestProjectionWithAnotherTagKey(t *testing.T) {
	type BookmarkTitle struct {
		URL   string `json:"url"`
		Title string `json:"title"`
	}
	if err := ddbsdk.CheckProjection[Bookmark, BookmarkTitle](ddbsdk.TagKey("json")); err != nil {
		t.Fatalf("CheckProjection with json tags: %v", err)
	}

	db := ddbtest.NewMemoryClient(BookmarkTable)
	ctx := context.Background()
	if err := db.PutItem(ctx, BookmarkIndex.UnsafePut(&Bookmark{UserID: "u1", URL: "a.com", Title: "A"})); err != nil {
		t.Fatalf("put failed: %v", err)
	}
	got, err := db.Get(ctx, BookmarkIndex.Get("u1", "a.com").Projection[BookmarkTitle]())
	if err != nil || got == nil || *got != (BookmarkTitle{URL: "a.com", Title: "A"}) {
		t.Fatalf("got %+v, %v", got, err)
	}

	raw, err := db.GetItem(ctx, BookmarkIndex.Get("u1", "a.com"))
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	decoded, err := ddbsdk.Decode[BookmarkTitle](raw, ddbsdk.TagKey("json"))
	if err != nil || decoded != (BookmarkTitle{URL: "a.com", Title: "A"}) {
		t.Fatalf("Decode: got %+v, %v", decoded, err)
	}
}

func TestEntityWithABinaryConstantSortKey(t *testing.T) {
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(SingleTable)

	if err := db.PutItem(ctx, RandomEntityIndex.UnsafePut(&RandomEntity{ID: "r1"})); err != nil {
		t.Fatalf("put failed: %v", err)
	}
	res, err := db.NewQuery(RandomEntityIndex.Partition()).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 1 || res.Items[0].ID != "r1" {
		t.Fatalf("got %+v, want the one entity", res.Items)
	}
}

func TestIndexDecodesWithItsTagKey(t *testing.T) {
	db := ddbtest.NewMemoryClient(BookmarkTable)
	ctx := context.Background()
	for _, b := range []*Bookmark{
		{UserID: "u1", URL: "a.com", Title: "A"},
		{UserID: "u1", URL: "b.com", Title: "B"},
	} {
		if err := db.PutItem(ctx, BookmarkIndex.UnsafePut(b)); err != nil {
			t.Fatalf("put failed: %v", err)
		}
	}

	// Bookmark has json tags only, which the index knows of.
	items, err := db.GetItemsTx(ctx, BookmarkIndex.Get("u1", "a.com"), BookmarkIndex.Get("u1", "b.com"))
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	many, err := BookmarkIndex.DecodeMany(items)
	if err != nil || len(many) != 2 || many[0].Title != "A" || many[1].Title != "B" {
		t.Fatalf("DecodeMany: got %+v, %v, want the bookmarks A and B", many, err)
	}
	one, err := BookmarkIndex.Decode(items[1].Item)
	if err != nil || one != (Bookmark{UserID: "u1", URL: "b.com", Title: "B"}) {
		t.Fatalf("Decode: got %+v, %v, want the bookmark B", one, err)
	}
}

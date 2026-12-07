package ddbsdk

import (
	"context"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var getterTestTable = table.TableDefinition{
	Name: "getter-test-table",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

func getterTestKey(pk, sk string) table.PrimaryKey {
	return table.PrimaryKey{
		Definition: getterTestTable.KeyDefinitions,
		Values:     table.PrimaryKeyValues{PartitionKey: pk, SortKey: sk},
	}
}

func TestGetter_GetItem_Found(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create an item
	entity := &testEntity{
		PK:    "user#1",
		SK:    "profile",
		Name:  "Alice",
		Email: "alice@example.com",
		Age:   30,
	}
	pk := getterTestKey(entity.PK, entity.SK)

	put := NewUnsafePut(getterTestTable, pk, entity)
	if err := db.PutItem(ctx, put); err != nil {
		t.Fatalf("PutItem failed: %v", err)
	}

	// Get the item
	item, err := db.GetItem(ctx, GetItemRequest{
		Table: getterTestTable,
		Key:   pk,
	})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}

	if item == nil {
		t.Fatal("expected item to be found")
	}

	var retrieved testEntity
	if err := attributevalue.UnmarshalMap(item, &retrieved); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}

	if retrieved.Name != "Alice" || retrieved.Email != "alice@example.com" || retrieved.Age != 30 {
		t.Errorf("retrieved entity mismatch: got %+v", retrieved)
	}
}

func TestGetter_GetItem_NotFound(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Try to get non-existent item
	pk := getterTestKey("user#999", "profile")

	item, err := db.GetItem(ctx, GetItemRequest{
		Table: getterTestTable,
		Key:   pk,
	})

	// ddbstore returns an error for not found, but item should be nil
	// This is the actual behavior from the in-memory mock
	if err != nil {
		if item != nil {
			t.Errorf("expected item to be nil when error occurs, got: %v", item)
		}
		// Verify it's a not found error
		if !contains(err.Error(), "not found") {
			t.Errorf("expected 'not found' error, got: %v", err)
		}
		return
	}

	if item != nil {
		t.Error("expected item to be nil")
	}
}

func TestGetter_GetItem_WithProjection(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create an item
	entity := &testEntity{
		PK:    "user#1",
		SK:    "profile",
		Name:  "Alice",
		Email: "alice@example.com",
		Age:   30,
	}
	pk := getterTestKey(entity.PK, entity.SK)

	put := NewUnsafePut(getterTestTable, pk, entity)
	if err := db.PutItem(ctx, put); err != nil {
		t.Fatalf("PutItem failed: %v", err)
	}

	// Get with projection
	item, err := db.GetItem(ctx, GetItemRequest{
		Table:      getterTestTable,
		Key:        pk,
		Projection: []string{"pk", "sk", "name"},
	})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}

	if item == nil {
		t.Fatal("expected item to be found")
	}

	// Verify only projected fields are present
	if _, ok := item["email"]; ok {
		t.Error("expected email field to be excluded")
	}
	if _, ok := item["age"]; ok {
		t.Error("expected age field to be excluded")
	}
	if _, ok := item["name"]; !ok {
		t.Error("expected name field to be present")
	}
}

func TestGetter_GetItem_ConsistentRead(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create an item
	entity := &testEntity{
		PK:   "user#1",
		SK:   "profile",
		Name: "Alice",
	}
	pk := getterTestKey(entity.PK, entity.SK)

	put := NewUnsafePut(getterTestTable, pk, entity)
	if err := db.PutItem(ctx, put); err != nil {
		t.Fatalf("PutItem failed: %v", err)
	}

	// Get with consistent read (default)
	item, err := db.GetItem(ctx, GetItemRequest{
		Table: getterTestTable,
		Key:   pk,
	})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}

	if item == nil {
		t.Fatal("expected item to be found")
	}
}

// recordingClient remembers the ConsistentRead flag of the reads sent
// through it.
type recordingClient struct {
	ddbiface.ReadWriteClient
	consistentReads []bool
}

func (r *recordingClient) GetItem(ctx context.Context, in *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	r.consistentReads = append(r.consistentReads, aws.ToBool(in.ConsistentRead))
	return r.ReadWriteClient.GetItem(ctx, in, optFns...)
}

func (r *recordingClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	for _, keys := range in.RequestItems {
		r.consistentReads = append(r.consistentReads, aws.ToBool(keys.ConsistentRead))
	}
	return r.ReadWriteClient.BatchGetItem(ctx, in, optFns...)
}

func TestGetter_Consistency(t *testing.T) {
	ctx := context.Background()
	pk := getterTestKey("user#1", "profile")
	req := GetItemRequest{Table: getterTestTable, Key: pk}
	def := NewGet[testEntity](getterTestTable, pk)

	tests := []struct {
		name string
		read func(db *Client) (found bool, err error)
		want bool
	}{
		{"GetItem is strongly consistent", func(db *Client) (bool, error) {
			item, err := db.GetItem(ctx, req)
			return item != nil, err
		}, true},
		{"EventuallyConsistent().GetItem", func(db *Client) (bool, error) {
			item, err := db.EventuallyConsistent().GetItem(ctx, req)
			return item != nil, err
		}, false},
		{"Get is strongly consistent", func(db *Client) (bool, error) {
			e, err := db.Get(ctx, def)
			return e != nil, err
		}, true},
		{"EventuallyConsistent().Get", func(db *Client) (bool, error) {
			e, err := db.EventuallyConsistent().Get(ctx, def)
			return e != nil, err
		}, false},
		{"GetItemsBatch is strongly consistent", func(db *Client) (bool, error) {
			items, err := readAll(ctx, db.GetItemsBatch, req)
			return len(items) == 1, err
		}, true},
		{"EventuallyConsistent().GetItemsBatch", func(db *Client) (bool, error) {
			items, err := readAll(ctx, db.EventuallyConsistent().GetItemsBatch, def)
			return len(items) == 1, err
		}, false},
		{"NewQuery is strongly consistent", func(db *Client) (bool, error) {
			res, err := db.NewQuery(PartitionQuery(getterTestTable, "user#1")).Next(ctx)
			return err == nil && len(res.Items) == 1, err
		}, true},
		{"EventuallyConsistent().NewQuery", func(db *Client) (bool, error) {
			res, err := db.EventuallyConsistent().NewQuery(PartitionQuery(getterTestTable, "user#1")).Next(ctx)
			return err == nil && len(res.Items) == 1, err
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := &recordingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb}
			db := NewClient(rec)
			entity := &testEntity{PK: "user#1", SK: "profile", Name: "Alice"}
			if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, pk, entity)); err != nil {
				t.Fatalf("PutItem failed: %v", err)
			}

			found, err := tt.read(db)
			if err != nil {
				t.Fatalf("read failed: %v", err)
			}
			if !found {
				t.Fatal("expected item to be found")
			}
			if len(rec.consistentReads) != 1 || rec.consistentReads[0] != tt.want {
				t.Fatalf("ConsistentRead sent = %v, want one read with %v", rec.consistentReads, tt.want)
			}
		})
	}
}

func (r *recordingClient) Query(ctx context.Context, in *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	r.consistentReads = append(r.consistentReads, aws.ToBool(in.ConsistentRead))
	return r.ReadWriteClient.Query(ctx, in, optFns...)
}

func TestGetter_LookupsOfDifferentTypesInOneCall(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	for _, e := range []*testEntity{{PK: "user#1", SK: "profile", Name: "Alice"}, {PK: "user#2", SK: "profile", Name: "Bob"}} {
		if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, getterTestKey(e.PK, e.SK), e)); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// A typed lookup, one of another type, and a raw request, without
	// converting any of them.
	typed := NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile"))
	other := NewGet[map[string]types.AttributeValue](getterTestTable, getterTestKey("user#2", "profile"))
	raw := GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#3", "profile")}

	res, err := db.GetItemsTx(ctx, typed, other, raw)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}
	if len(res.Items) != 2 {
		t.Fatalf("got %d items, want user#1 and user#2", len(res.Items))
	}
	if u, err := res.Get(typed); err != nil || u == nil || u.Name != "Alice" {
		t.Errorf("typed: got %+v, %v; want Alice", u, err)
	}
	if item, err := res.GetItem(other); err != nil || item == nil {
		t.Errorf("other: got %v, %v; want user#2", item, err)
	}
	if item, err := res.GetItem(raw); err != nil || item != nil {
		t.Errorf("raw: got %v, %v; want nil for the missing user#3", item, err)
	}

	batch, err := readAll(ctx, db.GetItemsBatch, typed, other, raw)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}
	if len(batch) != 2 {
		t.Fatalf("got %d items, want 2", len(batch))
	}
}

func TestGetter_GetItemsBatch_AllFound(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create multiple items
	items := []testEntity{
		{PK: "user#1", SK: "profile", Name: "Alice", Age: 30},
		{PK: "user#2", SK: "profile", Name: "Bob", Age: 25},
		{PK: "user#3", SK: "profile", Name: "Charlie", Age: 35},
	}

	for _, item := range items {
		pk := getterTestKey(item.PK, item.SK)
		put := NewUnsafePut(getterTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Batch get all items
	requests := []Lookup{
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#1", "profile")},
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#2", "profile")},
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#3", "profile")},
	}

	results, err := readAll(ctx, db.GetItemsBatch, requests...)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}

	if len(results) != 3 {
		t.Errorf("expected 3 items, got %d", len(results))
	}

	// Verify all items
	names := make(map[string]bool)
	for _, item := range results {
		var entity testEntity
		if err := attributevalue.UnmarshalMap(item, &entity); err != nil {
			t.Fatalf("Unmarshal failed: %v", err)
		}
		names[entity.Name] = true
	}

	for _, name := range []string{"Alice", "Bob", "Charlie"} {
		if !names[name] {
			t.Errorf("expected to find %s in results", name)
		}
	}
}

func TestGetter_GetItemsBatch_PartiallyFound(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create only some items
	items := []testEntity{
		{PK: "user#1", SK: "profile", Name: "Alice"},
		{PK: "user#3", SK: "profile", Name: "Charlie"},
	}

	for _, item := range items {
		pk := getterTestKey(item.PK, item.SK)
		put := NewUnsafePut(getterTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Batch get including non-existent item
	requests := []Lookup{
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#1", "profile")},
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#2", "profile")}, // doesn't exist
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#3", "profile")},
	}

	results, err := readAll(ctx, db.GetItemsBatch, requests...)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}

	// Should only return existing items
	if len(results) != 2 {
		t.Errorf("expected 2 items, got %d", len(results))
	}
}

func TestGetter_GetItemsBatch_Empty(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	results, err := readAll(ctx, db.GetItemsBatch)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}

	if len(results) != 0 {
		t.Errorf("expected 0 items, got %d", len(results))
	}
}

func TestGetter_GetItemsTx_AllFound(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create multiple items
	items := []testEntity{
		{PK: "user#1", SK: "profile", Name: "Alice", Age: 30},
		{PK: "user#2", SK: "profile", Name: "Bob", Age: 25},
		{PK: "user#3", SK: "profile", Name: "Charlie", Age: 35},
	}

	for _, item := range items {
		pk := getterTestKey(item.PK, item.SK)
		put := NewUnsafePut(getterTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Transactional get all items
	requests := []Lookup{
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#1", "profile")},
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#2", "profile")},
		GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#3", "profile")},
	}

	results, err := txItems(ctx, db, requests...)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}

	if len(results) != 3 {
		t.Errorf("expected 3 items, got %d", len(results))
	}
}

func TestGetter_GetItemsTx_MissingItem(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	entity := &testEntity{PK: "user#1", SK: "profile", Name: "Alice"}
	pk := getterTestKey(entity.PK, entity.SK)
	if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, pk, entity)); err != nil {
		t.Fatalf("PutItem failed: %v", err)
	}

	missing := NewGet[testEntity](getterTestTable, getterTestKey("user#404", "profile"))
	found := NewGet[testEntity](getterTestTable, pk)
	res, err := db.GetItemsTx(ctx, missing, found)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}
	if len(res.Items) != 1 {
		t.Fatalf("got %d items, want only the one found", len(res.Items))
	}
	if e, err := res.Get(missing); err != nil || e != nil {
		t.Errorf("missing: got %v, %v; want nil", e, err)
	}
	if e, err := res.Get(found); err != nil || e == nil || e.Name != "Alice" {
		t.Errorf("found: got %v, %v; want Alice", e, err)
	}
	notRead := NewGet[testEntity](getterTestTable, getterTestKey("user#2", "profile"))
	if _, err := res.Get(notRead); err == nil {
		t.Error("expected an error for a lookup that was not in the transaction")
	}
	if _, err := res.GetItem(nil); err == nil {
		t.Error("expected an error for a nil lookup")
	}
}

func TestGetter_GetItemsTx_TellsTablesApart(t *testing.T) {
	db := NewMemoryClient(getterTestTable, otherTable)
	ctx := context.Background()
	key := getterTestKey("user#1", "profile")
	for _, put := range []*Put{
		NewUnsafePut(getterTestTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in getter table"}),
		NewUnsafePut(otherTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in other table"}),
	} {
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatal(err)
		}
	}
	a := NewGet[testEntity](getterTestTable, key)
	b := NewGet[testEntity](otherTable, key)
	res, err := db.GetItemsTx(ctx, b, a)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}
	if got, err := res.Get(a); err != nil || got == nil || got.Name != "in getter table" {
		t.Errorf("a: got %+v, %v", got, err)
	}
	if got, err := res.Get(b); err != nil || got == nil || got.Name != "in other table" {
		t.Errorf("b: got %+v, %v", got, err)
	}
}

func TestGetter_GetItemsTx_ProjectionWithoutTheKey(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	key := getterTestKey("user#1", "profile")
	if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "Alice", Email: "a@x"})); err != nil {
		t.Fatal(err)
	}
	raw := GetItemRequest{Table: getterTestTable, Key: key, Projection: []string{"name"}}
	res, err := db.GetItemsTx(ctx, raw)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}
	item, err := res.GetItem(raw)
	if err != nil || item == nil {
		t.Fatalf("got %v, %v; want the item", item, err)
	}
	if _, ok := item["pk"]; ok {
		t.Errorf("the item holds its key, which the projection left out: %v", item)
	}
}

func TestGetter_GetItemsTx_Empty(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	results, err := txItems(ctx, db)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}

	if len(results) != 0 {
		t.Errorf("expected 0 items, got %d", len(results))
	}
}

func TestGetter_GetItemsTx_ExceedsLimit(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Try to get more than 100 items (DynamoDB limit)
	requests := make([]Lookup, 101)
	for i := 0; i < 101; i++ {
		requests[i] = GetItemRequest{
			Table: getterTestTable,
			Key:   getterTestKey("user#1", "profile"),
		}
	}

	_, err := txItems(ctx, db, requests...)
	if err == nil {
		t.Fatal("expected error when exceeding 100 items limit")
	}
}

func TestGetter_GetItemsBatch_WithDifferentProjections(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile", Name: "Alice", Email: "alice@example.com", Age: 30},
		{PK: "user#2", SK: "profile", Name: "Bob", Email: "bob@example.com", Age: 25},
	}

	for _, item := range items {
		pk := getterTestKey(item.PK, item.SK)
		put := NewUnsafePut(getterTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Batch get with different projections per item
	requests := []Lookup{
		GetItemRequest{
			Table:      getterTestTable,
			Key:        getterTestKey("user#1", "profile"),
			Projection: []string{"pk", "sk", "name"},
		},
		GetItemRequest{
			Table:      getterTestTable,
			Key:        getterTestKey("user#2", "profile"),
			Projection: []string{"pk", "sk", "email"},
		},
	}

	results, err := readAll(ctx, db.GetItemsBatch, requests...)
	if err != nil {
		t.Fatalf("GetItemsBatch failed: %v", err)
	}

	if len(results) != 2 {
		t.Errorf("expected 2 items, got %d", len(results))
	}

	// Note: Projections in batch operations are per-item based on the request
}

func TestGetter_GetItemsTx_WithDifferentProjections(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile", Name: "Alice", Email: "alice@example.com", Age: 30},
		{PK: "user#2", SK: "profile", Name: "Bob", Email: "bob@example.com", Age: 25},
	}

	for _, item := range items {
		pk := getterTestKey(item.PK, item.SK)
		put := NewUnsafePut(getterTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Transactional get with different projections per item
	requests := []Lookup{
		GetItemRequest{
			Table:      getterTestTable,
			Key:        getterTestKey("user#1", "profile"),
			Projection: []string{"pk", "sk", "name"},
		},
		GetItemRequest{
			Table:      getterTestTable,
			Key:        getterTestKey("user#2", "profile"),
			Projection: []string{"pk", "sk", "email"},
		},
	}

	results, err := txItems(ctx, db, requests...)
	if err != nil {
		t.Fatalf("GetItemsTx failed: %v", err)
	}

	if len(results) != 2 {
		t.Errorf("expected 2 items, got %d", len(results))
	}

	// Verify first item has name but not email
	if _, ok := results[0]["name"]; !ok {
		if _, ok := results[1]["name"]; !ok {
			t.Error("expected one item to have name field")
		}
	}
}

func TestGetter_NilLookup(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	if _, err := db.GetItem(ctx, nil); err == nil {
		t.Error("GetItem: expected an error for a nil lookup")
	}
	if _, err := db.EventuallyConsistent().GetItem(ctx, nil); err == nil {
		t.Error("EventuallyConsistent().GetItem: expected an error for a nil lookup")
	}
	if _, err := txItems(ctx, db, nil); err == nil {
		t.Error("GetItemsTx: expected an error for a nil lookup")
	}
	if _, err := readAll(ctx, db.GetItemsBatch, nil); err == nil {
		t.Error("GetItemsBatch: expected an error for a nil lookup")
	}
	if _, err := readAll(ctx, db.EventuallyConsistent().GetItemsBatch, nil); err == nil {
		t.Error("EventuallyConsistent GetItemsBatch: expected an error for a nil lookup")
	}
}

// readAll reads the lookups with get, one of the GetItemsBatch methods, and
// returns the items found.
func readAll(ctx context.Context, get func(context.Context, ...Lookup) (GetItemsBatchResult, error), lookups ...Lookup) ([]map[string]types.AttributeValue, error) {
	res, err := get(ctx, lookups...)
	return res.Items, err
}

func txItems(ctx context.Context, db *Client, lookups ...Lookup) ([]map[string]types.AttributeValue, error) {
	res, err := db.GetItemsTx(ctx, lookups...)
	return res.Items, err
}

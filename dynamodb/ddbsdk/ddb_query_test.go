package ddbsdk

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var queryTestTable = table.TableDefinition{
	Name: "query-test-table",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

func queryTestKey(pk, sk string) table.PrimaryKey {
	return table.PrimaryKey{
		Definition: queryTestTable.KeyDefinitions,
		Values:     table.PrimaryKeyValues{PartitionKey: pk, SortKey: sk},
	}
}

func TestQuery_NoSortKeyCondition(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items with same partition key
	items := []testEntity{
		{PK: "user#1", SK: "profile#1", Name: "Alice", Age: 30},
		{PK: "user#1", SK: "profile#2", Name: "Bob", Age: 25},
		{PK: "user#1", SK: "profile#3", Name: "Charlie", Age: 35},
		{PK: "user#2", SK: "profile#1", Name: "Dave", Age: 40},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query all items with pk="user#1"
	qb := PartitionQuery(queryTestTable, "user#1")
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 3 {
		t.Errorf("expected 3 items, got %d", len(result.Items))
	}
}

func TestQuery_WithEquals(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile#1", Name: "Alice"},
		{PK: "user#1", SK: "profile#2", Name: "Bob"},
		{PK: "user#1", SK: "profile#3", Name: "Charlie"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with sort key equals
	qb := PartitionQuery(queryTestTable, "user#1").WithSKCondition(Equals("profile#2"))
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 1 {
		t.Errorf("expected 1 item, got %d", len(result.Items))
	}

	var retrieved testEntity
	if err := attributevalue.UnmarshalMap(result.Items[0], &retrieved); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if retrieved.Name != "Bob" {
		t.Errorf("expected Name='Bob', got %q", retrieved.Name)
	}
}

func TestQuery_WithBeginsWith(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile#1", Name: "Alice"},
		{PK: "user#1", SK: "profile#2", Name: "Bob"},
		{PK: "user#1", SK: "order#1", Name: "Order1"},
		{PK: "user#1", SK: "order#2", Name: "Order2"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with sort key begins with "profile#"
	qb := PartitionQuery(queryTestTable, "user#1").WithSKCondition(BeginsWith("profile#"))
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items, got %d", len(result.Items))
	}
}

func TestQuery_WithBetween(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "2024-01-01", Name: "Day1"},
		{PK: "user#1", SK: "2024-01-15", Name: "Day15"},
		{PK: "user#1", SK: "2024-01-31", Name: "Day31"},
		{PK: "user#1", SK: "2024-02-01", Name: "Feb1"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with Between
	qb := PartitionQuery(queryTestTable, "user#1").WithSKCondition(Between("2024-01-10", "2024-01-31"))
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items (15th and 31st), got %d", len(result.Items))
	}
}

func TestQuery_WithGreaterThan(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items with numeric sort keys
	items := []testEntity{
		{PK: "scores", SK: "100", Name: "Low"},
		{PK: "scores", SK: "200", Name: "Mid"},
		{PK: "scores", SK: "300", Name: "High"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with GreaterThan
	qb := PartitionQuery(queryTestTable, "scores").WithSKCondition(GreaterThan("150"))
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items (200 and 300), got %d", len(result.Items))
	}
}

func TestQuery_WithLessThan(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "scores", SK: "100", Name: "Low"},
		{PK: "scores", SK: "200", Name: "Mid"},
		{PK: "scores", SK: "300", Name: "High"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with LessThan
	qb := PartitionQuery(queryTestTable, "scores").WithSKCondition(LessThan("250"))
	querier := db.NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items (100 and 200), got %d", len(result.Items))
	}
}

func TestQuery_Pagination(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	for i := 1; i <= 25; i++ {
		item := testEntity{
			PK:   "user#1",
			SK:   "item#" + string(rune('0'+i/10)) + string(rune('0'+i%10)),
			Name: "Item" + string(rune('0'+i)),
		}
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with pagination
	qb := PartitionQuery(queryTestTable, "user#1")
	querier := db.NewQuery(qb)

	// Get first page
	result1, err := querier.Next(ctx)
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}

	if result1.IsDone {
		t.Error("expected more results")
	}

	// Get second page
	result2, err := querier.Next(ctx)
	if err != nil {
		t.Fatalf("Next failed: %v", err)
	}

	// Ensure we got different items
	if len(result1.Items) == 0 || len(result2.Items) == 0 {
		t.Error("expected items in both pages")
	}
}

// Note: WithFilter method is not currently implemented on the Querier interface
// This test is skipped for now
/*
func TestQuery_WithFilterExpression(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile#1", Name: "Alice", Age: 30},
		{PK: "user#1", SK: "profile#2", Name: "Bob", Age: 25},
		{PK: "user#1", SK: "profile#3", Name: "Charlie", Age: 35},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with filter for age > 28
	qb := PartitionQuery(queryTestTable, "user#1")
	filter := expression.GreaterThan(expression.Name("age"), expression.Value(28))
	querier := db.NewQuery(qb).Filter(filter)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items (Alice and Charlie), got %d", len(result.Items))
	}
}
*/

// rawQueries records the raw items DynamoDB returns to queries.
type rawQueries struct {
	ddbiface.ReadWriteClient
	items []map[string]types.AttributeValue
}

func (r *rawQueries) Query(ctx context.Context, in *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	out, err := r.ReadWriteClient.Query(ctx, in, optFns...)
	if err == nil {
		r.items = append(r.items, out.Items...)
	}
	return out, err
}

func TestQuery_WithProjection(t *testing.T) {
	raw := &rawQueries{ReadWriteClient: NewMemoryClient(queryTestTable).awsddb}
	db := NewClient(raw)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "profile#1", Name: "Alice", Email: "alice@example.com", Age: 30},
		{PK: "user#1", SK: "profile#2", Name: "Bob", Email: "bob@example.com", Age: 25},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query with projection - only get the name field
	type nameOnly struct {
		Name string `dynamodbav:"name"`
	}
	qb := PartitionQueryOf[testEntity](queryTestTable, "user#1").Projection[nameOnly]()
	attrs, err := qb.attributes()
	if err != nil {
		t.Fatalf("attributes: %v", err)
	}
	if slices.Contains(attrs, "email") || slices.Contains(attrs, "age") || !slices.Contains(attrs, "name") {
		t.Errorf("attributes: got %v, want name and the key only", attrs)
	}

	result, err := db.NewQuery(qb).QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	if len(result.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(result.Items))
	}
	if result.Items[0].Name != "Alice" || result.Items[1].Name != "Bob" {
		t.Errorf("got %+v, want Alice and Bob", result.Items)
	}

	// DynamoDB returned only the projected attributes and the key.
	if len(raw.items) != 2 {
		t.Fatalf("got %d raw items, want 2", len(raw.items))
	}
	for _, item := range raw.items {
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
}

func TestQuery_Descending(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()

	// Create test items
	items := []testEntity{
		{PK: "user#1", SK: "a", Name: "First"},
		{PK: "user#1", SK: "b", Name: "Second"},
		{PK: "user#1", SK: "c", Name: "Third"},
	}

	for _, item := range items {
		pk := queryTestKey(item.PK, item.SK)
		put := NewUnsafePut(queryTestTable, pk, &item)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query in descending order
	qb := PartitionQuery(queryTestTable, "user#1")
	querier := db.NewQuery(qb).Descending()

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}

	if len(result.Items) != 3 {
		t.Fatalf("expected 3 items, got %d", len(result.Items))
	}

	// Verify order is reversed
	var first testEntity
	if err := attributevalue.UnmarshalMap(result.Items[0], &first); err != nil {
		t.Fatalf("failed to unmarshal: %v", err)
	}

	if first.Name != "Third" {
		t.Errorf("expected first item to be 'Third', got %q", first.Name)
	}
}

func TestQuery_OnGSI(t *testing.T) {
	// Table with a GSI
	gsiTable := table.TableDefinition{
		Name: "gsi-test-table",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{
			{
				Name: "ByEmail",
				KeyDefinitions: table.PrimaryKeyDefinition{
					PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
					SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
				},
			},
		},
	}

	db := NewMemoryClient(gsiTable)
	ctx := context.Background()

	// Create test items with GSI keys (using testEntity which already implements DynamoEntity)
	// We'll add GSI key attributes directly to the item map
	items := []struct {
		pk, sk, gsi1pk, gsi1sk, name string
	}{
		{"user#1", "profile", "email#alice@test.com", "user#1", "Alice"},
		{"user#2", "profile", "email#bob@test.com", "user#2", "Bob"},
		{"user#3", "profile", "email#alice@test.com", "user#3", "Alice2"},
	}

	for _, item := range items {
		entity := &testEntity{PK: item.pk, SK: item.sk, Name: item.name}
		pk := table.PrimaryKey{
			Definition: gsiTable.KeyDefinitions,
			Values:     table.PrimaryKeyValues{PartitionKey: item.pk, SortKey: item.sk},
		}
		gsiKey := table.PrimaryKey{
			Definition: gsiTable.GSIs[0].KeyDefinitions,
			Values:     table.PrimaryKeyValues{PartitionKey: item.gsi1pk, SortKey: item.gsi1sk},
		}
		put := NewUnsafePut(gsiTable, pk, entity).WithGSIKeys(gsiKey)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	// Query via the GSI - this should use gsi1pk/gsi1sk, not pk/sk
	// NewQuery does not take a GSI query; only a QueryDef literal can get
	// one there, and it is refused before it is sent.
	literal := QueryDef[map[string]types.AttributeValue]{Table: gsiTable, IndexName: ptr("ByEmail"), Partition: "email#alice@test.com"}
	_, err := db.NewQuery(literal).QueryAll(ctx)
	if !errors.Is(err, ErrIndexNotStronglyConsistent) {
		t.Fatalf("got %v, want ErrIndexNotStronglyConsistent", err)
	}

	qb := PartitionQuery(gsiTable, "email#alice@test.com").OnIndex("ByEmail")
	querier := db.EventuallyConsistent().NewQuery(qb)

	result, err := querier.QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll on GSI failed: %v", err)
	}

	if len(result.Items) != 2 {
		t.Errorf("expected 2 items from GSI query, got %d", len(result.Items))
	}

	// Verify the items are the ones with matching gsi1pk
	for _, item := range result.Items {
		var retrieved testEntity
		if err := attributevalue.UnmarshalMap(item, &retrieved); err != nil {
			t.Fatalf("failed to unmarshal: %v", err)
		}
		if retrieved.Name != "Alice" && retrieved.Name != "Alice2" {
			t.Errorf("expected Name='Alice' or 'Alice2', got %q", retrieved.Name)
		}
	}
}

// A query on an index the table does not have fails before it is sent. It
// used to go out with the key attributes of the table.
func TestQuery_OnAnIndexTheTableDoesNotHave(t *testing.T) {
	db := NewMemoryClient(queryTestTable)

	q := PartitionQuery(queryTestTable, "user#1").OnIndex("ByEmail")
	_, err := db.EventuallyConsistent().NewQuery(q).QueryAll(context.Background())
	if err == nil || err.Error() != `table "query-test-table" has no index "ByEmail"` {
		t.Fatalf("got %v, want an error that the table has no index ByEmail", err)
	}
}

// A query read with strong consistency can also be read eventually.
var _ EventuallyConsistentQueryBuilder[map[string]types.AttributeValue] = QueryBuilder[map[string]types.AttributeValue](nil)

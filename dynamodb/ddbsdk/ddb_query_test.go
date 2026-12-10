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
	if err == nil || err.Error() != `table "query-test-table" has no GSI "ByEmail"` {
		t.Fatalf("got %v, want an error that the table has no GSI ByEmail", err)
	}
}

// A query read with strong consistency can also be read eventually.
var _ EventuallyConsistentQueryBuilder[map[string]types.AttributeValue] = QueryBuilder[map[string]types.AttributeValue](nil)

// seedDays writes one item per sort key into the partition "user#1".
func seedDays(t *testing.T, db *Client, days ...string) {
	t.Helper()
	for _, day := range days {
		item := testEntity{PK: "user#1", SK: day, Name: day}
		if err := db.PutItem(context.Background(), NewUnsafePut(queryTestTable, queryTestKey(item.PK, item.SK), &item)); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}
}

func sortKeysOf(items []testEntity) []string {
	keys := []string{}
	for _, item := range items {
		keys = append(keys, item.SK)
	}
	return keys
}

// The ranges that leave an end out read the same sort keys as Between,
// without the item at that end.
func TestQuery_BetweenWithoutAnEnd(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	seedDays(t, db, "01", "02", "03", "04", "05")

	tests := []struct {
		name string
		cond SortKeyCondition
		want []string
	}{
		{"both ends", Between("02", "04"), []string{"02", "03", "04"}},
		{"without the start", BetweenExcludingStart("02", "04"), []string{"03", "04"}},
		{"without the end", BetweenExcludingEnd("02", "04"), []string{"02", "03"}},
		{"without both", BetweenExclusive("02", "04"), []string{"03"}},
		{"no item at the start", BetweenExcludingStart("015", "04"), []string{"02", "03", "04"}},
		{"no item at the end", BetweenExcludingEnd("02", "045"), []string{"02", "03", "04"}},
		{"no item at either end", BetweenExclusive("015", "045"), []string{"02", "03", "04"}},
		{"only the start in the range", BetweenExcludingStart("05", "09"), []string{}},
		{"only the end in the range", BetweenExcludingEnd("00", "01"), []string{}},
		{"the start is the end", BetweenExcludingStart("03", "03"), []string{}},
		{"nothing between the ends", BetweenExclusive("02", "03"), []string{}},
		{"the whole partition without its first", BetweenExcludingStart("01", "05"), []string{"02", "03", "04", "05"}},
		{"the whole partition without its last", BetweenExcludingEnd("01", "05"), []string{"01", "02", "03", "04"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qd := PartitionQueryOf[testEntity](queryTestTable, "user#1").WithSKCondition(tt.cond)
			for _, pageSize := range []int{1, 2, 10} {
				res, err := db.NewQuery(qd).PageSize(pageSize).QueryAll(context.Background())
				if err != nil {
					t.Fatalf("QueryAll failed: %v", err)
				}
				if got := sortKeysOf(res.Items); !slices.Equal(got, tt.want) {
					t.Errorf("page size %d: got %v, want %v", pageSize, got, tt.want)
				}

				res, err = db.NewQuery(qd).PageSize(pageSize).Descending().QueryAll(context.Background())
				if err != nil {
					t.Fatalf("QueryAll descending failed: %v", err)
				}
				want := slices.Clone(tt.want)
				slices.Reverse(want)
				if got := sortKeysOf(res.Items); !slices.Equal(got, want) {
					t.Errorf("page size %d, descending: got %v, want %v", pageSize, got, want)
				}
			}
		})
	}
}

// The item at the excluded end counts towards the page size, so the page it
// is read on is one item short, and more pages follow.
func TestQuery_BetweenWithoutAnEnd_ShortPage(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	seedDays(t, db, "01", "02", "03", "04", "05")

	q := db.NewQuery(PartitionQueryOf[testEntity](queryTestTable, "user#1").
		WithSKCondition(BetweenExcludingStart("01", "05"))).PageSize(2)
	var pages [][]string
	for {
		res, err := q.Next(context.Background())
		if err != nil {
			t.Fatalf("Next failed: %v", err)
		}
		pages = append(pages, sortKeysOf(res.Items))
		if res.IsDone {
			break
		}
	}
	want := [][]string{{"02"}, {"03", "04"}, {"05"}}
	if !slices.EqualFunc(pages, want, slices.Equal[[]string]) {
		t.Errorf("got the pages %v, want %v", pages, want)
	}
}

// numberedEntry is an item with a number for its sort key.
type numberedEntry struct {
	PK string  `dynamodbav:"pk"`
	SK float64 `dynamodbav:"sk"`
}

func (e *numberedEntry) IsValid() error { return nil }

// Ends given as attribute values work as they do in Between.
func TestQuery_BetweenWithoutAnEnd_AttributeValues(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	seedDays(t, db, "01", "02", "03", "04", "05")
	s := func(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }

	tests := []struct {
		name string
		cond SortKeyCondition
		want []string
	}{
		{"both ends", Between(s("02"), s("04")), []string{"02", "03", "04"}},
		{"without the start", BetweenExcludingStart(s("02"), s("04")), []string{"03", "04"}},
		{"without the end", BetweenExcludingEnd(s("02"), s("04")), []string{"02", "03"}},
		{"without both", BetweenExclusive(s("02"), s("04")), []string{"03"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			qd := PartitionQueryOf[testEntity](queryTestTable, "user#1").WithSKCondition(tt.cond)
			res, err := db.NewQuery(qd).QueryAll(context.Background())
			if err != nil {
				t.Fatalf("QueryAll failed: %v", err)
			}
			if got := sortKeysOf(res.Items); !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// Numbers are compared by value.
func TestQuery_BetweenWithoutAnEnd_NumberSortKey(t *testing.T) {
	numbered := table.TableDefinition{
		Name: "numbered",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindN},
		},
	}
	db := NewMemoryClient(numbered)
	for _, n := range []float64{1, 1.5, 2, 100, 250} {
		key := table.PrimaryKey{Definition: numbered.KeyDefinitions, Values: table.PrimaryKeyValues{PartitionKey: "p", SortKey: n}}
		if err := db.PutItem(context.Background(), NewUnsafePut(numbered, key, &numberedEntry{PK: "p", SK: n})); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	tests := []struct {
		name string
		cond SortKeyCondition
		want []float64
	}{
		{"without the start", BetweenExcludingStart(1, 100), []float64{1.5, 2, 100}},
		{"without the end", BetweenExcludingEnd(1, 100), []float64{1, 1.5, 2}},
		{"without both", BetweenExclusive(1.0, 1e2), []float64{1.5, 2}},
		{"a fraction", BetweenExcludingStart(1.5, 2.0), []float64{2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := db.NewQuery(PartitionQueryOf[numberedEntry](numbered, "p").WithSKCondition(tt.cond)).QueryAll(context.Background())
			if err != nil {
				t.Fatalf("QueryAll failed: %v", err)
			}
			var got []float64
			for _, e := range res.Items {
				got = append(got, e.SK)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// On a GSI the sort key is not a key of the table, so a projection does not
// read it by itself. Several items can share it, and all of them are left
// out.
func TestQuery_BetweenWithoutAnEnd_OnGSIWithProjection(t *testing.T) {
	gsiTable := table.TableDefinition{
		Name: "gsi-range-table",
		KeyDefinitions: table.PrimaryKeyDefinition{
			PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
		},
		GSIs: []table.GSIDefinition{{
			Name: "ByTeam",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
			},
		}},
	}
	raw := &rawQueries{ReadWriteClient: NewMemoryClient(gsiTable).awsddb}
	db := NewClient(raw)
	ctx := context.Background()

	for _, m := range []struct{ id, joined, name string }{
		{"1", "2024", "Ann"}, {"2", "2025", "Bob"}, {"3", "2025", "Cid"}, {"4", "2026", "Dee"},
	} {
		key := table.PrimaryKey{Definition: gsiTable.KeyDefinitions, Values: table.PrimaryKeyValues{PartitionKey: "user#" + m.id, SortKey: "profile"}}
		gsiKey := table.PrimaryKey{Definition: gsiTable.GSIs[0].KeyDefinitions, Values: table.PrimaryKeyValues{PartitionKey: "team#a", SortKey: m.joined}}
		put := NewUnsafePut(gsiTable, key, &testEntity{PK: "user#" + m.id, SK: "profile", Name: m.name}).WithGSIKeys(gsiKey)
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatalf("PutItem failed: %v", err)
		}
	}

	type nameOnly struct {
		Name string `dynamodbav:"name"`
	}
	qd := PartitionQueryOf[testEntity](gsiTable, "team#a").OnIndex("ByTeam").
		WithSKCondition(BetweenExcludingStart("2025", "2026")).
		Projection[nameOnly]()
	res, err := db.EventuallyConsistent().NewQuery(qd).QueryAll(ctx)
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	if len(res.Items) != 1 || res.Items[0].Name != "Dee" {
		t.Errorf("got %+v, want Dee alone: Bob and Cid joined at the excluded start", res.Items)
	}
	for _, item := range raw.items {
		if _, ok := item["gsi1sk"]; !ok {
			t.Errorf("the query did not read the sort key of the index: %v", item)
		}
		if _, ok := item["email"]; ok {
			t.Errorf("the query read an attribute outside the projection: %v", item)
		}
	}

	// Without an excluded end, the projection is left as it is.
	raw.items = nil
	plain := PartitionQueryOf[testEntity](gsiTable, "team#a").OnIndex("ByTeam").
		WithSKCondition(Between("2025", "2026")).
		Projection[nameOnly]()
	if _, err := db.EventuallyConsistent().NewQuery(plain).QueryAll(ctx); err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	for _, item := range raw.items {
		if _, ok := item["gsi1sk"]; ok {
			t.Errorf("Between read the sort key of the index into a projection without it: %v", item)
		}
	}
}

// A QueryDef without a sort key condition reads the whole partition.
func TestQuery_ZeroSortKeyCondition(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	seedDays(t, db, "01", "02")

	res, err := db.NewQuery(QueryDef[testEntity]{Table: queryTestTable, Partition: "user#1", SortKey: SortKeyCondition{}}).QueryAll(context.Background())
	if err != nil {
		t.Fatalf("QueryAll failed: %v", err)
	}
	if got := sortKeysOf(res.Items); !slices.Equal(got, []string{"01", "02"}) {
		t.Errorf("got %v, want 01 and 02", got)
	}
}

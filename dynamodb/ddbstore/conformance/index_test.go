package conformance

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// gsi1 is a query for one partition of gsi1 on the main table.
func (e *env) gsi1(gsi1pk string) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                 e.table(tableMain),
		IndexName:                 aws.String("gsi1"),
		KeyConditionExpression:    aws.String("gsi1pk = :pk"),
		ExpressionAttributeValues: item{":pk": S(gsi1pk)},
	}
}

// gsi2 is a query for one partition of gsi2, the index without a sort key.
func (e *env) gsi2(gsi2pk string) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                 e.table(tableMain),
		IndexName:                 aws.String("gsi2"),
		KeyConditionExpression:    aws.String("gsi2pk = :pk"),
		ExpressionAttributeValues: item{":pk": S(gsi2pk)},
	}
}

// requireIndex waits until the query returns exactly the wanted sort keys
// of the table, in any order.
func (e *env) requireIndex(t *testing.T, q *dynamodb.QueryInput, wantSKs ...string) {
	t.Helper()
	e.eventually(t, func() error {
		got := sorted(strs(e.queryAll(t, q), "sk"))
		if want := sorted(wantSKs); fmt.Sprint(got) != fmt.Sprint(want) {
			return fmt.Errorf("index %s holds table sort keys %v, want %v", *q.IndexName, got, want)
		}
		return nil
	})
}

var indexCases = []testCase{
	{"items_with_the_same_index_key_are_all_kept", func(t *testing.T, e *env) {
		pk := e.pk(t)
		for _, sk := range []string{"a", "b", "c"} {
			e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S(sk), "gsi1pk": S(pk), "gsi1sk": S("same")})
		}
		e.requireIndex(t, e.gsi1(pk), "a", "b", "c")
	}},
	{"index_without_sort_key_keeps_every_item_of_a_partition", func(t *testing.T, e *env) {
		pk := e.pk(t)
		for _, sk := range []string{"a", "b", "c"} {
			e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S(sk), "gsi2pk": S(pk)})
		}
		e.requireIndex(t, e.gsi2(pk), "a", "b", "c")
	}},
	{"index_returns_the_whole_item", func(t *testing.T, e *env) {
		pk := e.pk(t)
		it := item{"pk": S(pk), "sk": S("a"), "gsi1pk": S(pk), "gsi1sk": S("x"), "extra": M(item{"k": N("1")})}
		e.put(t, e.table(tableMain), it)
		e.requireIndex(t, e.gsi1(pk), "a")
		requireItem(t, it, e.queryAll(t, e.gsi1(pk))[0])
	}},
	{"item_without_the_index_keys_is_not_indexed", func(t *testing.T, e *env) {
		pk := e.pk(t)
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("both"), "gsi1pk": S(pk), "gsi1sk": S("x")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("only-pk"), "gsi1pk": S(pk)})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("only-sk"), "gsi1sk": S("x")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("neither")})
		e.requireIndex(t, e.gsi1(pk), "both")
	}},
	{"index_orders_by_its_own_sort_key", func(t *testing.T, e *env) {
		pk := e.pk(t)
		// Table sort keys run opposite to index sort keys.
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("a"), "gsi1pk": S(pk), "gsi1sk": S("3")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("b"), "gsi1pk": S(pk), "gsi1sk": S("2")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("c"), "gsi1pk": S(pk), "gsi1sk": S("1")})
		e.requireIndex(t, e.gsi1(pk), "a", "b", "c")

		q := e.gsi1(pk)
		require.Equal(t, []string{"c", "b", "a"}, strs(e.queryAll(t, q), "sk"))
		q.ScanIndexForward = aws.Bool(false)
		require.Equal(t, []string{"a", "b", "c"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"index_sort_key_condition", func(t *testing.T, e *env) {
		pk := e.pk(t)
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("a"), "gsi1pk": S(pk), "gsi1sk": S("order#1")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("b"), "gsi1pk": S(pk), "gsi1sk": S("order#2")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("c"), "gsi1pk": S(pk), "gsi1sk": S("user#1")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("d"), "gsi1pk": S(pk), "gsi1sk": S("order#1")})
		e.requireIndex(t, e.gsi1(pk), "a", "b", "c", "d")

		q := e.gsi1(pk)
		q.KeyConditionExpression = aws.String("gsi1pk = :pk AND begins_with(gsi1sk, :sk)")
		q.ExpressionAttributeValues[":sk"] = S("order#")
		require.Equal(t, []string{"a", "b", "d"}, sorted(strs(e.queryAll(t, q), "sk")))

		q.KeyConditionExpression = aws.String("gsi1pk = :pk AND gsi1sk = :sk")
		q.ExpressionAttributeValues[":sk"] = S("order#1")
		require.Equal(t, []string{"a", "d"}, sorted(strs(e.queryAll(t, q), "sk")))
	}},
	{"changing_the_index_key_moves_the_item", func(t *testing.T, e *env) {
		pk := e.pk(t)
		key := item{"pk": S(pk), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"gsi1pk": S(pk + "#old"), "gsi1sk": S("x")}))
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("stays"), "gsi1pk": S(pk + "#old"), "gsi1sk": S("x")})
		e.requireIndex(t, e.gsi1(pk+"#old"), "a", "stays")

		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET gsi1pk = :new"),
			ExpressionAttributeValues: item{":new": S(pk + "#new")},
		})
		require.NoError(t, err)
		e.requireIndex(t, e.gsi1(pk+"#new"), "a")
		e.requireIndex(t, e.gsi1(pk+"#old"), "stays")
	}},
	{"replacing_an_item_replaces_its_index_entry", func(t *testing.T, e *env) {
		pk := e.pk(t)
		key := item{"pk": S(pk), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"gsi1pk": S(pk), "gsi1sk": S("first"), "gsi2pk": S(pk)}))
		e.requireIndex(t, e.gsi1(pk), "a")
		e.requireIndex(t, e.gsi2(pk), "a")

		// The replacement has a new gsi1 sort key, and no gsi2 key at all.
		e.put(t, e.table(tableMain), merge(key, item{"gsi1pk": S(pk), "gsi1sk": S("second")}))
		e.requireIndex(t, e.gsi2(pk))
		e.eventually(t, func() error {
			if got := strs(e.queryAll(t, e.gsi1(pk)), "gsi1sk"); fmt.Sprint(got) != "[second]" {
				return fmt.Errorf("gsi1 holds index sort keys %v, want [second]", got)
			}
			return nil
		})
	}},
	{"removing_an_index_key_attribute_removes_the_entry", func(t *testing.T, e *env) {
		pk := e.pk(t)
		key := item{"pk": S(pk), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"gsi1pk": S(pk), "gsi1sk": S("x")}))
		e.requireIndex(t, e.gsi1(pk), "a")
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression: aws.String("REMOVE gsi1sk"),
		})
		require.NoError(t, err)
		e.requireIndex(t, e.gsi1(pk))
	}},
	{"deleting_an_item_removes_only_its_own_entry", func(t *testing.T, e *env) {
		pk := e.pk(t)
		for _, sk := range []string{"a", "b"} {
			e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S(sk), "gsi1pk": S(pk), "gsi1sk": S("same")})
		}
		e.requireIndex(t, e.gsi1(pk), "a", "b")
		_, err := e.db.DeleteItem(ctx(t), &dynamodb.DeleteItemInput{
			TableName: e.table(tableMain), Key: item{"pk": S(pk), "sk": S("a")},
		})
		require.NoError(t, err)
		e.requireIndex(t, e.gsi1(pk), "b")
	}},
	{"batch_and_transaction_writes_maintain_the_index", func(t *testing.T, e *env) {
		pk := e.pk(t)
		table := *e.table(tableMain)
		entry := func(sk string) item {
			return item{"pk": S(pk), "sk": S(sk), "gsi1pk": S(pk), "gsi1sk": S("same")}
		}
		_, err := e.db.BatchWriteItem(ctx(t), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{table: {
				{PutRequest: &types.PutRequest{Item: entry("a")}},
				{PutRequest: &types.PutRequest{Item: entry("b")}},
			}},
		})
		require.NoError(t, err)
		_, err = e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: &table, Item: entry("c")}},
				{Put: &types.Put{TableName: &table, Item: entry("d")}},
			},
		})
		require.NoError(t, err)
		e.requireIndex(t, e.gsi1(pk), "a", "b", "c", "d")

		_, err = e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Delete: &types.Delete{TableName: &table, Key: item{"pk": S(pk), "sk": S("a")}}},
				{Update: &types.Update{
					TableName: &table, Key: item{"pk": S(pk), "sk": S("c")},
					UpdateExpression: aws.String("REMOVE gsi1pk"),
				}},
			},
		})
		require.NoError(t, err)
		_, err = e.db.BatchWriteItem(ctx(t), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{table: {
				{DeleteRequest: &types.DeleteRequest{Key: item{"pk": S(pk), "sk": S("b")}}},
			}},
		})
		require.NoError(t, err)
		e.requireIndex(t, e.gsi1(pk), "d")
	}},
	{"index_pages_through_items_sharing_a_key", func(t *testing.T, e *env) {
		pk := e.pk(t)
		for _, sk := range []string{"a", "b", "c", "d", "e"} {
			e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S(sk), "gsi2pk": S(pk)})
		}
		e.requireIndex(t, e.gsi2(pk), "a", "b", "c", "d", "e")

		q := e.gsi2(pk)
		q.Limit = aws.Int32(2)
		var got []string
		for page := 0; ; page++ {
			require.Less(t, page, 10)
			out, err := e.db.Query(ctx(t), q)
			require.NoError(t, err)
			require.LessOrEqual(t, len(out.Items), 2)
			got = append(got, strs(out.Items, "sk")...)
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			// The key names the item in the index and in the table.
			require.Equal(t, []string{"gsi2pk", "pk", "sk"}, keyNames(out.LastEvaluatedKey))
			q.ExclusiveStartKey = out.LastEvaluatedKey
		}
		require.Equal(t, []string{"a", "b", "c", "d", "e"}, sorted(got), "every item exactly once")
	}},
	{"index_limit_reached_on_the_last_item_may_return_a_key", func(t *testing.T, e *env) {
		pk := e.pk(t)
		for _, sk := range []string{"a", "b"} {
			e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S(sk), "gsi1pk": S(pk), "gsi1sk": S(sk)})
		}
		e.requireIndex(t, e.gsi1(pk), "a", "b")

		q := e.gsi1(pk)
		q.Limit = aws.Int32(2)
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, strs(out.Items, "sk"))
		e.requireEndOfQuery(t, q, out, item{"pk": S(pk), "sk": S("b"), "gsi1pk": S(pk), "gsi1sk": S("b")})
	}},
	{"index_pages_with_a_sort_key", func(t *testing.T, e *env) {
		pk := e.pk(t)
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("a"), "gsi1pk": S(pk), "gsi1sk": S("1")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("b"), "gsi1pk": S(pk), "gsi1sk": S("2")})
		e.put(t, e.table(tableMain), item{"pk": S(pk), "sk": S("c"), "gsi1pk": S(pk), "gsi1sk": S("3")})
		e.requireIndex(t, e.gsi1(pk), "a", "b", "c")

		q := e.gsi1(pk)
		q.Limit = aws.Int32(2)
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, strs(out.Items, "sk"))
		requireItem(t, item{"pk": S(pk), "sk": S("b"), "gsi1pk": S(pk), "gsi1sk": S("2")}, out.LastEvaluatedKey)

		q.ExclusiveStartKey = out.LastEvaluatedKey
		out, err = e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"c"}, strs(out.Items, "sk"))
		require.Empty(t, out.LastEvaluatedKey)
	}},
	{"index_key_of_the_wrong_type_is_rejected", func(t *testing.T, e *env) {
		_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{
			TableName: e.table(tableMain),
			Item:      item{"pk": S(e.pk(t)), "sk": S("a"), "gsi1pk": N("1"), "gsi1sk": S("x")},
		})
		requireErrCode(t, err, codeValidation)
	}},
	{"consistent_read_on_an_index_is_rejected", func(t *testing.T, e *env) {
		q := e.gsi1(e.pk(t))
		q.ConsistentRead = aws.Bool(true)
		_, err := e.db.Query(ctx(t), q)
		requireErrCode(t, err, codeValidation)
	}},
	{"unknown_index_is_rejected", func(t *testing.T, e *env) {
		q := e.gsi1(e.pk(t))
		q.IndexName = aws.String("nope")
		_, err := e.db.Query(ctx(t), q)
		requireErrCode(t, err, codeValidation)
	}},
}

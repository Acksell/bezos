package conformance

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

var itemCases = []testCase{
	{"put_then_get_returns_every_attribute_type", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		it := merge(key, item{
			"str":   S("hello"),
			"num":   N("42"),
			"bin":   B(0, 1, 2, 255),
			"yes":   BOOL(true),
			"no":    BOOL(false),
			"null":  NULL(),
			"ss":    SS("a", "b"),
			"ns":    NS("1", "2"),
			"bs":    BS([]byte{1}, []byte{2}),
			"list":  L(S("a"), N("1"), L(BOOL(true))),
			"map":   M(item{"inner": M(item{"deep": S("x")}), "n": N("7")}),
			"empty": S(""),
		})
		e.put(t, e.table(tableMain), it)
		requireItem(t, it, e.get(t, e.table(tableMain), key))
	}},
	{"get_missing_item_returns_no_item_and_no_error", func(t *testing.T, e *env) {
		out, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{
			TableName: e.table(tableMain),
			Key:       item{"pk": S(e.pk(t)), "sk": S("nope")},
		})
		require.NoError(t, err)
		require.Empty(t, out.Item)
	}},
	{"put_replaces_the_whole_item", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"old": S("1"), "both": S("old")}))
		e.put(t, e.table(tableMain), merge(key, item{"both": S("new")}))
		requireItem(t, merge(key, item{"both": S("new")}), e.get(t, e.table(tableMain), key))
	}},
	{"put_return_values_all_old", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		first := merge(key, item{"v": N("1")})
		out, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{
			TableName: e.table(tableMain), Item: first, ReturnValues: types.ReturnValueAllOld,
		})
		require.NoError(t, err)
		require.Empty(t, out.Attributes, "nothing to return on the first put")

		out, err = e.db.PutItem(ctx(t), &dynamodb.PutItemInput{
			TableName: e.table(tableMain), Item: merge(key, item{"v": N("2")}), ReturnValues: types.ReturnValueAllOld,
		})
		require.NoError(t, err)
		requireItem(t, first, out.Attributes)
	}},
	{"delete_return_values_all_old", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		it := merge(key, item{"v": N("1")})
		e.put(t, e.table(tableMain), it)
		out, err := e.db.DeleteItem(ctx(t), &dynamodb.DeleteItemInput{
			TableName: e.table(tableMain), Key: key, ReturnValues: types.ReturnValueAllOld,
		})
		require.NoError(t, err)
		requireItem(t, it, out.Attributes)
		require.Empty(t, e.get(t, e.table(tableMain), key))
	}},
	{"delete_missing_item_succeeds", func(t *testing.T, e *env) {
		_, err := e.db.DeleteItem(ctx(t), &dynamodb.DeleteItemInput{
			TableName: e.table(tableMain), Key: item{"pk": S(e.pk(t)), "sk": S("nope")},
		})
		require.NoError(t, err)
	}},
	{"put_if_not_exists_fails_on_the_second_put", func(t *testing.T, e *env) {
		in := &dynamodb.PutItemInput{
			TableName:           e.table(tableMain),
			Item:                item{"pk": S(e.pk(t)), "sk": S("a")},
			ConditionExpression: aws.String("attribute_not_exists(pk)"),
		}
		_, err := e.db.PutItem(ctx(t), in)
		require.NoError(t, err)
		_, err = e.db.PutItem(ctx(t), in)
		requireErrCode(t, err, codeConditionalFailed)
	}},
	{"delete_with_failed_condition_keeps_the_item", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		it := merge(key, item{"v": N("1")})
		e.put(t, e.table(tableMain), it)
		_, err := e.db.DeleteItem(ctx(t), &dynamodb.DeleteItemInput{
			TableName: e.table(tableMain), Key: key,
			ConditionExpression:       aws.String("v = :v"),
			ExpressionAttributeValues: item{":v": N("2")},
		})
		requireErrCode(t, err, codeConditionalFailed)
		requireItem(t, it, e.get(t, e.table(tableMain), key))
	}},
	{"update_creates_the_item_when_missing", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET v = :v"),
			ExpressionAttributeValues: item{":v": N("1")},
		})
		require.NoError(t, err)
		requireItem(t, merge(key, item{"v": N("1")}), e.get(t, e.table(tableMain), key))
	}},
	{"update_attribute_name_with_a_dot_is_not_a_path", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"m": M(item{"a": N("1")})}))
		// #dotted names the top-level attribute "m.a", which does not
		// overlap with the path m.a into the map.
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET #dotted = :top, m.a = :nested"),
			ExpressionAttributeNames:  map[string]string{"#dotted": "m.a"},
			ExpressionAttributeValues: item{":top": S("top"), ":nested": N("2")},
		})
		require.NoError(t, err)
		requireItem(t, merge(key, item{"m.a": S("top"), "m": M(item{"a": N("2")})}), e.get(t, e.table(tableMain), key))
	}},
	{"update_set_remove_add_delete", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{
			"keep": S("k"), "gone": S("g"), "count": N("5"), "tags": SS("a", "b", "c"),
		}))
		out, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:         aws.String("SET added = :s, #c = #c + :one REMOVE gone ADD hits :one DELETE tags :drop"),
			ExpressionAttributeNames: map[string]string{"#c": "count"},
			ExpressionAttributeValues: item{
				":s": S("new"), ":one": N("1"), ":drop": SS("b"),
			},
			ReturnValues: types.ReturnValueAllNew,
		})
		require.NoError(t, err)
		want := merge(key, item{
			"keep": S("k"), "added": S("new"), "count": N("6"), "hits": N("1"), "tags": SS("a", "c"),
		})
		requireItem(t, want, out.Attributes)
		requireItem(t, want, e.get(t, e.table(tableMain), key))
	}},
	{"update_return_values", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		old := merge(key, item{"a": N("1"), "b": S("b"), "m": M(item{"x": N("1")})})
		e.put(t, e.table(tableMain), old)

		update := func(expr string, values item, ret types.ReturnValue) item {
			out, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
				TableName: e.table(tableMain), Key: key,
				UpdateExpression: aws.String(expr), ExpressionAttributeValues: values, ReturnValues: ret,
			})
			require.NoError(t, err)
			return out.Attributes
		}
		require.Empty(t, update("SET a = :v", item{":v": N("2")}, types.ReturnValueNone))
		requireItem(t, item{"a": N("2")}, update("SET a = :v", item{":v": N("3")}, types.ReturnValueUpdatedOld))
		requireItem(t, item{"a": N("4")}, update("SET a = :v", item{":v": N("4")}, types.ReturnValueUpdatedNew))
		// The old item is returned as it was, nested values included.
		requireItem(t, merge(old, item{"a": N("4")}), update("SET m.x = :v", item{":v": N("2")}, types.ReturnValueAllOld))
		requireItem(t, merge(old, item{"a": N("4"), "m": M(item{"x": N("3")})}), update("SET m.x = :v", item{":v": N("3")}, types.ReturnValueAllNew))
	}},
	{"update_return_values_of_a_nested_path", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"m": M(item{"x": N("1"), "y": N("2")}), "l": L(N("1"), N("2"), N("3"))}))

		update := func(expr string, values item, ret types.ReturnValue) item {
			out, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
				TableName: e.table(tableMain), Key: key,
				UpdateExpression: aws.String(expr), ExpressionAttributeValues: values, ReturnValues: ret,
			})
			require.NoError(t, err)
			return out.Attributes
		}
		// Only the part of the attribute that the update touched comes back.
		oldMap := update("SET m.x = :v", item{":v": N("5")}, types.ReturnValueUpdatedOld)
		newMap := update("SET m.x = :v", item{":v": N("6")}, types.ReturnValueUpdatedNew)
		oldList := update("SET l[1] = :v", item{":v": N("7")}, types.ReturnValueUpdatedOld)
		newList := update("SET l[1] = :v", item{":v": N("8")}, types.ReturnValueUpdatedNew)
		removed := update("REMOVE m.y", nil, types.ReturnValueUpdatedOld)
		gone := update("REMOVE m.x", nil, types.ReturnValueUpdatedNew)
		requireItem(t, item{"m": M(item{"x": N("1")})}, oldMap)
		requireItem(t, item{"m": M(item{"x": N("6")})}, newMap)
		requireItem(t, item{"l": L(N("2"))}, oldList)
		requireItem(t, item{"l": L(N("8"))}, newList)
		requireItem(t, item{"m": M(item{"y": N("2")})}, removed)
		require.Empty(t, gone)
	}},
	{"update_with_failed_condition_changes_nothing", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		it := merge(key, item{"v": N("1")})
		e.put(t, e.table(tableMain), it)
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET v = :new"),
			ConditionExpression:       aws.String("v = :expected"),
			ExpressionAttributeValues: item{":new": N("3"), ":expected": N("2")},
		})
		requireErrCode(t, err, codeConditionalFailed)
		requireItem(t, it, e.get(t, e.table(tableMain), key))
	}},
	{"update_cannot_change_a_key_attribute", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), key)
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET sk = :v"),
			ExpressionAttributeValues: item{":v": S("b")},
		})
		requireErrCode(t, err, codeValidation)
	}},
	{"concurrent_updates_of_one_item_are_all_applied", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("counter")}
		const writers = 20
		errs := make(chan error, writers)
		for i := 0; i < writers; i++ {
			go func() {
				_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
					TableName: e.table(tableMain), Key: key,
					UpdateExpression:          aws.String("ADD hits :one"),
					ExpressionAttributeValues: item{":one": N("1")},
				})
				errs <- err
			}()
		}
		for i := 0; i < writers; i++ {
			require.NoError(t, <-errs)
		}
		requireItem(t, merge(key, item{"hits": N("20")}), e.get(t, e.table(tableMain), key))
	}},
	{"update_arithmetic_is_decimal", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"price": N("0.1"), "big": N("9007199254740992")}))
		out, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String("SET price = price + :p, big = big + :one"),
			ExpressionAttributeValues: item{":p": N("0.2"), ":one": N("1")},
			ReturnValues:              types.ReturnValueAllNew,
		})
		require.NoError(t, err)
		requireItem(t, merge(key, item{"price": N("0.3"), "big": N("9007199254740993")}), out.Attributes)
	}},
	{"numbers_are_returned_in_normal_form", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{
			"a": N("5.0"), "b": N("1e2"), "c": N("0.50"), "d": N("0.0"), "e": N("007"),
		}))
		requireItem(t, merge(key, item{
			"a": N("5"), "b": N("100"), "c": N("0.5"), "d": N("0"), "e": N("7"),
		}), e.get(t, e.table(tableMain), key))
	}},
	{"number_keys_keep_38_digits_of_precision", func(t *testing.T, e *env) {
		// Both values round to the same float64.
		a := item{"pk": S(e.pk(t)), "sk": N("9007199254740992")}
		b := item{"pk": S(e.pk(t)), "sk": N("9007199254740993")}
		e.put(t, e.table(tableNumeric), merge(a, item{"v": S("a")}))
		e.put(t, e.table(tableNumeric), merge(b, item{"v": S("b")}))
		requireItem(t, merge(a, item{"v": S("a")}), e.get(t, e.table(tableNumeric), a))
		requireItem(t, merge(b, item{"v": S("b")}), e.get(t, e.table(tableNumeric), b))
	}},
	{"number_key_is_the_same_item_however_it_is_written", func(t *testing.T, e *env) {
		e.put(t, e.table(tableNumeric), item{"pk": S(e.pk(t)), "sk": N("1.50"), "v": S("first")})
		e.put(t, e.table(tableNumeric), item{"pk": S(e.pk(t)), "sk": N("15e-1"), "v": S("second")})
		items := e.queryAll(t, &dynamodb.QueryInput{
			TableName:                 e.table(tableNumeric),
			KeyConditionExpression:    aws.String("pk = :pk"),
			ExpressionAttributeValues: item{":pk": S(e.pk(t))},
			ConsistentRead:            aws.Bool(true),
		})
		require.Equal(t, []string{"second"}, strs(items, "v"))
	}},
	{"batch_write_then_batch_get", func(t *testing.T, e *env) {
		table := *e.table(tableMain)
		keys := []item{
			{"pk": S(e.pk(t)), "sk": S("a")},
			{"pk": S(e.pk(t)), "sk": S("b")},
			{"pk": S(e.pk(t)), "sk": S("c")},
		}
		e.put(t, e.table(tableMain), merge(keys[2], item{"v": S("to be deleted")}))
		out, err := e.db.BatchWriteItem(ctx(t), &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{table: {
				{PutRequest: &types.PutRequest{Item: merge(keys[0], item{"v": S("a")})}},
				{PutRequest: &types.PutRequest{Item: merge(keys[1], item{"v": S("b")})}},
				{DeleteRequest: &types.DeleteRequest{Key: keys[2]}},
			}},
		})
		require.NoError(t, err)
		require.Empty(t, out.UnprocessedItems)

		got, err := e.db.BatchGetItem(ctx(t), &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{table: {Keys: keys, ConsistentRead: aws.Bool(true)}},
		})
		require.NoError(t, err)
		require.Empty(t, got.UnprocessedKeys)
		require.Equal(t, []string{"a", "b"}, sorted(strs(got.Responses[table], "v")))
	}},
	{"get_with_projection_returns_only_those_attributes", func(t *testing.T, e *env) {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{
			"a": S("1"), "b": S("2"), "m": M(item{"x": S("x"), "y": S("y")}),
		}))
		out, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{
			TableName: e.table(tableMain), Key: key, ConsistentRead: aws.Bool(true),
			ProjectionExpression:     aws.String("a, #m.x"),
			ExpressionAttributeNames: map[string]string{"#m": "m"},
		})
		require.NoError(t, err)
		requireItem(t, item{"a": S("1"), "m": M(item{"x": S("x")})}, out.Item)
	}},
}

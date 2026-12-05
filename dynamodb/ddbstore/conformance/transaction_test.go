package conformance

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

var transactionCases = []testCase{
	{"write_applies_every_action", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := func(sk string) item { return item{"pk": S(e.pk(t)), "sk": S(sk)} }
		e.put(t, table, merge(key("update"), item{"n": N("1")}))
		e.put(t, table, key("delete"))
		e.put(t, table, key("check"))

		_, err := e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: table, Item: merge(key("put"), item{"v": S("new")})}},
				{Update: &types.Update{
					TableName: table, Key: key("update"),
					UpdateExpression:          aws.String("SET n = n + :one"),
					ExpressionAttributeValues: item{":one": N("1")},
				}},
				{Delete: &types.Delete{TableName: table, Key: key("delete")}},
				{ConditionCheck: &types.ConditionCheck{
					TableName: table, Key: key("check"),
					ConditionExpression: aws.String("attribute_exists(pk)"),
				}},
			},
		})
		require.NoError(t, err)
		requireItem(t, merge(key("put"), item{"v": S("new")}), e.get(t, table, key("put")))
		requireItem(t, merge(key("update"), item{"n": N("2")}), e.get(t, table, key("update")))
		require.Empty(t, e.get(t, table, key("delete")))
	}},
	{"failed_condition_cancels_every_action_and_names_the_culprit", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := func(sk string) item { return item{"pk": S(e.pk(t)), "sk": S(sk)} }
		e.put(t, table, merge(key("existing"), item{"v": S("old")}))

		_, err := e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: table, Item: merge(key("new"), item{"v": S("new")})}},
				{Put: &types.Put{
					TableName: table, Item: merge(key("existing"), item{"v": S("overwritten")}),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
				}},
				{Delete: &types.Delete{TableName: table, Key: key("other")}},
			},
		})
		requireErrCode(t, err, codeTransactionCancel)
		var cancelled *types.TransactionCanceledException
		require.True(t, errors.As(err, &cancelled), "want *types.TransactionCanceledException, got %T", err)
		require.Len(t, cancelled.CancellationReasons, 3, "one reason per action")
		codes := []string{}
		for _, r := range cancelled.CancellationReasons {
			codes = append(codes, aws.ToString(r.Code))
		}
		require.Equal(t, []string{"None", "ConditionalCheckFailed", "None"}, codes)

		require.Empty(t, e.get(t, table, key("new")), "no action may be applied")
		requireItem(t, merge(key("existing"), item{"v": S("old")}), e.get(t, table, key("existing")))
	}},
	{"failed_condition_check_cancels_the_transaction", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := func(sk string) item { return item{"pk": S(e.pk(t)), "sk": S(sk)} }
		_, err := e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{ConditionCheck: &types.ConditionCheck{
					TableName: table, Key: key("absent"),
					ConditionExpression: aws.String("attribute_exists(pk)"),
				}},
				{Put: &types.Put{TableName: table, Item: key("new")}},
			},
		})
		requireErrCode(t, err, codeTransactionCancel)
		require.Empty(t, e.get(t, table, key("new")))
	}},
	{"two_actions_on_one_item_are_rejected", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		_, err := e.db.TransactWriteItems(ctx(t), &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				{Put: &types.Put{TableName: table, Item: key}},
				{Delete: &types.Delete{TableName: table, Key: key}},
			},
		})
		requireErrCode(t, err, codeValidation)
	}},
	{"get_cannot_read_one_item_twice", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		_, err := e.db.TransactGetItems(ctx(t), &dynamodb.TransactGetItemsInput{
			TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: table, Key: key}},
				{Get: &types.Get{TableName: table, Key: key}},
			},
		})
		requireErrCode(t, err, codeValidation)
	}},
	{"get_returns_items_in_request_order", func(t *testing.T, e *env) {
		table := e.table(tableMain)
		key := func(sk string) item { return item{"pk": S(e.pk(t)), "sk": S(sk)} }
		e.put(t, table, merge(key("a"), item{"v": S("1")}))
		e.put(t, table, merge(key("c"), item{"v": S("3")}))

		out, err := e.db.TransactGetItems(ctx(t), &dynamodb.TransactGetItemsInput{
			TransactItems: []types.TransactGetItem{
				{Get: &types.Get{TableName: table, Key: key("c")}},
				{Get: &types.Get{TableName: table, Key: key("absent")}},
				{Get: &types.Get{TableName: table, Key: key("a")}},
			},
		})
		require.NoError(t, err)
		require.Len(t, out.Responses, 3)
		requireItem(t, merge(key("c"), item{"v": S("3")}), out.Responses[0].Item)
		require.Empty(t, out.Responses[1].Item)
		requireItem(t, merge(key("a"), item{"v": S("1")}), out.Responses[2].Item)
	}},
}

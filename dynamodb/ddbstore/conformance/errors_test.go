package conformance

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// errorRow is a request DynamoDB rejects, and the error code it answers.
type errorRow struct {
	name string
	code string
	call func(t *testing.T, e *env) error
}

func putErr(table string, build func(pk string) item) func(t *testing.T, e *env) error {
	return func(t *testing.T, e *env) error {
		_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{TableName: e.table(table), Item: build(e.pk(t))})
		return err
	}
}

func getErr(table string, build func(pk string) item) func(t *testing.T, e *env) error {
	return func(t *testing.T, e *env) error {
		_, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{TableName: e.table(table), Key: build(e.pk(t))})
		return err
	}
}

func queryErr(edit func(q *dynamodb.QueryInput)) func(t *testing.T, e *env) error {
	return func(t *testing.T, e *env) error {
		q := e.partition(t, tableMain)
		edit(q)
		_, err := e.db.Query(ctx(t), q)
		return err
	}
}

func updateErr(expr string, values item) func(t *testing.T, e *env) error {
	return func(t *testing.T, e *env) error {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		e.put(t, e.table(tableMain), merge(key, item{"str": S("s"), "num": N("1"), "m": M(item{"a": N("1")})}))
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: key,
			UpdateExpression:          aws.String(expr),
			ExpressionAttributeValues: values,
		})
		return err
	}
}

var missingTable = aws.String("bezos-conformance-no-such-table")

var errorRows = []errorRow{
	// Tables that do not exist.
	{"get_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{TableName: missingTable, Key: item{"pk": S("a")}})
		return err
	}},
	{"put_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{TableName: missingTable, Item: item{"pk": S("a")}})
		return err
	}},
	{"update_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: missingTable, Key: item{"pk": S("a")},
			UpdateExpression: aws.String("REMOVE x"),
		})
		return err
	}},
	{"delete_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.DeleteItem(ctx(t), &dynamodb.DeleteItemInput{TableName: missingTable, Key: item{"pk": S("a")}})
		return err
	}},
	{"query_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.Query(ctx(t), &dynamodb.QueryInput{
			TableName:                 missingTable,
			KeyConditionExpression:    aws.String("pk = :pk"),
			ExpressionAttributeValues: item{":pk": S("a")},
		})
		return err
	}},
	{"scan_on_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.Scan(ctx(t), &dynamodb.ScanInput{TableName: missingTable})
		return err
	}},
	{"describe_missing_table", codeResourceNotFound, func(t *testing.T, e *env) error {
		_, err := e.db.DescribeTable(ctx(t), &dynamodb.DescribeTableInput{TableName: missingTable})
		return err
	}},

	// Keys that do not fit the table.
	{"put_without_sort_key", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk)}
	})},
	{"put_without_partition_key", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"sk": S("a")}
	})},
	{"put_with_key_of_wrong_type", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": N("1")}
	})},
	{"put_with_empty_string_key", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("")}
	})},
	{"get_without_sort_key", codeValidation, getErr(tableMain, func(pk string) item {
		return item{"pk": S(pk)}
	})},
	{"get_with_extra_key_attribute", codeValidation, getErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "extra": S("x")}
	})},
	{"get_with_key_of_wrong_type", codeValidation, getErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": N("1")}
	})},

	// Values DynamoDB does not store.
	{"put_empty_set", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "tags": SS()}
	})},
	{"put_set_with_duplicates", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "tags": SS("a", "a")}
	})},
	{"put_malformed_number", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "n": N("twelve")}
	})},

	{"put_binary_set_with_duplicates", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "blobs": BS([]byte{1}, []byte{1})}
	})},
	{"put_null_that_is_false", codeValidation, putErr(tableMain, func(pk string) item {
		return item{"pk": S(pk), "sk": S("a"), "n": &types.AttributeValueMemberNULL{Value: false}}
	})},

	// Settings that are not one of the allowed values.
	{"put_unknown_return_values_on_condition_check_failure", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{
			TableName: e.table(tableMain), Item: item{"pk": S(e.pk(t)), "sk": S("a")},
			ReturnValuesOnConditionCheckFailure: "ALL_NEW",
		})
		return err
	}},
	{"update_unknown_return_values", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.UpdateItem(ctx(t), &dynamodb.UpdateItemInput{
			TableName: e.table(tableMain), Key: item{"pk": S(e.pk(t)), "sk": S("a")},
			UpdateExpression: aws.String("REMOVE x"),
			ReturnValues:     "EVERYTHING",
		})
		return err
	}},
	{"query_select_specific_attributes_without_projection", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Select = types.SelectSpecificAttributes
	})},
	{"query_select_all_attributes_with_projection", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Select = types.SelectAllAttributes
		q.ProjectionExpression = aws.String("v")
	})},
	{"query_select_count_with_projection", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Select = types.SelectCount
		q.ProjectionExpression = aws.String("v")
	})},
	{"query_select_all_projected_attributes_on_a_table", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Select = types.SelectAllProjectedAttributes
	})},
	{"query_select_unknown", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Select = "EVERYTHING"
	})},
	{"scan_select_specific_attributes_without_projection", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.Scan(ctx(t), &dynamodb.ScanInput{TableName: e.table(tableSimple), Select: types.SelectSpecificAttributes})
		return err
	}},

	// Batches.
	{"batch_get_with_empty_key_list", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.BatchGetItem(ctx(t), &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{*e.table(tableMain): {Keys: []map[string]types.AttributeValue{}}},
		})
		return err
	}},
	{"batch_get_with_duplicate_keys", codeValidation, func(t *testing.T, e *env) error {
		key := item{"pk": S(e.pk(t)), "sk": S("a")}
		_, err := e.db.BatchGetItem(ctx(t), &dynamodb.BatchGetItemInput{
			RequestItems: map[string]types.KeysAndAttributes{*e.table(tableMain): {Keys: []map[string]types.AttributeValue{key, key}}},
		})
		return err
	}},

	// Key conditions.
	{"query_without_partition_key_condition", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.KeyConditionExpression = aws.String("sk = :pk")
	})},
	{"query_partition_key_must_use_equals", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.KeyConditionExpression = aws.String("pk > :pk")
	})},
	{"query_key_condition_on_non_key_attribute", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.KeyConditionExpression = aws.String("pk = :pk AND other = :pk")
	})},
	{"query_key_value_of_wrong_type", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.ExpressionAttributeValues = item{":pk": N("1")}
	})},
	{"query_key_value_is_a_set", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.ExpressionAttributeValues = item{":pk": SS("a")}
	})},
	{"query_filter_on_a_key_attribute", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.FilterExpression = aws.String("sk = :sk")
		q.ExpressionAttributeValues[":sk"] = S("a")
	})},
	{"query_without_key_condition", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.KeyConditionExpression = nil
		q.ExpressionAttributeValues = nil
	})},
	{"query_between_with_bounds_swapped", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.KeyConditionExpression = aws.String("pk = :pk AND sk BETWEEN :hi AND :lo")
		q.ExpressionAttributeValues[":lo"] = S("a")
		q.ExpressionAttributeValues[":hi"] = S("b")
	})},

	{"query_start_key_in_another_partition", codeValidation, func(t *testing.T, e *env) error {
		q := e.partition(t, tableMain)
		q.ExclusiveStartKey = item{"pk": S(e.pk(t, "other")), "sk": S("a")}
		_, err := e.db.Query(ctx(t), q)
		return err
	}},
	{"query_start_key_without_sort_key", codeValidation, func(t *testing.T, e *env) error {
		q := e.partition(t, tableMain)
		q.ExclusiveStartKey = item{"pk": S(e.pk(t))}
		_, err := e.db.Query(ctx(t), q)
		return err
	}},
	{"scan_segment_out_of_range", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.Scan(ctx(t), &dynamodb.ScanInput{
			TableName: e.table(tableSimple), Segment: aws.Int32(4), TotalSegments: aws.Int32(4),
		})
		return err
	}},
	{"query_limit_zero", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.Limit = aws.Int32(0)
	})},

	// Placeholders that no expression uses.
	{"query_unused_value_placeholder", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.ExpressionAttributeValues[":unused"] = S("x")
	})},
	{"query_unused_name_placeholder", codeValidation, queryErr(func(q *dynamodb.QueryInput) {
		q.ExpressionAttributeNames = map[string]string{"#unused": "x"}
	})},
	{"get_unused_name_placeholder", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{
			TableName: e.table(tableMain), Key: item{"pk": S(e.pk(t)), "sk": S("a")},
			ProjectionExpression:     aws.String("str"),
			ExpressionAttributeNames: map[string]string{"#unused": "x"},
		})
		return err
	}},
	{"scan_unused_value_placeholder", codeValidation, func(t *testing.T, e *env) error {
		_, err := e.db.Scan(ctx(t), &dynamodb.ScanInput{
			TableName:                 e.table(tableMain),
			FilterExpression:          aws.String("str = :v"),
			ExpressionAttributeValues: item{":v": S("x"), ":unused": S("y")},
		})
		return err
	}},

	// Update expressions.
	{"update_syntax_error", codeValidation, updateErr("SET str", nil)},
	{"update_overlapping_paths", codeValidation, updateErr("SET m.a = :v, m = :v", item{":v": N("1")})},
	{"update_same_path_twice", codeValidation, updateErr("SET str = :v REMOVE str", item{":v": S("x")})},
	{"update_arithmetic_on_a_string", codeValidation, updateErr("SET str = str + :v", item{":v": N("1")})},
	{"update_add_number_to_a_string", codeValidation, updateErr("ADD str :v", item{":v": N("1")})},
	{"update_operand_attribute_missing", codeValidation, updateErr("SET num = absent + :v", item{":v": N("1")})},
	{"update_undefined_value_placeholder", codeValidation, updateErr("SET str = :nope", item{":v": S("x")})},
	{"update_unused_value_placeholder", codeValidation, updateErr("SET str = :v", item{":v": S("x"), ":unused": S("y")})},
}

var errorCases = func() []testCase {
	cases := make([]testCase, 0, len(errorRows))
	for _, row := range errorRows {
		cases = append(cases, testCase{row.name, func(t *testing.T, e *env) {
			requireErrCode(t, row.call(t, e), row.code)
		}})
	}
	return cases
}()

var _ = require.NoError

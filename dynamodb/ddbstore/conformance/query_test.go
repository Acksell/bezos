package conformance

import (
	"strconv"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

// seed writes one item per sort key into the case's partition of the main
// table. Each item gets n, its position in sks counted from 1.
func (e *env) seed(t *testing.T, sks ...string) {
	t.Helper()
	for i, sk := range sks {
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S(sk), "n": N(strconv.Itoa(i + 1))})
	}
}

func (e *env) seedNumeric(t *testing.T, sks ...string) {
	t.Helper()
	for _, sk := range sks {
		e.put(t, e.table(tableNumeric), item{"pk": S(e.pk(t)), "sk": N(sk)})
	}
}

// partition is a consistent query for the case's partition of a table.
func (e *env) partition(t *testing.T, table string) *dynamodb.QueryInput {
	return &dynamodb.QueryInput{
		TableName:                 e.table(table),
		KeyConditionExpression:    aws.String("pk = :pk"),
		ExpressionAttributeValues: item{":pk": S(e.pk(t))},
		ConsistentRead:            aws.Bool(true),
	}
}

// requireEndOfQuery checks the response to a query whose limit landed
// exactly on the last item. DynamoDB may or may not return a key then; it was
// seen doing both for the same request, on a table and on an index. When it
// does, the key names the last item and the next page is empty.
func (e *env) requireEndOfQuery(t *testing.T, q *dynamodb.QueryInput, out *dynamodb.QueryOutput, lastKey item) {
	t.Helper()
	if len(out.LastEvaluatedKey) == 0 {
		return
	}
	requireItem(t, lastKey, out.LastEvaluatedKey)
	next := *q
	next.ExclusiveStartKey = out.LastEvaluatedKey
	out, err := e.db.Query(ctx(t), &next)
	require.NoError(t, err)
	require.Empty(t, out.Items)
	require.Empty(t, out.LastEvaluatedKey)
}

// sortKeyRow is a sort key condition and the sort keys it selects, in
// ascending order, from "a#1", "a#2", "b#1", "b#2", "c#1".
type sortKeyRow struct {
	name   string
	cond   string
	values item
	want   []string
}

var sortKeyRows = []sortKeyRow{
	{"equal", "sk = :v", item{":v": S("b#1")}, []string{"b#1"}},
	{"equal_no_match", "sk = :v", item{":v": S("b")}, nil},
	{"less_than", "sk < :v", item{":v": S("b#1")}, []string{"a#1", "a#2"}},
	{"less_than_or_equal", "sk <= :v", item{":v": S("b#1")}, []string{"a#1", "a#2", "b#1"}},
	{"greater_than", "sk > :v", item{":v": S("b#1")}, []string{"b#2", "c#1"}},
	{"greater_than_or_equal", "sk >= :v", item{":v": S("b#1")}, []string{"b#1", "b#2", "c#1"}},
	{"between_is_inclusive", "sk BETWEEN :lo AND :hi", item{":lo": S("a#2"), ":hi": S("b#2")}, []string{"a#2", "b#1", "b#2"}},
	{"between_values_need_not_exist", "sk BETWEEN :lo AND :hi", item{":lo": S("a#9"), ":hi": S("b#9")}, []string{"b#1", "b#2"}},
	{"begins_with", "begins_with(sk, :v)", item{":v": S("b#")}, []string{"b#1", "b#2"}},
	{"begins_with_no_match", "begins_with(sk, :v)", item{":v": S("d")}, nil},
}

func sortKeyCases() []testCase {
	var cases []testCase
	for _, row := range sortKeyRows {
		cases = append(cases, testCase{"sort_key_" + row.name, func(t *testing.T, e *env) {
			e.seed(t, "a#1", "a#2", "b#1", "b#2", "c#1")
			for _, forward := range []bool{true, false} {
				q := e.partition(t, tableMain)
				q.KeyConditionExpression = aws.String("pk = :pk AND " + row.cond)
				q.ExpressionAttributeValues = merge(q.ExpressionAttributeValues, row.values)
				q.ScanIndexForward = aws.Bool(forward)
				want := append([]string{}, row.want...)
				if !forward {
					reverse(want)
				}
				require.Equal(t, want, strs(e.queryAll(t, q), "sk"), "forward=%t", forward)
			}
		}})
	}
	return cases
}

func reverse(s []string) {
	for i, j := 0, len(s)-1; i < j; i, j = i+1, j-1 {
		s[i], s[j] = s[j], s[i]
	}
}

var queryCases = append([]testCase{
	{"returns_items_in_sort_key_order", func(t *testing.T, e *env) {
		e.seed(t, "c", "a", "e", "b", "d")
		q := e.partition(t, tableMain)
		require.Equal(t, []string{"a", "b", "c", "d", "e"}, strs(e.queryAll(t, q), "sk"))
		q.ScanIndexForward = aws.Bool(false)
		require.Equal(t, []string{"e", "d", "c", "b", "a"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"string_sort_keys_order_by_bytes", func(t *testing.T, e *env) {
		// Upper case sorts before lower case, and a prefix before its extensions.
		e.seed(t, "b", "a", "B", "ab", "a ", "1")
		q := e.partition(t, tableMain)
		require.Equal(t, []string{"1", "B", "a", "a ", "ab", "b"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"string_sort_keys_order_by_utf8_bytes", func(t *testing.T, e *env) {
		// Characters of 1, 2, 3 and 4 bytes. In UTF-16 units the 4-byte
		// characters would sort before U+FFFF; in UTF-8 bytes they sort
		// after it, and U+10FFFF is the last character there is.
		e.seed(t, "p#\U0010FFFF", "p#😀", "p#\uffff", "p$", "p#é", "p#a", "p", "p#\U0010FFFFa", "p#\U0010FFFE", "p#Ａ")
		want := []string{"p", "p#a", "p#é", "p#Ａ", "p#\uffff", "p#😀", "p#\U0010FFFE", "p#\U0010FFFF", "p#\U0010FFFFa", "p$"}
		q := e.partition(t, tableMain)
		require.Equal(t, want, strs(e.queryAll(t, q), "sk"))
		q.ScanIndexForward = aws.Bool(false)
		reverse(want)
		require.Equal(t, want, strs(e.queryAll(t, q), "sk"))
	}},
	{"between_a_prefix_and_its_last_character", func(t *testing.T, e *env) {
		// A range over the sort keys that begin with "p#": it starts at the
		// prefix and ends at the prefix followed by U+10FFFF. A key that
		// goes on after that character is past the end.
		e.seed(t, "p", "p!", "p#", "p#a", "p#é", "p#Ａ", "p#\uffff", "p#😀", "p#\U0010FFFE", "p#\U0010FFFF", "p#\U0010FFFFa", "p$", "q#a")
		for _, row := range []sortKeyRow{
			{"", "sk BETWEEN :lo AND :hi", item{":lo": S("p#"), ":hi": S("p#\U0010FFFF")},
				[]string{"p#", "p#a", "p#é", "p#Ａ", "p#\uffff", "p#😀", "p#\U0010FFFE", "p#\U0010FFFF"}},
			{"", "sk BETWEEN :lo AND :hi", item{":lo": S("p#é"), ":hi": S("p#\U0010FFFF")},
				[]string{"p#é", "p#Ａ", "p#\uffff", "p#😀", "p#\U0010FFFE", "p#\U0010FFFF"}},
			{"", "sk BETWEEN :lo AND :hi", item{":lo": S("p#"), ":hi": S("p#Ａ")},
				[]string{"p#", "p#a", "p#é", "p#Ａ"}},
			{"", "begins_with(sk, :v)", item{":v": S("p#")},
				[]string{"p#", "p#a", "p#é", "p#Ａ", "p#\uffff", "p#😀", "p#\U0010FFFE", "p#\U0010FFFF", "p#\U0010FFFFa"}},
		} {
			for _, forward := range []bool{true, false} {
				q := e.partition(t, tableMain)
				q.KeyConditionExpression = aws.String("pk = :pk AND " + row.cond)
				q.ExpressionAttributeValues = merge(q.ExpressionAttributeValues, row.values)
				q.ScanIndexForward = aws.Bool(forward)
				want := append([]string{}, row.want...)
				if !forward {
					reverse(want)
				}
				require.Equal(t, want, strs(e.queryAll(t, q), "sk"), "%s %v forward=%t", row.cond, row.values, forward)
			}
		}
	}},
	{"string_sort_key_with_a_nul_character", func(t *testing.T, e *env) {
		// "b\x00" is the first string after "b": nothing sorts between them.
		e.seed(t, "b", "b\x00", "b\x00a", "ba", "a")
		q := e.partition(t, tableMain)
		require.Equal(t, []string{"a", "b", "b\x00", "b\x00a", "ba"}, strs(e.queryAll(t, q), "sk"))
		q.KeyConditionExpression = aws.String("pk = :pk AND sk BETWEEN :lo AND :hi")
		q.ExpressionAttributeValues = merge(q.ExpressionAttributeValues, item{":lo": S("b\x00"), ":hi": S("c")})
		require.Equal(t, []string{"b\x00", "b\x00a", "ba"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"number_sort_keys_order_numerically", func(t *testing.T, e *env) {
		e.seedNumeric(t, "10", "9", "-1", "2.5", "-20", "0", "0.001", "1e3")
		q := e.partition(t, tableNumeric)
		require.Equal(t, []string{"-20", "-1", "0", "0.001", "2.5", "9", "10", "1000"}, strs(e.queryAll(t, q), "sk"))
		q.ScanIndexForward = aws.Bool(false)
		require.Equal(t, []string{"1000", "10", "9", "2.5", "0.001", "0", "-1", "-20"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"number_sort_key_conditions", func(t *testing.T, e *env) {
		e.seedNumeric(t, "-20", "-1", "0", "2.5", "9", "10")
		for _, row := range []sortKeyRow{
			{"", "sk = :v", item{":v": N("2.50")}, []string{"2.5"}},
			{"", "sk < :v", item{":v": N("0")}, []string{"-20", "-1"}},
			{"", "sk >= :v", item{":v": N("9")}, []string{"9", "10"}},
			{"", "sk BETWEEN :lo AND :hi", item{":lo": N("-1"), ":hi": N("9")}, []string{"-1", "0", "2.5", "9"}},
		} {
			q := e.partition(t, tableNumeric)
			q.KeyConditionExpression = aws.String("pk = :pk AND " + row.cond)
			q.ExpressionAttributeValues = merge(q.ExpressionAttributeValues, row.values)
			require.Equal(t, row.want, strs(e.queryAll(t, q), "sk"), row.cond)
		}
	}},
	{"key_condition_can_name_the_sort_key_first", func(t *testing.T, e *env) {
		e.seed(t, "a", "b")
		q := e.partition(t, tableMain)
		q.KeyConditionExpression = aws.String("sk = :sk AND pk = :pk")
		q.ExpressionAttributeValues[":sk"] = S("b")
		require.Equal(t, []string{"b"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"key_condition_with_name_placeholders", func(t *testing.T, e *env) {
		e.seed(t, "a", "b")
		q := e.partition(t, tableMain)
		q.KeyConditionExpression = aws.String("#p = :pk AND begins_with(#s, :sk)")
		q.ExpressionAttributeNames = map[string]string{"#p": "pk", "#s": "sk"}
		q.ExpressionAttributeValues[":sk"] = S("b")
		require.Equal(t, []string{"b"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"begins_with_on_a_binary_sort_key", func(t *testing.T, e *env) {
		table := e.table(tableBinary)
		for _, sk := range [][]byte{{1}, {1, 0}, {1, 0xff}, {2}, {0xff, 1}} {
			e.put(t, table, item{"pk": S(e.pk(t)), "sk": B(sk...)})
		}
		prefixed := func(prefix ...byte) [][]byte {
			q := e.partition(t, tableBinary)
			q.KeyConditionExpression = aws.String("pk = :pk AND begins_with(sk, :p)")
			q.ExpressionAttributeValues[":p"] = B(prefix...)
			var sks [][]byte
			for _, it := range e.queryAll(t, q) {
				sks = append(sks, it["sk"].(*types.AttributeValueMemberB).Value)
			}
			return sks
		}
		require.Equal(t, [][]byte{{1}, {1, 0}, {1, 0xff}}, prefixed(1))
		require.Equal(t, [][]byte{{0xff, 1}}, prefixed(0xff))
		require.Empty(t, prefixed(3))

		q := e.partition(t, tableBinary)
		q.KeyConditionExpression = aws.String("pk = :pk AND begins_with(sk, :p)")
		q.ExpressionAttributeValues[":p"] = S("a")
		_, err := e.db.Query(ctx(t), q)
		requireErrCode(t, err, codeValidation)
	}},
	{"empty_partition_returns_nothing", func(t *testing.T, e *env) {
		out, err := e.db.Query(ctx(t), e.partition(t, tableMain))
		require.NoError(t, err)
		require.Empty(t, out.Items)
		require.EqualValues(t, 0, out.Count)
		require.EqualValues(t, 0, out.ScannedCount)
		require.Empty(t, out.LastEvaluatedKey)
	}},
	{"limit_pages_through_the_partition", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c", "d", "e")
		q := e.partition(t, tableMain)
		q.Limit = aws.Int32(2)

		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, strs(out.Items, "sk"))
		require.EqualValues(t, 2, out.Count)
		requireItem(t, item{"pk": S(e.pk(t)), "sk": S("b")}, out.LastEvaluatedKey)

		q.ExclusiveStartKey = out.LastEvaluatedKey
		out, err = e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"c", "d"}, strs(out.Items, "sk"))
		requireItem(t, item{"pk": S(e.pk(t)), "sk": S("d")}, out.LastEvaluatedKey)

		q.ExclusiveStartKey = out.LastEvaluatedKey
		out, err = e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"e"}, strs(out.Items, "sk"))
		require.Empty(t, out.LastEvaluatedKey, "the partition ended before the limit was reached")
	}},
	{"limit_reached_on_the_last_item_may_return_a_key", func(t *testing.T, e *env) {
		e.seed(t, "a", "b")
		q := e.partition(t, tableMain)
		q.Limit = aws.Int32(2)

		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, strs(out.Items, "sk"))
		e.requireEndOfQuery(t, q, out, item{"pk": S(e.pk(t)), "sk": S("b")})
	}},
	{"limit_reached_on_the_last_item_backwards_may_return_a_key", func(t *testing.T, e *env) {
		e.seed(t, "a", "b")
		q := e.partition(t, tableMain)
		q.Limit = aws.Int32(2)
		q.ScanIndexForward = aws.Bool(false)

		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"b", "a"}, strs(out.Items, "sk"))
		e.requireEndOfQuery(t, q, out, item{"pk": S(e.pk(t)), "sk": S("a")})
	}},
	{"limit_reached_with_a_filter_on_the_last_item_may_return_a_key", func(t *testing.T, e *env) {
		e.seed(t, "a", "b")
		q := e.partition(t, tableMain)
		q.FilterExpression = aws.String("n >= :n")
		q.ExpressionAttributeValues[":n"] = N("9")
		q.Limit = aws.Int32(2)

		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Empty(t, out.Items)
		require.EqualValues(t, 2, out.ScannedCount)
		e.requireEndOfQuery(t, q, out, item{"pk": S(e.pk(t)), "sk": S("b")})
	}},
	{"limit_reached_on_the_last_item_of_the_sort_key_range_returns_no_key", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c")
		q := e.partition(t, tableMain)
		q.KeyConditionExpression = aws.String("pk = :pk AND sk <= :sk")
		q.ExpressionAttributeValues[":sk"] = S("b")
		q.Limit = aws.Int32(2)

		// The next item of the partition lies beyond the range, so DynamoDB
		// knows the query is complete. It returned no key in every run.
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, strs(out.Items, "sk"))
		require.Empty(t, out.LastEvaluatedKey)
	}},
	{"limit_pages_backwards", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c", "d", "e")
		q := e.partition(t, tableMain)
		q.Limit = aws.Int32(2)
		q.ScanIndexForward = aws.Bool(false)

		var pages [][]string
		for {
			out, err := e.db.Query(ctx(t), q)
			require.NoError(t, err)
			pages = append(pages, strs(out.Items, "sk"))
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			require.Less(t, len(pages), 10)
			q.ExclusiveStartKey = out.LastEvaluatedKey
		}
		require.Equal(t, [][]string{{"e", "d"}, {"c", "b"}, {"a"}}, pages)
	}},
	{"exclusive_start_key_need_not_be_an_existing_item", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c", "d")
		q := e.partition(t, tableMain)
		q.ExclusiveStartKey = item{"pk": S(e.pk(t)), "sk": S("b5")}
		require.Equal(t, []string{"c", "d"}, strs(e.queryAll(t, q), "sk"))
		q.ScanIndexForward = aws.Bool(false)
		require.Equal(t, []string{"b", "a"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"filter_reports_count_and_scanned_count", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c", "d")
		q := e.partition(t, tableMain)
		q.FilterExpression = aws.String("n >= :n")
		q.ExpressionAttributeValues[":n"] = N("3")
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"c", "d"}, strs(out.Items, "sk"))
		require.EqualValues(t, 2, out.Count)
		require.EqualValues(t, 4, out.ScannedCount)
		require.Empty(t, out.LastEvaluatedKey)
	}},
	{"limit_counts_items_before_the_filter", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c", "d")
		q := e.partition(t, tableMain)
		q.FilterExpression = aws.String("n >= :n")
		q.ExpressionAttributeValues[":n"] = N("3")
		q.Limit = aws.Int32(2)

		// The first page reads a and b, and the filter drops both.
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Empty(t, out.Items)
		require.EqualValues(t, 0, out.Count)
		require.EqualValues(t, 2, out.ScannedCount)
		requireItem(t, item{"pk": S(e.pk(t)), "sk": S("b")}, out.LastEvaluatedKey)

		q.ExclusiveStartKey = out.LastEvaluatedKey
		out, err = e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Equal(t, []string{"c", "d"}, strs(out.Items, "sk"))
		require.EqualValues(t, 2, out.ScannedCount)
	}},
	{"filter_with_set_and_list_values", func(t *testing.T, e *env) {
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S("a"), "tags": SS("x", "y"), "path": L(S("p"))})
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S("b"), "tags": SS("z"), "path": L(S("q"))})
		q := e.partition(t, tableMain)
		q.FilterExpression = aws.String("tags = :tags OR #p = :path")
		q.ExpressionAttributeNames = map[string]string{"#p": "path"}
		q.ExpressionAttributeValues[":tags"] = SS("y", "x")
		q.ExpressionAttributeValues[":path"] = L(S("q"))
		require.Equal(t, []string{"a", "b"}, strs(e.queryAll(t, q), "sk"))
	}},
	{"projection_returns_only_those_attributes", func(t *testing.T, e *env) {
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S("a"), "x": S("1"), "y": S("2")})
		q := e.partition(t, tableMain)
		q.ProjectionExpression = aws.String("sk, x")
		items := e.queryAll(t, q)
		require.Len(t, items, 1)
		requireItem(t, item{"sk": S("a"), "x": S("1")}, items[0])
	}},
	{"placeholders_each_used_by_a_different_expression", func(t *testing.T, e *env) {
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S("a"), "x": S("1"), "y": S("2")})
		e.put(t, e.table(tableMain), item{"pk": S(e.pk(t)), "sk": S("b"), "x": S("3"), "y": S("4")})
		q := e.partition(t, tableMain)
		q.KeyConditionExpression = aws.String("#p = :pk")
		q.FilterExpression = aws.String("#x = :x")
		q.ProjectionExpression = aws.String("#y")
		q.ExpressionAttributeNames = map[string]string{"#p": "pk", "#x": "x", "#y": "y"}
		q.ExpressionAttributeValues[":x"] = S("3")
		items := e.queryAll(t, q)
		require.Len(t, items, 1)
		requireItem(t, item{"y": S("4")}, items[0])
	}},
	{"select_count_returns_no_items", func(t *testing.T, e *env) {
		e.seed(t, "a", "b", "c")
		q := e.partition(t, tableMain)
		q.Select = types.SelectCount
		out, err := e.db.Query(ctx(t), q)
		require.NoError(t, err)
		require.Empty(t, out.Items)
		require.EqualValues(t, 3, out.Count)
		require.EqualValues(t, 3, out.ScannedCount)
	}},
	{"table_without_sort_key", func(t *testing.T, e *env) {
		e.put(t, e.table(tableSimple), item{"pk": S(e.pk(t)), "v": S("1")})
		items := e.queryAll(t, e.partition(t, tableSimple))
		require.Len(t, items, 1)
		requireItem(t, item{"pk": S(e.pk(t)), "v": S("1")}, items[0])
	}},
}, sortKeyCases()...)

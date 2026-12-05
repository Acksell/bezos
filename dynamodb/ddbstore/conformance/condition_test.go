package conformance

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

// conditionFixture is the item every condition row is evaluated against.
// The key attributes are added per case.
var conditionFixture = item{
	"str": S("hello"),
	"num": N("5"),
	"big": N("10"),
	"bin": B(1, 2, 3),
	"yes": BOOL(true),
	"nul": NULL(),
	"ss":  SS("a", "b", "c"),
	"ns":  NS("1", "2", "3"),
	"bs":  BS([]byte{1}, []byte{2}),
	"lst": L(S("a"), N("1"), S("b")),
	"m":   M(item{"child": S("x"), "n": N("2"), "l": L(S("deep"))}),
}

// conditionRow is one expression and what it evaluates to for the fixture.
// errCode is set instead of want when the request must be rejected.
type conditionRow struct {
	name    string
	expr    string
	names   map[string]string
	values  item
	want    bool
	errCode string
}

var conditionRows = []conditionRow{
	// Equality.
	{name: "equal_string", expr: "str = :v", values: item{":v": S("hello")}, want: true},
	{name: "equal_string_differs", expr: "str = :v", values: item{":v": S("other")}, want: false},
	{name: "not_equal_string", expr: "str <> :v", values: item{":v": S("other")}, want: true},
	{name: "not_equal_same_string", expr: "str <> :v", values: item{":v": S("hello")}, want: false},
	{name: "equal_number_ignores_notation", expr: "num = :v", values: item{":v": N("5.0")}, want: true},
	{name: "equal_number_exponent_notation", expr: "num = :v", values: item{":v": N("0.5e1")}, want: true},
	{name: "equal_binary", expr: "bin = :v", values: item{":v": B(1, 2, 3)}, want: true},
	{name: "equal_binary_differs", expr: "bin = :v", values: item{":v": B(1, 2, 4)}, want: false},
	{name: "equal_bool", expr: "yes = :v", values: item{":v": BOOL(true)}, want: true},
	{name: "equal_bool_differs", expr: "yes = :v", values: item{":v": BOOL(false)}, want: false},
	{name: "equal_null", expr: "nul = :v", values: item{":v": NULL()}, want: true},
	{name: "equal_set_ignores_order", expr: "ss = :v", values: item{":v": SS("c", "a", "b")}, want: true},
	{name: "equal_set_differs", expr: "ss = :v", values: item{":v": SS("a", "b")}, want: false},
	{name: "equal_number_set_ignores_order", expr: "ns = :v", values: item{":v": NS("3", "1", "2")}, want: true},
	{name: "equal_list", expr: "lst = :v", values: item{":v": L(S("a"), N("1"), S("b"))}, want: true},
	{name: "equal_list_respects_order", expr: "lst = :v", values: item{":v": L(S("b"), N("1"), S("a"))}, want: false},
	{name: "equal_map", expr: "m = :v", values: item{":v": M(item{"child": S("x"), "n": N("2"), "l": L(S("deep"))})}, want: true},
	{name: "equal_map_differs", expr: "m = :v", values: item{":v": M(item{"child": S("x")})}, want: false},
	{name: "equal_two_attributes", expr: "num = m.n", want: false},
	{name: "equal_nested_attribute", expr: "m.child = :v", values: item{":v": S("x")}, want: true},
	{name: "equal_list_element", expr: "lst[1] = :v", values: item{":v": N("1")}, want: true},
	{name: "equal_nested_list_element", expr: "m.l[0] = :v", values: item{":v": S("deep")}, want: true},

	// Operands of different types.
	{name: "equal_across_types_is_false", expr: "num = :v", values: item{":v": S("5")}, want: false},
	{name: "not_equal_across_types_is_true", expr: "num <> :v", values: item{":v": S("5")}, want: true},
	{name: "less_than_across_types_is_false", expr: "num < :v", values: item{":v": S("9")}, want: false},
	{name: "greater_than_across_types_is_false", expr: "num > :v", values: item{":v": S("0")}, want: false},

	// Missing attributes.
	{name: "equal_missing_attribute_is_false", expr: "absent = :v", values: item{":v": S("x")}, want: false},
	{name: "not_equal_missing_attribute_is_true", expr: "absent <> :v", values: item{":v": S("x")}, want: true},
	{name: "less_than_missing_attribute_is_false", expr: "absent < :v", values: item{":v": N("1")}, want: false},
	{name: "path_through_a_scalar_does_not_exist", expr: "attribute_exists(str.child)", want: false},
	{name: "list_index_out_of_range_does_not_exist", expr: "attribute_exists(lst[7])", want: false},

	// Ordering.
	{name: "less_than_number", expr: "num < :v", values: item{":v": N("6")}, want: true},
	{name: "less_than_is_numeric_not_lexical", expr: "num < big", want: true},
	{name: "less_than_equal_number", expr: "num <= :v", values: item{":v": N("5")}, want: true},
	{name: "less_than_same_number", expr: "num < :v", values: item{":v": N("5")}, want: false},
	{name: "greater_than_number", expr: "num > :v", values: item{":v": N("4.999")}, want: true},
	{name: "greater_than_equal_number", expr: "num >= :v", values: item{":v": N("5")}, want: true},
	{name: "greater_than_negative_number", expr: "num > :v", values: item{":v": N("-7")}, want: true},
	{name: "less_than_string", expr: "str < :v", values: item{":v": S("help")}, want: true},
	{name: "greater_than_string", expr: "str > :v", values: item{":v": S("hell")}, want: true},
	{name: "less_than_binary", expr: "bin < :v", values: item{":v": B(1, 2, 255)}, want: true},

	// BETWEEN and IN.
	{name: "between_inside", expr: "num BETWEEN :lo AND :hi", values: item{":lo": N("1"), ":hi": N("9")}, want: true},
	{name: "between_includes_lower_bound", expr: "num BETWEEN :lo AND :hi", values: item{":lo": N("5"), ":hi": N("9")}, want: true},
	{name: "between_includes_upper_bound", expr: "num BETWEEN :lo AND :hi", values: item{":lo": N("1"), ":hi": N("5")}, want: true},
	{name: "between_outside", expr: "num BETWEEN :lo AND :hi", values: item{":lo": N("6"), ":hi": N("9")}, want: false},
	{name: "between_strings", expr: "str BETWEEN :lo AND :hi", values: item{":lo": S("a"), ":hi": S("z")}, want: true},
	{name: "in_matches_first", expr: "num IN (:a, :b)", values: item{":a": N("5"), ":b": N("6")}, want: true},
	{name: "in_matches_last", expr: "str IN (:a, :b, :c)", values: item{":a": S("x"), ":b": S("y"), ":c": S("hello")}, want: true},
	{name: "in_single_value", expr: "str IN (:a)", values: item{":a": S("hello")}, want: true},
	{name: "in_no_match", expr: "num IN (:a, :b)", values: item{":a": N("4"), ":b": N("6")}, want: false},
	{name: "in_does_not_match_across_types", expr: "num IN (:a)", values: item{":a": S("5")}, want: false},

	// Functions.
	{name: "attribute_exists", expr: "attribute_exists(str)", want: true},
	{name: "attribute_exists_missing", expr: "attribute_exists(absent)", want: false},
	{name: "attribute_exists_nested", expr: "attribute_exists(m.child)", want: true},
	{name: "attribute_exists_nested_missing", expr: "attribute_exists(m.nope)", want: false},
	{name: "attribute_exists_null_attribute", expr: "attribute_exists(nul)", want: true},
	{name: "attribute_not_exists", expr: "attribute_not_exists(absent)", want: true},
	{name: "attribute_not_exists_present", expr: "attribute_not_exists(str)", want: false},
	{name: "attribute_type_string", expr: "attribute_type(str, :t)", values: item{":t": S("S")}, want: true},
	{name: "attribute_type_wrong", expr: "attribute_type(num, :t)", values: item{":t": S("S")}, want: false},
	{name: "attribute_type_string_set", expr: "attribute_type(ss, :t)", values: item{":t": S("SS")}, want: true},
	{name: "attribute_type_null", expr: "attribute_type(nul, :t)", values: item{":t": S("NULL")}, want: true},
	{name: "attribute_type_bool", expr: "attribute_type(yes, :t)", values: item{":t": S("BOOL")}, want: true},
	{name: "attribute_type_map", expr: "attribute_type(m, :t)", values: item{":t": S("M")}, want: true},
	{name: "attribute_type_list", expr: "attribute_type(lst, :t)", values: item{":t": S("L")}, want: true},
	{name: "begins_with", expr: "begins_with(str, :p)", values: item{":p": S("hel")}, want: true},
	{name: "begins_with_no_match", expr: "begins_with(str, :p)", values: item{":p": S("ello")}, want: false},
	{name: "begins_with_missing_attribute", expr: "begins_with(absent, :p)", values: item{":p": S("a")}, want: false},
	{name: "begins_with_binary", expr: "begins_with(bin, :p)", values: item{":p": B(1, 2)}, want: true},
	{name: "contains_substring", expr: "contains(str, :v)", values: item{":v": S("ell")}, want: true},
	{name: "contains_substring_no_match", expr: "contains(str, :v)", values: item{":v": S("xyz")}, want: false},
	{name: "contains_string_set_member", expr: "contains(ss, :v)", values: item{":v": S("b")}, want: true},
	{name: "contains_string_set_no_member", expr: "contains(ss, :v)", values: item{":v": S("z")}, want: false},
	{name: "contains_number_set_member", expr: "contains(ns, :v)", values: item{":v": N("2")}, want: true},
	{name: "contains_binary_set_member", expr: "contains(bs, :v)", values: item{":v": B(2)}, want: true},
	{name: "contains_list_element", expr: "contains(lst, :v)", values: item{":v": S("b")}, want: true},
	{name: "contains_list_number_element", expr: "contains(lst, :v)", values: item{":v": N("1")}, want: true},
	{name: "contains_list_no_element", expr: "contains(lst, :v)", values: item{":v": S("z")}, want: false},
	{name: "contains_set_member_of_other_type", expr: "contains(ss, :v)", values: item{":v": N("1")}, want: false},
	{name: "contains_missing_attribute", expr: "contains(absent, :v)", values: item{":v": S("a")}, want: false},
	{name: "size_of_string", expr: "size(str) = :n", values: item{":n": N("5")}, want: true},
	{name: "size_of_binary", expr: "size(bin) = :n", values: item{":n": N("3")}, want: true},
	{name: "size_of_string_set", expr: "size(ss) = :n", values: item{":n": N("3")}, want: true},
	{name: "size_of_number_set", expr: "size(ns) = :n", values: item{":n": N("3")}, want: true},
	{name: "size_of_list", expr: "size(lst) = :n", values: item{":n": N("3")}, want: true},
	{name: "size_of_map", expr: "size(m) = :n", values: item{":n": N("3")}, want: true},
	{name: "size_compared_with_greater_than", expr: "size(str) > :n", values: item{":n": N("4")}, want: true},
	{name: "size_of_missing_attribute", expr: "size(absent) > :n", values: item{":n": N("0")}, want: false},

	// Logic.
	{name: "not", expr: "NOT str = :v", values: item{":v": S("other")}, want: true},
	{name: "not_true", expr: "NOT str = :v", values: item{":v": S("hello")}, want: false},
	{name: "not_function", expr: "NOT attribute_exists(absent)", want: true},
	{name: "and", expr: "str = :s AND num = :n", values: item{":s": S("hello"), ":n": N("5")}, want: true},
	{name: "and_one_false", expr: "str = :s AND num = :n", values: item{":s": S("hello"), ":n": N("6")}, want: false},
	{name: "or", expr: "str = :s OR num = :n", values: item{":s": S("nope"), ":n": N("5")}, want: true},
	{name: "or_both_false", expr: "str = :s OR num = :n", values: item{":s": S("nope"), ":n": N("6")}, want: false},
	{
		name: "and_binds_tighter_than_or",
		// true OR (false AND false). Reading it left to right gives false.
		expr:   "str = :hello OR num = :wrong AND yes = :false",
		values: item{":hello": S("hello"), ":wrong": N("0"), ":false": BOOL(false)},
		want:   true,
	},
	{
		name:   "parentheses_override_precedence",
		expr:   "(str = :hello OR num = :wrong) AND yes = :false",
		values: item{":hello": S("hello"), ":wrong": N("0"), ":false": BOOL(false)},
		want:   false,
	},
	{name: "keywords_are_case_insensitive", expr: "str = :s and not num = :n", values: item{":s": S("hello"), ":n": N("6")}, want: true},

	// Placeholders.
	{name: "name_placeholder", expr: "#s = :v", names: map[string]string{"#s": "str"}, values: item{":v": S("hello")}, want: true},
	{name: "nested_name_placeholders", expr: "#m.#i = :v", names: map[string]string{"#m": "m", "#i": "child"}, values: item{":v": S("x")}, want: true},

	// Requests DynamoDB rejects.
	{name: "reserved_word_as_attribute_name", expr: "name = :v", values: item{":v": S("x")}, errCode: codeValidation},
	{name: "syntax_error", expr: "str = = :v", values: item{":v": S("x")}, errCode: codeValidation},
	{name: "undefined_value_placeholder", expr: "str = :nope", values: item{":v": S("x")}, errCode: codeValidation},
	{name: "undefined_name_placeholder", expr: "#nope = :v", values: item{":v": S("x")}, errCode: codeValidation},
	{name: "unused_value_placeholder", expr: "str = :v", values: item{":v": S("hello"), ":unused": S("x")}, errCode: codeValidation},
	{name: "unused_name_placeholder", expr: "str = :v", names: map[string]string{"#unused": "x"}, values: item{":v": S("hello")}, errCode: codeValidation},
	{name: "unknown_function", expr: "nonsense(str)", errCode: codeValidation},
	{name: "redundant_parentheses", expr: "((str = :v))", values: item{":v": S("hello")}, errCode: codeValidation},
}

var conditionCases = func() []testCase {
	cases := make([]testCase, 0, len(conditionRows))
	for _, row := range conditionRows {
		cases = append(cases, testCase{row.name, func(t *testing.T, e *env) { runConditionRow(t, e, row) }})
	}
	return cases
}()

// runConditionRow evaluates the row twice: as the ConditionExpression of a
// write and as the FilterExpression of a query. DynamoDB uses one expression
// language for both.
func runConditionRow(t *testing.T, e *env, row conditionRow) {
	key := item{"pk": S(e.pk(t)), "sk": S("fixture")}
	it := merge(conditionFixture, key)
	e.put(t, e.table(tableMain), it)

	var values item
	if len(row.values) > 0 {
		values = row.values
	}

	// Writing the same item back has no effect when the condition holds.
	_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{
		TableName:                 e.table(tableMain),
		Item:                      it,
		ConditionExpression:       aws.String(row.expr),
		ExpressionAttributeNames:  row.names,
		ExpressionAttributeValues: values,
	})
	switch {
	case row.errCode != "":
		requireErrCode(t, err, row.errCode)
	case row.want:
		require.NoError(t, err, "condition should hold: %s", row.expr)
	default:
		requireErrCode(t, err, codeConditionalFailed)
	}

	out, err := e.db.Query(ctx(t), &dynamodb.QueryInput{
		TableName:                 e.table(tableMain),
		KeyConditionExpression:    aws.String("pk = :conformancePK"),
		FilterExpression:          aws.String(row.expr),
		ExpressionAttributeNames:  row.names,
		ExpressionAttributeValues: merge(row.values, item{":conformancePK": key["pk"]}),
		ConsistentRead:            aws.Bool(true),
	})
	if row.errCode != "" {
		requireErrCode(t, err, row.errCode)
		return
	}
	require.NoError(t, err)
	want := 0
	if row.want {
		want = 1
	}
	require.Len(t, out.Items, want, "as a filter: %s", row.expr)
}

package conformance

import (
	"context"
	"os"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbstore"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

var (
	_ client = (*ddbstore.Store)(nil)
	_ client = (*dynamodb.Client)(nil)
)

func TestConformance(t *testing.T) {
	t.Run("store", func(t *testing.T) {
		store, err := ddbstore.New(ddbstore.StoreOptions{InMemory: true})
		require.NoError(t, err)
		t.Cleanup(func() { store.Close() })
		runAll(t, target{client: store, knownGaps: gapsByCase(storeKnownGaps)})
	})

	t.Run("aws", func(t *testing.T) {
		if os.Getenv("BEZOS_CONFORMANCE_AWS") == "" {
			t.Skip("set BEZOS_CONFORMANCE_AWS=1 to run the cases against real DynamoDB")
		}
		runAll(t, target{client: awsClient(t), eventual: true})
	})
}

// knownGap is a reason, and the cases a target fails for that reason.
type knownGap struct {
	reason string
	cases  []string
}

// gapsByCase indexes known gaps by "Group/case".
func gapsByCase(gaps []knownGap) map[string]string {
	byCase := map[string]string{}
	for _, gap := range gaps {
		for _, id := range gap.cases {
			byCase[id] = gap.reason
		}
	}
	return byCase
}

// storeKnownGaps lists the cases the store fails today, by reason. Fixing a
// gap means deleting its lines.
var storeKnownGaps = []knownGap{
	{"concurrent writes to one item fail with a conflict instead of being applied in turn", []string{
		"Items/concurrent_updates_of_one_item_are_all_applied",
	}},
	{"number keys go through float64, so keys beyond 2^53 collide", []string{
		"Items/number_keys_keep_38_digits_of_precision",
	}},
	{"numbers are returned as written instead of in normal form", []string{
		"Items/numbers_are_returned_in_normal_form",
		"Query/number_sort_keys_order_numerically",
	}},
	{"update arithmetic uses float64", []string{
		"Items/update_arithmetic_is_decimal",
	}},
	{"an update can change a key attribute", []string{
		"Items/update_cannot_change_a_key_attribute",
	}},
	{"contains() fails on strings, sets and lists", []string{
		"Condition/contains_binary_set_member",
		"Condition/contains_list_element",
		"Condition/contains_list_no_element",
		"Condition/contains_list_number_element",
		"Condition/contains_number_set_member",
		"Condition/contains_set_member_of_other_type",
		"Condition/contains_string_set_member",
		"Condition/contains_string_set_no_member",
		"Condition/contains_substring",
		"Condition/contains_substring_no_match",
	}},
	{"comparing values of different types is an error instead of false", []string{
		"Condition/equal_across_types_is_false",
		"Condition/greater_than_across_types_is_false",
		"Condition/less_than_across_types_is_false",
		"Condition/not_equal_across_types_is_true",
	}},
	{"= fails on binary, set, list and map values", []string{
		"Condition/equal_binary",
		"Condition/equal_binary_differs",
		"Condition/equal_list",
		"Condition/equal_list_respects_order",
		"Condition/equal_map",
		"Condition/equal_map_differs",
		"Condition/equal_number_set_ignores_order",
		"Condition/equal_set_differs",
		"Condition/equal_set_ignores_order",
		"Query/filter_with_set_and_list_values",
	}},
	{"numbers are compared as text, so 5 and 5.0 differ", []string{
		"Condition/equal_number_exponent_notation",
		"Condition/equal_number_ignores_notation",
	}},
	{"IN never matches", []string{
		"Condition/in_matches_first",
		"Condition/in_matches_last",
		"Condition/in_single_value",
	}},
	{"<> is false when the attribute is missing", []string{
		"Condition/not_equal_missing_attribute_is_true",
	}},
	{"a path through a scalar is an error instead of a missing attribute", []string{
		"Condition/path_through_a_scalar_does_not_exist",
	}},
	{"rejected, but with a plain error instead of a ValidationException", []string{
		"Condition/redundant_parentheses",
		"Condition/reserved_word_as_attribute_name",
		"Condition/syntax_error",
		"Condition/undefined_name_placeholder",
		"Condition/unknown_function",
		"Index/unknown_index_is_rejected",
		"Errors/get_with_key_of_wrong_type",
		"Errors/get_without_sort_key",
		"Errors/put_with_key_of_wrong_type",
		"Errors/put_without_partition_key",
		"Errors/put_without_sort_key",
		"Errors/query_between_with_bounds_swapped",
		"Errors/query_key_condition_on_non_key_attribute",
		"Errors/query_key_value_is_a_set",
		"Errors/query_partition_key_must_use_equals",
		"Errors/query_without_key_condition",
		"Errors/query_without_partition_key_condition",
		"Errors/update_add_number_to_a_string",
		"Errors/update_arithmetic_on_a_string",
		"Errors/update_operand_attribute_missing",
		"Errors/update_same_path_twice",
		"Errors/update_syntax_error",
		"Errors/update_undefined_value_placeholder",
	}},
	{"size() fails on sets, lists and maps, and its result does not compare", []string{
		"Condition/size_compared_with_greater_than",
		"Condition/size_of_binary",
		"Condition/size_of_list",
		"Condition/size_of_map",
		"Condition/size_of_number_set",
		"Condition/size_of_string",
		"Condition/size_of_string_set",
	}},
	{"an undefined :value makes the condition false instead of being rejected", []string{
		"Condition/undefined_value_placeholder",
	}},
	{"placeholders that no expression uses are not rejected", []string{
		"Condition/unused_name_placeholder",
		"Condition/unused_value_placeholder",
		"Errors/update_unused_value_placeholder",
	}},
	{"paging skips an item when ExclusiveStartKey is not an existing item", []string{
		"Query/exclusive_start_key_need_not_be_an_existing_item",
	}},
	{"ScannedCount is reported as Count", []string{
		"Query/filter_reports_count_and_scanned_count",
		"Scan/scan_filter_and_index",
	}},
	{"a key condition must name the partition key first", []string{
		"Query/key_condition_can_name_the_sort_key_first",
	}},
	{"Limit is applied after the filter instead of before it", []string{
		"Query/limit_counts_items_before_the_filter",
	}},
	{"paging backwards repeats the last item of each page", []string{
		"Query/limit_pages_backwards",
	}},
	{"number keys are compared as text, so 2.5 and 2.50 differ", []string{
		"Query/number_sort_key_conditions",
	}},
	{"Select COUNT still returns the items", []string{
		"Query/select_count_returns_no_items",
	}},
	{"items that share an index key overwrite each other in the index", []string{
		"Index/batch_and_transaction_writes_maintain_the_index",
		"Index/changing_the_index_key_moves_the_item",
		"Index/deleting_an_item_removes_only_its_own_entry",
		"Index/index_pages_through_items_sharing_a_key",
		"Index/index_sort_key_condition",
		"Index/index_without_sort_key_keeps_every_item_of_a_partition",
		"Index/items_with_the_same_index_key_are_all_kept",
	}},
	{"a consistent read of an index is accepted", []string{
		"Index/consistent_read_on_an_index_is_rejected",
	}},
	{"an index key of the wrong type is stored and the item left out of the index", []string{
		"Index/index_key_of_the_wrong_type_is_rejected",
	}},
	{"LastEvaluatedKey of an index query lacks the table key", []string{
		"Index/index_pages_with_a_sort_key",
	}},
	{"TransactionCanceledException carries no CancellationReasons", []string{
		"Transactions/failed_condition_cancels_every_action_and_names_the_culprit",
	}},
	{"two actions on one item are accepted", []string{
		"Transactions/two_actions_on_one_item_are_rejected",
	}},
	{"a missing table is a plain error, not a ResourceNotFoundException", []string{
		"Errors/delete_on_missing_table",
		"Errors/get_on_missing_table",
		"Errors/put_on_missing_table",
		"Errors/query_on_missing_table",
		"Errors/scan_on_missing_table",
		"Errors/update_on_missing_table",
	}},
	{"extra attributes in a Key are ignored", []string{
		"Errors/get_with_extra_key_attribute",
	}},
	{"empty sets are stored", []string{
		"Errors/put_empty_set",
	}},
	{"malformed numbers are stored", []string{
		"Errors/put_malformed_number",
	}},
	{"sets with duplicates are stored", []string{
		"Errors/put_set_with_duplicates",
	}},
	{"empty key values are stored", []string{
		"Errors/put_with_empty_string_key",
	}},
	{"a filter on a key attribute is accepted", []string{
		"Errors/query_filter_on_a_key_attribute",
	}},
	{"a key condition value of the wrong type matches nothing instead of being rejected", []string{
		"Errors/query_key_value_of_wrong_type",
	}},
	{"overlapping paths within one clause are accepted", []string{
		"Errors/update_overlapping_paths",
	}},
}

// awsClient builds a DynamoDB client from the standard AWS environment
// variables. It reads static credentials only, which keeps the AWS config
// module, and the SSO and profile machinery behind it, out of this module.
func awsClient(t *testing.T) *dynamodb.Client {
	t.Helper()
	region := os.Getenv("AWS_REGION")
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	require.NotEmpty(t, region, "AWS_REGION is required")
	creds := aws.Credentials{
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
		Source:          "environment",
	}
	require.NotEmpty(t, creds.AccessKeyID, "AWS_ACCESS_KEY_ID is required")
	require.NotEmpty(t, creds.SecretAccessKey, "AWS_SECRET_ACCESS_KEY is required")

	opts := dynamodb.Options{
		Region: region,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return creds, nil
		}),
	}
	if endpoint := os.Getenv("BEZOS_CONFORMANCE_ENDPOINT"); endpoint != "" {
		opts.BaseEndpoint = aws.String(endpoint)
	}
	return dynamodb.New(opts)
}

package conformance

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"
)

// scanAll follows LastEvaluatedKey until the scan is exhausted, and returns
// the items of every page.
func (e *env) scanAll(t *testing.T, in *dynamodb.ScanInput) [][]item {
	t.Helper()
	var pages [][]item
	s := *in
	for {
		require.Less(t, len(pages), 100, "scan did not finish in 100 pages")
		out, err := e.db.Scan(ctx(t), &s)
		require.NoError(t, err)
		pages = append(pages, out.Items)
		if len(out.LastEvaluatedKey) == 0 {
			return pages
		}
		s.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

func flatten(pages [][]item) []item {
	var items []item
	for _, p := range pages {
		items = append(items, p...)
	}
	return items
}

// Scan cases read whole tables, so each one creates its own.
var scanCases = []testCase{
	{"scan_returns_every_item", func(t *testing.T, e *env) {
		table := e.newTable(t, tableSimple)
		for _, pk := range []string{"a", "b", "c", "d", "e"} {
			e.put(t, table, item{"pk": S(pk), "n": N("1")})
		}
		scan := &dynamodb.ScanInput{TableName: table, ConsistentRead: aws.Bool(true)}
		out, err := e.db.Scan(ctx(t), scan)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b", "c", "d", "e"}, sorted(strs(out.Items, "pk")))
		require.EqualValues(t, 5, out.Count)
		require.EqualValues(t, 5, out.ScannedCount)
		require.Empty(t, out.LastEvaluatedKey)

		// With a limit, every item still shows up exactly once.
		scan.Limit = aws.Int32(2)
		pages := e.scanAll(t, scan)
		for _, p := range pages {
			require.LessOrEqual(t, len(p), 2)
		}
		require.Equal(t, []string{"a", "b", "c", "d", "e"}, sorted(strs(flatten(pages), "pk")))
	}},
	{"scan_limit_reached_on_the_last_item_may_return_a_key", func(t *testing.T, e *env) {
		table := e.newTable(t, tableSimple)
		for _, pk := range []string{"a", "b"} {
			e.put(t, table, item{"pk": S(pk)})
		}
		scan := &dynamodb.ScanInput{TableName: table, ConsistentRead: aws.Bool(true), Limit: aws.Int32(2)}
		out, err := e.db.Scan(ctx(t), scan)
		require.NoError(t, err)
		require.Len(t, out.Items, 2)

		// DynamoDB returned a key every time this was tried, but it does
		// not promise one: queries in the same position were seen both
		// with and without. With a key, the next page is empty.
		if len(out.LastEvaluatedKey) == 0 {
			return
		}
		requireItem(t, out.Items[len(out.Items)-1], out.LastEvaluatedKey)
		scan.ExclusiveStartKey = out.LastEvaluatedKey
		out, err = e.db.Scan(ctx(t), scan)
		require.NoError(t, err)
		require.Empty(t, out.Items)
		require.Empty(t, out.LastEvaluatedKey)
	}},
	{"parallel_scan_segments_hold_every_item_once", func(t *testing.T, e *env) {
		table := e.newTable(t, tableSimple)
		var want []string
		for i := 0; i < 40; i++ {
			pk := fmt.Sprintf("item-%02d", i)
			want = append(want, pk)
			e.put(t, table, item{"pk": S(pk)})
		}
		var got []string
		for segment := int32(0); segment < 4; segment++ {
			pages := e.scanAll(t, &dynamodb.ScanInput{
				TableName: table, ConsistentRead: aws.Bool(true), Limit: aws.Int32(7),
				Segment: aws.Int32(segment), TotalSegments: aws.Int32(4),
			})
			got = append(got, strs(flatten(pages), "pk")...)
		}
		require.Equal(t, want, sorted(got))
	}},
	{"scan_filter_and_index", func(t *testing.T, e *env) {
		table := e.newTable(t, tableMain)
		e.put(t, table, item{"pk": S("p1"), "sk": S("a"), "n": N("1"), "gsi2pk": S("x")})
		e.put(t, table, item{"pk": S("p1"), "sk": S("b"), "n": N("2"), "gsi2pk": S("x")})
		e.put(t, table, item{"pk": S("p2"), "sk": S("a"), "n": N("3"), "gsi2pk": S("y")})
		e.put(t, table, item{"pk": S("p2"), "sk": S("b"), "n": N("4")})

		out, err := e.db.Scan(ctx(t), &dynamodb.ScanInput{
			TableName: table, ConsistentRead: aws.Bool(true),
			FilterExpression:          aws.String("n > :n"),
			ExpressionAttributeValues: item{":n": N("2")},
		})
		require.NoError(t, err)
		require.Equal(t, []string{"3", "4"}, sorted(strs(out.Items, "n")))
		require.EqualValues(t, 2, out.Count)
		require.EqualValues(t, 4, out.ScannedCount)

		// Scanning the index returns only the items that have its key.
		e.eventually(t, func() error {
			pages := e.scanAll(t, &dynamodb.ScanInput{TableName: table, IndexName: aws.String("gsi2"), Limit: aws.Int32(2)})
			got := sorted(strs(flatten(pages), "n"))
			if len(got) != 3 || got[0] != "1" || got[1] != "2" || got[2] != "3" {
				return errorf("gsi2 scan returned n = %v, want [1 2 3]", got)
			}
			return nil
		})
	}},
}

package ddbsdk

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// GetItemsBatchResult holds the items a batch read.
type GetItemsBatchResult struct {
	// Items has one item per lookup, in the order of the lookups. The item
	// of a lookup that found nothing, or that is unprocessed, is nil. Use
	// [GetDef.Decode] to decode one.
	Items []map[string]types.AttributeValue
	// Missing holds the indices of the lookups that found nothing.
	Missing []int
	// Unprocessed holds the lookups DynamoDB did not read, to send again.
	Unprocessed []Lookup
}

// Done reports whether every lookup has been read.
func (r GetItemsBatchResult) Done() bool {
	return len(r.Unprocessed) == 0
}

const batchGetLimit = 100

// GetItemsBatch reads several items in one BatchGetItem request, with
// strongly consistent reads. At most 100 lookups (DynamoDB limit). The
// lookups DynamoDB did not read come back in Unprocessed; send them again,
// preferably after a backoff:
//
//	res, err := db.GetItemsBatch(ctx, lookups...)
//	res2, err := db.GetItemsBatch(ctx, res.Unprocessed...)
//
// The items of res2 are in the order of res.Unprocessed.
//
// Each item is read on its own, not as of one moment: use
// [Client.GetItemsTx] when the items must be consistent with each other.
// An item looked up twice is rejected by DynamoDB. A projected item always
// holds its key attributes too, which place it among the results.
func (c *Client) GetItemsBatch(ctx context.Context, lookups ...Lookup) (GetItemsBatchResult, error) {
	return getItemsBatch(ctx, c.awsddb, lookups, true)
}

func getItemsBatch(ctx context.Context, ddb ddbiface.ReadWriteClient, lookups []Lookup, consistent bool) (GetItemsBatchResult, error) {
	items, missing, unprocessed, err := readBatch(ctx, ddb, lookups, consistent)
	res := GetItemsBatchResult{Items: items, Missing: missing}
	for _, i := range unprocessed {
		res.Unprocessed = append(res.Unprocessed, lookups[i])
	}
	return res, err
}

// readBatch sends one BatchGetItem request for the lookups and returns the
// items in their order, and the indices of the missing and the unprocessed
// ones.
func readBatch(ctx context.Context, ddb ddbiface.ReadWriteClient, lookups []Lookup, consistent bool) ([]map[string]types.AttributeValue, []int, []int, error) {
	if len(lookups) == 0 {
		return nil, nil, nil, nil
	}
	if len(lookups) > batchGetLimit {
		return nil, nil, nil, fmt.Errorf("batch get items limited to %d items, got %d", batchGetLimit, len(lookups))
	}
	if err := checkLookups(lookups); err != nil {
		return nil, nil, nil, err
	}
	reqs := make([]GetItemRequest, len(lookups))
	defs := map[string]table.PrimaryKeyDefinition{}
	for i, l := range lookups {
		req, err := l.Request()
		if err != nil {
			return nil, nil, nil, err
		}
		reqs[i] = req
		defs[req.Table.Name] = req.Table.KeyDefinitions
	}
	requestItems, mixed, err := buildBatchRequestItems(reqs, consistent)
	if err != nil {
		return nil, nil, nil, err
	}
	out, err := ddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{RequestItems: requestItems})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("batch get item failed: %w", err)
	}

	// DynamoDB returns the items by table, in no order: place each by its
	// table and key.
	index := make(map[string]int, len(reqs))
	for i, req := range reqs {
		index[itemKey(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())] = i
	}
	items := make([]map[string]types.AttributeValue, len(reqs))
	read := make([]bool, len(reqs))
	for name, tableItems := range out.Responses {
		for _, item := range tableItems {
			i, ok := index[itemKey(name, defs[name], item)]
			if !ok {
				return nil, nil, nil, fmt.Errorf("batch get: table %s returned an item that matches no lookup", name)
			}
			if mixed[name] {
				item = trimItem(item, reqs[i].Projection, reqs[i].Table)
			}
			items[i], read[i] = item, true
		}
	}
	var unprocessed []int
	for name, ka := range out.UnprocessedKeys {
		for _, key := range ka.Keys {
			i, ok := index[itemKey(name, defs[name], key)]
			if !ok {
				return nil, nil, nil, fmt.Errorf("batch get: table %s returned an unprocessed key that matches no lookup", name)
			}
			unprocessed = append(unprocessed, i)
			read[i] = true
		}
	}
	var missing []int
	for i, r := range read {
		if !r {
			missing = append(missing, i)
		}
	}
	return items, missing, unprocessed, nil
}

// itemKey identifies an item by its table and the values of its key
// attributes, for placing the items of a batch. Each value is written with
// its type and length, so no two keys give the same string, and numbers in
// a canonical form, so that 1.50 and 1.5 give the same one.
func itemKey(tableName string, def table.PrimaryKeyDefinition, item map[string]types.AttributeValue) string {
	var b strings.Builder
	b.WriteString(tableName)
	for _, name := range []string{def.PartitionKey.Name, def.SortKey.Name} {
		if name == "" {
			continue
		}
		b.WriteByte(0)
		switch v := item[name].(type) {
		case *types.AttributeValueMemberS:
			b.WriteString("S" + strconv.Itoa(len(v.Value)) + ":" + v.Value)
		case *types.AttributeValueMemberN:
			b.WriteString("N" + canonicalNumber(v.Value))
		case *types.AttributeValueMemberB:
			b.WriteString("B" + strconv.Itoa(len(v.Value)) + ":")
			b.Write(v.Value)
		}
	}
	return b.String()
}

// canonicalNumber writes a DynamoDB number so that equal numbers give the
// same text: the sign, the significant digits and the exponent of a value
// read as 0.digits × 10^exponent. Zero is "0". Text that is not a number is
// returned as it is.
func canonicalNumber(n string) string {
	s, neg := n, false
	switch {
	case strings.HasPrefix(s, "-"):
		neg, s = true, s[1:]
	case strings.HasPrefix(s, "+"):
		s = s[1:]
	}
	mant, exp := s, 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(s[i+1:])
		if err != nil {
			return n
		}
		mant, exp = s[:i], e
	}
	intPart, frac, _ := strings.Cut(mant, ".")
	digits := intPart + frac
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return n
	}
	exp += len(intPart)
	trimmed := strings.TrimLeft(digits, "0")
	exp -= len(digits) - len(trimmed)
	trimmed = strings.TrimRight(trimmed, "0")
	if trimmed == "" {
		return "0"
	}
	if neg {
		trimmed = "-" + trimmed
	}
	return trimmed + "e" + strconv.Itoa(exp)
}

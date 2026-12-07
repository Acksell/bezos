package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// GetItemsBatchResult is the result of [Client.GetItemsBatch].
type GetItemsBatchResult struct {
	// Items holds the items found, in no particular order. Use
	// [DecodeMany] when they are all of one entity, and [GetDef.Find] to
	// get the item of a lookup.
	Items []TableItem
	// Unprocessed holds the lookups DynamoDB skipped. Send them again.
	Unprocessed []Lookup
}

// Done reports whether every lookup has been read.
func (r GetItemsBatchResult) Done() bool {
	return len(r.Unprocessed) == 0
}

const batchGetLimit = 100

// GetItemsBatch reads several items in one BatchGetItem request, with
// strongly consistent reads. At most 100 lookups (DynamoDB limit).
//
// DynamoDB can skip some of the lookups, for example when the table is
// throttled. The skipped lookups come back in Unprocessed. Send them again
// after a short wait, and collect the items of every round:
//
//	lookups := make([]ddbsdk.Lookup, len(ids))
//	for i, id := range ids {
//		lookups[i] = UserIndex.Get(id)
//	}
//	res, err := db.GetItemsBatch(ctx, lookups...)
//	items := res.Items
//	for err == nil && !res.Done() {
//		// Wait here before asking again, and give up after some rounds.
//		res, err = db.GetItemsBatch(ctx, res.Unprocessed...)
//		items = append(items, res.Items...)
//	}
//	if err != nil {
//		return nil, err
//	}
//	return ddbsdk.DecodeMany[User](items) // the users that exist
//
// When the lookups are of different entities, use [GetDef.Find] to get
// the item of each lookup.
//
// Each individual item is read with strong consistency, but the batch as a
// whole is not a point-in-time snapshot: if a transaction writes to two of
// the items while the batch runs, the result can hold one item from before
// that write and the other from after it. Use [Client.GetItemsTx] to read
// the items in isolation from other transactions.
//
// DynamoDB rejects a batch that looks up the same item twice.
func (c *Client) GetItemsBatch(ctx context.Context, lookups ...Lookup) (GetItemsBatchResult, error) {
	return getItemsBatch(ctx, c.awsddb, lookups, true)
}

// getItemsBatch sends one BatchGetItem request for the lookups.
func getItemsBatch(ctx context.Context, ddb ddbiface.ReadWriteClient, lookups []Lookup, consistent bool) (GetItemsBatchResult, error) {
	if len(lookups) == 0 {
		return GetItemsBatchResult{}, nil
	}
	if len(lookups) > batchGetLimit {
		return GetItemsBatchResult{}, fmt.Errorf("batch get items limited to %d items, got %d", batchGetLimit, len(lookups))
	}
	if err := checkLookups(lookups); err != nil {
		return GetItemsBatchResult{}, err
	}
	reqs := make([]GetItemRequest, len(lookups))
	for i, l := range lookups {
		req, err := l.Request()
		if err != nil {
			return GetItemsBatchResult{}, err
		}
		reqs[i] = req
	}
	requestItems, err := buildBatchRequestItems(reqs, consistent)
	if err != nil {
		return GetItemsBatchResult{}, err
	}
	out, err := ddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{RequestItems: requestItems})
	if err != nil {
		return GetItemsBatchResult{}, fmt.Errorf("batch get item failed: %w", err)
	}

	var res GetItemsBatchResult
	for name, tableItems := range out.Responses {
		for _, item := range tableItems {
			res.Items = append(res.Items, TableItem{Table: name, Item: item})
		}
	}
	if len(out.UnprocessedKeys) == 0 {
		return res, nil
	}
	// DynamoDB names an unprocessed lookup by its table and key.
	byKey := make(map[comparableItemKey]int, len(reqs))
	defs := make(map[string]table.PrimaryKeyDefinition, len(requestItems))
	for i, req := range reqs {
		key, err := comparableItemKeyOf(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())
		if err != nil {
			return GetItemsBatchResult{}, fmt.Errorf("lookup %d: %w", i, err)
		}
		byKey[key] = i
		defs[req.Table.Name] = req.Table.KeyDefinitions
	}
	for name, ka := range out.UnprocessedKeys {
		for _, attrs := range ka.Keys {
			key, err := comparableItemKeyOf(name, defs[name], attrs)
			if err != nil {
				return GetItemsBatchResult{}, fmt.Errorf("batch get: table %s: %w", name, err)
			}
			i, ok := byKey[key]
			if !ok {
				return GetItemsBatchResult{}, fmt.Errorf("batch get: table %s returned an unprocessed key that matches no lookup", name)
			}
			res.Unprocessed = append(res.Unprocessed, lookups[i])
		}
	}
	return res, nil
}

type comparableItemKey struct {
	table  string
	pk, sk comparableKeyValue
}

// comparableKeyValue is the value of a key attribute.
type comparableKeyValue struct {
	s string // a string, or the bytes of a binary value
	i int64  // a whole number
	n string // any other number, as its exact value
}

func comparableItemKeyOf(tableName string, def table.PrimaryKeyDefinition, attrs map[string]types.AttributeValue) (comparableItemKey, error) {
	key := comparableItemKey{table: tableName}
	var err error
	if key.pk, err = comparableKeyValueOf(attrs[def.PartitionKey.Name]); err != nil {
		return comparableItemKey{}, fmt.Errorf("key attribute %s: %w", def.PartitionKey.Name, err)
	}
	if def.SortKey.Name == "" {
		return key, nil
	}
	if key.sk, err = comparableKeyValueOf(attrs[def.SortKey.Name]); err != nil {
		return comparableItemKey{}, fmt.Errorf("key attribute %s: %w", def.SortKey.Name, err)
	}
	return key, nil
}

// comparableKeyValueOf returns the value of a key attribute in a form that
// can be compared. DynamoDB can write the same number in more than one way
// (100, 1e2). So a number is stored by its value: a whole number as an
// int64, and any other number as the exact text that math/big writes.
func comparableKeyValueOf(av types.AttributeValue) (comparableKeyValue, error) {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		return comparableKeyValue{s: v.Value}, nil
	case *types.AttributeValueMemberB:
		return comparableKeyValue{s: string(v.Value)}, nil
	case *types.AttributeValueMemberN:
		// Performance tradeoff: math/big alone would be enough and would
		// need no int64 field. But most number keys are plain integers, and
		// ParseInt reads those many times faster and without allocating.
		if i, err := strconv.ParseInt(v.Value, 10, 64); err == nil {
			return comparableKeyValue{i: i}, nil
		}
		r, ok := new(big.Rat).SetString(v.Value)
		if !ok {
			return comparableKeyValue{}, fmt.Errorf("%q is not a number", v.Value)
		}
		if r.IsInt() && r.Num().IsInt64() {
			return comparableKeyValue{i: r.Num().Int64()}, nil
		}
		return comparableKeyValue{n: r.RatString()}, nil
	case nil:
		return comparableKeyValue{}, errors.New("is missing")
	default:
		return comparableKeyValue{}, fmt.Errorf("has type %T, want a string, a number or a binary value", av)
	}
}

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
//	users, err := ddbsdk.DecodeMany[User](items) // the users that exist
//
// When the lookups are of different entities, use [GetDef.Find] to get
// the item of each lookup.
//
// The items are not all read at the same point in time. If something
// writes to two of them while the batch runs, the result can hold the new
// version of one and the old version of the other. Use [Client.GetItemsTx]
// when the items must be consistent with each other.
//
// DynamoDB rejects a batch that looks up the same item twice.
//
// A batch reads the same attributes for every item of a table. If two
// lookups of one table have different projections, both items come back
// with the attributes of both projections.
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
	byKey := make(map[itemKey]int, len(reqs))
	defs := make(map[string]table.PrimaryKeyDefinition, len(requestItems))
	for i, req := range reqs {
		key, err := itemKeyOf(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())
		if err != nil {
			return GetItemsBatchResult{}, fmt.Errorf("lookup %d: %w", i, err)
		}
		byKey[key] = i
		defs[req.Table.Name] = req.Table.KeyDefinitions
	}
	for name, ka := range out.UnprocessedKeys {
		for _, attrs := range ka.Keys {
			key, err := itemKeyOf(name, defs[name], attrs)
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

// itemKey identifies an item by its table and the values of its key
// attributes. It is comparable, and two of them are equal exactly when
// DynamoDB holds them to be the same item.
type itemKey struct {
	table  string
	pk, sk keyValue
}

// keyValue is the value of a key attribute. A table fixes the type of each
// of its key attributes, so a string and a binary value never meet.
type keyValue struct {
	s string // a string, or the bytes of a binary value
	i int64  // a whole number
	n string // any other number, as its exact value
}

func itemKeyOf(tableName string, def table.PrimaryKeyDefinition, attrs map[string]types.AttributeValue) (itemKey, error) {
	key := itemKey{table: tableName}
	var err error
	if key.pk, err = keyValueOf(attrs[def.PartitionKey.Name]); err != nil {
		return itemKey{}, fmt.Errorf("key attribute %s: %w", def.PartitionKey.Name, err)
	}
	if def.SortKey.Name == "" {
		return key, nil
	}
	if key.sk, err = keyValueOf(attrs[def.SortKey.Name]); err != nil {
		return itemKey{}, fmt.Errorf("key attribute %s: %w", def.SortKey.Name, err)
	}
	return key, nil
}

// keyValueOf returns the value of a key attribute. DynamoDB writes a number
// as text, and the same number in more than one way (100, 1e2), so a number
// is kept by its value: a whole one as an int64, any other one as math/big
// writes it, which does not round.
func keyValueOf(av types.AttributeValue) (keyValue, error) {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		return keyValue{s: v.Value}, nil
	case *types.AttributeValueMemberB:
		return keyValue{s: string(v.Value)}, nil
	case *types.AttributeValueMemberN:
		if i, err := strconv.ParseInt(v.Value, 10, 64); err == nil {
			return keyValue{i: i}, nil
		}
		r, ok := new(big.Rat).SetString(v.Value)
		if !ok {
			return keyValue{}, fmt.Errorf("%q is not a number", v.Value)
		}
		if r.IsInt() && r.Num().IsInt64() {
			return keyValue{i: r.Num().Int64()}, nil
		}
		return keyValue{n: r.RatString()}, nil
	case nil:
		return keyValue{}, errors.New("is missing")
	default:
		return keyValue{}, fmt.Errorf("has type %T, want a string, a number or a binary value", av)
	}
}

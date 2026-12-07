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

// ErrUnprocessed is returned for a lookup that DynamoDB left unprocessed in
// a batch: whether its item exists is not known until it is read again.
var ErrUnprocessed = errors.New("ddbsdk: the lookup is unprocessed: send the Unprocessed lookups of the result again")

// GetItemsBatchResult holds what a batch read. Ask it for the item of a
// lookup with [GetItemsBatchResult.Get] or [GetItemsBatchResult.GetItem].
type GetItemsBatchResult struct {
	// Items holds the items found, in no particular order.
	Items []map[string]types.AttributeValue
	// Unprocessed holds the lookups DynamoDB did not read, to send again.
	Unprocessed []Lookup

	answers map[itemKey]lookupAnswer // what each lookup of the batch got, by the key of its item
}

// lookupAnswer is what a lookup of a batch or a transaction got.
type lookupAnswer struct {
	lookup      int                             // its position among the lookups
	item        map[string]types.AttributeValue // nil if the item does not exist
	unprocessed bool
}

// findAnswer returns what the lookup got, among the answers of a read.
func findAnswer(answers map[itemKey]lookupAnswer, l Lookup) (lookupAnswer, error) {
	if l == nil {
		return lookupAnswer{}, errors.New("lookup is nil")
	}
	req, err := l.Request()
	if err != nil {
		return lookupAnswer{}, err
	}
	key, err := itemKeyOf(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())
	if err != nil {
		return lookupAnswer{}, err
	}
	answer, ok := answers[key]
	if !ok {
		return lookupAnswer{}, errors.New("the lookup was not among those read")
	}
	return answer, nil
}

// Done reports whether every lookup has been read.
func (r GetItemsBatchResult) Done() bool {
	return len(r.Unprocessed) == 0
}

// GetItem returns the item the batch read for the lookup, or nil if the
// item does not exist. It returns [ErrUnprocessed] for a lookup DynamoDB
// left unprocessed, and an error for a lookup that was not in the batch.
func (r GetItemsBatchResult) GetItem(l Lookup) (map[string]types.AttributeValue, error) {
	answer, err := findAnswer(r.answers, l)
	if err != nil {
		return nil, err
	}
	if answer.unprocessed {
		return nil, ErrUnprocessed
	}
	return answer.item, nil
}

// Get returns the item the batch read for the lookup, decoded into T, or
// nil if the item does not exist:
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	res, err := db.GetItemsBatch(ctx, user, order)
//	u, err := res.Get(user)  // *User
//	o, err := res.Get(order) // *Order
//
// It returns [ErrUnprocessed] for a lookup DynamoDB left unprocessed, and
// an error for a lookup that was not in the batch.
func (r GetItemsBatchResult) Get[T any](def GetDef[T]) (*T, error) {
	item, err := r.GetItem(def)
	if err != nil {
		return nil, err
	}
	return def.Decode(item)
}

const batchGetLimit = 100

// GetItemsBatch reads several items in one BatchGetItem request, with
// strongly consistent reads. At most 100 lookups (DynamoDB limit). The
// result gives the item of each lookup:
//
//	res, err := db.GetItemsBatch(ctx, user, order)
//	u, err := res.Get(user) // *User, nil if it does not exist
//
// The lookups DynamoDB did not read come back in Unprocessed; send them
// again, preferably after a backoff:
//
//	res2, err := db.GetItemsBatch(ctx, res.Unprocessed...)
//
// Each item is read on its own, not as of one moment: use
// [Client.GetItemsTx] when the items must be consistent with each other.
// An item looked up twice is rejected by DynamoDB. A projected item always
// holds its key attributes too.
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
	res := GetItemsBatchResult{answers: make(map[itemKey]lookupAnswer, len(lookups))}
	reqs := make([]GetItemRequest, len(lookups))
	defs := map[string]table.PrimaryKeyDefinition{}
	for i, l := range lookups {
		req, err := l.Request()
		if err != nil {
			return GetItemsBatchResult{}, err
		}
		key, err := itemKeyOf(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())
		if err != nil {
			return GetItemsBatchResult{}, fmt.Errorf("lookup %d: %w", i, err)
		}
		reqs[i] = req
		defs[req.Table.Name] = req.Table.KeyDefinitions
		res.answers[key] = lookupAnswer{lookup: i}
	}
	requestItems, mixed, err := buildBatchRequestItems(reqs, consistent)
	if err != nil {
		return GetItemsBatchResult{}, err
	}
	out, err := ddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{RequestItems: requestItems})
	if err != nil {
		return GetItemsBatchResult{}, fmt.Errorf("batch get item failed: %w", err)
	}

	// DynamoDB returns the items by table, in no order, and without saying
	// which lookup each answers: the key of an item tells.
	answerOf := func(tableName string, attrs map[string]types.AttributeValue) (itemKey, lookupAnswer, error) {
		key, err := itemKeyOf(tableName, defs[tableName], attrs)
		if err != nil {
			return key, lookupAnswer{}, fmt.Errorf("batch get: table %s: %w", tableName, err)
		}
		answer, ok := res.answers[key]
		if !ok {
			return key, lookupAnswer{}, fmt.Errorf("batch get: table %s returned a key that matches no lookup", tableName)
		}
		return key, answer, nil
	}
	for name, tableItems := range out.Responses {
		for _, item := range tableItems {
			key, answer, err := answerOf(name, item)
			if err != nil {
				return GetItemsBatchResult{}, err
			}
			if mixed[name] {
				req := reqs[answer.lookup]
				item = trimItem(item, req.Projection, req.Table)
			}
			answer.item = item
			res.answers[key] = answer
			res.Items = append(res.Items, item)
		}
	}
	for name, ka := range out.UnprocessedKeys {
		for _, attrs := range ka.Keys {
			key, answer, err := answerOf(name, attrs)
			if err != nil {
				return GetItemsBatchResult{}, err
			}
			answer.unprocessed = true
			res.answers[key] = answer
			res.Unprocessed = append(res.Unprocessed, lookups[answer.lookup])
		}
	}
	return res, nil
}

// itemKey identifies an item by its table and the values of its key
// attributes. It is comparable, so that it can be the key of a map, and two
// of them are equal exactly when DynamoDB holds them to be the same item.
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

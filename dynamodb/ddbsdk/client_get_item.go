package ddbsdk

import (
	"context"
	"fmt"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/table"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// GetItemRequest identifies an item to retrieve with optional projection.
// Projection is per-item since different items may have different schemas.
type GetItemRequest struct {
	Table      table.TableDefinition
	Key        table.PrimaryKey
	Projection []string // Optional: limits which attributes are returned
	// EventuallyConsistent allows the read to miss a write made just before
	// it, at half the read cost. By default a lookup is strongly consistent.
	EventuallyConsistent bool
}

// GetDef describes the lookup of one item that decodes into T. Generated
// code builds it from the key params of an index:
//
//	user, err := db.Get(ctx, UserIndex.Get("Ninja123")) // *User
//
// Build one by hand with [NewGet].
type GetDef[T any] struct {
	Table      table.TableDefinition
	Key        table.PrimaryKey
	Projection []string // Optional: limits which attributes are returned
	// EventuallyConsistent allows the read to miss a write made just before
	// it, at half the read cost. By default a lookup is strongly consistent.
	EventuallyConsistent bool

	// Discriminator, when set, is checked on the item found: [Client.Get]
	// returns [ErrOtherEntity] for an item that does not hold its value.
	// Generated code sets it from the index definition.
	Discriminator *index.Discriminator
}

// NewGet describes the lookup of the item with the given key, decoded into T.
func NewGet[T any](t table.TableDefinition, key table.PrimaryKey) GetDef[T] {
	return GetDef[T]{Table: t, Key: key}
}

// Project limits the attributes that are retrieved. Fields of T that are not
// retrieved keep their zero value. Returns a new GetDef.
func (d GetDef[T]) Project(attrs ...string) GetDef[T] {
	d.Projection = attrs
	return d
}

// WithEventualConsistency allows the read to miss a write made just before
// it, at half the read cost. Generated code offers this through the index:
// UserIndex.EventuallyConsistent().Get("Ninja123"). Returns a new GetDef.
func (d GetDef[T]) WithEventualConsistency() GetDef[T] {
	d.EventuallyConsistent = true
	return d
}

// WithDiscriminator makes [Client.Get] check that the item found holds the
// value d declares. A nil d checks nothing. Returns a new GetDef.
func (d GetDef[T]) WithDiscriminator(disc *index.Discriminator) GetDef[T] {
	d.Discriminator = disc
	return d
}

// Request returns the lookup as a raw [GetItemRequest], for the calls that
// read several items of different types: [Client.GetItemsBatch] and
// [Client.GetItemsTx].
func (d GetDef[T]) Request() GetItemRequest {
	return GetItemRequest{
		Table:                d.Table,
		Key:                  d.Key,
		Projection:           d.Projection,
		EventuallyConsistent: d.EventuallyConsistent,
	}
}

// Get retrieves a single item and decodes it into T. It returns nil if the
// item does not exist.
func (c *Client) Get[T any](ctx context.Context, def GetDef[T]) (*T, error) {
	req := def.Request()
	if def.Discriminator != nil && len(req.Projection) > 0 {
		// The check needs the attribute, whatever the caller projects.
		req.Projection = append(req.Projection[:len(req.Projection):len(req.Projection)], def.Discriminator.Attribute)
	}
	item, err := c.GetItem(ctx, req)
	if err != nil || item == nil {
		return nil, err
	}
	if err := checkDiscriminator(item, def.Discriminator); err != nil {
		return nil, err
	}
	v, err := decodeItem[T](item)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// GetItem retrieves a single item from DynamoDB using GetItem. It returns
// nil if the item does not exist.
func (c *Client) GetItem(ctx context.Context, item GetItemRequest) (Item, error) {
	input := &dynamodbv2.GetItemInput{
		TableName:      &item.Table.Name,
		Key:            item.Key.DDB(),
		ConsistentRead: ptr(!item.EventuallyConsistent),
	}

	if err := applyProjectionToGetInput(input, item.Projection); err != nil {
		return nil, fmt.Errorf("failed to apply projection: %w", err)
	}

	res, err := c.awsddb.GetItem(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("get item failed: %w", err)
	}

	if res.Item == nil {
		return nil, nil
	}

	return res.Item, nil
}

// GetItemsTx retrieves multiple items transactionally using TransactGetItems.
// All items are read as of one moment - either all succeed or all fail. The
// result has one entry per request, in the same order; the entry of an item
// that does not exist is nil.
// Maximum 100 items per transaction (DynamoDB limit).
// Each item can have its own projection since items may have different schemas.
//
// A transaction is always strongly consistent. A lookup that asks for an
// eventually consistent read is refused with
// [ErrTransactionNotEventuallyConsistent].
func (c *Client) GetItemsTx(ctx context.Context, items ...GetItemRequest) ([]Item, error) {
	if len(items) == 0 {
		return nil, nil
	}

	if len(items) > 100 {
		return nil, fmt.Errorf("transact get items limited to 100 items, got %d", len(items))
	}

	transactItems := make([]types.TransactGetItem, 0, len(items))
	for _, item := range items {
		if item.EventuallyConsistent {
			return nil, fmt.Errorf("%w: the lookup in table %q asks for one; read it strongly here, or outside the transaction",
				ErrTransactionNotEventuallyConsistent, item.Table.Name)
		}
		get := &types.Get{
			TableName: &item.Table.Name,
			Key:       item.Key.DDB(),
		}

		if err := applyProjectionToGet(get, item.Projection); err != nil {
			return nil, fmt.Errorf("failed to apply projection: %w", err)
		}

		transactItems = append(transactItems, types.TransactGetItem{Get: get})
	}

	res, err := c.awsddb.TransactGetItems(ctx, &dynamodbv2.TransactGetItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return nil, fmt.Errorf("transact get items failed: %w", err)
	}

	return extractItemsFromResponses(res.Responses), nil
}

// GetItemsBatch retrieves multiple items using BatchGetItem. Items that do
// not exist are left out of the result, and the order of the result is not
// the order of the request.
// Maximum 100 items per batch (DynamoDB limit).
//
// The batch is not isolated as a whole: each item is read on its own. Use
// [Client.GetItemsTx] when the items must be consistent with each other.
//
// DynamoDB reads a table in a batch either strongly or eventually, so all
// lookups of one table must agree on it. Otherwise the batch is refused with
// [ErrMixedConsistency] before anything is sent.
//
// TODO: improve the retrying API.
// TODO: improve the projection API. BatchGetItem applies a projection per
// table, so all items of a table use the projection of the first item
// given for that table.
func (c *Client) GetItemsBatch(ctx context.Context, items ...GetItemRequest) ([]Item, error) {
	if len(items) == 0 {
		return nil, nil
	}

	if len(items) > 100 {
		return nil, fmt.Errorf("batch get items limited to 100 items, got %d", len(items))
	}

	requestItems, err := buildBatchRequestItems(items)
	if err != nil {
		return nil, err
	}

	var allItems []Item

	for len(requestItems) > 0 {
		res, err := c.awsddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{
			RequestItems: requestItems,
		})
		if err != nil {
			return nil, fmt.Errorf("batch get item failed: %w", err)
		}

		for _, tableItems := range res.Responses {
			allItems = append(allItems, tableItems...)
		}

		requestItems = res.UnprocessedKeys
	}

	return allItems, nil
}

func buildBatchRequestItems(items []GetItemRequest) (map[string]types.KeysAndAttributes, error) {
	requestItems := make(map[string]types.KeysAndAttributes)

	for _, item := range items {
		tableName := item.Table.Name

		keysAndAttrs, exists := requestItems[tableName]
		if exists && *keysAndAttrs.ConsistentRead == item.EventuallyConsistent {
			return nil, fmt.Errorf("%w: table %q is asked for both strongly and eventually consistent reads; make them the same, or use two batches",
				ErrMixedConsistency, tableName)
		}
		if !exists {
			keysAndAttrs = types.KeysAndAttributes{
				ConsistentRead: ptr(!item.EventuallyConsistent),
			}

			// For BatchGetItem, projection is per-table, use first item's projection
			if err := applyProjectionToKeysAndAttributes(&keysAndAttrs, item.Projection); err != nil {
				return nil, fmt.Errorf("failed to apply projection: %w", err)
			}
		}

		keysAndAttrs.Keys = append(keysAndAttrs.Keys, item.Key.DDB())
		requestItems[tableName] = keysAndAttrs
	}

	return requestItems, nil
}

func applyProjectionToGetInput(input *dynamodbv2.GetItemInput, projection []string) error {
	if len(projection) == 0 {
		return nil
	}

	expr, err := buildProjectionExpression(projection)
	if err != nil {
		return err
	}

	input.ProjectionExpression = expr.Projection()
	input.ExpressionAttributeNames = expr.Names()
	return nil
}

func applyProjectionToGet(get *types.Get, projection []string) error {
	if len(projection) == 0 {
		return nil
	}

	expr, err := buildProjectionExpression(projection)
	if err != nil {
		return err
	}

	get.ProjectionExpression = expr.Projection()
	get.ExpressionAttributeNames = expr.Names()
	return nil
}

func applyProjectionToKeysAndAttributes(keysAndAttrs *types.KeysAndAttributes, projection []string) error {
	if len(projection) == 0 {
		return nil
	}

	expr, err := buildProjectionExpression(projection)
	if err != nil {
		return err
	}

	keysAndAttrs.ProjectionExpression = expr.Projection()
	keysAndAttrs.ExpressionAttributeNames = expr.Names()
	return nil
}

func buildProjectionExpression(attributes []string) (expression2.Expression, error) {
	if len(attributes) == 0 {
		return expression2.Expression{}, nil
	}

	var proj expression2.ProjectionBuilder
	for i, attr := range attributes {
		if i == 0 {
			proj = expression2.NamesList(expression2.Name(attr))
		} else {
			proj = proj.AddNames(expression2.Name(attr))
		}
	}

	return expression2.NewBuilder().WithProjection(proj).Build()
}

func extractItemsFromResponses(responses []types.ItemResponse) []Item {
	items := make([]Item, 0, len(responses))
	for _, resp := range responses {
		items = append(items, resp.Item)
	}
	return items
}

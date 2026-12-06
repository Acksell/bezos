package ddbsdk

import (
	"context"
	"fmt"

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

	fixed []fixedAttribute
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

// WithFixedAttribute makes [Client.Get] return [ErrAttributeMismatch] when
// the item found does not hold value at path, such as an item of another
// entity that has the same key. Path names a top-level attribute, or a
// nested one with dots, such as "meta.type". Returns a new GetDef.
//
// Generated code calls it for an index with a discriminator.
func (d GetDef[T]) WithFixedAttribute(path string, value any) GetDef[T] {
	d.fixed = append(d.fixed[:len(d.fixed):len(d.fixed)], fixedAttribute{path: path, value: value})
	return d
}

// Request returns the lookup as a raw [GetItemRequest], for the calls that
// read several items of different types: [Client.GetItemsBatch] and
// [Client.GetItemsTx].
func (d GetDef[T]) Request() GetItemRequest {
	return GetItemRequest{Table: d.Table, Key: d.Key, Projection: d.Projection}
}

// Get retrieves a single item and decodes it into T. It returns nil if the
// item does not exist.
//
// Options: [WithEventualConsistency]
func (c *Client) Get[T any](ctx context.Context, def GetDef[T], opts ...GetOption) (*T, error) {
	req := def.Request()
	if len(req.Projection) > 0 {
		// The check needs the fixed attributes, whatever the caller projects.
		for _, f := range def.fixed {
			req.Projection = append(req.Projection[:len(req.Projection):len(req.Projection)], f.path)
		}
	}
	item, err := c.GetItem(ctx, req, opts...)
	if err != nil || item == nil {
		return nil, err
	}
	if err := checkFixed(item, def.fixed); err != nil {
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
//
// Options: [WithEventualConsistency]
func (c *Client) GetItem(ctx context.Context, item GetItemRequest, opts ...GetOption) (Item, error) {
	o := applyGetOptions(opts)
	input := &dynamodbv2.GetItemInput{
		TableName:      &item.Table.Name,
		Key:            item.Key.DDB(),
		ConsistentRead: ptr(!o.eventuallyConsistent),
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
// A transaction is always strongly consistent, so there is no consistency
// option to give.
func (c *Client) GetItemsTx(ctx context.Context, items []GetItemRequest) ([]Item, error) {
	if len(items) == 0 {
		return nil, nil
	}

	if len(items) > 100 {
		return nil, fmt.Errorf("transact get items limited to 100 items, got %d", len(items))
	}

	transactItems := make([]types.TransactGetItem, 0, len(items))
	for _, item := range items {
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
// Options: [WithEventualConsistency]
//
// TODO: improve the retrying API.
// TODO: improve the projection API. BatchGetItem applies a projection per
// table, so all items of a table use the projection of the first item
// given for that table.
func (c *Client) GetItemsBatch(ctx context.Context, items []GetItemRequest, opts ...GetOption) ([]Item, error) {
	if len(items) == 0 {
		return nil, nil
	}

	if len(items) > 100 {
		return nil, fmt.Errorf("batch get items limited to 100 items, got %d", len(items))
	}

	requestItems, err := buildBatchRequestItems(items, applyGetOptions(opts))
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

func buildBatchRequestItems(items []GetItemRequest, o getOpts) (map[string]types.KeysAndAttributes, error) {
	requestItems := make(map[string]types.KeysAndAttributes)

	for _, item := range items {
		tableName := item.Table.Name

		keysAndAttrs, exists := requestItems[tableName]
		if !exists {
			keysAndAttrs = types.KeysAndAttributes{
				ConsistentRead: ptr(!o.eventuallyConsistent),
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

// GetOption configures a lookup by key: [Client.GetItem] and
// [Client.GetItemsBatch]. GetItemsTx takes none.
type GetOption func(*getOpts)

type getOpts struct {
	eventuallyConsistent bool
}

func applyGetOptions(opts []GetOption) getOpts {
	var o getOpts
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// WithEventualConsistency makes a lookup eventually consistent.
// By default, lookups are strongly consistent.
func WithEventualConsistency() GetOption {
	return func(o *getOpts) {
		o.eventuallyConsistent = true
	}
}

package ddbsdk

import (
	"context"
	"fmt"

	"github.com/acksell/bezos/dynamodb/table"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Lookup is anything that describes the lookup of one item by its key: a
// [GetDef] of any type, or a raw [GetItemRequest]. The raw reads take it, so
// lookups of different entities go in one call:
//
//	items, err := db.GetItemsTx(ctx, UserIndex.Get("Ninja123"), OrderIndex.Get("t1", "o1"))
//
// Request fails for a lookup that cannot be made, such as one projected
// onto a struct that is not a projection of its entity.
type Lookup interface {
	Request() (GetItemRequest, error)
}

// GetItemRequest identifies an item to retrieve with optional projection.
// Projection is per-item since different items may have different schemas.
type GetItemRequest struct {
	Table      table.TableDefinition
	Key        table.PrimaryKey
	Projection []string // Optional: limits which attributes are returned
}

// Request returns the request itself, implementing [Lookup].
func (r GetItemRequest) Request() (GetItemRequest, error) { return r, nil }

// GetDef describes the lookup of one item that decodes into T. Generated
// code builds it from the key params of an index:
//
//	user, err := db.Get(ctx, UserIndex.Get("Ninja123")) // *User
//
// Build one by hand with [NewGet].
type GetDef[T any] struct {
	Table table.TableDefinition
	Key   table.PrimaryKey

	// TagKey is the struct tag T is decoded with, such as "json". Empty
	// means "dynamodbav". Generated code sets it from the index definition.
	TagKey string

	project projector
	err     error
}

// NewGet describes the lookup of the item with the given key, decoded into T.
func NewGet[T any](t table.TableDefinition, key table.PrimaryKey) GetDef[T] {
	return GetDef[T]{Table: t, Key: key}
}

// Projection reads only the attributes of P, a struct that holds some of
// the attributes of T, and decodes the item into a P:
//
//	type UserName struct {
//		ID   string `dynamodbav:"id"`
//		Name string `dynamodbav:"name"`
//	}
//	name, err := db.Get(ctx, UserIndex.Get(id).Projection[UserName]()) // *UserName
//
// Every attribute of P must be an attribute of T with the same type;
// otherwise the read fails with [ErrNotAProjection]. Use
// [MustBeProjectionOf] to check that at start-up.
//
// The key attributes are always read too, even if P does not have them.
// [GetDef.Find] needs them to recognize the item.
func (d GetDef[T]) Projection[P any]() GetDef[P] {
	return GetDef[P]{
		Table:   d.Table,
		Key:     d.Key,
		TagKey:  d.TagKey,
		project: projectOnto[T, P](d.project),
		err:     d.err,
	}
}

// WithTagKey decodes the item with the struct tag tagKey, such as "json",
// instead of "dynamodbav". Returns a new GetDef.
func (d GetDef[T]) WithTagKey(tagKey string) GetDef[T] {
	d.TagKey = tagKey
	return d
}

// attributes returns the attributes the lookup reads; nil reads the whole
// item.
func (d GetDef[T]) attributes() ([]string, error) {
	if d.err != nil {
		return nil, d.err
	}
	if d.project == nil {
		return nil, nil
	}
	attrs, err := d.project(d.TagKey)
	if err != nil {
		return nil, err
	}
	return withKeyAttributes(attrs, d.Table), nil
}

// Request returns the lookup as a raw [GetItemRequest], implementing
// [Lookup].
func (d GetDef[T]) Request() (GetItemRequest, error) {
	attrs, err := d.attributes()
	if err != nil {
		return GetItemRequest{}, err
	}
	return GetItemRequest{Table: d.Table, Key: d.Key, Projection: attrs}, nil
}

// Decode decodes an item read with this lookup into T. It returns nil for
// a nil item, which is how [Client.GetItem] returns an item that does not
// exist:
//
//	user := UserIndex.Get("a")
//	item, err := db.GetItem(ctx, user)
//	u, err := user.Decode(item) // *User
func (d GetDef[T]) Decode(item Item) (*T, error) {
	if d.err != nil {
		return nil, d.err
	}
	if item == nil {
		return nil, nil
	}
	v, err := decodeItem[T](item, d.TagKey)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// TableItem is an item read by [Client.GetItemsBatch] or
// [Client.GetItemsTx], with the name of the table it was read from.
type TableItem struct {
	Table string
	Item  Item
}

// Find searches items for the item that this lookup asked for, and returns
// it decoded into T. It returns nil if the item is not there:
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	res, err := db.GetItemsBatch(ctx, user, order)
//	u, err := user.Find(res.Items)  // *User
//	o, err := order.Find(res.Items) // *Order
//
// Find recognizes the item by its table and its key.
func (d GetDef[T]) Find(items []TableItem) (*T, error) {
	if d.err != nil {
		return nil, d.err
	}
	want, err := comparableItemKeyOf(d.Table.Name, d.Table.KeyDefinitions, d.Key.DDB())
	if err != nil {
		return nil, err
	}
	pk, sk := d.Table.KeyDefinitions.PartitionKey.Name, d.Table.KeyDefinitions.SortKey.Name
	for _, it := range items {
		if it.Table != d.Table.Name || !isKeyValue(it.Item[pk], want.pk) {
			continue
		}
		if sk == "" || isKeyValue(it.Item[sk], want.sk) {
			return d.Decode(it.Item)
		}
	}
	return nil, nil
}

// isKeyValue reports whether a key attribute has the value want.
func isKeyValue(av types.AttributeValue, want comparableKeyValue) bool {
	if s, ok := av.(*types.AttributeValueMemberS); ok {
		return want == comparableKeyValue{s: s.Value}
	}
	got, err := comparableKeyValueOf(av)
	return err == nil && got == want
}

// Get retrieves a single item with a strongly consistent read and decodes it
// into T. It returns nil if the item does not exist.
func (c *Client) Get[T any](ctx context.Context, def GetDef[T]) (*T, error) {
	return c.getTyped(ctx, def, true)
}

func (c *Client) getTyped[T any](ctx context.Context, def GetDef[T], consistent bool) (*T, error) {
	req, err := def.Request()
	if err != nil {
		return nil, err
	}
	item, err := c.getItem(ctx, req, consistent)
	if err != nil || item == nil {
		return nil, err
	}
	v, err := decodeItem[T](item, def.TagKey)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// GetItem retrieves a single raw item with a strongly consistent read. It
// returns nil if the item does not exist.
func (c *Client) GetItem(ctx context.Context, l Lookup) (Item, error) {
	if err := checkLookups([]Lookup{l}); err != nil {
		return nil, err
	}
	req, err := l.Request()
	if err != nil {
		return nil, err
	}
	return c.getItem(ctx, req, true)
}

func (c *Client) getItem(ctx context.Context, item GetItemRequest, consistent bool) (Item, error) {
	input := &dynamodbv2.GetItemInput{
		TableName:      &item.Table.Name,
		Key:            item.Key.DDB(),
		ConsistentRead: ptr(consistent),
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

// GetItemsTx reads several items in one transaction. All of them are read
// at the same point in time, and either all reads succeed or all fail. At
// most 100 lookups (DynamoDB limit), each with its own projection.
//
// It returns the items that exist, in the order of their lookups. An item
// that does not exist is left out, so use [GetDef.Find] to get the item of
// a lookup:
//
//	items, err := db.GetItemsTx(ctx, user, order)
//	u, err := user.Find(items) // *User, nil if it does not exist
//
// A transaction is always strongly consistent, so it has no eventual
// variant.
func (c *Client) GetItemsTx(ctx context.Context, lookups ...Lookup) ([]TableItem, error) {
	if len(lookups) == 0 {
		return nil, nil
	}

	if len(lookups) > 100 {
		return nil, fmt.Errorf("transact get items limited to 100 items, got %d", len(lookups))
	}

	if err := checkLookups(lookups); err != nil {
		return nil, err
	}
	transactItems := make([]types.TransactGetItem, 0, len(lookups))
	for _, l := range lookups {
		item, err := l.Request()
		if err != nil {
			return nil, err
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

	out, err := c.awsddb.TransactGetItems(ctx, &dynamodbv2.TransactGetItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return nil, fmt.Errorf("transact get items failed: %w", err)
	}

	// TransactGetItems returns one response per lookup, in their order,
	// which is how the table of each item is known.
	if len(out.Responses) != len(lookups) {
		return nil, fmt.Errorf("transact get items returned %d responses for %d lookups", len(out.Responses), len(lookups))
	}
	items := make([]TableItem, 0, len(out.Responses))
	for i, resp := range out.Responses {
		if resp.Item != nil {
			items = append(items, TableItem{Table: *transactItems[i].Get.TableName, Item: resp.Item})
		}
	}
	return items, nil
}

// checkLookups returns an error for a nil lookup.
func checkLookups(lookups []Lookup) error {
	for i, l := range lookups {
		if l == nil {
			return fmt.Errorf("lookup %d is nil", i)
		}
	}
	return nil
}

// buildBatchRequestItems groups the lookups by table. BatchGetItem takes one
// projection per table, so lookups of one table with different projections
// are sent the union of them, and a lookup without a projection makes the
// whole items of its table be read.
func buildBatchRequestItems(reqs []GetItemRequest, consistent bool) (map[string]types.KeysAndAttributes, error) {
	type tableLookups struct {
		keys  []map[string]types.AttributeValue
		attrs []string // the union of the projections of the lookups
		whole bool     // a lookup has no projection: read whole items
	}
	byTable := map[string]*tableLookups{}
	var order []string
	for _, item := range reqs {
		tl, ok := byTable[item.Table.Name]
		if !ok {
			tl = &tableLookups{}
			byTable[item.Table.Name] = tl
			order = append(order, item.Table.Name)
		}
		tl.keys = append(tl.keys, item.Key.DDB())
		if len(item.Projection) == 0 {
			tl.whole = true
		}
		for _, a := range item.Projection {
			tl.attrs = appendUnique(tl.attrs, a)
		}
	}

	requestItems := make(map[string]types.KeysAndAttributes, len(order))
	for _, name := range order {
		tl := byTable[name]
		keysAndAttrs := types.KeysAndAttributes{
			ConsistentRead: ptr(consistent),
			Keys:           tl.keys,
		}
		if !tl.whole {
			if err := applyProjectionToKeysAndAttributes(&keysAndAttrs, tl.attrs); err != nil {
				return nil, fmt.Errorf("failed to apply projection: %w", err)
			}
		}
		requestItems[name] = keysAndAttrs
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

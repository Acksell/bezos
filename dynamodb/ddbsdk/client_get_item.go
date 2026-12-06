package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/acksell/bezos/dynamodb/table"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Lookup is anything that describes the lookup of one item by its key: a
// [GetDef] of any type, or a raw [GetItemRequest]. The raw reads take it, so
// lookups of different entities go in one call:
//
//	items, err := db.GetItemsBatch(ctx, UserIndex.Get("Ninja123"), OrderIndex.Get("t1", "o1"))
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

	// Attributes limits the attributes fetched; empty fetches the whole
	// item. [GetDef.Projection] sets it from the struct projected onto.
	Attributes []string

	// TagKey is the struct tag T is decoded with, such as "json". Empty
	// means "dynamodbav". Generated code sets it from the index definition.
	TagKey string

	projected bool
	err       error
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
// [MustBeProjectionOf] to check that at start-up. The key attributes are
// always read too, so that [GetDef.From] can find the item.
func (d GetDef[T]) Projection[P any]() GetDef[P] {
	attrs, err := projectionAttributes[T, P](d.TagKey)
	return GetDef[P]{
		Table:      d.Table,
		Key:        d.Key,
		Attributes: withKeyAttributes(attrs, d.Table),
		TagKey:     d.TagKey,
		projected:  true,
		err:        errors.Join(d.err, err),
	}
}

// WithTagKey decodes the item with the struct tag tagKey, such as "json",
// instead of "dynamodbav". Returns a new GetDef. Call it before
// [GetDef.Projection]: after it, another tag key makes the read fail.
func (d GetDef[T]) WithTagKey(tagKey string) GetDef[T] {
	if d.projected && tagKey != d.TagKey {
		d.err = errors.Join(d.err, errTagKeyAfterProjection)
	}
	d.TagKey = tagKey
	return d
}

var errTagKeyAfterProjection = errors.New("ddbsdk: WithTagKey after Projection; set the tag key before projecting")

// Request returns the lookup as a raw [GetItemRequest], implementing
// [Lookup].
func (d GetDef[T]) Request() (GetItemRequest, error) {
	if d.err != nil {
		return GetItemRequest{}, d.err
	}
	return GetItemRequest{Table: d.Table, Key: d.Key, Projection: d.Attributes}, nil
}

// From finds the item of this lookup among the results of
// [Client.GetItemsBatch] or [Client.GetItemsTx], by its key, and decodes it
// into T. It returns nil if the item is not among them. The lookups can be
// of different entities:
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	items, err := db.GetItemsTx(ctx, user, order)
//	u, err := user.From(items)  // *User
//	o, err := order.From(items) // *Order
//
// and of projections, decoded into the projection:
//
//	name := UserIndex.Get("a").Projection[UserName]()
//	items, err := db.GetItemsBatch(ctx, name, order)
//	n, err := name.From(items) // *UserName
//
// It matches by key alone, so it cannot tell apart items of two tables
// that have the same key attributes and values; read those in separate
// calls.
func (d GetDef[T]) From(items []Item) (*T, error) {
	if d.err != nil {
		return nil, d.err
	}
	// TODO(ai-review): items of two tables with the same key match alike;
	// results that keep the table of each item (the agreed read batch,
	// keyed by ItemKey) would fix that.
	key := d.Key.DDB()
	for _, item := range items {
		if item == nil || !hasKey(item, key) {
			continue
		}
		v, err := decodeItem[T](trimItem(item, d.Attributes, d.Table), d.TagKey)
		if err != nil {
			return nil, err
		}
		return &v, nil
	}
	return nil, nil
}

// trimItem leaves out of item the attributes a projection did not ask for:
// in a batch, an item can hold more, asked for by another lookup of the same
// table. It only matters for raw items; a struct ignores what it lacks.
func trimItem(item Item, attrs []string, t table.TableDefinition) Item {
	if len(attrs) == 0 {
		return item
	}
	keep := map[string]bool{}
	for _, a := range withKeyAttributes(attrs, t) {
		top, _, _ := strings.Cut(a, ".")
		keep[top] = true
	}
	out := make(Item, len(keep))
	for name, v := range item {
		if keep[name] {
			out[name] = v
		}
	}
	return out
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

// GetItemsTx reads several items in one transaction, as of one moment:
// either all reads succeed or all fail. The
// result has one entry per lookup, in the same order; the entry of an item
// that does not exist is nil.
// Maximum 100 items per transaction (DynamoDB limit).
// Each item can have its own projection since items may have different schemas.
//
// A transaction is always strongly consistent, so it has no eventual
// variant.
func (c *Client) GetItemsTx(ctx context.Context, lookups ...Lookup) ([]Item, error) {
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

	res, err := c.awsddb.TransactGetItems(ctx, &dynamodbv2.TransactGetItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return nil, fmt.Errorf("transact get items failed: %w", err)
	}

	return extractItemsFromResponses(res.Responses), nil
}

// GetItemsBatch reads several items at once, with strongly consistent reads.
// Items that do not exist are left out of the result, and the result is not
// in the order of the lookups. At most 100 lookups (DynamoDB limit).
//
// Each item is read on its own, not as of one moment: use
// [Client.GetItemsTx] when the items must be consistent with each other.
//
// Mixing strongly and eventually consistent lookups in one batch is
// deliberately not supported: make another call with
// EventuallyConsistent().GetItemsBatch for those.
//
// Lookups of one table with different projections are sent as the union of
// them; use [GetDef.From] to get each item as its lookup asked for it.
//
// TODO: improve the retrying API.
func (c *Client) GetItemsBatch(ctx context.Context, lookups ...Lookup) ([]Item, error) {
	return c.getItemsBatch(ctx, lookups, true)
}

func (c *Client) getItemsBatch(ctx context.Context, lookups []Lookup, consistent bool) ([]Item, error) {
	if len(lookups) == 0 {
		return nil, nil
	}

	if len(lookups) > 100 {
		return nil, fmt.Errorf("batch get items limited to 100 items, got %d", len(lookups))
	}

	requestItems, err := buildBatchRequestItems(lookups, consistent)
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

// checkLookups returns an error for a nil lookup.
func checkLookups(lookups []Lookup) error {
	for i, l := range lookups {
		if l == nil {
			return fmt.Errorf("lookup %d is nil", i)
		}
	}
	return nil
}

// buildBatchRequestItems groups the lookups by table, asking for each key
// once. BatchGetItem takes one
// projection per table, so lookups of one table with different projections
// are sent the union of them, and a lookup without a projection makes the
// whole items of its table be read. [GetDef.From] trims each item back to
// its own projection.
func buildBatchRequestItems(lookups []Lookup, consistent bool) (map[string]types.KeysAndAttributes, error) {
	if err := checkLookups(lookups); err != nil {
		return nil, err
	}
	type tableLookups struct {
		keys  []map[string]types.AttributeValue
		attrs []string
		whole bool
	}
	byTable := map[string]*tableLookups{}
	var order []string
	for _, l := range lookups {
		item, err := l.Request()
		if err != nil {
			return nil, err
		}
		tl, ok := byTable[item.Table.Name]
		if !ok {
			tl = &tableLookups{}
			byTable[item.Table.Name] = tl
			order = append(order, item.Table.Name)
		}
		// BatchGetItem rejects a key asked for twice, such as two
		// projections of one item; both find it in the results.
		key := item.Key.DDB()
		if !slices.ContainsFunc(tl.keys, func(k map[string]types.AttributeValue) bool {
			return len(k) == len(key) && hasKey(k, key)
		}) {
			tl.keys = append(tl.keys, key)
		}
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

func extractItemsFromResponses(responses []types.ItemResponse) []Item {
	items := make([]Item, 0, len(responses))
	for _, resp := range responses {
		items = append(items, resp.Item)
	}
	return items
}

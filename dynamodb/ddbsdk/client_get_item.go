package ddbsdk

import (
	"context"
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
//	res, err := db.GetItemsTx(ctx, UserIndex.Get("Ninja123"), OrderIndex.Get("t1", "o1"))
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
// [MustBeProjectionOf] to check that at start-up. The key attributes are
// always read too, so that the result of a batch
// ([GetItemsBatchResult.Get]) can tell which lookup an item answers.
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
//
// The results of [Client.GetItemsBatch] and [Client.GetItemsTx] decode the
// item of a lookup themselves; see [GetItemsBatchResult.Get].
func (d GetDef[T]) Decode(item map[string]types.AttributeValue) (*T, error) {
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

// trimItem leaves out of item the attributes a projection did not ask for:
// in a batch, an item can hold more, asked for by another lookup of the same
// table. It trims by top-level attribute, so a nested path keeps everything
// that was read under its top-level attribute.
func trimItem(item map[string]types.AttributeValue, attrs []string, t table.TableDefinition) map[string]types.AttributeValue {
	if len(attrs) == 0 {
		return item
	}
	keep := map[string]bool{}
	// TODO(ai-review): trim inside maps and lists too, so that profile.name
	// does not come back with profile.email when another lookup of the batch
	// asked for it. Revisit when raw nested projections in mixed batches are
	// used.
	for _, a := range withKeyAttributes(attrs, t) {
		top := a
		if i := strings.IndexAny(a, ".["); i >= 0 {
			top = a[:i]
		}
		keep[top] = true
	}
	out := make(map[string]types.AttributeValue, len(keep))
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
func (c *Client) GetItem(ctx context.Context, l Lookup) (map[string]types.AttributeValue, error) {
	if err := checkLookups([]Lookup{l}); err != nil {
		return nil, err
	}
	req, err := l.Request()
	if err != nil {
		return nil, err
	}
	return c.getItem(ctx, req, true)
}

func (c *Client) getItem(ctx context.Context, item GetItemRequest, consistent bool) (map[string]types.AttributeValue, error) {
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

// GetItemsTxResult holds what a transaction read. Ask it for the item of a
// lookup with [GetItemsTxResult.Get] or [GetItemsTxResult.GetItem].
type GetItemsTxResult struct {
	// Items holds the items found, in the order of their lookups.
	Items []map[string]types.AttributeValue

	answers map[itemKey]lookupAnswer // what each lookup of the transaction got, by the key of its item
}

// GetItem returns the item the transaction read for the lookup, or nil if
// the item does not exist. It returns an error for a lookup that was not
// in the transaction.
func (r GetItemsTxResult) GetItem(l Lookup) (map[string]types.AttributeValue, error) {
	answer, err := findAnswer(r.answers, l)
	if err != nil {
		return nil, err
	}
	return answer.item, nil
}

// Get returns the item the transaction read for the lookup, decoded into
// T, or nil if the item does not exist:
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	res, err := db.GetItemsTx(ctx, user, order)
//	u, err := res.Get(user)  // *User
//	o, err := res.Get(order) // *Order
//
// It returns an error for a lookup that was not in the transaction.
func (r GetItemsTxResult) Get[T any](def GetDef[T]) (*T, error) {
	item, err := r.GetItem(def)
	if err != nil {
		return nil, err
	}
	return def.Decode(item)
}

// GetItemsTx reads several items in one transaction, as of one moment:
// either all reads succeed or all fail. At most 100 lookups (DynamoDB
// limit), each with its own projection. The result gives the item of each
// lookup:
//
//	res, err := db.GetItemsTx(ctx, user, order)
//	u, err := res.Get(user) // *User, nil if it does not exist
//
// A transaction is always strongly consistent, so it has no eventual
// variant.
func (c *Client) GetItemsTx(ctx context.Context, lookups ...Lookup) (GetItemsTxResult, error) {
	if len(lookups) == 0 {
		return GetItemsTxResult{}, nil
	}

	if len(lookups) > 100 {
		return GetItemsTxResult{}, fmt.Errorf("transact get items limited to 100 items, got %d", len(lookups))
	}

	if err := checkLookups(lookups); err != nil {
		return GetItemsTxResult{}, err
	}
	transactItems := make([]types.TransactGetItem, 0, len(lookups))
	keys := make([]itemKey, len(lookups))
	for i, l := range lookups {
		item, err := l.Request()
		if err != nil {
			return GetItemsTxResult{}, err
		}
		get := &types.Get{
			TableName: &item.Table.Name,
			Key:       item.Key.DDB(),
		}
		if keys[i], err = itemKeyOf(item.Table.Name, item.Table.KeyDefinitions, get.Key); err != nil {
			return GetItemsTxResult{}, fmt.Errorf("lookup %d: %w", i, err)
		}

		if err := applyProjectionToGet(get, item.Projection); err != nil {
			return GetItemsTxResult{}, fmt.Errorf("failed to apply projection: %w", err)
		}

		transactItems = append(transactItems, types.TransactGetItem{Get: get})
	}

	out, err := c.awsddb.TransactGetItems(ctx, &dynamodbv2.TransactGetItemsInput{
		TransactItems: transactItems,
	})
	if err != nil {
		return GetItemsTxResult{}, fmt.Errorf("transact get items failed: %w", err)
	}

	// TransactGetItems returns one response per lookup, in their order.
	if len(out.Responses) != len(lookups) {
		return GetItemsTxResult{}, fmt.Errorf("transact get items returned %d responses for %d lookups", len(out.Responses), len(lookups))
	}
	res := GetItemsTxResult{answers: make(map[itemKey]lookupAnswer, len(lookups))}
	for i, resp := range out.Responses {
		res.answers[keys[i]] = lookupAnswer{lookup: i, item: resp.Item}
		if resp.Item != nil {
			res.Items = append(res.Items, resp.Item)
		}
	}
	return res, nil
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
// whole items of its table be read. It returns the tables whose lookups
// differ in projection, whose items must be trimmed back to the projection
// of their lookup. A projection always reads the key attributes too, so that
// every item returned can be matched to its lookup.
func buildBatchRequestItems(reqs []GetItemRequest, consistent bool) (map[string]types.KeysAndAttributes, map[string]bool, error) {
	type tableLookups struct {
		def   table.TableDefinition
		keys  []map[string]types.AttributeValue
		attrs []string // the union of the projections of the lookups
		whole bool     // a lookup has no projection: read whole items
		first []string // the projection of the first lookup
		mixed bool     // a lookup has another projection than the first
	}
	byTable := map[string]*tableLookups{}
	var order []string
	for _, item := range reqs {
		tl, ok := byTable[item.Table.Name]
		if !ok {
			tl = &tableLookups{def: item.Table, first: item.Projection}
			byTable[item.Table.Name] = tl
			order = append(order, item.Table.Name)
		} else if !slices.Equal(tl.first, item.Projection) {
			tl.mixed = true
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
	var mixed map[string]bool
	for _, name := range order {
		tl := byTable[name]
		if tl.mixed {
			if mixed == nil {
				mixed = map[string]bool{}
			}
			mixed[name] = true
		}
		keysAndAttrs := types.KeysAndAttributes{
			ConsistentRead: ptr(consistent),
			Keys:           tl.keys,
		}
		if !tl.whole {
			if err := applyProjectionToKeysAndAttributes(&keysAndAttrs, withKeyAttributes(tl.attrs, tl.def)); err != nil {
				return nil, nil, fmt.Errorf("failed to apply projection: %w", err)
			}
		}
		requestItems[name] = keysAndAttrs
	}
	return requestItems, mixed, nil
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

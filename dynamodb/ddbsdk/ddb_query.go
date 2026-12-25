package ddbsdk

import (
	"context"
	"fmt"
	"slices"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DynamoKeyValue constrains the types that can be used as DynamoDB key values.
// This prevents passing structs or other invalid types as partition keys.
type DynamoKeyValue interface {
	~string | ~[]byte |
		~int | ~int8 | ~int16 | ~int32 | ~int64 |
		~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 |
		~float32 | ~float64
}

// QueryDef itself is a QueryBuilder, so you can:
// #1 Pass a QueryDef{} struct literal directly.
//
//	db.NewQuery(ddbsdk.QueryDef[map[string]types.AttributeValue]{
//	   Table:    usersTable,
//	   Partition: "USER#Ninja123",
//	   SortKey:  ddbsdk.BeginsWith("PROFILE#"),
//	}).Descending().PageSize(20)
//
// #2 Use [PartitionQuery] and chain [QueryDef.OnIndex] and [QueryDef.WithSKCondition]:
//
//	// Create a QueryDef for partition key "USER#Ninja123"
//	q := PartitionQuery(usersTable, "USER#Ninja123").
//		WithSKCondition(BeginsWith("PROFILE#"))
//	db.NewQuery(q).Descending().PageSize(20)
//
//	// The same on a GSI, which can only be read eventually consistently:
//	g := PartitionQuery(usersTable, "EMAIL#ninja@example.com").OnIndex("GSI1")
//	db.EventuallyConsistent().NewQuery(g)
//
// #3 Use an external library that builds queries.
//
// For example, using code generated from ddbgen:
//
//	q := OrderIndex.Partition("t1").OrderIDBeginsWith("2026-")
//	db.NewQuery(q).Descending().PageSize(20)
//
// The type parameter T is what each item of the result is decoded into.
// Generated code sets it to the entity of the index, so the query above
// returns orders. A query built by hand with [PartitionQuery] has T =
// map[string]types.AttributeValue and returns the raw items.
//
// A QueryBuilder can be read with strong consistency, so both
// [Client.NewQuery] and db.EventuallyConsistent().NewQuery take it. A query on a
// global secondary index is only an [EventuallyConsistentQueryBuilder].
type QueryBuilder[T any] interface {
	EventuallyConsistentQueryBuilder[T]
	Build() QueryDef[T]
}

// EventuallyConsistentQueryBuilder is a query that can be read with eventual
// consistency, which every query can. [Client.EventuallyConsistent] takes it.
//
// A query on a global secondary index, from generated code or
// [QueryDef.OnIndex], implements only this, not [QueryBuilder]: DynamoDB
// cannot read such an index with strong consistency, so [Client.NewQuery]
// does not take it, and the caller says with db.EventuallyConsistent().NewQuery
// that a read which may miss a recent write is fine. A QueryDef built by
// hand with its IndexName set compiles with [Client.NewQuery], which then
// returns [ErrIndexNotStronglyConsistent].
type EventuallyConsistentQueryBuilder[T any] interface {
	BuildEventuallyConsistent() QueryDef[T]
}

// QueryDef defines a query against a DynamoDB table or GSI.
// It holds the table, optional index name, partition key value, and optional sort key condition.
//
// Use [PartitionQuery] to create a QueryDef, then optionally chain [QueryDef.OnIndex]
// and [QueryDef.WithSKCondition] to configure the query.
//
// Typically, generated code wraps these calls to provide type-safe, format-aware query methods.
//
// Fields are exported to allow struct literal initialization as an escape hatch.
//
// T is the type each item is decoded into; see [QueryBuilder].
type QueryDef[T any] struct {
	Table     table.TableDefinition
	IndexName *string
	Partition any
	SortKey   SortKeyCondition

	// Filter, when set, drops the items it is false for. It is applied after
	// the read: filtered items still consume read capacity, and a page can
	// hold fewer items than the page size even when more follow.
	Filter expression2.ConditionBuilder

	// TagKey is the struct tag T is decoded with, such as "json". Empty
	// means "dynamodbav". Generated code sets it from the index definition.
	TagKey string

	project projector
	err     error
}

// Build returns itself, implementing [QueryBuilder].
func (qd QueryDef[T]) Build() QueryDef[T] { return qd }

// BuildEventuallyConsistent returns itself, implementing [EventuallyConsistentQueryBuilder].
func (qd QueryDef[T]) BuildEventuallyConsistent() QueryDef[T] { return qd }

// PartitionQuery creates a QueryDef for a partition key query on the given table.
// The partition value is constrained to valid DynamoDB key types.
//
// The query returns raw items. Use [PartitionQueryOf] for a query whose
// items are all one entity.
func PartitionQuery[P DynamoKeyValue](t table.TableDefinition, partition P) QueryDef[map[string]types.AttributeValue] {
	return PartitionQueryOf[map[string]types.AttributeValue](t, partition)
}

// PartitionQueryOf is [PartitionQuery] for a query whose items all decode
// into T:
//
//	q := ddbsdk.PartitionQueryOf[Order](ordersTable, "TENANT#t1").
//		WithSKCondition(ddbsdk.BeginsWith("ORDER#"))
//
// Nothing checks that the partition holds only that entity. If other
// entities share it, narrow the query with a sort key condition, as
// generated code does.
func PartitionQueryOf[T any, P DynamoKeyValue](t table.TableDefinition, partition P) QueryDef[T] {
	return QueryDef[T]{
		Table:     t,
		Partition: partition,
	}
}

// OnIndex makes the query one of the named GSI. The result can only be
// read with [Client.EventuallyConsistent]; see [EventuallyConsistentQueryBuilder].
func (qd QueryDef[T]) OnIndex(name string) GSIQueryDef[T] {
	qd.IndexName = &name
	return GSIQueryDef[T]{qd: qd}
}

// WithSKCondition sets the sort key condition for the query. Returns a new QueryDef.
func (qd QueryDef[T]) WithSKCondition(sk SortKeyCondition) QueryDef[T] {
	qd.SortKey = sk
	return qd
}

// WithFilter adds a filter to the query, ANDed with the filter it already
// has. See [QueryDef.Filter]. Returns a new QueryDef.
//
// For an index with a discriminator, generated code adds a filter on it.
func (qd QueryDef[T]) WithFilter(c expression2.ConditionBuilder) QueryDef[T] {
	qd.Filter = andCondition(qd.Filter, c)
	return qd
}

// GSIQueryDef is a query on a global secondary index. It wraps a
// [QueryDef], so that only [Client.EventuallyConsistent] takes it, and it
// cannot be used where a QueryDef is expected. Create it with
// [QueryDef.OnIndex].
type GSIQueryDef[T any] struct {
	qd QueryDef[T]
}

// BuildEventuallyConsistent returns the query, implementing [EventuallyConsistentQueryBuilder].
func (g GSIQueryDef[T]) BuildEventuallyConsistent() QueryDef[T] { return g.qd }

// WithSKCondition sets the sort key condition for the query. Returns a new
// GSIQueryDef.
func (g GSIQueryDef[T]) WithSKCondition(sk SortKeyCondition) GSIQueryDef[T] {
	g.qd.SortKey = sk
	return g
}

// WithFilter is [QueryDef.WithFilter]. Returns a new GSIQueryDef.
func (g GSIQueryDef[T]) WithFilter(c expression2.ConditionBuilder) GSIQueryDef[T] {
	g.qd = g.qd.WithFilter(c)
	return g
}

// WithTagKey decodes the items with the struct tag tagKey, such as "json",
// instead of "dynamodbav". Returns a new QueryDef.
func (qd QueryDef[T]) WithTagKey(tagKey string) QueryDef[T] {
	qd.TagKey = tagKey
	return qd
}

// Projection reads only the attributes of P, a struct that holds some of
// the attributes of T, and decodes the items into P; see
// [GetDef.Projection]. The key attributes of the table are always read
// too. Returns a new QueryDef.
func (qd QueryDef[T]) Projection[P any]() QueryDef[P] {
	return QueryDef[P]{
		Table:     qd.Table,
		IndexName: qd.IndexName,
		Partition: qd.Partition,
		SortKey:   qd.SortKey,
		Filter:    qd.Filter,
		TagKey:    qd.TagKey,
		project:   projectOnto[T, P](qd.project),
		err:       qd.err,
	}
}

// attributes returns the attributes the query reads; nil reads whole items.
func (qd QueryDef[T]) attributes() ([]string, error) {
	if qd.err != nil {
		return nil, qd.err
	}
	if qd.project == nil {
		return nil, nil
	}
	attrs, err := qd.project(qd.TagKey)
	if err != nil {
		return nil, err
	}
	return withKeyAttributes(attrs, qd.Table), nil
}

// Projection is [QueryDef.Projection]. Returns a new GSIQueryDef.
func (g GSIQueryDef[T]) Projection[P any]() GSIQueryDef[P] {
	return GSIQueryDef[P]{qd: g.qd.Projection[P]()}
}

// WithTagKey is [QueryDef.WithTagKey]. Returns a new GSIQueryDef.
func (g GSIQueryDef[T]) WithTagKey(tagKey string) GSIQueryDef[T] {
	g.qd = g.qd.WithTagKey(tagKey)
	return g
}

// Querier executes DynamoDB queries with configurable options.
// Create with [Client.NewQuery] or [NewQuerier], then configure with method chaining.
//
// T is the type each item is decoded into; see [QueryBuilder].
type Querier[T any] struct {
	awsddb ddbiface.ReadWriteClient

	queryDef   QueryDef[T]
	consistent bool

	//internal, not exposed to user
	lastCursor map[string]types.AttributeValue

	// Options set via method chaining
	pageSize   int32
	descending bool
	filter     expression2.ConditionBuilder
}

const defaultPageSize = 10

// NewQuerier creates a Querier that reads with strong consistency.
func NewQuerier[T any](ddb ddbiface.ReadWriteClient, qb QueryBuilder[T]) *Querier[T] {
	return &Querier[T]{
		awsddb:     ddb,
		queryDef:   qb.Build(),
		consistent: true,
		pageSize:   defaultPageSize,
	}
}

// NewEventuallyConsistentQuerier creates a Querier that reads with eventual consistency.
func NewEventuallyConsistentQuerier[T any](ddb ddbiface.ReadWriteClient, qb EventuallyConsistentQueryBuilder[T]) *Querier[T] {
	return &Querier[T]{
		awsddb:   ddb,
		queryDef: qb.BuildEventuallyConsistent(),
		pageSize: defaultPageSize,
	}
}

// Descending returns results in descending sort key order.
// By default, results are returned in ascending order.
func (q *Querier[T]) Descending() *Querier[T] {
	q.descending = true
	return q
}

// PageSize sets the maximum number of items to return per page.
// Default is 10.
func (q *Querier[T]) PageSize(limit int) *Querier[T] {
	q.pageSize = int32(limit)
	return q
}

// Filter applies a filter expression to the query results.
// Filter expressions are applied after the query but before results are returned.
// Note: filtered items still consume read capacity.
func (q *Querier[T]) Filter(filter expression2.ConditionBuilder) *Querier[T] {
	q.filter = filter
	return q
}

// QueryResult holds the results of a query page.
type QueryResult[T any] struct {
	Items  []T
	IsDone bool
}

// Next fetches the next page of the query.
func (q *Querier[T]) Next(ctx context.Context) (*QueryResult[T], error) {
	attrs, err := q.queryDef.attributes()
	if err != nil {
		return nil, err
	}
	if q.queryDef.IndexName != nil && q.consistent {
		// Only reachable with a QueryDef literal that sets IndexName:
		// OnIndex and generated GSI queries do not compile with NewQuery.
		return nil, fmt.Errorf("%w: the query on index %q of table %q may miss a write made just before it; "+
			"if that is fine here, run it with db.EventuallyConsistent().NewQuery",
			ErrIndexNotStronglyConsistent, *q.queryDef.IndexName, q.queryDef.Table.Name)
	}

	b := expression2.NewBuilder()

	// Get the appropriate key definitions (GSI or primary table)
	keyDef := q.queryDef.Table.KeyDefinitions
	if q.queryDef.IndexName != nil {
		i := slices.IndexFunc(q.queryDef.Table.GSIs, func(gsi table.GSIDefinition) bool {
			return gsi.Name == *q.queryDef.IndexName
		})
		if i < 0 {
			return nil, fmt.Errorf("table %q has no GSI %q", q.queryDef.Table.Name, *q.queryDef.IndexName)
		}
		keyDef = q.queryDef.Table.GSIs[i].KeyDefinitions
	}

	pkName := keyDef.PartitionKey.Name
	skName := keyDef.SortKey.Name
	sortKey := q.queryDef.SortKey
	key := expression2.KeyEqual(expression2.Key(pkName), expression2.Value(q.queryDef.Partition))
	if sortKey.isSet() {
		key = key.And(sortKey.keyCondition(skName))
	}
	if len(sortKey.excluded) > 0 && len(attrs) > 0 {
		// The sort key says which items to leave out.
		attrs = appendUnique(attrs, skName)
	}
	b = b.WithKeyCondition(key)

	filter := andCondition(q.queryDef.Filter, q.filter)
	if filter.IsSet() {
		b = b.WithFilter(filter)
	}

	if len(attrs) > 0 {
		var proj expression2.ProjectionBuilder
		for i, attr := range attrs {
			if i == 0 {
				proj = expression2.NamesList(expression2.Name(attr))
			} else {
				proj = proj.AddNames(expression2.Name(attr))
			}
		}
		b = b.WithProjection(proj)
	}

	expr, err := b.Build()
	if err != nil {
		return nil, fmt.Errorf("failed to build query expression: %w", err)
	}

	res, err := q.awsddb.Query(ctx, &dynamodbv2.QueryInput{
		TableName:                 &q.queryDef.Table.Name,
		IndexName:                 q.queryDef.IndexName,
		KeyConditionExpression:    expr.KeyCondition(),
		FilterExpression:          expr.Filter(),
		ProjectionExpression:      expr.Projection(),
		ExpressionAttributeValues: expr.Values(),
		ExpressionAttributeNames:  expr.Names(),
		ConsistentRead:            ptr(q.consistent),
		Limit:                     ptr(q.pageSize),
		ScanIndexForward:          ptr(!q.descending),
		ExclusiveStartKey:         q.lastCursor,
	})
	if err != nil {
		return nil, fmt.Errorf("query failed: %w", err)
	}

	found, err := withoutSortKeys(res.Items, skName, sortKey.excluded)
	if err != nil {
		return nil, err
	}
	items, err := decodeItems[T](found, q.queryDef.TagKey)
	if err != nil {
		return nil, err
	}

	q.lastCursor = res.LastEvaluatedKey
	return &QueryResult[T]{
		Items:  items,
		IsDone: res.LastEvaluatedKey == nil,
	}, nil
}

// withoutSortKeys returns the items whose sort key, the attribute skName, is
// none of excluded: the ends that a range such as [BetweenExcludingStart]
// leaves out.
func withoutSortKeys(items []map[string]types.AttributeValue, skName string, excluded []any) ([]map[string]types.AttributeValue, error) {
	if len(excluded) == 0 {
		return items, nil
	}
	keys := make([]comparableKeyValue, len(excluded))
	for i, v := range excluded {
		// An attribute value is used as it is, as expression.Value does.
		av, ok := v.(types.AttributeValue)
		var err error
		if !ok {
			if av, err = attributevalue.Marshal(v); err != nil {
				return nil, fmt.Errorf("sort key condition: %w", err)
			}
		}
		if keys[i], err = comparableKeyValueOf(av); err != nil {
			return nil, fmt.Errorf("sort key condition: %w", err)
		}
	}
	return slices.DeleteFunc(items, func(item map[string]types.AttributeValue) bool {
		return slices.ContainsFunc(keys, func(key comparableKeyValue) bool {
			return isKeyValue(item[skName], key)
		})
	}), nil
}

// QueryAll fetches every remaining page of the query.
func (q *Querier[T]) QueryAll(ctx context.Context) (*QueryResult[T], error) {
	var allItems []T
	for {
		res, err := q.Next(ctx)
		if err != nil {
			return nil, err
		}
		allItems = append(allItems, res.Items...)
		if res.IsDone {
			break
		}
	}
	return &QueryResult[T]{
		Items:  allItems,
		IsDone: true,
	}, nil
}

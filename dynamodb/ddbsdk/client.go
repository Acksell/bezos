package ddbsdk

import (
	"github.com/acksell/bezos/dynamodb/ddbiface"
)

func NewClient(awsddb ddbiface.ReadWriteClient) *Client {
	return &Client{
		awsddb: awsddb,
	}
}

type Client struct {
	awsddb ddbiface.ReadWriteClient
}

var _ IO = &Client{}

// NewTx creates a new transaction. Add actions and commit the transaction.
func (c *Client) NewTx(opts ...TxOption) *Tx {
	return NewTx(c.awsddb, opts...)
}

// NewWriteBatch creates a new batch of writes. Add actions and execute the
// batch.
func (c *Client) NewWriteBatch(opts ...BatchOption) *WriteBatch {
	return NewWriteBatch(c.awsddb, opts...)
}

// NewQuery creates a new querier.
//
// Configure with method chaining: Descending(), PageSize(n), Projection(...), Filter(...).
//
// The items of the result have the type the query was built for. A query
// from generated code returns entities:
//
//	res, err := db.NewQuery(OrderIndex.Partition("t1")).QueryAll(ctx)
//	// res.Items is a []Order
//
// and a query built by hand with [QueryPartition] returns raw items.
//
// See [QueryBuilder] for how to build queries.
//
// The query reads with strong consistency. A query on a global secondary
// index cannot, so NewQuery does not take one: use [Client.NewEventualQuery].
func (c *Client) NewQuery[T any](qb QueryBuilder[T]) *Querier[T] {
	return NewQuerier(c.awsddb, qb)
}

// NewEventualQuery is [Client.NewQuery] with eventually consistent reads: the
// query may miss a write made just before it, at half the read cost. It
// takes any query, and is the only way to query a global secondary index:
//
//	res, err := db.NewEventualQuery(UserIndexGSI1.Partition("ninja@example.com")).QueryAll(ctx)
func (c *Client) NewEventualQuery[T any](qb EventualQueryBuilder[T]) *Querier[T] {
	return NewEventualQuerier(c.awsddb, qb)
}

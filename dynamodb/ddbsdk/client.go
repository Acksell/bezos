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
// Configure with method chaining: Descending(), PageSize(n), Projection(...), Filter(...), EventuallyConsistent().
//
// See [QueryBuilder] for how to build queries.
func (c *Client) NewQuery(qb QueryBuilder) *Querier {
	return NewQuerier(c.awsddb, qb)
}

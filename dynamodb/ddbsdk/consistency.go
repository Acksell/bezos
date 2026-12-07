package ddbsdk

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The reads of [Client] are strongly consistent: [Client.Get],
// [Client.GetItem], [Client.GetItemsBatch], [Client.NewReadBatch],
// [Client.GetItemsTx] and
// [Client.NewQuery] see every write that succeeded before them. The same
// reads with eventual consistency come from [Client.EventuallyConsistent],
// so the code says where a read may miss a recent write.
//
// One call has one consistency. A batch that should read some tables
// strongly and others eventually takes two calls; DynamoDB could do it in
// one, but the SDK leaves that out on purpose.

// ErrIndexNotStronglyConsistent is returned for a strongly consistent query
// on a global secondary index, which DynamoDB cannot do. Queries built with
// [QueryDef.OnIndex] or by generated code cannot get there: [Client.NewQuery]
// does not take them. Only a [QueryDef] literal that sets IndexName can.
var ErrIndexNotStronglyConsistent = errors.New("a global secondary index cannot be read with strong consistency")

// EventuallyConsistent returns the reads of the client with eventually
// consistent reads: a read may miss a write made just before it, at half
// the read cost.
//
//	user, err := db.EventuallyConsistent().Get(ctx, UserIndex.Get("Ninja123"))
//	res, err := db.EventuallyConsistent().NewQuery(OrderIndex.Partition("t1")).QueryAll(ctx)
//
// It is the only way to query a global secondary index, which DynamoDB
// cannot read with strong consistency:
//
//	res, err := db.EventuallyConsistent().NewQuery(UserIndexGSI1.Partition("ninja@example.com")).QueryAll(ctx)
//
// It has no GetItemsTx: a transaction is always strongly consistent.
func (c *Client) EventuallyConsistent() EventuallyConsistentReader {
	return EventuallyConsistentReader{c: c}
}

// EventuallyConsistentReader has the reads of [Client] that can be
// eventually consistent, and reads with eventual consistency. Get one from
// [Client.EventuallyConsistent].
type EventuallyConsistentReader struct {
	c *Client
}

// Get is [Client.Get] with an eventually consistent read.
func (r EventuallyConsistentReader) Get[T any](ctx context.Context, def GetDef[T]) (*T, error) {
	return r.c.getTyped(ctx, def, false)
}

// GetItem is [Client.GetItem] with an eventually consistent read.
func (r EventuallyConsistentReader) GetItem(ctx context.Context, l Lookup) (map[string]types.AttributeValue, error) {
	if err := checkLookups([]Lookup{l}); err != nil {
		return nil, err
	}
	req, err := l.Request()
	if err != nil {
		return nil, err
	}
	return r.c.getItem(ctx, req, false)
}

// GetItemsBatch is [Client.GetItemsBatch] with eventually consistent reads.
func (r EventuallyConsistentReader) GetItemsBatch(ctx context.Context, lookups ...Lookup) (GetItemsBatchResult, error) {
	return getItemsBatch(ctx, r.c.awsddb, lookups, false)
}

// NewReadBatch is [Client.NewReadBatch] with eventually consistent reads.
func (r EventuallyConsistentReader) NewReadBatch(opts ...BatchOption) *ReadBatch {
	return newReadBatch(r.c.awsddb, false, opts)
}

// NewQuery is [Client.NewQuery] with eventually consistent reads. It takes
// any query, including one on a global secondary index.
func (r EventuallyConsistentReader) NewQuery[T any](qb EventuallyConsistentQueryBuilder[T]) *Querier[T] {
	return NewEventuallyConsistentQuerier(r.c.awsddb, qb)
}

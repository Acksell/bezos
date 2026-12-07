package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ReadResult holds what a [ReadBatch] has read.
type ReadResult struct {
	// Items holds the items read, by the name of their table, as
	// BatchGetItem returns them. Items that do not exist are not in it. Use
	// [GetDef.From] to get the item of a lookup decoded.
	Items map[string][]Item
	// Unprocessed holds the lookups of a batch not read yet: those DynamoDB
	// sent back unprocessed, and those not sent yet.
	Unprocessed []GetItemRequest
	// Retries counts the requests of a batch that DynamoDB sent keys back
	// from unprocessed.
	Retries int
}

// Done reports whether every lookup has been read.
func (r ReadResult) Done() bool {
	return len(r.Unprocessed) == 0
}

// ReadBatch collects lookups and reads them with BatchGetItem, 100 at a
// time. Create one with [Client.NewReadBatch], or with
// EventuallyConsistent().NewReadBatch for eventually consistent reads.
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	batch := db.NewReadBatch(ddbsdk.WithMaxRetries(5))
//	batch.Add(user, order)
//	res, err := batch.ExecAll(ctx)
//	u, err := user.From(res) // *User, nil if it does not exist
//
// An item looked up twice in one request is rejected by DynamoDB. Each item is read on its own, not as of one moment: use
// [Client.GetItemsTx] when the items must be consistent with each other.
// Lookups of one table with different projections are sent as the union of
// them; [GetDef.From] gives each item as its lookup asked for it.
type ReadBatch struct {
	awsddb     ddbiface.ReadWriteClient
	opts       batchOpts
	consistent bool

	pending []GetItemRequest
	errs    []error

	result      ReadResult
	unprocessed bool // the last request sent keys back unprocessed
}

const batchGetLimit = 100

func newReadBatch(ddb ddbiface.ReadWriteClient, consistent bool, opts []BatchOption) *ReadBatch {
	b := &ReadBatch{
		awsddb:     ddb,
		consistent: consistent,
		result:     ReadResult{Items: map[string][]Item{}},
	}
	for _, opt := range opts {
		opt(&b.opts)
	}
	if b.opts.backoff == nil {
		b.opts.backoff = DefaultBackoff
	}
	return b
}

// NewReadBatch starts a batch of lookups, read with strong consistency.
// See [ReadBatch].
func (c *Client) NewReadBatch(opts ...BatchOption) *ReadBatch {
	return newReadBatch(c.awsddb, true, opts)
}

// Add adds lookups to the batch. Errors are returned by
// [ReadBatch.ExecChunk] and [ReadBatch.ExecAll].
func (b *ReadBatch) Add(lookups ...Lookup) {
	for _, l := range lookups {
		if l == nil {
			b.errs = append(b.errs, errors.New("ddbsdk: nil lookup"))
			continue
		}
		req, err := l.Request()
		if err != nil {
			b.errs = append(b.errs, err)
			continue
		}
		b.pending = append(b.pending, req)
	}
}

// ExecChunk sends one BatchGetItem request, of up to 100 lookups. The
// result holds everything the batch has read so far, and in Unprocessed
// the lookups left for the next chunk. Most callers should use
// [ReadBatch.ExecAll] instead.
func (b *ReadBatch) ExecChunk(ctx context.Context) (ReadResult, error) {
	if len(b.errs) > 0 {
		return b.res(), errors.Join(b.errs...)
	}
	if len(b.pending) == 0 {
		return b.res(), nil
	}

	chunk := b.pending[:min(len(b.pending), batchGetLimit)]
	requestItems, err := buildBatchRequestItems(chunk, b.consistent)
	if err != nil {
		return b.res(), err
	}
	res, err := b.awsddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{RequestItems: requestItems})
	if err != nil {
		return b.res(), fmt.Errorf("batch get item failed: %w", err)
	}

	for table, items := range res.Responses {
		b.result.Items[table] = append(b.result.Items[table], items...)
	}
	next := unprocessedRequests(chunk, res.UnprocessedKeys)
	b.unprocessed = len(next) > 0
	if b.unprocessed {
		b.result.Retries++
	}
	b.pending = append(next, b.pending[len(chunk):]...)
	return b.res(), nil
}

// res returns what the batch has read so far.
func (b *ReadBatch) res() ReadResult {
	r := b.result
	r.Unprocessed = b.pending
	return r
}

// unprocessedRequests returns the requests of chunk whose keys DynamoDB
// sent back unprocessed.
func unprocessedRequests(chunk []GetItemRequest, unprocessed map[string]types.KeysAndAttributes) []GetItemRequest {
	if len(unprocessed) == 0 {
		return nil
	}
	var next []GetItemRequest
	for _, req := range chunk {
		key := req.Key.DDB()
		for _, k := range unprocessed[req.Table.Name].Keys {
			if hasKey(k, key) {
				next = append(next, req)
				break
			}
		}
	}
	return next
}

// ExecAll reads every lookup, a chunk at a time, and sends again the keys
// DynamoDB sends back unprocessed, after a backoff (by default 50ms, 100ms,
// 200ms, ...; see [WithCustomBackoff]). At least one of [WithMaxRetries] or
// [WithTimeout] must be set.
func (b *ReadBatch) ExecAll(ctx context.Context) (ReadResult, error) {
	if b.opts.maxRetries == 0 && b.opts.timeout == 0 {
		return b.res(), fmt.Errorf("ExecAll requires WithMaxRetries or WithTimeout to be configured")
	}
	if b.opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.opts.timeout)
		defer cancel()
	}
	for {
		res, err := b.ExecChunk(ctx)
		if err != nil || res.Done() {
			return res, err
		}
		if !b.unprocessed {
			continue
		}
		if b.opts.maxRetries > 0 && res.Retries >= b.opts.maxRetries {
			return res, fmt.Errorf("max retries (%d) exceeded: %d lookups unread", b.opts.maxRetries, len(res.Unprocessed))
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(b.opts.backoff(res.Retries)):
		}
	}
}

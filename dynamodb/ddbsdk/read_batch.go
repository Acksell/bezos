package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// GetItemsBatchResult holds the items a batch read.
type GetItemsBatchResult struct {
	// Items has one item per lookup, in the order of the lookups. The item
	// of a lookup that found nothing, or that is unprocessed, is nil. Use
	// [GetDef.Decode] to decode one.
	Items []map[string]types.AttributeValue
	// Missing holds the indices of the lookups that found nothing.
	Missing []int
	// Unprocessed holds the lookups DynamoDB did not read, to send again.
	Unprocessed []Lookup
}

// Done reports whether every lookup has been read.
func (r GetItemsBatchResult) Done() bool {
	return len(r.Unprocessed) == 0
}

const batchGetLimit = 100

// GetItemsBatch reads several items in one BatchGetItem request, with
// strongly consistent reads. At most 100 lookups (DynamoDB limit). The
// lookups DynamoDB did not read come back in Unprocessed; send them again,
// preferably after a backoff:
//
//	res, err := db.GetItemsBatch(ctx, lookups...)
//	res2, err := db.GetItemsBatch(ctx, res.Unprocessed...)
//
// The items of res2 are in the order of res.Unprocessed. [Client.NewReadBatch]
// does that loop, for any number of lookups, and keeps the items in the
// order of all of them.
//
// Each item is read on its own, not as of one moment: use
// [Client.GetItemsTx] when the items must be consistent with each other.
// An item looked up twice is rejected by DynamoDB.
func (c *Client) GetItemsBatch(ctx context.Context, lookups ...Lookup) (GetItemsBatchResult, error) {
	return getItemsBatch(ctx, c.awsddb, lookups, true)
}

func getItemsBatch(ctx context.Context, ddb ddbiface.ReadWriteClient, lookups []Lookup, consistent bool) (GetItemsBatchResult, error) {
	items, missing, unprocessed, err := readBatch(ctx, ddb, lookups, consistent)
	res := GetItemsBatchResult{Items: items, Missing: missing}
	for _, i := range unprocessed {
		res.Unprocessed = append(res.Unprocessed, lookups[i])
	}
	return res, err
}

// readBatch sends one BatchGetItem request for the lookups and returns the
// items in their order, and the indices of the missing and the unprocessed
// ones.
func readBatch(ctx context.Context, ddb ddbiface.ReadWriteClient, lookups []Lookup, consistent bool) ([]map[string]types.AttributeValue, []int, []int, error) {
	if len(lookups) == 0 {
		return nil, nil, nil, nil
	}
	if len(lookups) > batchGetLimit {
		return nil, nil, nil, fmt.Errorf("batch get items limited to %d items, got %d", batchGetLimit, len(lookups))
	}
	if err := checkLookups(lookups); err != nil {
		return nil, nil, nil, err
	}
	reqs := make([]GetItemRequest, len(lookups))
	defs := map[string]table.PrimaryKeyDefinition{}
	for i, l := range lookups {
		req, err := l.Request()
		if err != nil {
			return nil, nil, nil, err
		}
		reqs[i] = req
		defs[req.Table.Name] = req.Table.KeyDefinitions
	}
	requestItems, mixed, err := buildBatchRequestItems(reqs, consistent)
	if err != nil {
		return nil, nil, nil, err
	}
	out, err := ddb.BatchGetItem(ctx, &dynamodbv2.BatchGetItemInput{RequestItems: requestItems})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("batch get item failed: %w", err)
	}

	// DynamoDB returns the items by table, in no order: place each by its
	// table and key.
	index := make(map[string]int, len(reqs))
	for i, req := range reqs {
		index[itemKey(req.Table.Name, req.Table.KeyDefinitions, req.Key.DDB())] = i
	}
	items := make([]map[string]types.AttributeValue, len(reqs))
	read := make([]bool, len(reqs))
	for name, tableItems := range out.Responses {
		for _, item := range tableItems {
			i, ok := index[itemKey(name, defs[name], item)]
			if !ok {
				continue
			}
			if mixed[name] {
				item = trimItem(item, reqs[i].Projection, reqs[i].Table)
			}
			items[i], read[i] = item, true
		}
	}
	var unprocessed []int
	for name, ka := range out.UnprocessedKeys {
		for _, key := range ka.Keys {
			if i, ok := index[itemKey(name, defs[name], key)]; ok {
				unprocessed = append(unprocessed, i)
				read[i] = true
			}
		}
	}
	var missing []int
	for i, r := range read {
		if !r {
			missing = append(missing, i)
		}
	}
	return items, missing, unprocessed, nil
}

// itemKey identifies an item by its table and the values of its key
// attributes, for placing the items of a batch.
func itemKey(tableName string, def table.PrimaryKeyDefinition, item map[string]types.AttributeValue) string {
	var b strings.Builder
	b.WriteString(tableName)
	for _, name := range []string{def.PartitionKey.Name, def.SortKey.Name} {
		if name == "" {
			continue
		}
		b.WriteByte(0)
		switch v := item[name].(type) {
		case *types.AttributeValueMemberS:
			b.WriteString("S" + strconv.Itoa(len(v.Value)) + ":" + v.Value)
		case *types.AttributeValueMemberN:
			b.WriteString("N" + v.Value)
		case *types.AttributeValueMemberB:
			b.WriteString("B" + strconv.Itoa(len(v.Value)) + ":")
			b.Write(v.Value)
		}
	}
	return b.String()
}

// ReadBatch reads any number of lookups with BatchGetItem, 100 at a time,
// sending again what DynamoDB leaves unprocessed. Create one with
// [Client.NewReadBatch], or with EventuallyConsistent().NewReadBatch for
// eventually consistent reads.
//
//	user := UserIndex.Get("a")
//	order := OrderIndex.Get("t1", "o1")
//	batch := db.NewReadBatch(ddbsdk.WithMaxRetries(5))
//	batch.Add(user, order)
//	res, err := batch.ExecAll(ctx)
//	u, err := user.Decode(res.Items[0])  // *User, nil if it does not exist
//	o, err := order.Decode(res.Items[1]) // *Order
//
// Its result holds one item per lookup, in the order they were added. Each
// item is read on its own, not as of one moment: use [Client.GetItemsTx]
// when the items must be consistent with each other.
type ReadBatch struct {
	awsddb     ddbiface.ReadWriteClient
	opts       batchOpts
	consistent bool

	lookups []Lookup
	pending []int // indices into lookups not read yet
	result  GetItemsBatchResult
	retries int
	retried bool // the last request left lookups unprocessed
}

func newReadBatch(ddb ddbiface.ReadWriteClient, consistent bool, opts []BatchOption) *ReadBatch {
	b := &ReadBatch{awsddb: ddb, consistent: consistent}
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

// Add adds lookups to the batch.
func (b *ReadBatch) Add(lookups ...Lookup) {
	for _, l := range lookups {
		b.pending = append(b.pending, len(b.lookups))
		b.lookups = append(b.lookups, l)
		b.result.Items = append(b.result.Items, nil)
	}
}

// ExecChunk sends one request, for up to 100 lookups not read yet. The
// result holds every lookup added so far, with in Unprocessed those left
// for the next chunk. Most callers should use [ReadBatch.ExecAll] instead.
func (b *ReadBatch) ExecChunk(ctx context.Context) (GetItemsBatchResult, error) {
	if len(b.pending) == 0 {
		return b.res(), nil
	}
	chunk := b.pending[:min(len(b.pending), batchGetLimit)]
	lookups := make([]Lookup, len(chunk))
	for j, i := range chunk {
		lookups[j] = b.lookups[i]
	}
	items, missing, unprocessed, err := readBatch(ctx, b.awsddb, lookups, b.consistent)
	if err != nil {
		return b.res(), err
	}
	for j, item := range items {
		b.result.Items[chunk[j]] = item
	}
	for _, j := range missing {
		b.result.Missing = append(b.result.Missing, chunk[j])
	}
	next := make([]int, 0, len(unprocessed)+len(b.pending)-len(chunk))
	for _, j := range unprocessed {
		next = append(next, chunk[j])
	}
	b.retried = len(unprocessed) > 0
	if b.retried {
		b.retries++
	}
	b.pending = append(next, b.pending[len(chunk):]...)
	return b.res(), nil
}

// res returns what the batch has read so far.
func (b *ReadBatch) res() GetItemsBatchResult {
	r := b.result
	r.Unprocessed = nil
	for _, i := range b.pending {
		r.Unprocessed = append(r.Unprocessed, b.lookups[i])
	}
	return r
}

// ExecAll reads every lookup, a chunk at a time, and sends again the keys
// DynamoDB sends back unprocessed, after a backoff (by default 50ms, 100ms,
// 200ms, ...; see [WithCustomBackoff]). At least one of [WithMaxRetries] or
// [WithTimeout] must be set.
func (b *ReadBatch) ExecAll(ctx context.Context) (GetItemsBatchResult, error) {
	if b.opts.maxRetries == 0 && b.opts.timeout == 0 {
		return b.res(), errors.New("ExecAll requires WithMaxRetries or WithTimeout to be configured")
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
		if !b.retried {
			continue
		}
		if b.opts.maxRetries > 0 && b.retries >= b.opts.maxRetries {
			return res, fmt.Errorf("max retries (%d) exceeded: %d lookups unread", b.opts.maxRetries, len(res.Unprocessed))
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(b.opts.backoff(b.retries)):
		}
	}
}

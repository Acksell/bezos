package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// NewWriteBatch creates a batch of writes on a DynamoDB client. See
// [Client.NewWriteBatch].
func NewWriteBatch(ddb ddbiface.ReadWriteClient, opts ...BatchOption) *WriteBatch {
	b := &WriteBatch{
		awsddb:  ddb,
		pending: make(map[string][]types.WriteRequest),
	}
	for _, opt := range opts {
		opt(&b.opts)
	}
	// Default exponential backoff: 50ms base, 2x multiplier, 5s cap, full jitter
	if b.opts.backoff == nil {
		b.opts.backoff = DefaultBackoff
	}
	return b
}

// WriteBatch collects puts and deletes and sends them with BatchWriteItem.
// A batch is not atomic, and its actions cannot carry conditions. Create one
// with [Client.NewWriteBatch].
type WriteBatch struct {
	awsddb ddbiface.ReadWriteClient
	opts   batchOpts

	pending map[string][]types.WriteRequest
	errs    []error
	retries int
}

// AddAction adds BatchActions (Put or Delete) to the batch.
// Any errors are accumulated and returned by [ExecChunk] or [ExecAll].
//
// Note: Batch operations do not support conditions, nor Update actions.
func (b *WriteBatch) AddAction(actions ...BatchAction) {
	for _, a := range actions {
		tableName := *a.TableName()

		var req types.WriteRequest
		var err error
		switch act := a.(type) {
		case *Put:
			req, err = act.ToBatchWriteRequest()
		case *Delete:
			req, err = act.ToBatchWriteRequest()
		default:
			b.errs = append(b.errs, fmt.Errorf("unsupported action type: %T", a))
			continue
		}
		if err != nil {
			b.errs = append(b.errs, err)
			continue
		}

		// Check for duplicate key
		newKey := extractKey(req)
		for _, existing := range b.pending[tableName] {
			existingKey := extractKey(existing)
			if keysEqual(newKey, existingKey) {
				b.errs = append(b.errs, fmt.Errorf("duplicate action for table %s", tableName))
				break
			}
		}

		b.pending[tableName] = append(b.pending[tableName], req)
	}
}

// maxBatchWrites is the number of writes DynamoDB accepts in one
// BatchWriteItem request, counted over all its tables.
const maxBatchWrites = 25

// ExecChunk sends the next 25 writes (DynamoDB limit) in one request.
// Returns [ExecResult] with the writes that are still pending: the ones that
// did not fit in this request, and the ones DynamoDB left unprocessed.
// Most callers should use [ExecAll] instead.
func (b *WriteBatch) ExecChunk(ctx context.Context) (ExecResult, error) {
	if len(b.errs) > 0 {
		return ExecResult{Unprocessed: b.pending, Retries: b.retries}, errors.Join(b.errs...)
	}
	if len(b.pending) == 0 {
		return ExecResult{Retries: b.retries}, nil
	}

	toBatch := make(map[string][]types.WriteRequest)
	remaining := make(map[string][]types.WriteRequest)

	room := maxBatchWrites
	for _, table := range slices.Sorted(maps.Keys(b.pending)) {
		reqs := b.pending[table]
		n := min(room, len(reqs))
		if n > 0 {
			toBatch[table] = reqs[:n]
			room -= n
		}
		if n < len(reqs) {
			remaining[table] = reqs[n:]
		}
	}

	res, err := b.awsddb.BatchWriteItem(ctx, &dynamodbv2.BatchWriteItemInput{
		RequestItems: toBatch,
	})
	if err != nil {
		return ExecResult{
			Unprocessed: b.pending,
			Retries:     b.retries,
		}, fmt.Errorf("batch write failed: %w", err)
	}

	// Combine remaining items with unprocessed items from this chunk
	b.pending = remaining
	for table, reqs := range res.UnprocessedItems {
		b.pending[table] = append(b.pending[table], reqs...)
	}

	// Only writes that DynamoDB left unprocessed have to be sent again. A
	// request that it wrote in full ends the run of retries.
	if countRequests(res.UnprocessedItems) > 0 {
		b.retries++
	} else {
		b.retries = 0
	}

	return ExecResult{
		Unprocessed: b.pending,
		Retries:     b.retries,
	}, nil
}

// ExecAll writes all pending items, 25 at a time (DynamoDB limit). It sends
// again the writes that DynamoDB leaves unprocessed, until all are written
// or a limit is reached. At least one of [WithMaxRetries] or [WithTimeout]
// must be configured.
//
// A retry is a request after which DynamoDB left writes unprocessed. ExecAll
// waits before sending those again, with exponential backoff by default
// (up to 50ms, 100ms, 200ms, ...), override with [WithCustomBackoff]. It
// does not wait after a request that DynamoDB wrote in full, and such a
// request starts the count of retries and the backoff again.
//
// Example:
//
//	batch := client.NewWriteBatch(
//		ddbsdk.WithMaxRetries(5),
//	    ddbsdk.WithTimeout(5*time.Second))
//	batch.AddAction(putUser, putOrder, deleteOldItem)
//	if err := batch.ExecAll(ctx); err != nil {
//	    return err
//	}
func (b *WriteBatch) ExecAll(ctx context.Context) error {
	if b.opts.maxRetries == 0 && b.opts.timeout == 0 {
		return fmt.Errorf("ExecAll requires WithMaxRetries or WithTimeout to be configured")
	}
	if b.opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.opts.timeout)
		defer cancel()
	}
	for {
		res, err := b.ExecChunk(ctx)
		if err != nil {
			return err
		}
		if res.Done() {
			return nil
		}
		// Writes are left. Send no further request once the context is done.
		if err := ctx.Err(); err != nil {
			return err
		}
		if res.Retries == 0 {
			// DynamoDB wrote the whole request: send the next one.
			continue
		}
		if b.opts.maxRetries > 0 && res.Retries > b.opts.maxRetries {
			return fmt.Errorf("max retries (%d) exceeded: %d items unprocessed", b.opts.maxRetries, countRequests(b.pending))
		}
		if b.opts.backoff != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(b.opts.backoff(res.Retries - 1)):
			}
		}
	}
}

// extractKey gets the key attributes from a WriteRequest.
func extractKey(wr types.WriteRequest) map[string]types.AttributeValue {
	if wr.PutRequest != nil {
		return wr.PutRequest.Item
	}
	if wr.DeleteRequest != nil {
		return wr.DeleteRequest.Key
	}
	return nil
}

// keysEqual checks if two key maps have the same key attribute values.
func keysEqual(a, b map[string]types.AttributeValue) bool {
	if len(a) != len(b) {
		return false
	}
	for k, av := range a {
		bv, ok := b[k]
		if !ok || !attributeValuesEqual(av, bv) {
			return false
		}
	}
	return true
}

// attributeValuesEqual compares two AttributeValues.
func attributeValuesEqual(a, b types.AttributeValue) bool {
	switch av := a.(type) {
	case *types.AttributeValueMemberS:
		if bv, ok := b.(*types.AttributeValueMemberS); ok {
			return av.Value == bv.Value
		}
	case *types.AttributeValueMemberN:
		if bv, ok := b.(*types.AttributeValueMemberN); ok {
			return av.Value == bv.Value
		}
	case *types.AttributeValueMemberB:
		if bv, ok := b.(*types.AttributeValueMemberB); ok {
			return string(av.Value) == string(bv.Value)
		}
	}
	return false
}

func countRequests(m map[string][]types.WriteRequest) int {
	var n int
	for _, reqs := range m {
		n += len(reqs)
	}
	return n
}

// ExecResult contains the result of a Write operation.
type ExecResult struct {
	// Unprocessed holds the writes that are still pending, by table.
	Unprocessed map[string][]types.WriteRequest
	// Retries is the number of requests in a row, up to the last one, after
	// which DynamoDB left writes unprocessed. It is 0 when DynamoDB wrote
	// the last request in full.
	Retries int
}

// Done returns true if all items were successfully processed.
func (r ExecResult) Done() bool {
	return len(r.Unprocessed) == 0
}

// Err returns nil if Done(), otherwise returns an error.
func (r ExecResult) Err() error {
	if r.Done() {
		return nil
	}
	return fmt.Errorf("batch incomplete: %d items unprocessed after %d retries", countRequests(r.Unprocessed), r.Retries)
}

type BatchOption func(*batchOpts)

// BackoffFunc returns the duration to wait before retry attempt n. The
// first retry is attempt 0, and so is the first retry after a request that
// DynamoDB wrote in full.
type BackoffFunc func(attempt int) time.Duration

// WithMaxRetries sets how many times in a row [WriteBatch.ExecAll] sends
// unprocessed writes again before it gives up. A request that DynamoDB
// writes in full starts the count again.
func WithMaxRetries(n int) BatchOption {
	return func(o *batchOpts) {
		o.maxRetries = n
	}
}

// WithTimeout sets a timeout for [WriteBatch.ExecAll].
func WithTimeout(d time.Duration) BatchOption {
	return func(o *batchOpts) {
		o.timeout = d
	}
}

// WithCustomBackoff sets a custom backoff function for [WriteBatch.ExecAll].
func WithCustomBackoff(fn BackoffFunc) BatchOption {
	return func(o *batchOpts) {
		o.backoff = fn
	}
}

// WithExponentialBackoff sets exponential backoff for [WriteBatch.ExecAll].
// See [ExponentialBackoff] for details.
func WithExponentialBackoff(base time.Duration, multiplier float64, cap time.Duration) BatchOption {
	return WithCustomBackoff(ExponentialBackoff(base, multiplier, cap))
}

// ExponentialBackoff returns a capped exponential backoff with full jitter.
// Wait time is: rand(0, min(cap, base * multiplier^attempt))
// https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
func ExponentialBackoff(base time.Duration, multiplier float64, cap time.Duration) BackoffFunc {
	return func(attempt int) time.Duration {
		factor := 1.0
		for i := 0; i < attempt; i++ {
			factor *= multiplier
		}
		backoff := time.Duration(float64(base) * factor)
		if backoff > cap {
			backoff = cap
		}
		// Full jitter: random duration between 0 and backoff
		return time.Duration(rand.Int64N(int64(backoff)))
	}
}

// DefaultBackoff is [ExponentialBackoff] with 50ms base, 2x multiplier, 5s cap.
var DefaultBackoff = ExponentialBackoff(50*time.Millisecond, 2.0, 5*time.Second)

type batchOpts struct {
	maxRetries int
	timeout    time.Duration
	backoff    BackoffFunc
}

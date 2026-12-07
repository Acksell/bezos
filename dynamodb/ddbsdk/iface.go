package ddbsdk

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// IO reads and writes. [Client] implements it.
type IO interface {
	Writer
	Reader
}

// Writer changes items: one at a time, several atomically in a transaction,
// or many in a batch without atomicity.
type Writer interface {
	// NewTx starts a transaction. Add actions to it and commit them
	// together.
	NewTx(...TxOption) *Tx
	// NewWriteBatch starts a batch of puts and deletes. A batch is not
	// atomic, and its actions cannot carry conditions.
	NewWriteBatch(...BatchOption) *WriteBatch

	PutItem(context.Context, PutItemAction) error
	UpdateItem(context.Context, UpdateItemAction) error
	DeleteItem(context.Context, DeleteItemAction) error
}

// Reader looks items up by key and returns them raw.
//
// Each read is strongly consistent; EventuallyConsistent returns the same
// reads with eventual consistency. See [Lookup] for what they take.
//
// The typed reads, [Client.Get] and [Client.NewQuery], are not part of this
// interface: they are generic methods, and Go does not allow those in an
// interface.
type Reader interface {
	// GetItem retrieves a single item. It returns nil if there is none.
	GetItem(context.Context, Lookup) (Item, error)
	// GetItemsTx retrieves several items in one transaction, so they are
	// read as of one moment (serializable isolation). A transaction is
	// always strongly consistent.
	//
	// Maximum 100 items per transaction (DynamoDB limit).
	// Each item can have its own projection since items may have different schemas.
	GetItemsTx(context.Context, ...Lookup) (GetItemsTxResult, error)
	// GetItemsBatch retrieves up to 100 items in one BatchGetItem request.
	//
	// The batch as a whole is not isolated: each item is read on its own.
	// If a transaction is writing some of the items at the same time, the
	// result can hold the new state of some and the old state of others.
	// Use GetItemsTx when the items must be consistent with each other.
	GetItemsBatch(context.Context, ...Lookup) (GetItemsBatchResult, error)
	// NewReadBatch starts a batch of any number of lookups, read with
	// GetItemsBatch until every one is read.
	NewReadBatch(...BatchOption) *ReadBatch

	// EventuallyConsistent returns the reads with eventual consistency;
	// see [Client.EventuallyConsistent].
	EventuallyConsistent() EventuallyConsistentReader
}

// Item represents a raw DynamoDB item as returned from Get operations.
// Callers should use attributevalue.UnmarshalMap to convert to their struct.
type Item = map[string]types.AttributeValue

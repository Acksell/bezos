package ddbsdk

import "errors"

// How fresh a read must be is part of what is read, so it is decided where
// the read is described: on a [GetDef], a [GetItemRequest] or a [QueryDef].
// Generated code sets it through the index, UserIndex.EventuallyConsistent().
//
// A read is strongly consistent unless it says otherwise, and the SDK never
// changes that choice on its own. Where DynamoDB cannot do what was asked,
// the read fails with one of the errors below instead.

// ErrIndexNotStronglyConsistent is returned for a query on a global
// secondary index that was not built as eventually consistent. DynamoDB can
// only read such an index with eventual consistency, so the query may miss
// a write made just before it. Saying so explicitly is the acknowledgment
// that this is fine for the caller.
var ErrIndexNotStronglyConsistent = errors.New("a global secondary index cannot be read with strong consistency")

// ErrMixedConsistency is returned for a batch of lookups that asks for both
// strongly and eventually consistent reads of the same table. DynamoDB reads
// a table in a batch one way or the other.
var ErrMixedConsistency = errors.New("lookups of one table in a batch must agree on consistency")

// ErrTransactionNotEventuallyConsistent is returned for a transactional
// lookup that asks for an eventually consistent read. A transaction is
// always strongly consistent.
var ErrTransactionNotEventuallyConsistent = errors.New("a transactional read cannot be eventually consistent")

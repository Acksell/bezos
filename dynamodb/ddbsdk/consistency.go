package ddbsdk

import "errors"

// Consistency is decided by the call that reads: [Client.Get],
// [Client.GetItem], [Client.GetItemsBatch] and [Client.NewQuery] read with
// strong consistency, and their Eventual variants with eventual
// consistency. A transaction is always strongly consistent.
//
// One call has one consistency. A batch that should read some tables
// strongly and others eventually takes two calls; DynamoDB could do it in
// one, but the SDK leaves that out on purpose.

// ErrIndexNotStronglyConsistent is returned for a strongly consistent query
// on a global secondary index, which DynamoDB cannot do. Queries built with
// [QueryDef.OnIndex] or by generated code cannot get there: [Client.NewQuery]
// does not take them. Only a [QueryDef] literal that sets IndexName can.
var ErrIndexNotStronglyConsistent = errors.New("a global secondary index cannot be read with strong consistency")

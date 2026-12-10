// Package ddbgen provides code generation for type-safe DynamoDB operations.
//
// # Installation
//
//	go install github.com/acksell/bezos/dynamodb/cmd/ddb@latest
//
// # Usage
//
// Register your indexes using [indices.Add] and add a go:generate directive:
//
//	//go:generate ddb gen
//
//	var UserTable = table.New("users", table.StringKey("pk"), table.StringKey("sk"))
//
//	var _ = indices.Add(index.Primary[User](UserTable,
//	    val.Fmt("USER#{id}"),
//	    val.Fmt("PROFILE"),
//	))
//
// Running go generate will:
//  1. Bootstrap gen/main.go if it doesn't exist
//  2. Run gen/main.go which calls [Generate] to produce index_gen.go
//
// The gen/main.go file is persistent and can be committed to version control.
// It imports your package (populating the indices registry via side-effect)
// and then calls [Generate] with the appropriate options.
//
// You can also run ddb gen from the CLI to regenerate all packages at once:
//
//	ddb gen
//
// # Queries
//
// The generated Partition method queries one partition of an index. Further
// methods narrow the query by sort key. They are named after the field in
// the sort key, here orderID in "ORDER#{orderID}":
//
//	orders := OrderIndex.Partition(tenantID)  // begins_with(sk, "ORDER#")
//	orders.OrderIDEquals("b")                 // sk = "ORDER#b"
//	orders.OrderIDBeginsWith("2026-")         // begins_with(sk, "ORDER#2026-")
//	orders.OrderIDBetween("b", "d")           // sk BETWEEN "ORDER#b" AND "ORDER#d"
//	orders.OrderIDGreaterThanOrEqual("b")     // sk BETWEEN "ORDER#b" AND "ORDER#\U0010FFFF"
//	orders.OrderIDGreaterThan("b")            // the same, without "ORDER#b"
//	orders.OrderIDLessThanOrEqual("d")        // sk BETWEEN "ORDER#" AND "ORDER#d"
//	orders.OrderIDLessThan("d")               // the same, without "ORDER#d"
//
// A partition can hold items of several entities. When every sort key of an
// entity begins with the same text, such as "ORDER#", all its queries read
// only the sort keys that begin with that text. So they do not return the
// items of other entities.
//
// DynamoDB takes one sort key condition per query. That is why a range with
// one bound is sent as a BETWEEN: its other bound is the first or the last
// sort key that begins with "ORDER#". DynamoDB orders strings by their UTF-8
// bytes, and U+10FFFF is the last character there is, so "ORDER#\U0010FFFF"
// is the last one. An id that itself begins with U+10FFFF and goes on is
// past it, and GreaterThanOrEqual does not return it. Passed to GreaterThan
// or GreaterThanOrEqual, an id that begins with U+10FFFF can give a BETWEEN
// that starts after it ends, and DynamoDB rejects such a query.
//
// BETWEEN includes both its bounds. So GreaterThan and LessThan send the
// same BETWEEN, and the item at the bound is left out of the result; see
// [ddbsdk.BetweenExcludingStart]. The page that item is read on holds one
// item fewer.
//
// A sort key that does not begin with fixed text, such as "{id}", has
// nothing to stay inside. Its methods send the condition as it is. Its
// queries can read every item of the partition. So ddb gen fails when
// another entity shares the partition and nothing tells the two apart. Its
// error says how to tell them apart.
//
// # Sort keys with several fields
//
// A sort key can hold several fields, such as region, day and id in
// "DELIVERY#{region}#DAY#{day}#ID#{id}". Its queries set the fields one at a
// time, from the first. A method such as RegionEquals sets a field, and
// returns a query with the methods of the next field:
//
//	deliveries := DeliveryIndex.Partition(tenantID)
//	deliveries.RegionEquals("north")                                   // begins_with(sk, "DELIVERY#north#DAY#")
//	deliveries.RegionEquals("north").DayEquals(monday)                 // begins_with(sk, "DELIVERY#north#DAY#2026-12-07#ID#")
//	deliveries.RegionEquals("north").DayEquals(monday).IdEquals("d1")  // sk = "DELIVERY#north#DAY#2026-12-07#ID#d1"
//
// A query with only its first fields set reads every sort key with those
// fields. The fields after them can be anything.
//
// Every field has the other methods too. Such a method compares its own
// field. The fields set before it still apply, and the fields after it can
// be anything:
//
//	deliveries.RegionBeginsWith("n")                              // every region that begins with "n"
//	deliveries.RegionEquals("north").DayGreaterThan(monday)       // the region north, after monday
//	deliveries.RegionEquals("north").DayBetween(monday, friday)   // the region north, monday to friday
//
// Such a method ends the query. No later field can be set after it, because
// DynamoDB takes one sort key condition per query.
//
// A field is set only after every field before it. So
// DeliveryIndex.Partition(tenantID).DayEquals(monday) does not compile: the
// deliveries of one day are not next to each other in the partition, and no
// sort key condition reads them.
//
// DynamoDB compares whole sort keys, not fields. A range on a field is sent
// as a range of sort keys, from the first sort key a value of the range can
// have to the last one. The two agree, unless a value holds a character
// that sorts before the text that follows the field in the sort key. Before
// "#" sort the space, "!" and the double quote. So in the sort key above,
// the region "north east" sorts before the region "north", and
// RegionGreaterThan("north") does not return it.
//
// # Number and binary keys
//
// The table definition says whether a key attribute holds a string, a
// number or binary data. The key of an index must give that type. val.Fmt
// builds a string. A number or binary key attribute takes a constant, with
// val.Number or val.Bytes, or the value of a field of its type, with
// val.FromField:
//
//	var RevisionTable = table.New("revisions", table.StringKey("pk"), table.NumberKey("sk"))
//
//	var _ = indices.Add(index.Primary[Revision](RevisionTable,
//	    val.Fmt("DOC#{docID}"),
//	    val.FromField("version"), // Version int
//	))
//
// The compiler rejects a constant or a pattern of another type, such as
// val.Fmt as the sort key above. ddb gen fails when the field of
// val.FromField has another type.
//
// The queries of a number sort key compare numbers, so VersionGreaterThan(9)
// returns version 10. A number or binary sort key has no BeginsWith method:
// DynamoDB has no begins_with for a number, and [ddbsdk.BeginsWith] takes a
// string.
package ddbgen

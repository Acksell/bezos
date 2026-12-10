// Package example demonstrates how to use ddbgen with index definitions.
//
// Define indexes using indices.Add to register PrimaryIndex definitions,
// then run go generate to create gen/main.go and generate code.
package example

//go:generate ddb gen

import (
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/index"
	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
)

// A table is defined by its name and its key attributes. Its GSIs are
// defined the same way and added to it.
var (
	UserByEmail = table.NewGSI("GSI1", table.StringKey("gsi1pk"), table.StringKey("gsi1sk"))
	UserByName  = table.NewGSI("GSI2", table.StringKey("gsi2pk"), table.StringKey("gsi2sk"))

	UserTable = table.New("users", table.StringKey("pk"), table.StringKey("sk")).
			WithGSIs(UserByEmail, UserByName)
)

// An index gives the value of the partition key, then the value of the sort
// key. A value must have the type of its key attribute: the compiler rejects
// val.Number(1) as the sort key of UserTable, which is a string.
func init() {
	indices.Add(index.Primary[User](UserTable,
		val.Fmt("USER#{id}"),
		val.Fmt("PROFILE"),
	).WithGSIs(
		index.Secondary(UserByEmail, val.Fmt("EMAIL#{email}"), val.Fmt("USER#{id}")),
		index.Secondary(UserByName, val.Fmt("NAME#{name}"), val.Fmt("USER#{id}")),
	))
}

var (
	OrderByDay = table.NewGSI("ByDay", table.StringKey("gsi1pk"), table.StringKey("gsi1sk"))

	OrderTable = table.New("orders", table.StringKey("pk"), table.StringKey("sk")).
			WithGSIs(OrderByDay)
)

var _ = indices.Add(index.Primary[Order](OrderTable,
	val.Fmt("TENANT#{tenantID}"),
	val.Fmt("ORDER#{orderID}"),
))

// A delivery is stored in the partition of its tenant, next to the orders.
// Its sort key is built from several fields. The generated queries set them
// one at a time, from the first:
//
//	DeliveryIndex.Partition(tenantID).RegionEquals("north")
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayBetween(monday, friday)
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayEquals(monday).IdEquals("d1")
var _ = indices.Add(index.Primary[Delivery](OrderTable,
	val.Fmt("TENANT#{tenantID}"),
	val.Fmt("DELIVERY#{region}#DAY#{day:2006-01-02}#ID#{id}"),
).WithGSIs(
	index.Secondary(OrderByDay,
		val.Fmt("TENANT#{tenantID}#DAY#{day:2006-01-02}"),
		val.Fmt("REGION#{region}#ID#{id}"),
	),
))

// MessageTable demonstrates using int64 fields in keys
var MessageTable = table.New("messages", table.StringKey("pk"), table.StringKey("sk"))

// _ = indices.Add demonstrates int64 in sort key with warning
var _ = indices.Add(index.Primary[Message](MessageTable,
	val.Fmt("CHAT#{chatID}"),
	val.Fmt("MSG#{sequenceNum}"), // int64 without padding - should warn
))

// EventTable demonstrates time.Time keys
var EventTable = table.New("events", table.StringKey("pk"), table.StringKey("sk"))

// Event demonstrates time.Time key formatting
type Event struct {
	EventID   string    `dynamodbav:"eventID"`
	Timestamp time.Time `dynamodbav:"timestamp"`
	EventType string    `dynamodbav:"eventType"`
}

func (e *Event) IsValid() error { return nil }

// _ = indices.Add demonstrates time.Time in sort key with unixnano format (padded)
var _ = indices.Add(index.Primary[Event](EventTable,
	val.Fmt("EVENT#{eventID}"),
	val.Fmt("EVENT#{timestamp:unixnano:%020d}"), // padded - no warning
))

// SingleTable has a binary sort key.
var (
	SingleGSI1 = table.NewGSI("GSI1", table.StringKey("gsi1pk"), table.StringKey("gsi1sk"))

	SingleTable = table.New("single-table", table.StringKey("pk"), table.BinaryKey("sk")).
			WithGSIs(SingleGSI1)
)

type RandomEntity struct {
	ID string `dynamodbav:"id"`
}

func (e RandomEntity) IsValid() error {
	if e.ID == "" {
		return fmt.Errorf("ID cannot be empty")
	}
	return nil
}

// TODO support index.PrimaryIndex[User] on SingleTable - i.e. support an entity on different tables, useful for table migrations.
var _ = indices.Add(index.Primary[RandomEntity](SingleTable,
	val.Fmt("world"),
	val.Bytes("SGVsbG8="),
).WithGSIs(
	index.Secondary(SingleGSI1, val.Fmt("LOL"), val.Fmt("SAME#{id}")),
))

// FeedTable holds posts and comments under nothing but their ID, as many
// single-table designs do. It has no sort key. Their keys can coincide, so
// each entity declares a discriminator: an attribute whose value tells its
// items apart. The generated puts set it, and the generated queries filter
// on it.
var (
	FeedByAuthor = table.NewGSI("ByAuthor", table.StringKey("gsi1pk"), table.StringKey("gsi1sk"))

	FeedTable = table.New("feed", table.StringKey("pk"), table.NoSortKey).
			WithGSIs(FeedByAuthor)
)

var _ = indices.Add(index.Primary[Post](FeedTable,
	val.Fmt("{id}"),
	val.NoSortKey,
).WithGSIs(
	index.Secondary(FeedByAuthor, val.Fmt("AUTHOR#{author}"), val.Fmt("{id}")),
).WithDiscriminator("type", "post"))

var _ = indices.Add(index.Primary[Comment](FeedTable,
	val.Fmt("{id}"),
	val.NoSortKey,
).WithGSIs(
	index.Secondary(FeedByAuthor, val.Fmt("AUTHOR#{author}"), val.Fmt("{id}")),
).WithDiscriminator("type", "comment"))

// BookmarkTable demonstrates an entity whose struct uses json tags instead
// of dynamodbav: the index sets the struct tag key, and both the generator
// and the SDK read json tags for it.
var BookmarkTable = table.New("bookmarks", table.StringKey("pk"), table.StringKey("sk"))

var _ = indices.Add(index.Primary[Bookmark](BookmarkTable,
	val.Fmt("USER#{userID}"),
	val.Fmt("URL#{url}"),
).WithStructTagKey("json"))

// NotesTable holds entities whose discriminator is a nested attribute, in a
// struct behind a pointer and in a map.
var NotesTable = table.New("notes", table.StringKey("pk"), table.StringKey("sk"))

var _ = indices.Add(index.Primary[Archived](NotesTable,
	val.Fmt("{owner}"),
	val.Fmt("ARCHIVED#{id}"),
).WithDiscriminator("meta.kind", "archived"))

var _ = indices.Add(index.Primary[Tagged](NotesTable,
	val.Fmt("{owner}"),
	val.Fmt("TAGGED#{id}"),
).WithDiscriminator("labels.kind", "tagged"))

// RevisionTable has a number sort key, and a GSI with a binary partition
// key and a number sort key. A key attribute that is not a string takes the
// value of a field of its type with val.FromField, or a constant with
// val.Number or val.Bytes. The revisions of a document then sort as
// numbers: 2 before 10.
var (
	RevisionByDigest = table.NewGSI("ByDigest", table.BinaryKey("gsi1pk"), table.NumberKey("gsi1sk"))

	RevisionTable = table.New("revisions", table.StringKey("pk"), table.NumberKey("sk")).
			WithGSIs(RevisionByDigest)
)

var _ = indices.Add(index.Primary[Revision](RevisionTable,
	val.Fmt("DOC#{docID}"),
	val.FromField("version"),
).WithGSIs(
	index.Secondary(RevisionByDigest, val.FromField("digest"), val.FromField("size")),
))

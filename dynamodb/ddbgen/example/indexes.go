// Package example demonstrates how to use ddbgen with index definitions.
//
// Define indexes using indices.Add to register PrimaryIndex definitions,
// then run go generate to create gen/main.go and generate code.
package example

//go:generate ddb gen

import (
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/index/indices"
	"github.com/acksell/bezos/dynamodb/index/keyfmt"
	"github.com/acksell/bezos/dynamodb/table"
)

var UserTable = table.TableDefinition{
	Name: "users",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
	GSIs: {
		{
			Name: "GSI1",
			KeyDefinitions: {
				PartitionKey: table.String("gsi1pk"),
				SortKey:      table.String("gsi1sk"),
			},
		},
		{
			Name: "GSI2",
			KeyDefinitions: {
				PartitionKey: table.String("gsi2pk"),
				SortKey:      table.String("gsi2sk"),
			},
		},
	},
}

func init() {
	indices.Add[User]({
		Table:        UserTable,
		PartitionKey: keyfmt.String("USER#{id}"),
		SortKey:      keyfmt.String("PROFILE").Ptr(),
		Secondary: {
			{
				GSI:       UserTable.GSIs[0],
				Partition: keyfmt.String("EMAIL#{email}"),
				Sort:      keyfmt.String("USER#{id}").Ptr(),
			},
			{
				GSI:       UserTable.GSIs[1],
				Partition: keyfmt.String("NAME#{name}"),
				Sort:      keyfmt.String("USER#{id}").Ptr(),
			},
		},
	})
}

var OrderTable = table.TableDefinition{
	Name: "orders",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
	GSIs: {
		{
			Name: "ByDay",
			KeyDefinitions: {
				PartitionKey: table.String("gsi1pk"),
				SortKey:      table.String("gsi1sk"),
			},
		},
	},
}

var _ = indices.Add[Order]({
	Table:        OrderTable,
	PartitionKey: keyfmt.String("TENANT#{tenantID}"),
	SortKey:      keyfmt.String("ORDER#{orderID}").Ptr(),
})

// A delivery is stored in the partition of its tenant, next to the orders.
// Its sort key is built from several fields. The generated queries set them
// one at a time, from the first:
//
//	DeliveryIndex.Partition(tenantID).RegionEquals("north")
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayBetween(monday, friday)
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayEquals(monday).IdEquals("d1")
var _ = indices.Add[Delivery]({
	Table:        OrderTable,
	PartitionKey: keyfmt.String("TENANT#{tenantID}"),
	SortKey:      keyfmt.String("DELIVERY#{region}#DAY#{day:2006-01-02}#ID#{id}").Ptr(),
	Secondary: {
		{
			GSI:       OrderTable.GSIs[0],
			Partition: keyfmt.String("TENANT#{tenantID}#DAY#{day:2006-01-02}"),
			Sort:      keyfmt.String("REGION#{region}#ID#{id}").Ptr(),
		},
	},
})

// MessageTable demonstrates using int64 fields in keys
var MessageTable = table.TableDefinition{
	Name: "messages",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
}

// _ = indices.Add demonstrates int64 in sort key with warning
var _ = indices.Add[Message]({
	Table:        MessageTable,
	PartitionKey: keyfmt.String("CHAT#{chatID}"),
	SortKey:      keyfmt.String("MSG#{sequenceNum}").Ptr(), // int64 without padding - should warn
})

// EventTable demonstrates time.Time keys
var EventTable = table.TableDefinition{
	Name: "events",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
}

// Event demonstrates time.Time key formatting
type Event struct {
	EventID   string    `dynamodbav:"eventID"`
	Timestamp time.Time `dynamodbav:"timestamp"`
	EventType string    `dynamodbav:"eventType"`
}

func (e *Event) IsValid() error { return nil }

// _ = indices.Add demonstrates time.Time in sort key with unixnano format (padded)
var _ = indices.Add[Event]({
	Table:        EventTable,
	PartitionKey: keyfmt.String("EVENT#{eventID}"),
	SortKey:      keyfmt.String("EVENT#{timestamp:unixnano:%020d}").Ptr(), // padded - no warning
})

var SingleTable = table.TableDefinition{
	Name: "single-table",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.Bytes("sk"),
	},
	GSIs: {
		{
			Name: "GSI1",
			KeyDefinitions: {
				PartitionKey: table.String("gsi1pk"),
				SortKey:      table.String("gsi1sk"),
			},
		},
	},
}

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
var _ = indices.Add[RandomEntity]({
	Table:        SingleTable,
	PartitionKey: keyfmt.String("world"),
	SortKey:      keyfmt.Bytes("SGVsbG8=").Ptr(),
	Secondary: {
		{
			GSI:       SingleTable.GSIs[0],
			Partition: keyfmt.String("LOL"),
			Sort:      keyfmt.String("SAME#{id}").Ptr(),
		},
	},
})

// FeedTable holds posts and comments under nothing but their ID, as many
// single-table designs do. Their keys can coincide, so each entity declares
// a discriminator: an attribute whose value tells its items apart. The
// generated puts set it, and the generated queries filter on it.
var FeedTable = table.TableDefinition{
	Name: "feed",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
	},
	GSIs: {
		{
			Name: "ByAuthor",
			KeyDefinitions: {
				PartitionKey: table.String("gsi1pk"),
				SortKey:      table.String("gsi1sk"),
			},
		},
	},
}

var _ = indices.Add[Post]({
	Table:        FeedTable,
	PartitionKey: keyfmt.String("{id}"),
	Secondary: {
		{
			GSI:       FeedTable.GSIs[0],
			Partition: keyfmt.String("AUTHOR#{author}"),
			Sort:      keyfmt.String("{id}").Ptr(),
		},
	},
	Discriminator: {Attribute: "type", Equals: "post"},
})

var _ = indices.Add[Comment]({
	Table:        FeedTable,
	PartitionKey: keyfmt.String("{id}"),
	Secondary: {
		{
			GSI:       FeedTable.GSIs[0],
			Partition: keyfmt.String("AUTHOR#{author}"),
			Sort:      keyfmt.String("{id}").Ptr(),
		},
	},
	Discriminator: {Attribute: "type", Equals: "comment"},
})

// BookmarkTable demonstrates an entity whose struct uses json tags instead
// of dynamodbav: the index sets TagKey, and both the generator and the SDK
// read json tags for it.
var BookmarkTable = table.TableDefinition{
	Name: "bookmarks",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
}

var _ = indices.Add[Bookmark]({
	Table:        BookmarkTable,
	PartitionKey: keyfmt.String("USER#{userID}"),
	SortKey:      keyfmt.String("URL#{url}").Ptr(),
	TagKey:       "json",
})

// NotesTable holds entities whose discriminator is a nested attribute, in a
// struct behind a pointer and in a map.
var NotesTable = table.TableDefinition{
	Name: "notes",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
}

var _ = indices.Add[Archived]({
	Table:         NotesTable,
	PartitionKey:  keyfmt.String("{owner}"),
	SortKey:       keyfmt.String("ARCHIVED#{id}").Ptr(),
	Discriminator: {Attribute: "meta.kind", Equals: "archived"},
})

var _ = indices.Add[Tagged]({
	Table:         NotesTable,
	PartitionKey:  keyfmt.String("{owner}"),
	SortKey:       keyfmt.String("TAGGED#{id}").Ptr(),
	Discriminator: {Attribute: "labels.kind", Equals: "tagged"},
})

// RevisionTable has a number sort key, and a GSI with a binary partition
// key and a number sort key. A key attribute that is not a string takes the
// value of a field of its type with keyfmt.FromField, or a constant with
// keyfmt.Number or keyfmt.Bytes. The revisions of a document then sort as
// numbers: 2 before 10.
var RevisionTable = table.TableDefinition{
	Name: "revisions",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.Number("sk"),
	},
	GSIs: {
		{
			Name: "ByDigest",
			KeyDefinitions: {
				PartitionKey: table.Bytes("gsi1pk"),
				SortKey:      table.Number("gsi1sk"),
			},
		},
	},
}

var _ = indices.Add[Revision]({
	Table:        RevisionTable,
	PartitionKey: keyfmt.String("DOC#{docID}"),
	SortKey:      keyfmt.FromField("version").Ptr(),
	Secondary: {
		{
			GSI:       RevisionTable.GSIs[0],
			Partition: keyfmt.FromField("digest"),
			Sort:      keyfmt.FromField("size").Ptr(),
		},
	},
})

// MemberTable holds the memberships of users in groups. Its GSIs use key
// attributes of the table as their own keys.
//
// Inverted has the table's sort key as its partition key, and the table's
// partition key as its sort key. The table lists the groups of a user, and
// Inverted lists the users of a group.
//
// ByRole has a partition key of its own, and the table's sort key as its
// sort key. It lists the memberships of one role, in the order of their
// groups.
var MemberTable = table.TableDefinition{
	Name: "members",
	KeyDefinitions: {
		PartitionKey: table.String("pk"),
		SortKey:      table.String("sk"),
	},
	GSIs: {
		{
			Name: "Inverted",
			KeyDefinitions: {
				PartitionKey: table.String("sk"),
				SortKey:      table.String("pk"),
			},
		},
		{
			Name: "ByRole",
			KeyDefinitions: {
				PartitionKey: table.String("gsi1pk"),
				SortKey:      table.String("sk"),
			},
		},
	},
}

// The PrimaryIndex says how "pk" and "sk" are built. So Inverted, which has
// no other key, gives no pattern, and ByRole gives one for "gsi1pk" only.
var _ = indices.Add[Membership]({
	Table:        MemberTable,
	PartitionKey: keyfmt.String("USER#{userID}"),
	SortKey:      keyfmt.String("GROUP#{groupID}").Ptr(),
	Secondary: {
		{GSI: MemberTable.GSIs[0]},
		{GSI: MemberTable.GSIs[1], Partition: keyfmt.String("ROLE#{role}")},
	},
})

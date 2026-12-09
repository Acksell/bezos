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

var UserTable = table.TableDefinition{
	Name: "users",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
	GSIs: []table.GSIDefinition{
		{
			Name: "GSI1",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
			},
		},
		{
			Name: "GSI2",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi2pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi2sk", Kind: table.KeyKindS},
			},
		},
	},
}

func init() {
	indices.Add(index.PrimaryIndex[User]{
		Table:        UserTable,
		PartitionKey: val.Fmt("USER#{id}"),
		SortKey:      val.Fmt("PROFILE").Ptr(),
		Secondary: []index.SecondaryIndex{
			{
				GSI:       UserTable.GSIs[0],
				Partition: val.Fmt("EMAIL#{email}"),
				Sort:      val.Fmt("USER#{id}").Ptr(),
			},
			{
				GSI:       UserTable.GSIs[1],
				Partition: val.Fmt("NAME#{name}"),
				Sort:      val.Fmt("USER#{id}").Ptr(),
			},
		},
	})
}

var OrderTable = table.TableDefinition{
	Name: "orders",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
	GSIs: []table.GSIDefinition{
		{
			Name: "ByDay",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
			},
		},
	},
}

var _ = indices.Add(index.PrimaryIndex[Order]{
	Table:        OrderTable,
	PartitionKey: val.Fmt("TENANT#{tenantID}"),
	SortKey:      val.Fmt("ORDER#{orderID}").Ptr(),
})

// A delivery is stored in the partition of its tenant, next to the orders.
// Its sort key is built from several fields. The generated queries set them
// one at a time, from the first:
//
//	DeliveryIndex.Partition(tenantID).RegionEquals("north")
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayBetween(monday, friday)
//	DeliveryIndex.Partition(tenantID).RegionEquals("north").DayEquals(monday).IdEquals("d1")
var _ = indices.Add(index.PrimaryIndex[Delivery]{
	Table:        OrderTable,
	PartitionKey: val.Fmt("TENANT#{tenantID}"),
	SortKey:      val.Fmt("DELIVERY#{region}#DAY#{day:2006-01-02}#ID#{id}").Ptr(),
	Secondary: []index.SecondaryIndex{
		{
			GSI:       OrderTable.GSIs[0],
			Partition: val.Fmt("TENANT#{tenantID}#DAY#{day:2006-01-02}"),
			Sort:      val.Fmt("REGION#{region}#ID#{id}").Ptr(),
		},
	},
})

// MessageTable demonstrates using int64 fields in keys
var MessageTable = table.TableDefinition{
	Name: "messages",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

// _ = indices.Add demonstrates int64 in sort key with warning
var _ = indices.Add(index.PrimaryIndex[Message]{
	Table:        MessageTable,
	PartitionKey: val.Fmt("CHAT#{chatID}"),
	SortKey:      val.Fmt("MSG#{sequenceNum}").Ptr(), // int64 without padding - should warn
})

// EventTable demonstrates time.Time keys
var EventTable = table.TableDefinition{
	Name: "events",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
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
var _ = indices.Add(index.PrimaryIndex[Event]{
	Table:        EventTable,
	PartitionKey: val.Fmt("EVENT#{eventID}"),
	SortKey:      val.Fmt("EVENT#{timestamp:unixnano:%020d}").Ptr(), // padded - no warning
})

var SingleTable = table.TableDefinition{
	Name: "single-table",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindB},
	},
	GSIs: []table.GSIDefinition{
		{
			Name: "GSI1",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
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
var _ = indices.Add(index.PrimaryIndex[RandomEntity]{
	Table:        SingleTable,
	PartitionKey: val.Fmt("world"),
	SortKey:      val.Bytes("SGVsbG8=").Ptr(),
	Secondary: []index.SecondaryIndex{
		{
			GSI:       SingleTable.GSIs[0],
			Partition: val.Fmt("LOL"),
			Sort:      val.Fmt("SAME#{id}").Ptr(),
		},
	},
})

// FeedTable holds posts and comments under nothing but their ID, as many
// single-table designs do. Their keys can coincide, so each entity declares
// a discriminator: an attribute whose value tells its items apart. The
// generated puts set it, and the generated queries filter on it.
var FeedTable = table.TableDefinition{
	Name: "feed",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
	},
	GSIs: []table.GSIDefinition{
		{
			Name: "ByAuthor",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "gsi1sk", Kind: table.KeyKindS},
			},
		},
	},
}

var _ = indices.Add(index.PrimaryIndex[Post]{
	Table:        FeedTable,
	PartitionKey: val.Fmt("{id}"),
	Secondary: []index.SecondaryIndex{
		{
			GSI:       FeedTable.GSIs[0],
			Partition: val.Fmt("AUTHOR#{author}"),
			Sort:      val.Fmt("{id}").Ptr(),
		},
	},
	Discriminator: &index.Discriminator{Attribute: "type", Equals: "post"},
})

var _ = indices.Add(index.PrimaryIndex[Comment]{
	Table:        FeedTable,
	PartitionKey: val.Fmt("{id}"),
	Secondary: []index.SecondaryIndex{
		{
			GSI:       FeedTable.GSIs[0],
			Partition: val.Fmt("AUTHOR#{author}"),
			Sort:      val.Fmt("{id}").Ptr(),
		},
	},
	Discriminator: &index.Discriminator{Attribute: "type", Equals: "comment"},
})

// BookmarkTable demonstrates an entity whose struct uses json tags instead
// of dynamodbav: the index sets TagKey, and both the generator and the SDK
// read json tags for it.
var BookmarkTable = table.TableDefinition{
	Name: "bookmarks",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

var _ = indices.Add(index.PrimaryIndex[Bookmark]{
	Table:        BookmarkTable,
	PartitionKey: val.Fmt("USER#{userID}"),
	SortKey:      val.Fmt("URL#{url}").Ptr(),
	TagKey:       "json",
})

// NotesTable holds entities whose discriminator is a nested attribute, in a
// struct behind a pointer and in a map.
var NotesTable = table.TableDefinition{
	Name: "notes",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
}

var _ = indices.Add(index.PrimaryIndex[Archived]{
	Table:         NotesTable,
	PartitionKey:  val.Fmt("{owner}"),
	SortKey:       val.Fmt("ARCHIVED#{id}").Ptr(),
	Discriminator: &index.Discriminator{Attribute: "meta.kind", Equals: "archived"},
})

var _ = indices.Add(index.PrimaryIndex[Tagged]{
	Table:         NotesTable,
	PartitionKey:  val.Fmt("{owner}"),
	SortKey:       val.Fmt("TAGGED#{id}").Ptr(),
	Discriminator: &index.Discriminator{Attribute: "labels.kind", Equals: "tagged"},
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
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindS},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	},
	GSIs: []table.GSIDefinition{
		{
			Name: "Inverted",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "sk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "pk", Kind: table.KeyKindS},
			},
		},
		{
			Name: "ByRole",
			KeyDefinitions: table.PrimaryKeyDefinition{
				PartitionKey: table.KeyDef{Name: "gsi1pk", Kind: table.KeyKindS},
				SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
			},
		},
	},
}

// The PrimaryIndex says how "pk" and "sk" are built. So Inverted, which has
// no other key, gives no pattern, and ByRole gives one for "gsi1pk" only.
var _ = indices.Add(index.PrimaryIndex[Membership]{
	Table:        MemberTable,
	PartitionKey: val.Fmt("USER#{userID}"),
	SortKey:      val.Fmt("GROUP#{groupID}").Ptr(),
	Secondary: []index.SecondaryIndex{
		{GSI: MemberTable.GSIs[0]},
		{GSI: MemberTable.GSIs[1], Partition: val.Fmt("ROLE#{role}")},
	},
})

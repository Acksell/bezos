package example

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
)

// The range conditions of a generated query stay inside the sort keys of
// its entity. These tests fill the partition of a tenant's orders with
// items of other entities, under sort keys that sort just before and just
// after "ORDER#", and check that no range condition returns one of them.

// sortsBeforeOrders and sortsAfterOrders are sort keys of other entities in
// the partition of a tenant's orders. DynamoDB orders strings by their UTF-8
// bytes: "!" is 0x21, "#" is 0x23 and "$" is 0x24.
var (
	sortsBeforeOrders = []string{"INVOICE#b", "ORDER", "ORDER!", "ORDER!b", "ORDER\"zzz"}
	sortsAfterOrders  = []string{"ORDER$", "ORDER$b", "ORDERS#b", "ORDER~", "SETTINGS", "order#b"}
)

// orderIDs are the orders of tenant t1, in the order DynamoDB sorts them.
// The last four have ids of 2, 3 and 4 bytes in UTF-8.
var orderIDs = []string{"a", "b", "c", "d", "é", "￿", "😀", "\U0010FFFE"}

func putStranger(t *testing.T, db *ddbsdk.Client, def table.TableDefinition, pk, sk string) {
	t.Helper()
	err := db.PutItem(context.Background(), ddbsdk.NewUnsafePut(def, table.PrimaryKey{
		Definition: def.KeyDefinitions,
		Values:     table.PrimaryKeyValues{PartitionKey: pk, SortKey: sk},
	}, &stranger{Note: "not of this entity"}))
	if err != nil {
		t.Fatalf("putting the stranger %q failed: %v", sk, err)
	}
}

func seedRanges(t *testing.T) *ddbsdk.Client {
	t.Helper()
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(OrderTable)
	for _, id := range orderIDs {
		if err := db.PutItem(ctx, OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: id, Amount: 1})); err != nil {
			t.Fatalf("putting order %q failed: %v", id, err)
		}
	}
	if err := db.PutItem(ctx, OrderIndex.UnsafePut(&Order{TenantID: "t2", OrderID: "b", Amount: 1})); err != nil {
		t.Fatalf("putting the order of t2 failed: %v", err)
	}
	for _, sk := range slices.Concat(sortsBeforeOrders, sortsAfterOrders) {
		putStranger(t, db, OrderTable.TableDefinition, "TENANT#t1", sk)
	}
	return db
}

// queryOrderIDs runs the query and returns the ids of its orders. It fails
// the test if the query returns an item that is not an order of tenant t1.
func queryOrderIDs(t *testing.T, db *ddbsdk.Client, q ddbsdk.QueryDef[Order]) []string {
	t.Helper()
	res, err := db.NewQuery(q).QueryAll(context.Background())
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	return idsOf(t, res.Items)
}

func idsOf(t *testing.T, orders []Order) []string {
	t.Helper()
	ids := []string{}
	for _, o := range orders {
		if o.TenantID != "t1" || o.Amount != 1 {
			t.Fatalf("the query returned %+v, which is not an order of tenant t1", o)
		}
		ids = append(ids, o.OrderID)
	}
	return ids
}

func wantIDs(t *testing.T, name string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s: got %q, want %q", name, got, want)
	}
}

// The fixture is only worth something if a plain range condition does read
// the strangers. This is what the generated methods used to send.
func TestPlainRangeConditionsReadOtherEntities(t *testing.T) {
	db := seedRanges(t)
	ctx := context.Background()
	partition := OrderIndex.Partition("t1").Build()

	from, err := db.NewQuery(partition.WithSKCondition(ddbsdk.GreaterThanOrEqual("ORDER#a"))).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if want := len(orderIDs) + len(sortsAfterOrders); len(from.Items) != want {
		t.Errorf(">= read %d items, want the %d orders and the strangers after them", len(from.Items), want)
	}

	upTo, err := db.NewQuery(partition.WithSKCondition(ddbsdk.LessThanOrEqual("ORDER#b"))).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if want := 2 + len(sortsBeforeOrders); len(upTo.Items) != want {
		t.Errorf("<= read %d items, want 2 orders and the strangers before them", len(upTo.Items))
	}
}

func TestGreaterThanOrEqualReadsOnlyItsEntity(t *testing.T) {
	db := seedRanges(t)
	for _, tc := range []struct {
		from string
		want []string
	}{
		{"a", orderIDs},
		{"b", orderIDs[1:]},
		{"bb", orderIDs[2:]}, // no order has this id: the range starts at the next one
		{"d", orderIDs[3:]},
		{"e", orderIDs[4:]},
		{"é", orderIDs[4:]},
		{"😀", orderIDs[6:]},
		{"\U0010FFFE", orderIDs[7:]},
		{"", orderIDs},
	} {
		got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDGreaterThanOrEqual(tc.from))
		wantIDs(t, "from "+tc.from, got, tc.want)
	}
}

func TestLessThanOrEqualReadsOnlyItsEntity(t *testing.T) {
	db := seedRanges(t)
	for _, tc := range []struct {
		upTo string
		want []string
	}{
		{"a", orderIDs[:1]},
		{"b", orderIDs[:2]},
		{"bb", orderIDs[:2]}, // no order has this id: the range ends at the one before
		{"d", orderIDs[:4]},
		{"z", orderIDs[:4]},
		{"é", orderIDs[:5]},
		{"😀", orderIDs[:7]},
		{"\U0010FFFE", orderIDs},
		{"\U0010FFFF", orderIDs},
		{"", []string{}}, // no order has the empty id
	} {
		got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDLessThanOrEqual(tc.upTo))
		wantIDs(t, "up to "+tc.upTo, got, tc.want)
	}
}

// GreaterThan reads what GreaterThanOrEqual reads, without the order at the
// bound.
func TestGreaterThanReadsOnlyItsEntityWithoutTheBound(t *testing.T) {
	db := seedRanges(t)
	for _, tc := range []struct {
		after string
		want  []string
	}{
		{"a", orderIDs[1:]},
		{"b", orderIDs[2:]},
		{"bb", orderIDs[2:]}, // no order has this id: nothing is left out
		{"d", orderIDs[4:]},
		{"e", orderIDs[4:]},
		{"é", orderIDs[5:]},
		{"😀", orderIDs[7:]},
		{"\U0010FFFE", []string{}},
		{"", orderIDs},
	} {
		got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDGreaterThan(tc.after))
		wantIDs(t, "after "+tc.after, got, tc.want)
	}
}

// LessThan reads what LessThanOrEqual reads, without the order at the bound.
func TestLessThanReadsOnlyItsEntityWithoutTheBound(t *testing.T) {
	db := seedRanges(t)
	for _, tc := range []struct {
		before string
		want   []string
	}{
		{"a", []string{}},
		{"b", orderIDs[:1]},
		{"bb", orderIDs[:2]}, // no order has this id: nothing is left out
		{"d", orderIDs[:3]},
		{"z", orderIDs[:4]},
		{"é", orderIDs[:4]},
		{"😀", orderIDs[:6]},
		{"\U0010FFFE", orderIDs[:7]},
		{"\U0010FFFF", orderIDs},
		{"", []string{}},
	} {
		got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDLessThan(tc.before))
		wantIDs(t, "before "+tc.before, got, tc.want)
	}
}

func TestBetweenReadsOnlyItsEntity(t *testing.T) {
	db := seedRanges(t)
	for _, tc := range []struct {
		start, end string
		want       []string
	}{
		{"a", "a", orderIDs[:1]},
		{"b", "c", orderIDs[1:3]},
		{"bb", "cc", orderIDs[2:3]},
		{"a", "\U0010FFFE", orderIDs},
		{"", "\U0010FFFF", orderIDs},
		{"e", "z", []string{}},
	} {
		got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDBetween(tc.start, tc.end))
		wantIDs(t, "between "+tc.start+" and "+tc.end, got, tc.want)
	}
}

func TestEqualsAndBeginsWithReadOnlyTheirEntity(t *testing.T) {
	db := seedRanges(t)

	got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDEquals("b"))
	wantIDs(t, "equals b", got, []string{"b"})

	got = queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDBeginsWith(""))
	wantIDs(t, "begins with nothing", got, orderIDs)

	got = queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDBeginsWith("b"))
	wantIDs(t, "begins with b", got, []string{"b"})
}

// A range with no lower bound and a range with no upper bound together
// cover what a query of the whole partition returns.
func TestRangesCoverThePartitionQuery(t *testing.T) {
	db := seedRanges(t)
	all := queryOrderIDs(t, db, OrderIndex.Partition("t1").Build())
	wantIDs(t, "partition", all, orderIDs)

	for i, id := range orderIDs {
		upTo := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDLessThanOrEqual(id))
		from := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDGreaterThanOrEqual(id))
		wantIDs(t, "up to "+id, upTo, orderIDs[:i+1])
		wantIDs(t, "from "+id, from, orderIDs[i:])

		// Before, at and after an order is every order once.
		before := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDLessThan(id))
		after := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDGreaterThan(id))
		wantIDs(t, "before "+id, before, orderIDs[:i])
		wantIDs(t, "after "+id, after, orderIDs[i+1:])
	}
}

func TestRangesKeepTheirBoundsOverPagesAndInBothDirections(t *testing.T) {
	db := seedRanges(t)
	ctx := context.Background()

	for _, tc := range []struct {
		name string
		q    ddbsdk.QueryDef[Order]
		want []string
	}{
		{"from b", OrderIndex.Partition("t1").OrderIDGreaterThanOrEqual("b"), orderIDs[1:]},
		{"up to d", OrderIndex.Partition("t1").OrderIDLessThanOrEqual("d"), orderIDs[:4]},
		{"between b and é", OrderIndex.Partition("t1").OrderIDBetween("b", "é"), orderIDs[1:5]},
		// The page that reads the order at the bound is empty.
		{"after b", OrderIndex.Partition("t1").OrderIDGreaterThan("b"), orderIDs[2:]},
		{"before d", OrderIndex.Partition("t1").OrderIDLessThan("d"), orderIDs[:3]},
	} {
		for _, descending := range []bool{false, true} {
			want := slices.Clone(tc.want)
			q := db.NewQuery(tc.q).PageSize(1)
			if descending {
				q = q.Descending()
				slices.Reverse(want)
			}
			var got []string
			for pages := 0; ; pages++ {
				if pages > len(want)+2 {
					t.Fatalf("%s: the query did not end after %d pages", tc.name, pages)
				}
				page, err := q.Next(ctx)
				if err != nil {
					t.Fatalf("%s: paged query failed: %v", tc.name, err)
				}
				if len(page.Items) > 1 {
					t.Fatalf("%s: got %d items on a page of size 1", tc.name, len(page.Items))
				}
				got = append(got, idsOf(t, page.Items)...)
				if page.IsDone {
					break
				}
			}
			name := tc.name
			if descending {
				name += ", descending"
			}
			wantIDs(t, name, got, want)
		}
	}
}

func TestRangesStayInTheirPartition(t *testing.T) {
	db := seedRanges(t)
	ctx := context.Background()

	res, err := db.NewQuery(OrderIndex.Partition("t2").OrderIDGreaterThanOrEqual("")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 1 || res.Items[0].TenantID != "t2" {
		t.Fatalf("got %+v, want the one order of t2", res.Items)
	}

	res, err = db.NewQuery(OrderIndex.Partition("t3").OrderIDLessThanOrEqual("z")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query failed: %v", err)
	}
	if len(res.Items) != 0 {
		t.Fatalf("got %+v for a tenant without orders, want nothing", res.Items)
	}
}

// The upper end of a range with no upper bound is the sort key prefix
// followed by U+10FFFF, the last character there is. An id that begins with
// that character and goes on is past it. DynamoDB orders strings by their
// bytes and has no last string, so some end has to be chosen.
func TestRangeEndsAtTheLastCharacter(t *testing.T) {
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(OrderTable)
	for _, id := range []string{"a", "\U0010FFFF", "\U0010FFFFa"} {
		if err := db.PutItem(ctx, OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: id, Amount: 1})); err != nil {
			t.Fatalf("putting order %q failed: %v", id, err)
		}
	}
	got := queryOrderIDs(t, db, OrderIndex.Partition("t1").OrderIDGreaterThanOrEqual("a"))
	wantIDs(t, "from a", got, []string{"a", "\U0010FFFF"})

	// begins_with has no such end.
	got = queryOrderIDs(t, db, OrderIndex.Partition("t1").Build())
	wantIDs(t, "partition", got, []string{"a", "\U0010FFFF", "\U0010FFFFa"})
}

// A sort key built from a time: the bounds are formatted like the key.
func TestRangesOnATimeSortKey(t *testing.T) {
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(EventTable)
	day := func(d int) time.Time { return time.Date(2026, 1, d, 0, 0, 0, 0, time.UTC) }
	for d := 1; d <= 4; d++ {
		if err := db.PutItem(ctx, EventIndex.UnsafePut(&Event{EventID: "e1", Timestamp: day(d), EventType: "tick"})); err != nil {
			t.Fatalf("putting the event of day %d failed: %v", d, err)
		}
	}
	for _, sk := range []string{"EVENT", "EVENT!", "EVENT$", "EVENTS#1", "SNAPSHOT"} {
		putStranger(t, db, EventTable.TableDefinition, "EVENT#e1", sk)
	}
	days := func(q ddbsdk.QueryDef[Event]) []int {
		t.Helper()
		res, err := db.NewQuery(q).QueryAll(ctx)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		got := []int{}
		for _, e := range res.Items {
			if e.EventType != "tick" {
				t.Fatalf("the query returned %+v, which is not an event", e)
			}
			got = append(got, e.Timestamp.Day())
		}
		return got
	}

	if got := days(EventIndex.Partition("e1").TimestampGreaterThanOrEqual(day(2))); !slices.Equal(got, []int{2, 3, 4}) {
		t.Errorf("from day 2: got days %v, want [2 3 4]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampGreaterThanOrEqual(day(2).Add(time.Nanosecond))); !slices.Equal(got, []int{3, 4}) {
		t.Errorf("from just after day 2: got days %v, want [3 4]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampLessThanOrEqual(day(3))); !slices.Equal(got, []int{1, 2, 3}) {
		t.Errorf("up to day 3: got days %v, want [1 2 3]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampLessThanOrEqual(day(3).Add(-time.Nanosecond))); !slices.Equal(got, []int{1, 2}) {
		t.Errorf("up to just before day 3: got days %v, want [1 2]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampGreaterThan(day(2))); !slices.Equal(got, []int{3, 4}) {
		t.Errorf("after day 2: got days %v, want [3 4]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampLessThan(day(3))); !slices.Equal(got, []int{1, 2}) {
		t.Errorf("before day 3: got days %v, want [1 2]", got)
	}
	if got := days(EventIndex.Partition("e1").TimestampBetween(day(2), day(3))); !slices.Equal(got, []int{2, 3}) {
		t.Errorf("between day 2 and day 3: got days %v, want [2 3]", got)
	}
}

// gsiStranger is an item of some other entity that is in GSI1 of the users
// table, in the partition of an email address.
type gsiStranger struct {
	Note   string `dynamodbav:"note"`
	GSI1PK string `dynamodbav:"gsi1pk"`
	GSI1SK string `dynamodbav:"gsi1sk"`
}

func (s *gsiStranger) IsValid() error { return nil }

func TestRangesOnAGlobalSecondaryIndexReadOnlyTheirEntity(t *testing.T) {
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(UserTable)
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := db.PutItem(ctx, UserIndex.UnsafePut(&User{UserID: id, Email: "shared@example.com", Name: "user " + id})); err != nil {
			t.Fatalf("putting user %q failed: %v", id, err)
		}
	}
	for i, sk := range []string{"TEAM#b", "USER", "USER!", "USER$", "USERS#b", "ZONE#b"} {
		err := db.PutItem(ctx, ddbsdk.NewUnsafePut(UserTable.TableDefinition, table.PrimaryKey{
			Definition: UserTable.KeyDefinitions,
			Values:     table.PrimaryKeyValues{PartitionKey: "OTHER#" + string(rune('a'+i)), SortKey: "X"},
		}, &gsiStranger{Note: "not a user", GSI1PK: "EMAIL#shared@example.com", GSI1SK: sk}))
		if err != nil {
			t.Fatalf("putting the stranger %q failed: %v", sk, err)
		}
	}
	ids := func(q ddbsdk.GSIQueryDef[User]) []string {
		t.Helper()
		res, err := db.EventuallyConsistent().NewQuery(q).QueryAll(ctx)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		got := []string{}
		for _, u := range res.Items {
			if u.Email != "shared@example.com" {
				t.Fatalf("the query returned %+v, which is not a user", u)
			}
			got = append(got, u.UserID)
		}
		return got
	}

	raw, err := db.EventuallyConsistent().NewQuery(ddbsdk.PartitionQuery(UserTable.TableDefinition, "EMAIL#shared@example.com").OnIndex("GSI1")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("raw query failed: %v", err)
	}
	if len(raw.Items) != 10 {
		t.Fatalf("the GSI partition holds %d items, want the 4 users and the 6 strangers", len(raw.Items))
	}

	shared := UserIndexGSI1.Partition("shared@example.com")
	wantIDs(t, "partition", ids(shared.qd), []string{"a", "b", "c", "d"})
	wantIDs(t, "from b", ids(shared.IdGreaterThanOrEqual("b")), []string{"b", "c", "d"})
	wantIDs(t, "up to c", ids(shared.IdLessThanOrEqual("c")), []string{"a", "b", "c"})
	wantIDs(t, "after b", ids(shared.IdGreaterThan("b")), []string{"c", "d"})
	wantIDs(t, "before c", ids(shared.IdLessThan("c")), []string{"a", "b"})
	wantIDs(t, "between b and c", ids(shared.IdBetween("b", "c")), []string{"b", "c"})
	wantIDs(t, "equals b", ids(shared.IdEquals("b")), []string{"b"})
	wantIDs(t, "begins with nothing", ids(shared.IdBeginsWith("")), []string{"a", "b", "c", "d"})
}

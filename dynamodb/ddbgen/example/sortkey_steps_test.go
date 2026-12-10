package example

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/acksell/bezos/dynamodb/table"
)

// The sort key of a delivery is "DELIVERY#{region}#DAY#{day}#ID#{id}". Its
// generated queries set the fields one at a time. These tests store every
// combination of a few regions, days and ids, run each method of each field
// with many bounds, and compare what it returns with a plain filter over
// the stored deliveries.
//
// Some values begin with another one, such as "n", "n1" and "north", or
// "d1" and "d10". A query on "n" must not return "n1" or "north".

var (
	deliveryRegions = []string{"n", "n1", "north", "north-east", "south", "é"}
	deliveryDays    = []time.Time{december(7), december(8), december(9)}
	deliveryIDs     = []string{"d1", "d10", "d2"}

	// The bounds of the queries: the stored values, and values before,
	// between and after them.
	regionBounds = slices.Concat(deliveryRegions, []string{"", "a", "n0", "nz", "zzz"})
	dayBounds    = slices.Concat(deliveryDays, []time.Time{december(6), december(10)})
	idBounds     = slices.Concat(deliveryIDs, []string{"", "d", "d11", "e"})

	// Sort keys of other entities in the partition of the tenant. They sort
	// just before and just after "DELIVERY#".
	sortsAroundDeliveries = []string{"DELIVERIES#n", "DELIVERY", "DELIVERY!", "DELIVERY\"z", "DELIVERY$", "DELIVERY$n", "DELIVERZ#n", "delivery#n"}
)

func december(day int) time.Time { return time.Date(2026, 12, day, 0, 0, 0, 0, time.UTC) }

func dayText(day time.Time) string { return day.Format("2006-01-02") }

// deliveryKey names a delivery in a test failure.
func deliveryKey(d Delivery) string {
	return d.Region + "/" + dayText(d.Day) + "/" + d.DeliveryID
}

// seedDeliveries stores the deliveries of tenant t1, one delivery of tenant
// t2, an order of t1 and the items of other entities. It returns the
// deliveries of t1.
func seedDeliveries(t *testing.T) (*ddbsdk.Client, []Delivery) {
	t.Helper()
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(OrderTable)

	var all []Delivery
	for _, region := range deliveryRegions {
		for _, day := range deliveryDays {
			for _, id := range deliveryIDs {
				all = append(all, Delivery{TenantID: "t1", Region: region, Day: day, DeliveryID: id, Parcels: 1})
			}
		}
	}
	for _, d := range all {
		if err := db.PutItem(ctx, DeliveryIndex.UnsafePut(&d)); err != nil {
			t.Fatalf("putting the delivery %s failed: %v", deliveryKey(d), err)
		}
	}
	other := Delivery{TenantID: "t2", Region: "north", Day: december(8), DeliveryID: "d1", Parcels: 1}
	if err := db.PutItem(ctx, DeliveryIndex.UnsafePut(&other)); err != nil {
		t.Fatalf("putting the delivery of t2 failed: %v", err)
	}
	if err := db.PutItem(ctx, OrderIndex.UnsafePut(&Order{TenantID: "t1", OrderID: "north", Amount: 1})); err != nil {
		t.Fatalf("putting the order failed: %v", err)
	}
	for _, sk := range sortsAroundDeliveries {
		putStranger(t, db, OrderTable.TableDefinition, "TENANT#t1", sk)
	}
	return db, all
}

// wantDeliveries compares the deliveries a query returned with the stored
// ones that keep accepts, in the order of sortKey.
func wantDeliveries(t *testing.T, name string, got, all []Delivery, sortKey func(Delivery) string, keep func(Delivery) bool) {
	t.Helper()
	var want []Delivery
	for _, d := range all {
		if keep(d) {
			want = append(want, d)
		}
	}
	slices.SortFunc(want, func(a, b Delivery) int { return cmp.Compare(sortKey(a), sortKey(b)) })

	keys := func(list []Delivery) []string {
		out := []string{}
		for _, d := range list {
			out = append(out, deliveryKey(d))
		}
		return out
	}
	if g, w := keys(got), keys(want); !slices.Equal(g, w) {
		t.Errorf("%s:\n got %d deliveries %q\nwant %d deliveries %q", name, len(g), g, len(w), w)
	}
}

func primarySortKey(d Delivery) string {
	return "DELIVERY#" + d.Region + "#DAY#" + dayText(d.Day) + "#ID#" + d.DeliveryID
}

// checkDeliveries runs a query on the primary index and compares it with
// the deliveries that keep accepts.
func checkDeliveries(t *testing.T, db *ddbsdk.Client, all []Delivery, name string, q ddbsdk.QueryBuilder[Delivery], keep func(Delivery) bool) {
	t.Helper()
	res, err := db.NewQuery(q).QueryAll(context.Background())
	if err != nil {
		t.Errorf("%s: query failed: %v", name, err)
		return
	}
	wantDeliveries(t, name, res.Items, all, primarySortKey, keep)
}

func TestPartitionReadsEveryDelivery(t *testing.T) {
	db, all := seedDeliveries(t)
	checkDeliveries(t, db, all, "partition", DeliveryIndex.Partition("t1"), func(Delivery) bool { return true })
}

// The first field. The day and the id of the deliveries are open.
func TestQueriesOnTheFirstFieldOfASortKey(t *testing.T) {
	db, all := seedDeliveries(t)
	tenant := DeliveryIndex.Partition("t1")

	for _, b := range regionBounds {
		name := fmt.Sprintf("region %q", b)
		checkDeliveries(t, db, all, name+" set", tenant.RegionEquals(b), func(d Delivery) bool { return d.Region == b })
		checkDeliveries(t, db, all, name+" as prefix", tenant.RegionBeginsWith(b), func(d Delivery) bool { return strings.HasPrefix(d.Region, b) })
		checkDeliveries(t, db, all, "after "+name, tenant.RegionGreaterThan(b), func(d Delivery) bool { return d.Region > b })
		checkDeliveries(t, db, all, "from "+name, tenant.RegionGreaterThanOrEqual(b), func(d Delivery) bool { return d.Region >= b })
		checkDeliveries(t, db, all, "before "+name, tenant.RegionLessThan(b), func(d Delivery) bool { return d.Region < b })
		checkDeliveries(t, db, all, "up to "+name, tenant.RegionLessThanOrEqual(b), func(d Delivery) bool { return d.Region <= b })
		for _, end := range regionBounds {
			if end < b {
				continue
			}
			checkDeliveries(t, db, all, fmt.Sprintf("regions %q to %q", b, end), tenant.RegionBetween(b, end),
				func(d Delivery) bool { return d.Region >= b && d.Region <= end })
		}
	}
}

// A field in the middle. The region is set, and the id is open.
func TestQueriesOnAMiddleFieldOfASortKey(t *testing.T) {
	db, all := seedDeliveries(t)

	for _, region := range []string{"n", "north", "zzz"} {
		inRegion := DeliveryIndex.Partition("t1").RegionEquals(region)
		for _, b := range dayBounds {
			name := fmt.Sprintf("region %q, day %s", region, dayText(b))
			text := dayText(b)
			day := func(d Delivery) string { return dayText(d.Day) }
			checkDeliveries(t, db, all, name+" set", inRegion.DayEquals(b), func(d Delivery) bool { return d.Region == region && day(d) == text })
			checkDeliveries(t, db, all, "after "+name, inRegion.DayGreaterThan(b), func(d Delivery) bool { return d.Region == region && day(d) > text })
			checkDeliveries(t, db, all, "from "+name, inRegion.DayGreaterThanOrEqual(b), func(d Delivery) bool { return d.Region == region && day(d) >= text })
			checkDeliveries(t, db, all, "before "+name, inRegion.DayLessThan(b), func(d Delivery) bool { return d.Region == region && day(d) < text })
			checkDeliveries(t, db, all, "up to "+name, inRegion.DayLessThanOrEqual(b), func(d Delivery) bool { return d.Region == region && day(d) <= text })
			for _, end := range dayBounds {
				if end.Before(b) {
					continue
				}
				checkDeliveries(t, db, all, fmt.Sprintf("region %q, days %s to %s", region, text, dayText(end)), inRegion.DayBetween(b, end),
					func(d Delivery) bool { return d.Region == region && day(d) >= text && day(d) <= dayText(end) })
			}
		}
		for _, prefix := range []string{"", "2026-12-0", "2026-12-08", "2027"} {
			checkDeliveries(t, db, all, fmt.Sprintf("region %q, day as prefix %q", region, prefix), inRegion.DayBeginsWith(prefix),
				func(d Delivery) bool { return d.Region == region && strings.HasPrefix(dayText(d.Day), prefix) })
		}
	}
}

// The last field. The region and the day are set.
func TestQueriesOnTheLastFieldOfASortKey(t *testing.T) {
	db, all := seedDeliveries(t)

	for _, region := range []string{"n", "north"} {
		for _, day := range []time.Time{december(8), december(10)} {
			onDay := DeliveryIndex.Partition("t1").RegionEquals(region).DayEquals(day)
			set := func(d Delivery) bool { return d.Region == region && d.Day.Equal(day) }
			for _, b := range idBounds {
				name := fmt.Sprintf("region %q, day %s, id %q", region, dayText(day), b)
				checkDeliveries(t, db, all, name+" set", onDay.IdEquals(b), func(d Delivery) bool { return set(d) && d.DeliveryID == b })
				checkDeliveries(t, db, all, name+" as prefix", onDay.IdBeginsWith(b), func(d Delivery) bool { return set(d) && strings.HasPrefix(d.DeliveryID, b) })
				checkDeliveries(t, db, all, "after "+name, onDay.IdGreaterThan(b), func(d Delivery) bool { return set(d) && d.DeliveryID > b })
				checkDeliveries(t, db, all, "from "+name, onDay.IdGreaterThanOrEqual(b), func(d Delivery) bool { return set(d) && d.DeliveryID >= b })
				checkDeliveries(t, db, all, "before "+name, onDay.IdLessThan(b), func(d Delivery) bool { return set(d) && d.DeliveryID < b })
				checkDeliveries(t, db, all, "up to "+name, onDay.IdLessThanOrEqual(b), func(d Delivery) bool { return set(d) && d.DeliveryID <= b })
				for _, end := range idBounds {
					if end < b {
						continue
					}
					checkDeliveries(t, db, all, fmt.Sprintf("%s to %q", name, end), onDay.IdBetween(b, end),
						func(d Delivery) bool { return set(d) && d.DeliveryID >= b && d.DeliveryID <= end })
				}
			}
		}
	}
}

// A range on a field keeps its bounds over pages and in both directions.
func TestFieldRangesKeepTheirBoundsOverPages(t *testing.T) {
	db, all := seedDeliveries(t)
	ctx := context.Background()
	north := DeliveryIndex.Partition("t1").RegionEquals("north")

	for _, tc := range []struct {
		name string
		q    ddbsdk.QueryDef[Delivery]
		keep func(Delivery) bool
	}{
		{"regions after n1", DeliveryIndex.Partition("t1").RegionGreaterThan("n1"), func(d Delivery) bool { return d.Region > "n1" }},
		{"regions before north", DeliveryIndex.Partition("t1").RegionLessThan("north"), func(d Delivery) bool { return d.Region < "north" }},
		{"north, days after the 7th", north.DayGreaterThan(december(7)), func(d Delivery) bool { return d.Region == "north" && d.Day.After(december(7)) }},
		{"north, days up to the 8th", north.DayLessThanOrEqual(december(8)), func(d Delivery) bool { return d.Region == "north" && !d.Day.After(december(8)) }},
		// The page that reads the delivery at the bound holds one item fewer.
		{"north, the 8th, ids after d1", north.DayEquals(december(8)).IdGreaterThan("d1"), func(d Delivery) bool {
			return d.Region == "north" && d.Day.Equal(december(8)) && d.DeliveryID > "d1"
		}},
		{"north, the 8th, ids before d2", north.DayEquals(december(8)).IdLessThan("d2"), func(d Delivery) bool {
			return d.Region == "north" && d.Day.Equal(december(8)) && d.DeliveryID < "d2"
		}},
	} {
		for _, descending := range []bool{false, true} {
			name := tc.name
			q := db.NewQuery(tc.q).PageSize(2)
			if descending {
				name += ", descending"
				q = q.Descending()
			}
			var got []Delivery
			for pages := 0; ; pages++ {
				if pages > len(all) {
					t.Fatalf("%s: the query did not end after %d pages", name, pages)
				}
				page, err := q.Next(ctx)
				if err != nil {
					t.Fatalf("%s: paged query failed: %v", name, err)
				}
				if len(page.Items) > 2 {
					t.Fatalf("%s: got %d items on a page of size 2", name, len(page.Items))
				}
				got = append(got, page.Items...)
				if page.IsDone {
					break
				}
			}
			if descending {
				slices.Reverse(got)
			}
			wantDeliveries(t, name, got, all, primarySortKey, tc.keep)
		}
	}
}

// The same steps on a GSI. The sort key of ByDay is
// "REGION#{region}#ID#{id}", in the partition of a tenant and a day.
func TestQueriesOnTheFieldsOfAGSISortKey(t *testing.T) {
	db, all := seedDeliveries(t)
	ctx := context.Background()
	for i, sk := range []string{"REGION", "REGION!", "REGION$", "REGIONS#n", "ZONE#n", "region#n"} {
		err := db.PutItem(ctx, ddbsdk.NewUnsafePut(OrderTable.TableDefinition, table.PrimaryKey{
			Definition: OrderTable.KeyDefinitions,
			Values:     table.PrimaryKeyValues{PartitionKey: "OTHER#" + string(rune('a'+i)), SortKey: "X"},
		}, &gsiStranger{Note: "not a delivery", GSI1PK: "TENANT#t1#DAY#2026-12-08", GSI1SK: sk}))
		if err != nil {
			t.Fatalf("putting the stranger %q failed: %v", sk, err)
		}
	}

	gsiSortKey := func(d Delivery) string { return "REGION#" + d.Region + "#ID#" + d.DeliveryID }
	check := func(name string, q ddbsdk.EventuallyConsistentQueryBuilder[Delivery], keep func(Delivery) bool) {
		t.Helper()
		res, err := db.EventuallyConsistent().NewQuery(q).QueryAll(ctx)
		if err != nil {
			t.Errorf("%s: query failed: %v", name, err)
			return
		}
		wantDeliveries(t, name, res.Items, all, gsiSortKey, func(d Delivery) bool { return d.Day.Equal(december(8)) && keep(d) })
	}

	onDay := DeliveryIndexByDay.Partition("t1", december(8))
	check("partition", onDay, func(Delivery) bool { return true })
	for _, b := range regionBounds {
		name := fmt.Sprintf("region %q", b)
		check(name+" set", onDay.RegionEquals(b), func(d Delivery) bool { return d.Region == b })
		check(name+" as prefix", onDay.RegionBeginsWith(b), func(d Delivery) bool { return strings.HasPrefix(d.Region, b) })
		check("after "+name, onDay.RegionGreaterThan(b), func(d Delivery) bool { return d.Region > b })
		check("from "+name, onDay.RegionGreaterThanOrEqual(b), func(d Delivery) bool { return d.Region >= b })
		check("before "+name, onDay.RegionLessThan(b), func(d Delivery) bool { return d.Region < b })
		check("up to "+name, onDay.RegionLessThanOrEqual(b), func(d Delivery) bool { return d.Region <= b })
	}
	check("regions n1 to north", onDay.RegionBetween("n1", "north"), func(d Delivery) bool { return d.Region >= "n1" && d.Region <= "north" })

	north := onDay.RegionEquals("north")
	for _, b := range idBounds {
		name := fmt.Sprintf("north, id %q", b)
		check(name+" set", north.IdEquals(b), func(d Delivery) bool { return d.Region == "north" && d.DeliveryID == b })
		check(name+" as prefix", north.IdBeginsWith(b), func(d Delivery) bool { return d.Region == "north" && strings.HasPrefix(d.DeliveryID, b) })
		check("after "+name, north.IdGreaterThan(b), func(d Delivery) bool { return d.Region == "north" && d.DeliveryID > b })
		check("from "+name, north.IdGreaterThanOrEqual(b), func(d Delivery) bool { return d.Region == "north" && d.DeliveryID >= b })
		check("before "+name, north.IdLessThan(b), func(d Delivery) bool { return d.Region == "north" && d.DeliveryID < b })
		check("up to "+name, north.IdLessThanOrEqual(b), func(d Delivery) bool { return d.Region == "north" && d.DeliveryID <= b })
	}
	check("north, ids d1 to d10", north.IdBetween("d1", "d10"), func(d Delivery) bool {
		return d.Region == "north" && d.DeliveryID >= "d1" && d.DeliveryID <= "d10"
	})
}

// DynamoDB compares whole sort keys, not fields. A value with a character
// that sorts before the "#" after the field sorts before the value it
// begins with, and a range on the field follows the sort keys.
func TestFieldRangesFollowTheOrderOfTheSortKeys(t *testing.T) {
	ctx := context.Background()
	db := ddbtest.NewMemoryClient(OrderTable)
	for _, region := range []string{"north", "north east"} {
		d := Delivery{TenantID: "t1", Region: region, Day: december(8), DeliveryID: "d1", Parcels: 1}
		if err := db.PutItem(ctx, DeliveryIndex.UnsafePut(&d)); err != nil {
			t.Fatalf("putting the delivery of %q failed: %v", region, err)
		}
	}
	regions := func(q ddbsdk.QueryBuilder[Delivery]) []string {
		t.Helper()
		res, err := db.NewQuery(q).QueryAll(ctx)
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
		got := []string{}
		for _, d := range res.Items {
			got = append(got, d.Region)
		}
		return got
	}
	tenant := DeliveryIndex.Partition("t1")
	wantIDs(t, "partition", regions(tenant), []string{"north east", "north"})
	wantIDs(t, "after north", regions(tenant.RegionGreaterThan("north")), []string{})
	wantIDs(t, "before north", regions(tenant.RegionLessThan("north")), []string{"north east"})
	wantIDs(t, "north", regions(tenant.RegionEquals("north")), []string{"north"})
}

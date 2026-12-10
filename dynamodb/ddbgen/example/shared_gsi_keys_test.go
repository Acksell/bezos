package example

import (
	"context"
	"slices"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The memberships of three users in three groups. ann and bob are in g1,
// ann and cid are admins.
var memberships = []Membership{
	{UserID: "ann", GroupID: "g1", Role: "admin"},
	{UserID: "ann", GroupID: "g3", Role: "member"},
	{UserID: "bob", GroupID: "g1", Role: "member"},
	{UserID: "bob", GroupID: "g2", Role: "member"},
	{UserID: "cid", GroupID: "g2", Role: "admin"},
}

func seedMemberships(t *testing.T) *ddbsdk.Client {
	t.Helper()
	db := ddbtest.NewMemoryClient(MemberTable)
	batch := db.NewWriteBatch(ddbsdk.WithMaxRetries(1))
	for _, m := range memberships {
		batch.AddAction(MembershipIndex.UnsafePut(&m))
	}
	if err := batch.ExecAll(context.Background()); err != nil {
		t.Fatalf("seeding failed: %v", err)
	}
	return db
}

// membershipNames lists the memberships as "user/group", in their order.
func membershipNames(ms []Membership) []string {
	names := make([]string, len(ms))
	for i, m := range ms {
		names[i] = m.UserID + "/" + m.GroupID
	}
	return names
}

// The table lists the groups of a user. The inverted index has the same
// two key attributes the other way around, so it lists the users of a
// group.
func TestInvertedIndexListsTheUsersOfAGroup(t *testing.T) {
	db := seedMemberships(t)
	ctx := context.Background()

	groups, err := db.NewQuery(MembershipIndex.Partition("bob")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query of the table failed: %v", err)
	}
	if got, want := membershipNames(groups.Items), []string{"bob/g1", "bob/g2"}; !slices.Equal(got, want) {
		t.Errorf("the groups of bob are %v, want %v", got, want)
	}

	users, err := db.EventuallyConsistent().NewQuery(MembershipIndexInverted.Partition("g1")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query of Inverted failed: %v", err)
	}
	if got, want := membershipNames(users.Items), []string{"ann/g1", "bob/g1"}; !slices.Equal(got, want) {
		t.Errorf("the users of g1 are %v, want %v", got, want)
	}

	// The sort key of Inverted is the partition key of the table,
	// "USER#{userID}", and has its methods.
	fromB, err := db.EventuallyConsistent().NewQuery(MembershipIndexInverted.Partition("g2").UserIDGreaterThan("bob")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query of Inverted after bob failed: %v", err)
	}
	if got, want := membershipNames(fromB.Items), []string{"cid/g2"}; !slices.Equal(got, want) {
		t.Errorf("the users of g2 after bob are %v, want %v", got, want)
	}
}

// ByRole has a partition key of its own and the sort key of the table,
// "GROUP#{groupID}".
func TestGSIWithTheSortKeyOfTheTable(t *testing.T) {
	db := seedMemberships(t)
	ctx := context.Background()

	admins, err := db.EventuallyConsistent().NewQuery(MembershipIndexByRole.Partition("admin")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query of ByRole failed: %v", err)
	}
	if got, want := membershipNames(admins.Items), []string{"ann/g1", "cid/g2"}; !slices.Equal(got, want) {
		t.Errorf("the admins are %v, want %v", got, want)
	}

	members, err := db.EventuallyConsistent().NewQuery(MembershipIndexByRole.Partition("member").GroupIDGreaterThanOrEqual("g2")).QueryAll(ctx)
	if err != nil {
		t.Fatalf("query of ByRole from g2 failed: %v", err)
	}
	if got, want := membershipNames(members.Items), []string{"bob/g2", "ann/g3"}; !slices.Equal(got, want) {
		t.Errorf("the members from g2 are %v, want %v", got, want)
	}
}

// A put writes each key attribute once: "pk" and "sk" as the PrimaryIndex
// builds them, and "gsi1pk" as the SecondaryIndex of ByRole does.
func TestPutWritesSharedKeyAttributesOnce(t *testing.T) {
	db := seedMemberships(t)

	item, err := db.GetItem(context.Background(), ddbsdk.GetItemRequest{Table: MemberTable, Key: MembershipIndex.PrimaryKey("ann", "g1")})
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	want := map[string]string{
		"pk": "USER#ann", "sk": "GROUP#g1", "gsi1pk": "ROLE#admin",
		"userID": "ann", "groupID": "g1", "role": "admin",
	}
	if len(item) != len(want) {
		t.Errorf("the item has %d attributes, want %d: %v", len(item), len(want), item)
	}
	for name, text := range want {
		if s, ok := item[name].(*types.AttributeValueMemberS); !ok || s.Value != text {
			t.Errorf("attribute %q is %#v, want %q", name, item[name], text)
		}
	}
}

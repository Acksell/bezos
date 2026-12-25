package example

import (
	"context"
	"slices"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbsdk/ddbtest"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// The sort key of RevisionTable is a number, and the keys of its ByDigest
// GSI are binary data and a number. Revision copies them from fields of
// those types. These tests check that the generated code writes the keys
// with the types the table defines, and reads by them.

var (
	digestA = []byte{0x00, 0xff, 0x10}
	digestB = []byte{0x00, 0xff, 0x11}
)

// revisions are the revisions of document d1, and one of d2. In text, "10"
// sorts before "2" and "9".
var revisions = []Revision{
	{DocID: "d1", Version: 1, Digest: digestA, Size: 300},
	{DocID: "d1", Version: 2, Digest: digestB, Size: 20},
	{DocID: "d1", Version: 9, Digest: digestA, Size: 1000},
	{DocID: "d1", Version: 10, Digest: digestA, Size: 20},
	{DocID: "d2", Version: 2, Digest: digestA, Size: 5},
}

func seedRevisions(t *testing.T) *ddbsdk.Client {
	t.Helper()
	db := ddbtest.NewMemoryClient(RevisionTable)
	for _, r := range revisions {
		if err := db.PutItem(context.Background(), RevisionIndex.UnsafePut(&r)); err != nil {
			t.Fatalf("putting revision %d of %s failed: %v", r.Version, r.DocID, err)
		}
	}
	return db
}

func TestNumberAndBinaryKeysAreStoredWithTheirType(t *testing.T) {
	db := seedRevisions(t)
	item, err := db.GetItem(context.Background(), RevisionIndex.Get("d1", 10))
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	if sk, ok := item["sk"].(*types.AttributeValueMemberN); !ok || sk.Value != "10" {
		t.Errorf("sk is %#v, want the number 10", item["sk"])
	}
	if pk, ok := item["gsi1pk"].(*types.AttributeValueMemberB); !ok || !slices.Equal(pk.Value, digestA) {
		t.Errorf("gsi1pk is %#v, want the bytes of the digest", item["gsi1pk"])
	}
	if sk, ok := item["gsi1sk"].(*types.AttributeValueMemberN); !ok || sk.Value != "20" {
		t.Errorf("gsi1sk is %#v, want the number 20", item["gsi1sk"])
	}
}

func TestDecodeEntityOfAnItemWithANumberSortKey(t *testing.T) {
	db := seedRevisions(t)
	item, err := db.GetItem(context.Background(), RevisionIndex.Get("d1", 10))
	if err != nil {
		t.Fatalf("GetItem failed: %v", err)
	}
	e, err := DecodeEntity(RevisionTable.Name, item)
	if err != nil {
		t.Fatalf("DecodeEntity failed: %v", err)
	}
	if r, ok := e.(Revision); !ok || r.DocID != "d1" || r.Version != 10 {
		t.Errorf("DecodeEntity returned %#v, want revision 10 of d1", e)
	}
}

func TestGetByANumberSortKey(t *testing.T) {
	db := seedRevisions(t)
	ctx := context.Background()
	got, err := db.Get(ctx, RevisionIndex.Get("d1", 9))
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got == nil || got.Version != 9 || got.Size != 1000 {
		t.Errorf("got %+v, want revision 9 of d1", got)
	}
	missing, err := db.Get(ctx, RevisionIndex.Get("d1", 3))
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if missing != nil {
		t.Errorf("got %+v, want no revision 3 of d1", missing)
	}
}

func TestQueriesOnANumberSortKey(t *testing.T) {
	db := seedRevisions(t)
	d1 := RevisionIndex.Partition("d1")
	for _, tc := range []struct {
		name  string
		query ddbsdk.QueryBuilder[Revision]
		want  []int
	}{
		{"the partition, in the order of the numbers", d1, []int{1, 2, 9, 10}},
		{"VersionEquals", d1.VersionEquals(10), []int{10}},
		{"VersionBetween", d1.VersionBetween(2, 9), []int{2, 9}},
		{"VersionGreaterThan", d1.VersionGreaterThan(2), []int{9, 10}},
		{"VersionGreaterThanOrEqual", d1.VersionGreaterThanOrEqual(9), []int{9, 10}},
		{"VersionLessThan", d1.VersionLessThan(10), []int{1, 2, 9}},
		{"VersionLessThanOrEqual", d1.VersionLessThanOrEqual(2), []int{1, 2}},
	} {
		res, err := db.NewQuery(tc.query).QueryAll(context.Background())
		if err != nil {
			t.Fatalf("%s: query failed: %v", tc.name, err)
		}
		var got []int
		for _, r := range res.Items {
			if r.DocID != "d1" {
				t.Errorf("%s: the query returned a revision of %s", tc.name, r.DocID)
			}
			got = append(got, r.Version)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: got versions %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestQueriesOnAGSIWithBinaryAndNumberKeys(t *testing.T) {
	db := seedRevisions(t)
	withA := RevisionIndexByDigest.Partition(digestA)
	type rev struct {
		doc     string
		version int
	}
	for _, tc := range []struct {
		name  string
		query ddbsdk.EventuallyConsistentQueryBuilder[Revision]
		want  []rev
	}{
		{"the partition, in the order of the sizes", withA, []rev{{"d2", 2}, {"d1", 10}, {"d1", 1}, {"d1", 9}}},
		{"another digest", RevisionIndexByDigest.Partition(digestB), []rev{{"d1", 2}}},
		{"SizeEquals", withA.SizeEquals(300), []rev{{"d1", 1}}},
		{"SizeBetween", withA.SizeBetween(20, 300), []rev{{"d1", 10}, {"d1", 1}}},
		{"SizeGreaterThan", withA.SizeGreaterThan(20), []rev{{"d1", 1}, {"d1", 9}}},
		{"SizeLessThanOrEqual", withA.SizeLessThanOrEqual(20), []rev{{"d2", 2}, {"d1", 10}}},
	} {
		res, err := db.EventuallyConsistent().NewQuery(tc.query).QueryAll(context.Background())
		if err != nil {
			t.Fatalf("%s: query failed: %v", tc.name, err)
		}
		var got []rev
		for _, r := range res.Items {
			got = append(got, rev{r.DocID, r.Version})
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

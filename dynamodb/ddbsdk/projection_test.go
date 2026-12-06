package ddbsdk

import (
	"context"
	"reflect"
	"slices"
	"testing"
)

type shadowedBase struct {
	Name int `dynamodbav:"name"`
	Age  int
}

type shadowing struct {
	shadowedBase
	Name string `dynamodbav:"name"`
}

type tiedA struct{ X string }
type tiedB struct{ X int }

type tied struct {
	tiedA
	tiedB
	Y string
}

type taggedTie struct {
	tiedA
	Inner struct{ X string } `dynamodbav:"-"`
	tagged
}

type tagged struct {
	X bool `dynamodbav:"X"`
}

func TestAttributeFields_ShallowestFieldWins(t *testing.T) {
	names, types := attributeFields(reflect.TypeFor[shadowing](), "")
	if want := []string{"Age", "name"}; !slices.Equal(names, want) {
		t.Fatalf("names: got %v, want %v", names, want)
	}
	if types["name"] != reflect.TypeFor[string]() {
		t.Fatalf("name: got %v, want the outer string field", types["name"])
	}
}

func TestAttributeFields_TieAtOneDepthLeavesTheNameOut(t *testing.T) {
	names, _ := attributeFields(reflect.TypeFor[tied](), "")
	if want := []string{"Y"}; !slices.Equal(names, want) {
		t.Fatalf("got %v, want %v", names, want)
	}
}

func TestAttributeFields_TaggedFieldBreaksATie(t *testing.T) {
	names, types := attributeFields(reflect.TypeFor[taggedTie](), "")
	if want := []string{"X"}; !slices.Equal(names, want) {
		t.Fatalf("got %v, want %v", names, want)
	}
	if types["X"] != reflect.TypeFor[bool]() {
		t.Fatalf("X: got %v, want the tagged bool field", types["X"])
	}
}

type entityName struct {
	Name string `dynamodbav:"name"`
}

func TestWithTagKeyAfterProjectionFails(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	get := NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile")).Projection[entityName]().WithTagKey("json")
	if _, err := db.Get(ctx, get); err == nil {
		t.Error("Get: expected an error for WithTagKey after Projection")
	}
	query := PartitionQueryOf[testEntity](getterTestTable, "user#1").Projection[entityName]().WithTagKey("json")
	if _, err := db.NewQuery(query).Next(ctx); err == nil {
		t.Error("Query: expected an error for WithTagKey after Projection")
	}

	// The same tag key again, or the tag key set first, is fine.
	get = NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile")).WithTagKey("json").Projection[entityName]().WithTagKey("json")
	if _, err := db.Get(ctx, get); err != nil {
		t.Errorf("Get: %v", err)
	}
}

func TestEmptyProjectionReadsOnlyTheKey(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()
	e := testEntity{PK: "user#1", SK: "a", Name: "Alice"}
	if err := db.PutItem(ctx, NewUnsafePut(queryTestTable, queryTestKey(e.PK, e.SK), &e)); err != nil {
		t.Fatal(err)
	}

	q := PartitionQueryOf[testEntity](queryTestTable, "user#1").Projection[struct{}]()
	if want := []string{"pk", "sk"}; !slices.Equal(q.Attributes, want) {
		t.Fatalf("attributes: got %v, want %v", q.Attributes, want)
	}
	res, err := db.NewQuery(q).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 1 {
		t.Fatalf("got %d items, want 1", len(res.Items))
	}
}

func TestBatchAsksForAKeyOnce(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	e := testEntity{PK: "user#1", SK: "profile", Name: "Alice", Email: "alice@example.com"}
	if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, getterTestKey(e.PK, e.SK), &e)); err != nil {
		t.Fatal(err)
	}

	type entityEmail struct {
		Email string `dynamodbav:"email"`
	}
	whole := NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile"))
	name := whole.Projection[entityName]()
	email := whole.Projection[entityEmail]()
	items, err := db.GetItemsBatch(ctx, name, email)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d items, want 1", len(items))
	}
	n, err := name.From(items)
	if err != nil || n == nil || n.Name != "Alice" {
		t.Fatalf("name: got %v, %v", n, err)
	}
	m, err := email.From(items)
	if err != nil || m == nil || m.Email != "alice@example.com" {
		t.Fatalf("email: got %v, %v", m, err)
	}
}

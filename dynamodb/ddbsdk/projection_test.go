package ddbsdk

import (
	"context"
	"errors"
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

type jsonEntity struct {
	PK   string `json:"pk"`
	SK   string `json:"sk"`
	Name string `json:"name"`
	Age  int    `json:"age"`
}

type jsonName struct {
	Name string `json:"name"`
}

func TestWithTagKeyBeforeOrAfterProjection(t *testing.T) {
	db := NewMemoryClient(queryTestTable)
	ctx := context.Background()
	e := testEntity{PK: "user#1", SK: "a", Name: "Alice", Age: 30}
	if err := db.PutItem(ctx, NewUnsafePut(queryTestTable, queryTestKey(e.PK, e.SK), &e)); err != nil {
		t.Fatal(err)
	}

	gets := map[string]GetDef[jsonName]{
		"before": NewGet[jsonEntity](queryTestTable, queryTestKey("user#1", "a")).WithTagKey("json").Projection[jsonName](),
		"after":  NewGet[jsonEntity](queryTestTable, queryTestKey("user#1", "a")).Projection[jsonName]().WithTagKey("json"),
	}
	for name, get := range gets {
		got, err := db.Get(ctx, get)
		if err != nil || got == nil || got.Name != "Alice" {
			t.Errorf("Get, tag key %s projection: got %v, %v", name, got, err)
		}
	}

	queries := map[string]QueryDef[jsonName]{
		"before": PartitionQueryOf[jsonEntity](queryTestTable, "user#1").WithTagKey("json").Projection[jsonName](),
		"after":  PartitionQueryOf[jsonEntity](queryTestTable, "user#1").Projection[jsonName]().WithTagKey("json"),
	}
	for name, q := range queries {
		res, err := db.NewQuery(q).QueryAll(ctx)
		if err != nil || len(res.Items) != 1 || res.Items[0].Name != "Alice" {
			t.Errorf("query, tag key %s projection: got %v, %v", name, res, err)
		}
	}
}

func TestProjectionChecksEveryStep(t *testing.T) {
	type wrongAge struct {
		Age string `json:"age"`
	}
	// jsonName is a projection of jsonEntity under "json", wrongAge is not one,
	// and projecting it further onto struct{} still fails.
	if _, err := NewGet[jsonEntity](queryTestTable, queryTestKey("a", "b")).Projection[jsonName]().WithTagKey("json").Request(); err != nil {
		t.Errorf("json: %v", err)
	}
	if _, err := NewGet[jsonEntity](queryTestTable, queryTestKey("a", "b")).Projection[wrongAge]().Projection[struct{}]().WithTagKey("json").Request(); !errors.Is(err, ErrNotAProjection) {
		t.Errorf("got %v, want ErrNotAProjection", err)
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
	if attrs, err := q.attributes(); err != nil || !slices.Equal(attrs, []string{"pk", "sk"}) {
		t.Fatalf("attributes: got %v, %v; want [pk sk]", attrs, err)
	}
	res, err := db.NewQuery(q).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Items) != 1 {
		t.Fatalf("got %d items, want 1", len(res.Items))
	}
}

func TestReadBatchRejectsAKeyAskedForTwice(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()

	type entityEmail struct {
		Email string `dynamodbav:"email"`
	}
	whole := NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile"))
	if _, err := readAll(ctx, db.NewReadBatch(WithMaxRetries(3)), whole.Projection[entityName](), whole.Projection[entityEmail]()); err == nil {
		t.Fatal("expected an error for a key asked for twice")
	}
}

package ddbsdk

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func s(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func n(v string) types.AttributeValue { return &types.AttributeValueMemberN{Value: v} }
func m(v Item) types.AttributeValue   { return &types.AttributeValueMemberM{Value: v} }

func TestFillFixed(t *testing.T) {
	order := fixedAttribute{path: "type", value: "order"}
	nested := fixedAttribute{path: "meta.type", value: "order"}
	number := fixedAttribute{path: "kind", value: 3}

	tests := []struct {
		name    string
		f       fixedAttribute
		item    Item
		path    []string
		want    types.AttributeValue
		wantErr bool
	}{
		{name: "missing", f: order, item: Item{}, path: []string{"type"}, want: s("order")},
		{name: "empty string", f: order, item: Item{"type": s("")}, path: []string{"type"}, want: s("order")},
		{name: "NULL", f: order, item: Item{"type": &types.AttributeValueMemberNULL{Value: true}}, path: []string{"type"}, want: s("order")},
		{name: "already right", f: order, item: Item{"type": s("order")}, path: []string{"type"}, want: s("order")},
		{name: "another value", f: order, item: Item{"type": s("note")}, wantErr: true},
		{name: "a number where a string is fixed", f: order, item: Item{"type": n("1")}, wantErr: true},
		{name: "number", f: number, item: Item{}, path: []string{"kind"}, want: n("3")},
		// The zero value of a number field is a value like any other.
		{name: "zero number", f: number, item: Item{"kind": n("0")}, wantErr: true},
		{name: "nested, no parent", f: nested, item: Item{}, path: []string{"meta", "type"}, want: s("order")},
		{name: "nested, parent exists", f: nested, item: Item{"meta": m(Item{"v": n("1")})}, path: []string{"meta", "type"}, want: s("order")},
		{name: "nested, parent not a map", f: nested, item: Item{"meta": s("x")}, wantErr: true},
		{name: "nested, another value", f: nested, item: Item{"meta": m(Item{"type": s("note")})}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := fillFixed(tt.item, []fixedAttribute{tt.f})
			if tt.wantErr {
				if !errors.Is(err, ErrAttributeMismatch) {
					t.Fatalf("got %v, want ErrAttributeMismatch", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got, ok := lookupPath(tt.item, tt.path)
			if !ok || !isAttrEqual(got, tt.want) {
				t.Fatalf("item holds %#v at %v, want %#v", got, tt.path, tt.want)
			}
		})
	}
	if err := fillFixed(Item{}, []fixedAttribute{{path: "meta..type", value: "x"}}); err == nil {
		t.Fatal("a path with an empty name: want an error")
	}
}

func TestCheckFixed(t *testing.T) {
	order := []fixedAttribute{{path: "meta.type", value: "order"}}
	if err := checkFixed(Item{"meta": m(Item{"type": s("order")})}, order); err != nil {
		t.Fatalf("matching item: %v", err)
	}
	for name, item := range map[string]Item{
		"missing":       {},
		"another value": {"meta": m(Item{"type": s("note")})},
		"not a map":     {"meta": s("order")},
	} {
		if err := checkFixed(item, order); !errors.Is(err, ErrAttributeMismatch) {
			t.Errorf("%s: got %v, want ErrAttributeMismatch", name, err)
		}
	}
	if err := checkFixed(Item{}, nil); err != nil {
		t.Fatalf("nothing fixed: %v", err)
	}
}

// putTyped puts e with the attribute "type" fixed to kind.
func putTyped(t *testing.T, db *Client, e *testEntity, kind string) {
	t.Helper()
	put := NewUnsafePut(clientTestTable, testKey(e.PK, e.SK), e).WithFixedAttribute("type", kind)
	if err := db.PutItem(context.Background(), put); err != nil {
		t.Fatalf("put %s: %v", e.PK, err)
	}
}

func TestFixedAttributeOnGet(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	putTyped(t, db, &testEntity{PK: "a", SK: "x", Name: "order"}, "order")
	putTyped(t, db, &testEntity{PK: "b", SK: "x", Name: "note"}, "note")

	got, err := db.Get(ctx, NewGet[testEntity](clientTestTable, testKey("a", "x")).WithFixedAttribute("type", "order"))
	if err != nil || got == nil || got.Name != "order" {
		t.Fatalf("matching item: got %+v, %v", got, err)
	}
	_, err = db.Get(ctx, NewGet[testEntity](clientTestTable, testKey("b", "x")).WithFixedAttribute("type", "order"))
	if !errors.Is(err, ErrAttributeMismatch) {
		t.Fatalf("item of another entity: got %v, want ErrAttributeMismatch", err)
	}
	// A projection that leaves out the fixed attribute still gets it checked.
	type testName struct {
		Name string `dynamodbav:"name"`
	}
	_, err = db.Get(ctx, NewGet[testEntity](clientTestTable, testKey("b", "x")).WithFixedAttribute("type", "order").Projection[testName]())
	if !errors.Is(err, ErrAttributeMismatch) {
		t.Fatalf("projected item of another entity: got %v, want ErrAttributeMismatch", err)
	}
}

func TestFixedAttributeOnPut(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	put := NewUnsafePut(clientTestTable, testKey("a", "x"), &testEntity{PK: "a", SK: "x"}).
		WithFixedAttribute("meta.type", "order")
	if err := db.PutItem(ctx, put); err != nil {
		t.Fatal(err)
	}
	item, err := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: testKey("a", "x")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := lookupPath(item, []string{"meta", "type"}); !isAttrEqual(got, s("order")) {
		t.Fatalf("meta.type = %#v, want \"order\"", got)
	}
}

func TestFixedAttributeOnQuery(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	putTyped(t, db, &testEntity{PK: "p", SK: "1", Name: "first"}, "order")
	putTyped(t, db, &testEntity{PK: "p", SK: "2", Name: "a note"}, "note")
	putTyped(t, db, &testEntity{PK: "p", SK: "3", Name: "second"}, "order")

	q := PartitionQueryOf[testEntity](clientTestTable, "p").WithFixedAttribute("type", "order")
	res, err := db.NewQuery(q).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := res.Items
	if len(got) != 2 || got[0].Name != "first" || got[1].Name != "second" {
		t.Fatalf("got %+v, want the two orders", got)
	}

	// A filter of the querier applies as well.
	res, err = db.NewQuery(q).Filter(expression.Name("name").Equal(expression.Value("second"))).QueryAll(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got = res.Items
	if len(got) != 1 || got[0].Name != "second" {
		t.Fatalf("got %+v, want the second order", got)
	}
}

func TestUpdateOfAMissingItem(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	key := testKey("a", "x")

	err := db.UpdateItem(ctx, NewUnsafeUpdate(clientTestTable, key).AddOp(SetFieldOp("name", "A")))
	if !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("got %v, want ErrItemNotFound", err)
	}
	if item, _ := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: key}); item != nil {
		t.Fatalf("the update created %v", item)
	}

	err = db.UpdateItem(ctx, NewUnsafeUpdate(clientTestTable, key).AddOp(SetFieldOp("name", "A")).WithAllowItemCreation())
	if err != nil {
		t.Fatalf("update with item creation: %v", err)
	}
	if item, _ := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: key}); item == nil {
		t.Fatal("the update with item creation created nothing")
	}
}

func TestUpdateWithAFixedAttribute(t *testing.T) {
	db := NewMemoryClient(clientTestTable)
	ctx := context.Background()
	putTyped(t, db, &testEntity{PK: "order", SK: "x"}, "order")
	putTyped(t, db, &testEntity{PK: "note", SK: "x"}, "note")
	update := func(pk string) *UnsafeUpdate {
		return NewUnsafeUpdate(clientTestTable, testKey(pk, "x")).
			AddOp(SetFieldOp("name", "updated")).
			WithFixedAttribute("type", "order")
	}

	if err := db.UpdateItem(ctx, update("order")); err != nil {
		t.Fatalf("own item: %v", err)
	}
	if err := db.UpdateItem(ctx, update("note")); !errors.Is(err, ErrAttributeMismatch) {
		t.Fatalf("item of another entity: got %v, want ErrAttributeMismatch", err)
	}
	if err := db.UpdateItem(ctx, update("note").WithAllowItemCreation()); !errors.Is(err, ErrAttributeMismatch) {
		t.Fatalf("item of another entity, creation allowed: got %v, want ErrAttributeMismatch", err)
	}
	if err := db.UpdateItem(ctx, update("new")); !errors.Is(err, ErrItemNotFound) {
		t.Fatalf("missing item: got %v, want ErrItemNotFound", err)
	}

	// A created item holds the fixed value.
	if err := db.UpdateItem(ctx, update("new").WithAllowItemCreation()); err != nil {
		t.Fatalf("missing item, creation allowed: %v", err)
	}
	item, err := db.GetItem(ctx, GetItemRequest{Table: clientTestTable, Key: testKey("new", "x")})
	if err != nil {
		t.Fatal(err)
	}
	if !isAttrEqual(item["type"], s("order")) {
		t.Fatalf("created item: type = %#v, want \"order\"", item["type"])
	}

	// A condition of the caller's that fails is not explained away.
	err = db.UpdateItem(ctx, update("order").WithCondition(expression.Name("name").Equal(expression.Value("other"))))
	if err == nil || errors.Is(err, ErrAttributeMismatch) || errors.Is(err, ErrItemNotFound) {
		t.Fatalf("failed condition of the caller's: got %v", err)
	}
	var failed *types.ConditionalCheckFailedException
	if !errors.As(err, &failed) {
		t.Fatalf("failed condition of the caller's: got %v, want ConditionalCheckFailedException", err)
	}

	// A nested path cannot be written by an update that may create the item.
	nested := NewUnsafeUpdate(clientTestTable, testKey("new", "x")).
		AddOp(SetFieldOp("name", "n")).WithFixedAttribute("meta.type", "order").WithAllowItemCreation()
	if _, err := nested.Build(); err == nil {
		t.Fatal("nested fixed attribute with item creation: want a build error")
	}
}

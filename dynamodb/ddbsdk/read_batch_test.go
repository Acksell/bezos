package ddbsdk

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var noBackoff = WithCustomBackoff(func(int) time.Duration { return 0 })

// throttlingClient sends back the first throttle keys of each table of a
// BatchGetItem request unprocessed, for the first rounds requests, and
// records the number of keys of each request.
type throttlingClient struct {
	ddbiface.ReadWriteClient
	throttle int
	rounds   int
	sizes    []int
}

func (c *throttlingClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	size := 0
	for _, ka := range in.RequestItems {
		size += len(ka.Keys)
	}
	c.sizes = append(c.sizes, size)
	if c.rounds == 0 {
		return c.ReadWriteClient.BatchGetItem(ctx, in, optFns...)
	}
	c.rounds--
	send := map[string]types.KeysAndAttributes{}
	held := map[string]types.KeysAndAttributes{}
	for name, ka := range in.RequestItems {
		n := min(c.throttle, len(ka.Keys))
		heldKA, sendKA := ka, ka
		heldKA.Keys, sendKA.Keys = ka.Keys[:n], ka.Keys[n:]
		held[name] = heldKA
		if len(sendKA.Keys) > 0 {
			send[name] = sendKA
		}
	}
	out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{}}
	if len(send) > 0 {
		res, err := c.ReadWriteClient.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: send}, optFns...)
		if err != nil {
			return nil, err
		}
		out.Responses = res.Responses
	}
	out.UnprocessedKeys = held
	return out, nil
}

func putUsers(t *testing.T, db *Client, n int) []GetDef[testEntity] {
	t.Helper()
	ctx := context.Background()
	w := db.NewWriteBatch(WithMaxRetries(n/25+1), noBackoff)
	var lookups []GetDef[testEntity]
	for i := range n {
		e := &testEntity{PK: fmt.Sprintf("user#%d", i), SK: "profile", Name: fmt.Sprintf("name %d", i)}
		w.AddAction(NewUnsafePut(getterTestTable, getterTestKey(e.PK, e.SK), e))
		lookups = append(lookups, NewGet[testEntity](getterTestTable, getterTestKey(e.PK, e.SK)))
	}
	if err := w.ExecAll(ctx); err != nil {
		t.Fatalf("seeding failed: %v", err)
	}
	return lookups
}

func TestGetItemsBatch_Missing(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 1)
	missing := NewGet[testEntity](getterTestTable, getterTestKey("user#404", "profile"))

	res, err := db.GetItemsBatch(context.Background(), lookups[0], missing)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if !res.Done() || len(res.Items) != 1 {
		t.Fatalf("got %d items, done %v; want 1, done", len(res.Items), res.Done())
	}
	if u, err := res.Get(lookups[0]); err != nil || u == nil || u.Name != "name 0" {
		t.Fatalf("found: got %+v, %v", u, err)
	}
	if u, err := res.Get(missing); err != nil || u != nil {
		t.Fatalf("missing: got %+v, %v; want nil", u, err)
	}
	if item, err := res.GetItem(missing); err != nil || item != nil {
		t.Fatalf("missing raw: got %v, %v; want nil", item, err)
	}
}

func TestGetItemsBatchResult_LookupNotInTheBatch(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 2)
	res, err := db.GetItemsBatch(context.Background(), lookups[0])
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if _, err := res.Get(lookups[1]); err == nil {
		t.Error("expected an error for a lookup that was not in the batch")
	}
	if _, err := res.GetItem(nil); err == nil {
		t.Error("expected an error for a nil lookup")
	}
	if _, err := (GetItemsBatchResult{}).Get(lookups[0]); err == nil {
		t.Error("expected an error from an empty result")
	}
}

func TestGetItemsBatchResult_GetDoesNotDependOnItems(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 3)
	res, err := db.GetItemsBatch(context.Background(), lookups[0], lookups[1], lookups[2])
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	slices.Reverse(res.Items)
	res.Items = res.Items[:1]
	for i, l := range lookups {
		if u, err := res.Get(l); err != nil || u == nil || u.Name != fmt.Sprintf("name %d", i) {
			t.Errorf("lookup %d: got %+v, %v", i, u, err)
		}
	}
}

var otherTable = table.TableDefinition{
	Name:           "other-table",
	KeyDefinitions: getterTestTable.KeyDefinitions,
}

func TestGetItemsBatch_TellsTablesApart(t *testing.T) {
	db := NewMemoryClient(getterTestTable, otherTable)
	ctx := context.Background()
	key := table.PrimaryKey{Definition: getterTestTable.KeyDefinitions, Values: table.PrimaryKeyValues{PartitionKey: "user#1", SortKey: "profile"}}
	for _, put := range []*Put{
		NewUnsafePut(getterTestTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in getter table"}),
		NewUnsafePut(otherTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in other table"}),
	} {
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatal(err)
		}
	}

	a := NewGet[testEntity](getterTestTable, key)
	b := NewGet[testEntity](otherTable, key)
	res, err := db.GetItemsBatch(ctx, a, b)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if got, err := res.Get(a); err != nil || got == nil || got.Name != "in getter table" {
		t.Errorf("a: got %+v, %v", got, err)
	}
	if got, err := res.Get(b); err != nil || got == nil || got.Name != "in other table" {
		t.Errorf("b: got %+v, %v", got, err)
	}
}

func TestGetItemsBatch_FeedsUnprocessedBack(t *testing.T) {
	rec := &throttlingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb, throttle: 2, rounds: 1}
	db := NewClient(rec)
	lookups := putUsers(t, db, 3)
	ctx := context.Background()

	res, err := db.GetItemsBatch(ctx, lookups[0], lookups[1], lookups[2])
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if res.Done() || len(res.Items) != 1 || len(res.Unprocessed) != 2 {
		t.Fatalf("got %d items, %d unprocessed; want 1, 2", len(res.Items), len(res.Unprocessed))
	}
	// A lookup is either read or unprocessed, and an unprocessed one is not
	// taken for an item that does not exist.
	read := 0
	for _, l := range lookups {
		u, err := res.Get(l)
		switch {
		case errors.Is(err, ErrUnprocessed):
		case err == nil && u != nil:
			read++
		default:
			t.Errorf("got %+v, %v; want a user or ErrUnprocessed", u, err)
		}
	}
	if read != 1 {
		t.Errorf("%d lookups read, want 1", read)
	}

	res2, err := db.GetItemsBatch(ctx, res.Unprocessed...)
	if err != nil || !res2.Done() || len(res2.Items) != 2 {
		t.Fatalf("again: got %d items, done %v, %v; want 2, done", len(res2.Items), res2.Done(), err)
	}
	for _, l := range res.Unprocessed {
		if item, err := res2.GetItem(l); err != nil || item == nil {
			t.Errorf("again: got %v, %v", item, err)
		}
	}
}

func TestGetItemsBatch_AtMost100(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := make([]Lookup, 101)
	for i := range lookups {
		lookups[i] = NewGet[testEntity](getterTestTable, getterTestKey(fmt.Sprint(i), "x"))
	}
	if _, err := db.GetItemsBatch(context.Background(), lookups[:100]...); err != nil {
		t.Fatalf("100 lookups: %v", err)
	}
	if _, err := db.GetItemsBatch(context.Background(), lookups...); err == nil {
		t.Fatal("expected an error for 101 lookups")
	}
}

func TestGetItemsBatch_TrimsMixedProjections(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	lookups := putUsers(t, db, 2)
	if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, getterTestKey("user#0", "profile"), &testEntity{PK: "user#0", SK: "profile", Name: "a", Email: "a@x"})); err != nil {
		t.Fatal(err)
	}
	raw := GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#0", "profile"), Projection: []string{"pk", "sk", "email"}}
	res, err := db.GetItemsBatch(ctx, raw, lookups[1])
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	projected, err := res.GetItem(raw)
	if err != nil || projected == nil {
		t.Fatalf("projected: got %v, %v", projected, err)
	}
	if _, ok := projected["name"]; ok {
		t.Errorf("the projected item holds name, asked for only by another lookup: %v", projected)
	}
	if _, ok := projected["email"]; !ok {
		t.Errorf("the projected item lacks email: %v", projected)
	}
	whole, err := res.GetItem(lookups[1])
	if err != nil || whole == nil {
		t.Fatalf("whole: got %v, %v", whole, err)
	}
	if _, ok := whole["name"]; !ok {
		t.Errorf("the whole item lacks name: %v", whole)
	}
}

type taggedEntity struct {
	PK   string   `dynamodbav:"pk"`
	SK   string   `dynamodbav:"sk"`
	Name string   `dynamodbav:"name"`
	Tags []string `dynamodbav:"tags"`
}

func (e *taggedEntity) IsValid() error { return nil }

func TestGetItemsBatch_TrimKeepsListIndexProjection(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	lookups := putUsers(t, db, 2)
	if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, getterTestKey("user#0", "profile"), &taggedEntity{PK: "user#0", SK: "profile", Name: "a", Tags: []string{"x", "y"}})); err != nil {
		t.Fatal(err)
	}
	raw := GetItemRequest{Table: getterTestTable, Key: getterTestKey("user#0", "profile"), Projection: []string{"tags[0]"}}
	res, err := db.GetItemsBatch(ctx, raw, lookups[1])
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	projected, err := res.GetItem(raw)
	if err != nil || projected == nil {
		t.Fatalf("projected: got %v, %v", projected, err)
	}
	if _, ok := projected["tags"]; !ok {
		t.Errorf("the projected item lacks tags: %v", projected)
	}
	if _, ok := projected["name"]; ok {
		t.Errorf("the projected item holds name, asked for only by another lookup: %v", projected)
	}
}

func TestGetItemsBatch_RawProjectionWithoutTheKey(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 2)
	a := GetItemRequest{Table: getterTestTable, Key: lookups[0].Key, Projection: []string{"name"}}
	b := GetItemRequest{Table: getterTestTable, Key: lookups[1].Key, Projection: []string{"name"}}
	res, err := db.GetItemsBatch(context.Background(), a, b)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	for _, l := range []Lookup{a, b} {
		item, err := res.GetItem(l)
		if err != nil || item == nil {
			t.Fatalf("got %v, %v; want the item", item, err)
		}
		if _, ok := item["email"]; ok {
			t.Error("expected email to be left out")
		}
		for _, name := range []string{"pk", "sk", "name"} {
			if _, ok := item[name]; !ok {
				t.Errorf("the item lacks %s: %v", name, item)
			}
		}
	}
}

func TestKeyValueOf(t *testing.T) {
	n := func(s string) types.AttributeValue { return &types.AttributeValueMemberN{Value: s} }
	// Each group holds one value written in several ways; the groups differ.
	groups := [][]types.AttributeValue{
		{n("100"), n("1e2"), n("1E+2"), n("100.0"), n("0100"), n("+100")},
		{n("1.5"), n("1.50"), n("15e-1"), n("0.15E1")},
		{n("0"), n("-0"), n("0.000"), n("0e5")},
		{n("-1.5"), n("-15e-1")},
		{n("15")},
		{n("9223372036854775807"), n("9223372036854775807.0")},
		{n("9223372036854775808")},
		{n("18446744073709551615")},
		{n("18446744073709551614")},
		{n("0.12345678901234567890123456789012345678")},
		{n("0.12345678901234567890123456789012345679")},
		{n("1e125")},
		{n("1e-130")},
		{&types.AttributeValueMemberS{Value: "user#1"}, &types.AttributeValueMemberB{Value: []byte("user#1")}},
		{&types.AttributeValueMemberS{Value: "USER#1"}},
		{&types.AttributeValueMemberB{Value: []byte{0, 255, 1}}},
		{&types.AttributeValueMemberB{Value: []byte{0, 255}}},
	}
	seen := map[keyValue]int{}
	for g, group := range groups {
		want, err := keyValueOf(group[0])
		if err != nil {
			t.Fatalf("group %d: %v", g, err)
		}
		if other, ok := seen[want]; ok {
			t.Errorf("groups %d and %d give the same value %+v", other, g, want)
		}
		seen[want] = g
		for _, av := range group[1:] {
			if got, err := keyValueOf(av); err != nil || got != want {
				t.Errorf("group %d: got %+v, %v; want %+v", g, got, err, want)
			}
		}
	}
	for _, av := range []types.AttributeValue{nil, n("abc"), &types.AttributeValueMemberBOOL{Value: true}} {
		if _, err := keyValueOf(av); err == nil {
			t.Errorf("%v: expected an error", av)
		}
	}
}

var numberTable = table.TableDefinition{
	Name: "number-table",
	KeyDefinitions: table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindN},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindB},
	},
}

type numberEntity struct {
	PK   float64 `dynamodbav:"pk"`
	SK   []byte  `dynamodbav:"sk"`
	Name string  `dynamodbav:"name"`
}

func (e *numberEntity) IsValid() error { return nil }

// exponentClient writes the number 100 of a key as 1E+2 in what BatchGetItem
// returns: the same number, in another form DynamoDB accepts.
type exponentClient struct {
	ddbiface.ReadWriteClient
}

func (c *exponentClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out, err := c.ReadWriteClient.BatchGetItem(ctx, in, optFns...)
	if err != nil {
		return nil, err
	}
	for _, items := range out.Responses {
		for _, item := range items {
			if pk, ok := item["pk"].(*types.AttributeValueMemberN); ok && pk.Value == "100" {
				item["pk"] = &types.AttributeValueMemberN{Value: "1E+2"}
			}
		}
	}
	return out, nil
}

func TestGetItemsBatch_NumberAndBinaryKeys(t *testing.T) {
	db := NewClient(&exponentClient{ReadWriteClient: NewMemoryClient(numberTable).awsddb})
	ctx := context.Background()
	key := func(pk any, sk []byte) table.PrimaryKey {
		return table.PrimaryKey{Definition: numberTable.KeyDefinitions, Values: table.PrimaryKeyValues{PartitionKey: pk, SortKey: sk}}
	}
	entities := []numberEntity{
		{PK: 100, SK: []byte{0, 1}, Name: "whole"},
		{PK: 100, SK: []byte{0, 2}, Name: "same number, other bytes"},
		{PK: 1.5, SK: []byte{0, 1}, Name: "decimal"},
		{PK: -0.001, SK: []byte{0, 1}, Name: "small"},
	}
	var lookups []GetDef[numberEntity]
	for _, e := range entities {
		if err := db.PutItem(ctx, NewUnsafePut(numberTable, key(e.PK, e.SK), &e)); err != nil {
			t.Fatal(err)
		}
		lookups = append(lookups, NewGet[numberEntity](numberTable, key(e.PK, e.SK)))
	}
	// The same key given as an int finds the item written with a float64.
	asInt := NewGet[numberEntity](numberTable, key(100, []byte{0, 1}))
	missing := NewGet[numberEntity](numberTable, key(1.25, []byte{0, 1}))

	res, err := db.GetItemsBatch(ctx, lookups[0], lookups[1], lookups[2], lookups[3], missing)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	for i, l := range lookups {
		if got, err := res.Get(l); err != nil || got == nil || got.Name != entities[i].Name {
			t.Errorf("%s: got %+v, %v", entities[i].Name, got, err)
		}
	}
	if got, err := res.Get(asInt); err != nil || got == nil || got.Name != "whole" {
		t.Errorf("as int: got %+v, %v", got, err)
	}
	if got, err := res.Get(missing); err != nil || got != nil {
		t.Errorf("missing: got %+v, %v; want nil", got, err)
	}
}

// strayClient adds to each BatchGetItem response an item that was not asked for.
type strayClient struct {
	ddbiface.ReadWriteClient
}

func (c *strayClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out, err := c.ReadWriteClient.BatchGetItem(ctx, in, optFns...)
	if err != nil {
		return nil, err
	}
	out.Responses[getterTestTable.Name] = append(out.Responses[getterTestTable.Name], getterTestKey("user#stray", "profile").DDB())
	return out, nil
}

func TestGetItemsBatch_ItemOfNoLookupIsAnError(t *testing.T) {
	db := NewClient(&strayClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb})
	lookups := putUsers(t, db, 1)
	if _, err := db.GetItemsBatch(context.Background(), lookups[0]); err == nil {
		t.Fatal("expected an error for an item that matches no lookup")
	}
}

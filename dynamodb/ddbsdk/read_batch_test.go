package ddbsdk

import (
	"context"
	"fmt"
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
	if !res.Done() || len(flat(res)) != 1 || fmt.Sprint(res.Missing) != "[1]" {
		t.Fatalf("got %d items, missing %v, done %v; want 1, [1], done", len(flat(res)), res.Missing, res.Done())
	}
	if u, err := missing.Decode(res.Items[1]); err != nil || u != nil {
		t.Fatalf("missing.Decode: got %+v, %v; want nil", u, err)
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
	if got, err := a.Decode(res.Items[0]); err != nil || got == nil || got.Name != "in getter table" {
		t.Errorf("a: got %+v, %v", got, err)
	}
	if got, err := b.Decode(res.Items[1]); err != nil || got == nil || got.Name != "in other table" {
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
	if len(res.Items) != 3 || len(res.Unprocessed) != 2 || len(res.Missing) != 0 {
		t.Fatalf("got %d items, %d unprocessed, %d missing; want 3, 2, 0", len(res.Items), len(res.Unprocessed), len(res.Missing))
	}
	res2, err := db.GetItemsBatch(ctx, res.Unprocessed...)
	if err != nil || !res2.Done() || len(flat(res2)) != 2 {
		t.Fatalf("again: got %d items, done %v, %v; want 2, done", len(flat(res2)), res2.Done(), err)
	}
}

func TestGetItemsBatch_AtMost100(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := make([]Lookup, 101)
	for i := range lookups {
		lookups[i] = NewGet[testEntity](getterTestTable, getterTestKey(fmt.Sprint(i), "x"))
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
	if _, ok := res.Items[0]["name"]; ok {
		t.Errorf("the projected item holds name, asked for only by another lookup: %v", res.Items[0])
	}
	if _, ok := res.Items[0]["email"]; !ok {
		t.Errorf("the projected item lacks email: %v", res.Items[0])
	}
	if _, ok := res.Items[1]["name"]; !ok {
		t.Errorf("the whole item lacks name: %v", res.Items[1])
	}
}

func TestCanonicalNumber(t *testing.T) {
	same := [][]string{
		{"100", "1e2", "1E2", "100.0", "0100", "+100", "0.1e3", "1000e-1"},
		{"1.5", "1.50", "0.15e1", "15e-1", "01.5"},
		{"0", "-0", "0.000", "0e5", "-0.0"},
		{"-1.5", "-1.50", "-15E-1"},
		{"15"},
		{"0.015"},
	}
	seen := map[string]int{}
	for g, group := range same {
		for _, n := range group {
			c := canonicalNumber(n)
			if c != canonicalNumber(group[0]) {
				t.Errorf("%s: got %s, want %s like %s", n, c, canonicalNumber(group[0]), group[0])
			}
			if prev, ok := seen[c]; ok && prev != g {
				t.Errorf("%s: %s is also the form of %v", n, c, same[prev])
			}
			seen[c] = g
		}
	}
}

func TestItemKey_NumbersInAnyForm(t *testing.T) {
	def := table.PrimaryKeyDefinition{
		PartitionKey: table.KeyDef{Name: "pk", Kind: table.KeyKindN},
		SortKey:      table.KeyDef{Name: "sk", Kind: table.KeyKindS},
	}
	key := func(n string) string {
		return itemKey("t", def, map[string]types.AttributeValue{"pk": &types.AttributeValueMemberN{Value: n}, "sk": &types.AttributeValueMemberS{Value: "x"}})
	}
	if key("1.50") != key("1.5") || key("1e2") != key("100") {
		t.Error("the same number in two forms gives two keys")
	}
	if key("15") == key("1.5") {
		t.Error("15 and 1.5 give the same key")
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
	if len(res.Missing) != 0 || res.Items[0] == nil || res.Items[1] == nil {
		t.Fatalf("got items %v, missing %v; want both found", res.Items, res.Missing)
	}
	if _, ok := res.Items[0]["email"]; ok {
		t.Error("expected email to be left out")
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

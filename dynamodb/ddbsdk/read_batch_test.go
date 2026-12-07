package ddbsdk

import (
	"context"
	"fmt"
	"slices"
	"strings"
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
	if !res.Done() || len(res.Items) != 1 || res.Items[0].Table != getterTestTable.Name {
		t.Fatalf("got %+v, done %v; want one item of %s, done", res.Items, res.Done(), getterTestTable.Name)
	}
	if u, err := lookups[0].Find(res.Items); err != nil || u == nil || u.Name != "name 0" {
		t.Fatalf("found: got %+v, %v", u, err)
	}
	if u, err := missing.Find(res.Items); err != nil || u != nil {
		t.Fatalf("missing: got %+v, %v; want nil", u, err)
	}
	if u, err := lookups[0].Find(nil); err != nil || u != nil {
		t.Fatalf("no items: got %+v, %v; want nil", u, err)
	}
}

var otherTable = table.TableDefinition{
	Name:           "other-table",
	KeyDefinitions: getterTestTable.KeyDefinitions,
}

func TestGetItemsBatch_TellsTablesApart(t *testing.T) {
	db := NewMemoryClient(getterTestTable, otherTable)
	ctx := context.Background()
	key := getterTestKey("user#1", "profile")
	onlyHere := getterTestKey("user#2", "profile")
	for _, put := range []*Put{
		NewUnsafePut(getterTestTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in getter table"}),
		NewUnsafePut(otherTable, key, &testEntity{PK: "user#1", SK: "profile", Name: "in other table"}),
		NewUnsafePut(getterTestTable, onlyHere, &testEntity{PK: "user#2", SK: "profile", Name: "only in getter table"}),
	} {
		if err := db.PutItem(ctx, put); err != nil {
			t.Fatal(err)
		}
	}

	a := NewGet[testEntity](getterTestTable, key)
	b := NewGet[testEntity](otherTable, key)
	c := NewGet[testEntity](getterTestTable, onlyHere)
	d := NewGet[testEntity](otherTable, onlyHere)
	res, err := db.GetItemsBatch(ctx, a, b, c, d)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if got, err := a.Find(res.Items); err != nil || got == nil || got.Name != "in getter table" {
		t.Errorf("a: got %+v, %v", got, err)
	}
	if got, err := b.Find(res.Items); err != nil || got == nil || got.Name != "in other table" {
		t.Errorf("b: got %+v, %v", got, err)
	}
	if got, err := c.Find(res.Items); err != nil || got == nil || got.Name != "only in getter table" {
		t.Errorf("c: got %+v, %v", got, err)
	}
	// The other table has no such item: the one of the first table, with
	// the same key, is not taken for it.
	if got, err := d.Find(res.Items); err != nil || got != nil {
		t.Errorf("d: got %+v, %v; want nil", got, err)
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
	// The unprocessed lookups are the caller's own.
	for _, l := range res.Unprocessed {
		if !slices.ContainsFunc(lookups, func(d GetDef[testEntity]) bool { return any(d.Key.Values) == any(l.(GetDef[testEntity]).Key.Values) }) {
			t.Errorf("unprocessed lookup %+v is not one of the lookups sent", l)
		}
	}

	items := res.Items
	for !res.Done() {
		if res, err = db.GetItemsBatch(ctx, res.Unprocessed...); err != nil {
			t.Fatalf("again: %v", err)
		}
		items = append(items, res.Items...)
	}
	if len(items) != 3 || len(rec.sizes) != 2 || rec.sizes[1] != 2 {
		t.Fatalf("got %d items in requests of %v keys; want 3 items, requests of 3 and 2 keys", len(items), rec.sizes)
	}
	for i, l := range lookups {
		if u, err := l.Find(items); err != nil || u == nil || u.Name != fmt.Sprintf("name %d", i) {
			t.Errorf("lookup %d: got %+v, %v", i, u, err)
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

type entityEmailOnly struct {
	PK    string `dynamodbav:"pk"`
	SK    string `dynamodbav:"sk"`
	Email string `dynamodbav:"email"`
}

func TestGetItemsBatch_MixedProjectionsReadTheUnion(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	ctx := context.Background()
	for _, e := range []*testEntity{
		{PK: "user#0", SK: "profile", Name: "a", Email: "a@x", Age: 1},
		{PK: "user#1", SK: "profile", Name: "b", Email: "b@x", Age: 2},
	} {
		if err := db.PutItem(ctx, NewUnsafePut(getterTestTable, getterTestKey(e.PK, e.SK), e)); err != nil {
			t.Fatal(err)
		}
	}
	email := NewGet[testEntity](getterTestTable, getterTestKey("user#0", "profile")).Projection[entityEmailOnly]()
	name := NewGet[testEntity](getterTestTable, getterTestKey("user#1", "profile")).Projection[entityName]()
	res, err := db.GetItemsBatch(ctx, email, name)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	// BatchGetItem takes one projection per table: each item holds what
	// either lookup asked for, and nothing else.
	if len(res.Items) != 2 {
		t.Fatalf("got %d items, want 2", len(res.Items))
	}
	for _, it := range res.Items {
		for _, attr := range []string{"pk", "sk", "name", "email"} {
			if _, ok := it.Item[attr]; !ok {
				t.Errorf("the item lacks %s: %v", attr, it.Item)
			}
		}
		if _, ok := it.Item["age"]; ok {
			t.Errorf("the item holds age, which no lookup asked for: %v", it.Item)
		}
	}
	if e, err := email.Find(res.Items); err != nil || e == nil || e.Email != "a@x" {
		t.Errorf("email: got %+v, %v", e, err)
	}
	if n, err := name.Find(res.Items); err != nil || n == nil || n.Name != "b" {
		t.Errorf("name: got %+v, %v", n, err)
	}
}

func TestGetItemsBatch_RawProjectionReadsWhatItAsksFor(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 2)
	a := GetItemRequest{Table: getterTestTable, Key: lookups[0].Key, Projection: []string{"name"}}
	b := GetItemRequest{Table: getterTestTable, Key: lookups[1].Key, Projection: []string{"name"}}
	res, err := db.GetItemsBatch(context.Background(), a, b)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	if len(res.Items) != 2 {
		t.Fatalf("got %d items, want 2", len(res.Items))
	}
	for _, it := range res.Items {
		if _, ok := it.Item["name"]; !ok || len(it.Item) != 1 {
			t.Errorf("got %v, want only name", it.Item)
		}
	}
	// Without its key attributes, an item is not found by its key.
	if u, err := lookups[0].Find(res.Items); err != nil || u != nil {
		t.Errorf("got %+v, %v; want nil", u, err)
	}
}

func TestFind_SkipsItemsOfOtherTablesAndWithoutTheKey(t *testing.T) {
	key := getterTestKey("user#1", "profile")
	lookup := NewGet[testEntity](getterTestTable, key)
	item := func(name string) map[string]types.AttributeValue {
		it := key.DDB()
		it["name"] = &types.AttributeValueMemberS{Value: name}
		return it
	}
	items := []TableItem{
		{Table: otherTable.Name, Item: item("other table")},
		{Table: getterTestTable.Name, Item: map[string]types.AttributeValue{"name": &types.AttributeValueMemberS{Value: "no key"}}},
		{Table: getterTestTable.Name, Item: nil},
		{Table: getterTestTable.Name, Item: getterTestKey("user#2", "profile").DDB()},
		{Table: getterTestTable.Name, Item: item("the one")},
	}
	if u, err := lookup.Find(items); err != nil || u == nil || u.Name != "the one" {
		t.Fatalf("got %+v, %v; want the one", u, err)
	}
	if u, err := lookup.Find(items[:4]); err != nil || u != nil {
		t.Fatalf("got %+v, %v; want nil", u, err)
	}
}

func TestComparableKeyValueOf(t *testing.T) {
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
	seen := map[comparableKeyValue]int{}
	for g, group := range groups {
		want, err := comparableKeyValueOf(group[0])
		if err != nil {
			t.Fatalf("group %d: %v", g, err)
		}
		if other, ok := seen[want]; ok {
			t.Errorf("groups %d and %d give the same value %+v", other, g, want)
		}
		seen[want] = g
		for _, av := range group[1:] {
			if got, err := comparableKeyValueOf(av); err != nil || got != want {
				t.Errorf("group %d: got %+v, %v; want %+v", g, got, err, want)
			}
		}
	}
	for _, av := range []types.AttributeValue{nil, n("abc"), &types.AttributeValueMemberBOOL{Value: true}} {
		if _, err := comparableKeyValueOf(av); err == nil {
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
		if got, err := l.Find(res.Items); err != nil || got == nil || got.Name != entities[i].Name {
			t.Errorf("%s: got %+v, %v", entities[i].Name, got, err)
		}
	}
	if got, err := asInt.Find(res.Items); err != nil || got == nil || got.Name != "whole" {
		t.Errorf("as int: got %+v, %v", got, err)
	}
	if got, err := missing.Find(res.Items); err != nil || got != nil {
		t.Errorf("missing: got %+v, %v; want nil", got, err)
	}
}

// strayClient reports as unprocessed a key that was not asked for.
type strayClient struct {
	ddbiface.ReadWriteClient
}

func (c *strayClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out, err := c.ReadWriteClient.BatchGetItem(ctx, in, optFns...)
	if err != nil {
		return nil, err
	}
	out.UnprocessedKeys = map[string]types.KeysAndAttributes{
		getterTestTable.Name: {Keys: []map[string]types.AttributeValue{getterTestKey("user#stray", "profile").DDB()}},
	}
	return out, nil
}

func TestGetItemsBatch_UnprocessedKeyOfNoLookupIsAnError(t *testing.T) {
	db := NewClient(&strayClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb})
	lookups := putUsers(t, db, 1)
	if _, err := db.GetItemsBatch(context.Background(), lookups[0]); err == nil {
		t.Fatal("expected an error for an unprocessed key that matches no lookup")
	}
}

func TestDecodeMany(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	users := putUsers(t, db, 3)
	lookups := []Lookup{NewGet[testEntity](getterTestTable, getterTestKey("user#404", "profile"))}
	for _, u := range users {
		lookups = append(lookups, u)
	}

	res, err := db.GetItemsBatch(context.Background(), lookups...)
	if err != nil {
		t.Fatalf("GetItemsBatch: %v", err)
	}
	got, err := DecodeMany[testEntity](res.Items)
	if err != nil || len(got) != 3 {
		t.Fatalf("got %+v, %v; want the three users that exist", got, err)
	}
	// One user per item, in the order of the items.
	for i, u := range got {
		if want := res.Items[i].Item["pk"].(*types.AttributeValueMemberS).Value; u.PK != want || u.Name == "" {
			t.Fatalf("user %d: got %+v, want the user %s", i, u, want)
		}
	}

	if got, err := DecodeMany[testEntity](nil); err != nil || len(got) != 0 {
		t.Fatalf("no items: got %+v, %v; want none", got, err)
	}
}

func TestDecodeMany_TagKey(t *testing.T) {
	items := []TableItem{{Table: "t", Item: map[string]types.AttributeValue{"name": &types.AttributeValueMemberS{Value: "a"}}}}
	type named struct {
		Name string `json:"name"`
	}
	got, err := DecodeMany[named](items, TagKey("json"))
	if err != nil || len(got) != 1 || got[0].Name != "a" {
		t.Fatalf("got %+v, %v; want one item named a", got, err)
	}
}

func TestDecodeMany_ItemThatDoesNotDecodeIsAnError(t *testing.T) {
	items := []TableItem{
		{Table: "t", Item: map[string]types.AttributeValue{"name": &types.AttributeValueMemberS{Value: "a"}}},
		{Table: "t", Item: map[string]types.AttributeValue{"name": &types.AttributeValueMemberBOOL{Value: true}}},
	}
	got, err := DecodeMany[testEntity](items)
	if err == nil || !strings.Contains(err.Error(), "item 1, of table t") {
		t.Fatalf("got %+v, %v; want an error that names item 1 of table t", got, err)
	}
}

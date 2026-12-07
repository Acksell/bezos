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

func TestReadBatch_ReadsMoreThan100InChunks(t *testing.T) {
	rec := &throttlingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb}
	db := NewClient(rec)
	lookups := putUsers(t, db, 250)

	batch := db.NewReadBatch(WithMaxRetries(1))
	for _, l := range lookups {
		batch.Add(l)
	}
	res, err := batch.ExecAll(context.Background())
	if err != nil {
		t.Fatalf("ExecAll: %v", err)
	}
	if fmt.Sprint(rec.sizes) != "[100 100 50]" {
		t.Errorf("request sizes: got %v, want [100 100 50]", rec.sizes)
	}
	if !res.Done() || len(res.Items) != 250 || len(res.Missing) != 0 {
		t.Errorf("got Unprocessed %d, items %d, missing %d; want 0, 250, 0", len(res.Unprocessed), len(res.Items), len(res.Missing))
	}
	for i, l := range lookups {
		u, err := l.Decode(res.Items[i])
		if err != nil || u == nil || u.Name != fmt.Sprintf("name %d", i) {
			t.Fatalf("lookup %d: got %+v, %v", i, u, err)
		}
	}
}

func TestReadBatch_RetriesUnprocessedKeys(t *testing.T) {
	rec := &throttlingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb, throttle: 3, rounds: 2}
	db := NewClient(rec)
	lookups := putUsers(t, db, 5)

	batch := db.NewReadBatch(WithMaxRetries(5), noBackoff)
	for _, l := range lookups {
		batch.Add(l)
	}
	res, err := batch.ExecAll(context.Background())
	if err != nil {
		t.Fatalf("ExecAll: %v", err)
	}
	if fmt.Sprint(rec.sizes) != "[5 3 3]" {
		t.Errorf("got request sizes %v, want [5 3 3]", rec.sizes)
	}
	for i, l := range lookups {
		if u, err := l.Decode(res.Items[i]); err != nil || u == nil || u.Name != fmt.Sprintf("name %d", i) {
			t.Fatalf("lookup %d: got %+v, %v", i, u, err)
		}
	}
}

func TestReadBatch_ExecChunkLeavesUnprocessedKeys(t *testing.T) {
	rec := &throttlingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb, throttle: 2, rounds: 1}
	db := NewClient(rec)
	lookups := putUsers(t, db, 3)

	batch := db.NewReadBatch()
	for _, l := range lookups {
		batch.Add(l)
	}
	res, err := batch.ExecChunk(context.Background())
	if err != nil {
		t.Fatalf("ExecChunk: %v", err)
	}
	if res.Done() || len(res.Unprocessed) != 2 || len(flat(res)) != 1 || len(res.Missing) != 0 {
		t.Fatalf("got %d unprocessed, %d items, %d missing; want 2, 1, 0", len(res.Unprocessed), len(flat(res)), len(res.Missing))
	}
	res, err = batch.ExecChunk(context.Background())
	if err != nil || !res.Done() || len(flat(res)) != 3 {
		t.Fatalf("second chunk: got %d items, done %v, %v; want all 3", len(flat(res)), res.Done(), err)
	}
}

func TestReadBatch_MaxRetriesExceeded(t *testing.T) {
	rec := &throttlingClient{ReadWriteClient: NewMemoryClient(getterTestTable).awsddb, throttle: 100, rounds: 100}
	db := NewClient(rec)
	lookups := putUsers(t, db, 2)

	batch := db.NewReadBatch(WithMaxRetries(3), noBackoff)
	batch.Add(lookups[0], lookups[1])
	res, err := batch.ExecAll(context.Background())
	if err == nil {
		t.Fatal("expected an error after 3 retries")
	}
	if len(res.Unprocessed) != 2 || len(rec.sizes) != 3 {
		t.Errorf("got %d unprocessed after %d requests, want 2 after 3", len(res.Unprocessed), len(rec.sizes))
	}
}

func TestReadBatch_NeedsALimit(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	batch := db.NewReadBatch()
	batch.Add(NewGet[testEntity](getterTestTable, getterTestKey("a", "b")))
	if _, err := batch.ExecAll(context.Background()); err == nil {
		t.Fatal("expected an error without WithMaxRetries or WithTimeout")
	}
}

func TestReadBatch_Missing(t *testing.T) {
	db := NewMemoryClient(getterTestTable)
	lookups := putUsers(t, db, 1)
	missing := NewGet[testEntity](getterTestTable, getterTestKey("user#404", "profile"))

	batch := db.NewReadBatch(WithMaxRetries(1))
	batch.Add(lookups[0], missing)
	res, err := batch.ExecAll(context.Background())
	if err != nil {
		t.Fatalf("ExecAll: %v", err)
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

func TestReadBatch_TellsTablesApart(t *testing.T) {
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
	batch := db.NewReadBatch(WithMaxRetries(1))
	batch.Add(a, b)
	res, err := batch.ExecAll(ctx)
	if err != nil {
		t.Fatalf("ExecAll: %v", err)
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

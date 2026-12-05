package conformance

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// client is the part of the DynamoDB API the cases use. Both the store and
// the AWS SDK's *dynamodb.Client implement it.
type client interface {
	BatchGetItem(ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error)
	BatchWriteItem(ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
	DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error)
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	TransactGetItems(ctx context.Context, params *dynamodb.TransactGetItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error)
	TransactWriteItems(ctx context.Context, params *dynamodb.TransactWriteItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
	Query(ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error)
	Scan(ctx context.Context, params *dynamodb.ScanInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error)
	UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)

	CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error)
	DeleteTable(ctx context.Context, params *dynamodb.DeleteTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error)
	DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error)
}

// target is one implementation of DynamoDB to run the cases against.
type target struct {
	client client
	// eventual is true when index reads may lag behind writes, as they do
	// in real DynamoDB. Index assertions then poll instead of reading once.
	eventual bool
	// knownGaps maps "Group/case" to the reason the target fails that case.
	knownGaps map[string]string
}

// testCase is one behaviour, phrased as a claim about DynamoDB.
type testCase struct {
	name string
	run  func(t *testing.T, e *env)
}

type group struct {
	name  string
	cases []testCase
}

var groups = []group{
	{"Items", itemCases},
	{"Condition", conditionCases},
	{"Query", queryCases},
	{"Index", indexCases},
	{"Scan", scanCases},
	{"Transactions", transactionCases},
	{"Errors", errorCases},
}

// runAll runs every case against the target.
func runAll(t *testing.T, tgt target) {
	e := newEnv(t, tgt)
	runGaps := os.Getenv("BEZOS_CONFORMANCE_KNOWN_GAPS") == "run"

	seen := map[string]bool{}
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) {
			for _, c := range g.cases {
				id := g.name + "/" + c.name
				seen[id] = true
				t.Run(c.name, func(t *testing.T) {
					if reason, ok := tgt.knownGaps[id]; ok && !runGaps {
						t.Skipf("known gap: %s", reason)
					}
					t.Parallel()
					c.run(t, e)
				})
			}
		})
	}
	for id := range tgt.knownGaps {
		if !seen[id] {
			t.Errorf("known gap %q does not name a case", id)
		}
	}
}

// Shared tables. Cases keep out of each other's way by using their own
// partition key, see env.pk.
const (
	// tableMain has string keys pk and sk, and two indexes: gsi1 on
	// (gsi1pk, gsi1sk) and gsi2 on gsi2pk alone.
	tableMain = "main"
	// tableNumeric has a string partition key pk and a number sort key sk.
	tableNumeric = "numeric"
	// tableSimple has only a string partition key pk.
	tableSimple = "simple"
	// tableBinary has a string partition key pk and a binary sort key sk.
	tableBinary = "binary"
)

func tableInputs() map[string]*dynamodb.CreateTableInput {
	attr := func(name string, typ types.ScalarAttributeType) types.AttributeDefinition {
		return types.AttributeDefinition{AttributeName: aws.String(name), AttributeType: typ}
	}
	key := func(name string, typ types.KeyType) types.KeySchemaElement {
		return types.KeySchemaElement{AttributeName: aws.String(name), KeyType: typ}
	}
	all := &types.Projection{ProjectionType: types.ProjectionTypeAll}
	return map[string]*dynamodb.CreateTableInput{
		tableMain: {
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				attr("pk", types.ScalarAttributeTypeS),
				attr("sk", types.ScalarAttributeTypeS),
				attr("gsi1pk", types.ScalarAttributeTypeS),
				attr("gsi1sk", types.ScalarAttributeTypeS),
				attr("gsi2pk", types.ScalarAttributeTypeS),
			},
			KeySchema: []types.KeySchemaElement{key("pk", types.KeyTypeHash), key("sk", types.KeyTypeRange)},
			GlobalSecondaryIndexes: []types.GlobalSecondaryIndex{
				{
					IndexName:  aws.String("gsi1"),
					KeySchema:  []types.KeySchemaElement{key("gsi1pk", types.KeyTypeHash), key("gsi1sk", types.KeyTypeRange)},
					Projection: all,
				},
				{
					IndexName:  aws.String("gsi2"),
					KeySchema:  []types.KeySchemaElement{key("gsi2pk", types.KeyTypeHash)},
					Projection: all,
				},
			},
		},
		tableNumeric: {
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				attr("pk", types.ScalarAttributeTypeS),
				attr("sk", types.ScalarAttributeTypeN),
			},
			KeySchema: []types.KeySchemaElement{key("pk", types.KeyTypeHash), key("sk", types.KeyTypeRange)},
		},
		tableSimple: {
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				attr("pk", types.ScalarAttributeTypeS),
			},
			KeySchema: []types.KeySchemaElement{key("pk", types.KeyTypeHash)},
		},
		tableBinary: {
			BillingMode: types.BillingModePayPerRequest,
			AttributeDefinitions: []types.AttributeDefinition{
				attr("pk", types.ScalarAttributeTypeS),
				attr("sk", types.ScalarAttributeTypeB),
			},
			KeySchema: []types.KeySchemaElement{key("pk", types.KeyTypeHash), key("sk", types.KeyTypeRange)},
		},
	}
}

// env is what a case gets: the client, and the names of this run's tables.
type env struct {
	db       client
	eventual bool
	runID    string
	tables   map[string]string
}

func newEnv(t *testing.T, tgt target) *env {
	t.Helper()
	var b [4]byte
	_, err := rand.Read(b[:])
	require.NoError(t, err)
	e := &env{
		db:       tgt.client,
		eventual: tgt.eventual,
		runID:    hex.EncodeToString(b[:]),
		tables:   map[string]string{},
	}
	for kind, input := range tableInputs() {
		e.tables[kind] = e.createTable(t, kind, input)
	}
	for _, name := range e.tables {
		e.waitActive(t, name)
	}
	return e
}

// createTable creates a table named after this run and registers its
// deletion. It does not wait for the table to become active.
func (e *env) createTable(t *testing.T, kind string, input *dynamodb.CreateTableInput) string {
	t.Helper()
	name := fmt.Sprintf("bezos-conformance-%s-%s", e.runID, kind)
	in := *input
	in.TableName = aws.String(name)
	_, err := e.db.CreateTable(ctx(t), &in)
	require.NoError(t, err, "create table %s", name)
	t.Cleanup(func() {
		// The test's context is already cancelled during cleanup.
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := e.db.DeleteTable(c, &dynamodb.DeleteTableInput{TableName: aws.String(name)}); err != nil {
			t.Logf("delete table %s: %v", name, err)
		}
	})
	return name
}

func (e *env) waitActive(t *testing.T, name string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Minute)
	for {
		out, err := e.db.DescribeTable(ctx(t), &dynamodb.DescribeTableInput{TableName: aws.String(name)})
		require.NoError(t, err, "describe table %s", name)
		active := out.Table.TableStatus == types.TableStatusActive
		for _, gsi := range out.Table.GlobalSecondaryIndexes {
			active = active && gsi.IndexStatus == types.IndexStatusActive
		}
		if active {
			return
		}
		require.True(t, time.Now().Before(deadline), "table %s did not become active", name)
		time.Sleep(time.Second)
	}
}

// newTable creates a table that belongs to one case, for cases that read
// the whole table.
func (e *env) newTable(t *testing.T, kind string) *string {
	t.Helper()
	input, ok := tableInputs()[kind]
	require.True(t, ok, "unknown table kind %q", kind)
	name := e.createTable(t, kind+"-"+caseID(t), input)
	e.waitActive(t, name)
	return aws.String(name)
}

// table returns the name of a shared table.
func (e *env) table(kind string) *string {
	name, ok := e.tables[kind]
	if !ok {
		panic("unknown table kind " + kind)
	}
	return aws.String(name)
}

// pk returns a partition key value that only the calling case uses, so that
// cases sharing a table cannot see each other's items. Suffixes give a case
// more than one partition.
func (e *env) pk(t *testing.T, suffix ...string) string {
	return strings.Join(append([]string{t.Name()}, suffix...), "#")
}

// caseID is a short name for the calling case that is valid in a table name.
func caseID(t *testing.T) string {
	name := t.Name()
	if i := strings.LastIndex(name, "/"); i >= 0 {
		name = name[i+1:]
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
			return r
		}
		return '-'
	}, name)
}

// eventually runs check until it stops reporting a problem. Against a
// target with consistent indexes it runs check exactly once.
func (e *env) eventually(t *testing.T, check func() error) {
	t.Helper()
	if !e.eventual {
		require.NoError(t, check())
		return
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			require.NoError(t, err, "still failing after 30s")
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func ctx(t *testing.T) context.Context {
	return t.Context()
}

// Attribute value shorthands.

type item = map[string]types.AttributeValue

func S(v string) types.AttributeValue     { return &types.AttributeValueMemberS{Value: v} }
func N(v string) types.AttributeValue     { return &types.AttributeValueMemberN{Value: v} }
func B(v ...byte) types.AttributeValue    { return &types.AttributeValueMemberB{Value: v} }
func BOOL(v bool) types.AttributeValue    { return &types.AttributeValueMemberBOOL{Value: v} }
func NULL() types.AttributeValue          { return &types.AttributeValueMemberNULL{Value: true} }
func SS(v ...string) types.AttributeValue { return &types.AttributeValueMemberSS{Value: v} }
func NS(v ...string) types.AttributeValue { return &types.AttributeValueMemberNS{Value: v} }
func BS(v ...[]byte) types.AttributeValue { return &types.AttributeValueMemberBS{Value: v} }
func L(v ...types.AttributeValue) types.AttributeValue {
	return &types.AttributeValueMemberL{Value: v}
}
func M(v item) types.AttributeValue { return &types.AttributeValueMemberM{Value: v} }

// merge returns the union of the given items; later items win.
func merge(items ...item) item {
	out := item{}
	for _, it := range items {
		for k, v := range it {
			out[k] = v
		}
	}
	return out
}

// render writes an attribute value in a canonical text form, so that values
// can be compared and diffed. Set members are sorted, because DynamoDB does
// not keep the order of a set.
func render(av types.AttributeValue) string {
	var b strings.Builder
	renderTo(&b, av)
	return b.String()
}

func renderTo(b *strings.Builder, av types.AttributeValue) {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		fmt.Fprintf(b, "S(%q)", v.Value)
	case *types.AttributeValueMemberN:
		fmt.Fprintf(b, "N(%s)", v.Value)
	case *types.AttributeValueMemberB:
		fmt.Fprintf(b, "B(%x)", v.Value)
	case *types.AttributeValueMemberBOOL:
		fmt.Fprintf(b, "BOOL(%t)", v.Value)
	case *types.AttributeValueMemberNULL:
		b.WriteString("NULL")
	case *types.AttributeValueMemberSS:
		s := append([]string(nil), v.Value...)
		sort.Strings(s)
		fmt.Fprintf(b, "SS%q", s)
	case *types.AttributeValueMemberNS:
		s := append([]string(nil), v.Value...)
		sort.Strings(s)
		fmt.Fprintf(b, "NS%v", s)
	case *types.AttributeValueMemberBS:
		s := append([][]byte(nil), v.Value...)
		sort.Slice(s, func(i, j int) bool { return bytes.Compare(s[i], s[j]) < 0 })
		fmt.Fprintf(b, "BS%x", s)
	case *types.AttributeValueMemberL:
		b.WriteString("L[")
		for i, elem := range v.Value {
			if i > 0 {
				b.WriteString(", ")
			}
			renderTo(b, elem)
		}
		b.WriteString("]")
	case *types.AttributeValueMemberM:
		b.WriteString(renderItem(v.Value))
	case nil:
		b.WriteString("<nil>")
	default:
		fmt.Fprintf(b, "<%T>", av)
	}
}

func renderItem(it item) string {
	if it == nil {
		return "<no item>"
	}
	keys := make([]string, 0, len(it))
	for k := range it {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("{")
	for i, k := range keys {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(k)
		b.WriteString(": ")
		renderTo(&b, it[k])
	}
	b.WriteString("}")
	return b.String()
}

func requireItem(t *testing.T, want, got item, msg ...any) {
	t.Helper()
	require.Equal(t, renderItem(want), renderItem(got), msg...)
}

// strs returns the string attribute name of every item, in order.
func strs(items []item, name string) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		switch v := it[name].(type) {
		case *types.AttributeValueMemberS:
			out = append(out, v.Value)
		case *types.AttributeValueMemberN:
			out = append(out, v.Value)
		default:
			out = append(out, render(v))
		}
	}
	return out
}

func sorted(s []string) []string {
	out := append([]string{}, s...)
	sort.Strings(out)
	return out
}

func keyNames(key item) []string {
	names := make([]string, 0, len(key))
	for k := range key {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// Error codes, as reported by smithy.APIError.ErrorCode.
const (
	codeValidation        = "ValidationException"
	codeConditionalFailed = "ConditionalCheckFailedException"
	codeResourceNotFound  = "ResourceNotFoundException"
	codeTransactionCancel = "TransactionCanceledException"
)

// requireErrCode asserts that err is an AWS API error with the given code.
// Cases compare codes and never message text.
func requireErrCode(t *testing.T, err error, code string) {
	t.Helper()
	require.Error(t, err, "expected %s", code)
	var apiErr smithy.APIError
	require.Truef(t, errors.As(err, &apiErr), "expected an AWS API error with code %s, got %T: %v", code, err, err)
	require.Equal(t, code, apiErr.ErrorCode(), "error: %v", err)
}

// Small request helpers. They fail the case on any error.

func (e *env) put(t *testing.T, table *string, it item) {
	t.Helper()
	_, err := e.db.PutItem(ctx(t), &dynamodb.PutItemInput{TableName: table, Item: it})
	require.NoError(t, err, "put %s", renderItem(it))
}

func (e *env) get(t *testing.T, table *string, key item) item {
	t.Helper()
	out, err := e.db.GetItem(ctx(t), &dynamodb.GetItemInput{TableName: table, Key: key, ConsistentRead: aws.Bool(true)})
	require.NoError(t, err, "get %s", renderItem(key))
	return out.Item
}

// queryAll follows LastEvaluatedKey until the query is exhausted.
func (e *env) queryAll(t *testing.T, in *dynamodb.QueryInput) []item {
	t.Helper()
	var items []item
	q := *in
	for page := 0; ; page++ {
		require.Less(t, page, 100, "query did not finish in 100 pages")
		out, err := e.db.Query(ctx(t), &q)
		require.NoError(t, err)
		items = append(items, out.Items...)
		if len(out.LastEvaluatedKey) == 0 {
			return items
		}
		q.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

func errorf(format string, args ...any) error {
	return fmt.Errorf(format, args...)
}

package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/acksell/bezos/dynamodb/ddbcli"
	"github.com/acksell/bezos/dynamodb/ddbstore"
	"github.com/acksell/bezos/dynamodb/ddbui"
	"github.com/acksell/bezos/dynamodb/schema"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSchema returns a schema matching the example entities (Order, User)
// used across integration tests.
var testSchema = schema.Schema{
	Tables: []schema.Table{
		{
			Name:         "orders",
			PartitionKey: schema.KeyDef{Name: "pk", Kind: "S"},
			SortKey:      &schema.KeyDef{Name: "sk", Kind: "S"},
			Entities: []schema.Entity{
				{
					Type:                "Order",
					PartitionKeyPattern: "TENANT#{tenantID}",
					SortKeyPattern:      "ORDER#{orderID}",
					Fields: []schema.Field{
						{Name: "TenantID", Tag: "tenantID", Type: "string"},
						{Name: "OrderID", Tag: "orderID", Type: "string"},
						{Name: "Amount", Tag: "amount", Type: "int"},
					},
				},
			},
		},
		{
			Name:         "users",
			PartitionKey: schema.KeyDef{Name: "pk", Kind: "S"},
			SortKey:      &schema.KeyDef{Name: "sk", Kind: "S"},
			GSIs: []schema.GSI{
				{
					Name:         "GSI1",
					PartitionKey: schema.KeyDef{Name: "gsi1pk", Kind: "S"},
					SortKey:      &schema.KeyDef{Name: "gsi1sk", Kind: "S"},
				},
			},
			Entities: []schema.Entity{
				{
					Type:                "User",
					PartitionKeyPattern: "USER#{id}",
					SortKeyPattern:      "PROFILE",
					Fields: []schema.Field{
						{Name: "UserID", Tag: "id", Type: "string"},
						{Name: "Email", Tag: "email", Type: "string"},
						{Name: "Name", Tag: "name", Type: "string"},
					},
					GSIMappings: []schema.GSIMapping{
						{
							GSI:              "GSI1",
							PartitionPattern: "EMAIL#{email}",
							SortPattern:      "USER#{id}",
						},
					},
				},
			},
		},
	},
}

func newTestStoreFromSchema(t *testing.T, schemas ...schema.Schema) *ddbstore.Store {
	t.Helper()
	defs := ddbui.TableDefinitionsFromSchemas(schemas...)
	store, err := ddbstore.New(ddbstore.StoreOptions{InMemory: true}, defs...)
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	return store
}

func seedOrders(t *testing.T, store *ddbstore.Store) {
	t.Helper()
	ctx := context.Background()
	orders := []map[string]types.AttributeValue{
		{
			"pk":       &types.AttributeValueMemberS{Value: "TENANT#t1"},
			"sk":       &types.AttributeValueMemberS{Value: "ORDER#001"},
			"tenantID": &types.AttributeValueMemberS{Value: "t1"},
			"orderID":  &types.AttributeValueMemberS{Value: "001"},
			"amount":   &types.AttributeValueMemberN{Value: "100"},
		},
		{
			"pk":       &types.AttributeValueMemberS{Value: "TENANT#t1"},
			"sk":       &types.AttributeValueMemberS{Value: "ORDER#002"},
			"tenantID": &types.AttributeValueMemberS{Value: "t1"},
			"orderID":  &types.AttributeValueMemberS{Value: "002"},
			"amount":   &types.AttributeValueMemberN{Value: "200"},
		},
		{
			"pk":       &types.AttributeValueMemberS{Value: "TENANT#t1"},
			"sk":       &types.AttributeValueMemberS{Value: "ORDER#003"},
			"tenantID": &types.AttributeValueMemberS{Value: "t1"},
			"orderID":  &types.AttributeValueMemberS{Value: "003"},
			"amount":   &types.AttributeValueMemberN{Value: "300"},
		},
		{
			"pk":       &types.AttributeValueMemberS{Value: "TENANT#t2"},
			"sk":       &types.AttributeValueMemberS{Value: "ORDER#001"},
			"tenantID": &types.AttributeValueMemberS{Value: "t2"},
			"orderID":  &types.AttributeValueMemberS{Value: "001"},
			"amount":   &types.AttributeValueMemberN{Value: "50"},
		},
	}
	for _, item := range orders {
		tableName := "orders"
		_, err := store.PutItem(ctx, &dynamodb.PutItemInput{TableName: &tableName, Item: item})
		require.NoError(t, err)
	}
}

func seedUsers(t *testing.T, store *ddbstore.Store) {
	t.Helper()
	ctx := context.Background()
	users := []map[string]types.AttributeValue{
		{
			"pk":     &types.AttributeValueMemberS{Value: "USER#alice"},
			"sk":     &types.AttributeValueMemberS{Value: "PROFILE"},
			"id":     &types.AttributeValueMemberS{Value: "alice"},
			"email":  &types.AttributeValueMemberS{Value: "alice@example.com"},
			"name":   &types.AttributeValueMemberS{Value: "Alice"},
			"gsi1pk": &types.AttributeValueMemberS{Value: "EMAIL#alice@example.com"},
			"gsi1sk": &types.AttributeValueMemberS{Value: "USER#alice"},
		},
		{
			"pk":     &types.AttributeValueMemberS{Value: "USER#bob"},
			"sk":     &types.AttributeValueMemberS{Value: "PROFILE"},
			"id":     &types.AttributeValueMemberS{Value: "bob"},
			"email":  &types.AttributeValueMemberS{Value: "bob@example.com"},
			"name":   &types.AttributeValueMemberS{Value: "Bob"},
			"gsi1pk": &types.AttributeValueMemberS{Value: "EMAIL#bob@example.com"},
			"gsi1sk": &types.AttributeValueMemberS{Value: "USER#bob"},
		},
	}
	for _, item := range users {
		tableName := "users"
		_, err := store.PutItem(ctx, &dynamodb.PutItemInput{TableName: &tableName, Item: item})
		require.NoError(t, err)
	}
}

// --- Unit tests for parseSkCondition ---

func TestParseSkCondition(t *testing.T) {
	tests := []struct {
		input   string
		field   string
		op      string
		value   string
		isPlain bool
	}{
		{"orderID=001", "orderID", "=", "001", true},
		{"orderID.begins_with=00", "orderID", "begins_with", "00", false},
		{"orderID.gte=002", "orderID", "gte", "002", false},
		{"orderID.gt=002", "orderID", "gt", "002", false},
		{"orderID.lte=002", "orderID", "lte", "002", false},
		{"orderID.lt=002", "orderID", "lt", "002", false},
		{"orderID.start=001", "orderID", "start", "001", false},
		{"orderID.end=003", "orderID", "end", "003", false},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			field, cond, isPlain := parseSkCondition(tt.input)
			require.NotNil(t, cond, "expected condition for %q", tt.input)
			assert.Equal(t, tt.field, field)
			assert.Equal(t, tt.op, cond.op)
			assert.Equal(t, tt.value, cond.value)
			assert.Equal(t, tt.isPlain, isPlain)
		})
	}
}

// --- Integration tests: get ---

func TestIntegration_GetItem(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedUsers(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "User")
	require.True(t, ok)

	key, err := buildEntityKey(match, map[string]string{"id": "alice"})
	require.NoError(t, err)

	out, err := store.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &match.Table.Name,
		Key:       key,
	})
	require.NoError(t, err)
	require.NotNil(t, out.Item)
	assert.Equal(t, "alice@example.com", out.Item["email"].(*types.AttributeValueMemberS).Value)
}

func TestIntegration_GetItem_NotFound(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedUsers(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "User")
	require.True(t, ok)

	key, err := buildEntityKey(match, map[string]string{"id": "nonexistent"})
	require.NoError(t, err)

	out, err := store.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &match.Table.Name,
		Key:       key,
	})
	require.NoError(t, err)
	assert.Nil(t, out.Item)
}

func TestIntegration_GetItem_CompositeKey(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	key, err := buildEntityKey(match, map[string]string{"tenantID": "t1", "orderID": "002"})
	require.NoError(t, err)

	out, err := store.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &match.Table.Name,
		Key:       key,
	})
	require.NoError(t, err)
	require.NotNil(t, out.Item)
	assert.Equal(t, "200", out.Item["amount"].(*types.AttributeValueMemberN).Value)
}

// --- Integration tests: query ---

func TestIntegration_Query_PKOnly(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"tenantID": "t1"})
	require.NoError(t, err)

	keyCondExpr := "#pk = :pk"
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		KeyConditionExpression: &keyCondExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(3), out.Count)
}

func TestIntegration_Query_BeginsWith(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"tenantID": "t1"})
	require.NoError(t, err)

	// Build SK expression for begins_with via our buildSKExpression
	exprValues := map[string]types.AttributeValue{
		":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
	}
	skExpr, err := buildSKExpression(
		[]skCondition{{field: "orderID", op: "begins_with", value: "00"}},
		match.Entity.SortKeyPattern, match.Table.SortKey.Kind,
		match.Entity, exprValues,
	)
	require.NoError(t, err)

	keyCondExpr := "#pk = :pk AND " + skExpr
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		KeyConditionExpression: &keyCondExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
			"#sk": match.Table.SortKey.Name,
		},
		ExpressionAttributeValues: exprValues,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(3), out.Count) // ORDER#001, ORDER#002, ORDER#003 all start with ORDER#00
}

func TestIntegration_Query_SKEquals(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"tenantID": "t1"})
	require.NoError(t, err)

	exprValues := map[string]types.AttributeValue{
		":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
	}
	skExpr, err := buildSKExpression(
		[]skCondition{{field: "orderID", op: "=", value: "002"}},
		match.Entity.SortKeyPattern, match.Table.SortKey.Kind,
		match.Entity, exprValues,
	)
	require.NoError(t, err)

	keyCondExpr := "#pk = :pk AND " + skExpr
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		KeyConditionExpression: &keyCondExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
			"#sk": match.Table.SortKey.Name,
		},
		ExpressionAttributeValues: exprValues,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), out.Count)
	assert.Equal(t, "200", out.Items[0]["amount"].(*types.AttributeValueMemberN).Value)
}

func TestIntegration_Query_Between(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"tenantID": "t1"})
	require.NoError(t, err)

	exprValues := map[string]types.AttributeValue{
		":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
	}
	skExpr, err := buildSKExpression(
		[]skCondition{
			{field: "orderID", op: "start", value: "001"},
			{field: "orderID", op: "end", value: "002"},
		},
		match.Entity.SortKeyPattern, match.Table.SortKey.Kind,
		match.Entity, exprValues,
	)
	require.NoError(t, err)

	keyCondExpr := "#pk = :pk AND " + skExpr
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		KeyConditionExpression: &keyCondExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
			"#sk": match.Table.SortKey.Name,
		},
		ExpressionAttributeValues: exprValues,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), out.Count) // ORDER#001 and ORDER#002
}

func TestIntegration_Query_LiteralSK(t *testing.T) {
	// User has SK pattern "PROFILE" (pure literal, no fields).
	// Querying User should auto-add sk = "PROFILE".
	store := newTestStoreFromSchema(t, testSchema)
	seedUsers(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "User")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"id": "alice"})
	require.NoError(t, err)

	// Simulate what query.go does when there are no SK conditions but a literal SK pattern
	exprNames := map[string]string{"#pk": match.Table.PartitionKey.Name}
	exprValues := map[string]types.AttributeValue{
		":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
	}
	keyCondExpr := "#pk = :pk"

	skPattern := match.Entity.SortKeyPattern
	prefix := ddbcli.LiteralPrefix(skPattern)
	if prefix == skPattern && prefix != "" {
		exprNames["#sk"] = match.Table.SortKey.Name
		exprValues[":sk"] = makeAttributeValue(prefix, match.Table.SortKey.Kind)
		keyCondExpr += " AND #sk = :sk"
	}

	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:                 &match.Table.Name,
		KeyConditionExpression:    &keyCondExpr,
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), out.Count)
	assert.Equal(t, "alice@example.com", out.Items[0]["email"].(*types.AttributeValueMemberS).Value)
}

func TestIntegration_Query_Reverse(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "Order")
	require.True(t, ok)

	pkValue, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, map[string]string{"tenantID": "t1"})
	require.NoError(t, err)

	keyCondExpr := "#pk = :pk"
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		KeyConditionExpression: &keyCondExpr,
		ScanIndexForward:       aws.Bool(false),
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": makeAttributeValue(pkValue, match.Table.PartitionKey.Kind),
		},
	})
	require.NoError(t, err)
	require.Equal(t, int32(3), out.Count)
	// Reverse order: 003, 002, 001
	assert.Equal(t, "ORDER#003", out.Items[0]["sk"].(*types.AttributeValueMemberS).Value)
	assert.Equal(t, "ORDER#001", out.Items[2]["sk"].(*types.AttributeValueMemberS).Value)
}

// --- Integration tests: scan ---

func TestIntegration_Scan_FilterByEntityPrefix(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	seedUsers(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "User")
	require.True(t, ok)

	pkPrefix := ddbcli.LiteralPrefix(match.Entity.PartitionKeyPattern)
	require.Equal(t, "USER#", pkPrefix)

	filterExpr := "begins_with(#pk, :pkprefix)"
	out, err := store.Scan(ctx, &dynamodb.ScanInput{
		TableName:        &match.Table.Name,
		FilterExpression: &filterExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": match.Table.PartitionKey.Name,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pkprefix": makeAttributeValue(pkPrefix, match.Table.PartitionKey.Kind),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), out.Count) // alice and bob
}

func TestIntegration_Scan_Limit(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedOrders(t, store)
	ctx := context.Background()

	tableName := "orders"
	out, err := store.Scan(ctx, &dynamodb.ScanInput{
		TableName: &tableName,
		Limit:     aws.Int32(2),
	})
	require.NoError(t, err)
	assert.Len(t, out.Items, 2) // 4 total orders, limited to 2
}

// --- Integration test: GSI query ---

func TestIntegration_Query_GSI(t *testing.T) {
	store := newTestStoreFromSchema(t, testSchema)
	seedUsers(t, store)
	ctx := context.Background()

	schemas := []schema.Schema{testSchema}
	match, ok := ddbcli.FindEntity(schemas, "User")
	require.True(t, ok)

	// Build GSI query: query GSI1 by email
	gsiName := "GSI1"
	gsi := findGSI(match.Table, gsiName)
	require.NotNil(t, gsi)

	var mapping *schema.GSIMapping
	for i := range match.Entity.GSIMappings {
		if match.Entity.GSIMappings[i].GSI == gsiName {
			mapping = &match.Entity.GSIMappings[i]
			break
		}
	}
	require.NotNil(t, mapping)

	pkValue, err := ddbcli.BuildKeyFromEntity(mapping.PartitionPattern, match.Entity, map[string]string{"email": "bob@example.com"})
	require.NoError(t, err)
	assert.Equal(t, "EMAIL#bob@example.com", pkValue)

	keyCondExpr := "#pk = :pk"
	out, err := store.Query(ctx, &dynamodb.QueryInput{
		TableName:              &match.Table.Name,
		IndexName:              &gsiName,
		KeyConditionExpression: &keyCondExpr,
		ExpressionAttributeNames: map[string]string{
			"#pk": gsi.PartitionKey.Name,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": makeAttributeValue(pkValue, gsi.PartitionKey.Kind),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), out.Count)
	assert.Equal(t, "bob", out.Items[0]["id"].(*types.AttributeValueMemberS).Value)
}

// --- Unit tests for extractInteractiveAndEntity ---

func TestExtractInteractiveAndEntity(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantInterac bool
		wantEntity  string
		wantRest    []string
	}{
		{
			name:        "entity only",
			args:        []string{"User", "id=abc"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"id=abc"},
		},
		{
			name:        "interactive only",
			args:        []string{"-i"},
			wantInterac: true,
			wantEntity:  "",
			wantRest:    nil,
		},
		{
			name:        "interactive with entity",
			args:        []string{"User", "-i"},
			wantInterac: true,
			wantEntity:  "User",
			wantRest:    nil,
		},
		{
			name:        "interactive before entity",
			args:        []string{"-i", "Order"},
			wantInterac: true,
			wantEntity:  "Order",
			wantRest:    nil,
		},
		{
			name:        "long flag form",
			args:        []string{"--interactive", "User"},
			wantInterac: true,
			wantEntity:  "User",
			wantRest:    nil,
		},
		{
			name:        "entity with flags",
			args:        []string{"User", "id=abc", "--memory", "--consistent"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"id=abc", "--memory", "--consistent"},
		},
		{
			name:        "interactive with flags and kvargs",
			args:        []string{"-i", "User", "id=abc", "--memory"},
			wantInterac: true,
			wantEntity:  "User",
			wantRest:    []string{"id=abc", "--memory"},
		},
		{
			name:        "value-bearing flag before entity",
			args:        []string{"-db", "data/groundcontrol", "User", "id=abc"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"-db", "data/groundcontrol", "id=abc"},
		},
		{
			name:        "value-bearing flag after entity",
			args:        []string{"User", "-db", "data/groundcontrol", "id=abc"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"-db", "data/groundcontrol", "id=abc"},
		},
		{
			name:        "value-bearing flag with equals syntax",
			args:        []string{"--db=data/groundcontrol", "User", "id=abc"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"--db=data/groundcontrol", "id=abc"},
		},
		{
			name:        "multiple value-bearing flags",
			args:        []string{"-db", "data/gc", "-gsi", "myindex", "User", "id=abc"},
			wantInterac: false,
			wantEntity:  "User",
			wantRest:    []string{"-db", "data/gc", "-gsi", "myindex", "id=abc"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			interactive, entity, rest := extractInteractiveAndEntity(tt.args)
			assert.Equal(t, tt.wantInterac, interactive)
			assert.Equal(t, tt.wantEntity, entity)
			assert.Equal(t, tt.wantRest, rest)
		})
	}
}

// --- Unit tests for history ---

func TestBuildHistoryEntry(t *testing.T) {
	entry := buildHistoryEntry("query", "Order", []string{"tenantID=t1", "orderID.begins_with=00"}, []string{"--limit=10"})
	assert.Equal(t, "query", entry.Command)
	assert.Equal(t, "Order", entry.Entity)
	assert.Equal(t, []string{"tenantID=t1", "orderID.begins_with=00", "--limit=10"}, entry.Args)
	assert.Equal(t, "ddb query Order tenantID=t1 orderID.begins_with=00 --limit=10", entry.RawCmd)
	assert.False(t, entry.Timestamp.IsZero())
}

func TestHistory_LoadSave(t *testing.T) {
	// Use a temp dir instead of ~/.bezos
	tmpDir := t.TempDir()
	origHistoryDir := historyDirOverride
	historyDirOverride = tmpDir
	t.Cleanup(func() { historyDirOverride = origHistoryDir })

	// Initially empty
	entries, err := loadHistory()
	require.NoError(t, err)
	assert.Nil(t, entries)

	// Append an entry
	entry := buildHistoryEntry("get", "User", []string{"id=alice"}, nil)
	appendHistory(entry)

	// Load it back
	entries, err = loadHistory()
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "get", entries[0].Command)
	assert.Equal(t, "User", entries[0].Entity)
	assert.Equal(t, "ddb get User id=alice", entries[0].RawCmd)
}

func TestHistory_MaxEntries(t *testing.T) {
	tmpDir := t.TempDir()
	origHistoryDir := historyDirOverride
	historyDirOverride = tmpDir
	t.Cleanup(func() { historyDirOverride = origHistoryDir })

	// Append maxHistoryEntries + 10 entries
	for i := 0; i < maxHistoryEntries+10; i++ {
		entry := buildHistoryEntry("query", "Order", []string{fmt.Sprintf("tenantID=t%d", i)}, nil)
		appendHistory(entry)
	}

	entries, err := loadHistory()
	require.NoError(t, err)
	assert.Len(t, entries, maxHistoryEntries)
	// First entry should be the 11th (0-indexed: entry 10)
	assert.Contains(t, entries[0].RawCmd, "tenantID=t10")
}

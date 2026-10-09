package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbcli"
	"github.com/acksell/bezos/dynamodb/schema"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// skCondition represents a parsed sort key condition from user input.
type skCondition struct {
	field string
	op    string // "=", "begins_with", "gt", "gte", "lt", "lte", "start", "end"
	value string
}

// Dot-syntax operator suffixes recognized in key=value args.
// Order matters: longer suffixes must come first to avoid partial matches.
var dotOps = []string{
	".begins_with",
	".gte",
	".gt",
	".lte",
	".lt",
	".start",
	".end",
}

// parseSkCondition parses a key=value arg that may contain a dot-syntax operator.
//
// Shell-safe syntax:
//
//	field=value             exact match (equality)
//	field.begins_with=pfx   begins with
//	field.gte=value         >=
//	field.gt=value          >
//	field.lte=value         <=
//	field.lt=value          <
//	field.start=value       BETWEEN lower bound
//	field.end=value         BETWEEN upper bound
func parseSkCondition(arg string) (field string, cond *skCondition, isPlain bool) {
	// Find the first '=' — everything before it is field+optional operator
	eqIdx := strings.Index(arg, "=")
	if eqIdx <= 0 {
		return "", nil, false
	}

	lhs := arg[:eqIdx]
	value := arg[eqIdx+1:]

	// Check for dot-syntax operators
	for _, suffix := range dotOps {
		if strings.HasSuffix(lhs, suffix) {
			f := lhs[:len(lhs)-len(suffix)]
			if f == "" {
				continue
			}
			op := suffix[1:] // strip leading dot
			return f, &skCondition{field: f, op: op, value: value}, false
		}
	}

	// Plain equality
	return lhs, &skCondition{field: lhs, op: "=", value: value}, true
}

func runQuery() error {
	// Check for -i/--interactive and help before entity extraction
	interactive, entityName, rest := extractInteractiveAndEntity(os.Args[1:])

	if !interactive && entityName == "" {
		printQueryUsage()
		return nil
	}
	if entityName == "--help" || entityName == "-h" || entityName == "help" {
		printQueryUsage()
		return nil
	}

	// Separate key=value args from flags
	kvArgs, flagArgs := splitKVAndFlags(rest)

	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	connFlags := RegisterConnectionFlags(fs)
	gsiName := fs.String("gsi", "", "query a Global Secondary Index")
	limit := fs.Int("limit", 25, "max items per page (also limited to 1MB by DynamoDB)")
	maxPages := fs.Int("max-pages", 1, "max pages to fetch (0 = unlimited)")
	reverse := fs.Bool("reverse", false, "scan in reverse (descending sort key order)")
	consistent := fs.Bool("consistent", false, "use strongly consistent read (not supported on GSIs)")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}

	// Load schemas
	schemas, err := loadSchemas()
	if err != nil {
		return err
	}

	// Variables we need to populate either interactively or from args
	var match ddbcli.EntityMatch
	var pkParams, skParams []ddbcli.Param
	var pkAttrName, skAttrName string
	var pkKind, skKind string
	var skPattern string
	indexName := "" // empty = primary index
	pkValues := make(map[string]string)
	var skConditions []skCondition

	if interactive {
		var idxChoice indexChoice
		match, idxChoice, pkValues, skConditions, err = interactiveQuery(schemas, entityName)
		if err != nil {
			return err
		}

		// Resolve index metadata from the choice
		if idxChoice.IsGSI {
			indexName = idxChoice.Name
			gsi := findGSI(match.Table, indexName)
			if gsi == nil {
				return fmt.Errorf("table %q has no GSI %q", match.Table.Name, indexName)
			}
			pkAttrName = gsi.PartitionKey.Name
			pkKind = gsi.PartitionKey.Kind
			if gsi.SortKey != nil {
				skAttrName = gsi.SortKey.Name
				skKind = gsi.SortKey.Kind
			}
			for _, m := range match.Entity.GSIMappings {
				if strings.EqualFold(m.GSI, indexName) {
					skPattern = m.SortPattern
					break
				}
			}
		} else {
			pkAttrName = match.Table.PartitionKey.Name
			pkKind = match.Table.PartitionKey.Kind
			if match.Table.SortKey != nil {
				skAttrName = match.Table.SortKey.Name
				skKind = match.Table.SortKey.Kind
			}
			skPattern = match.Entity.SortKeyPattern
		}
	} else {
		var ok bool
		match, ok = ddbcli.FindEntity(schemas, entityName)
		if !ok {
			return fmt.Errorf("entity %q not found in schema\n\nRun 'ddb schema entities' to see available entity types", entityName)
		}

		// Determine which index we're querying
		if *gsiName != "" {
			indexName = *gsiName
			pkParams, skParams, err = ddbcli.GSIParams(match.Entity, *gsiName)
			if err != nil {
				return err
			}

			gsi := findGSI(match.Table, *gsiName)
			if gsi == nil {
				return fmt.Errorf("table %q has no GSI %q", match.Table.Name, *gsiName)
			}
			pkAttrName = gsi.PartitionKey.Name
			pkKind = gsi.PartitionKey.Kind
			if gsi.SortKey != nil {
				skAttrName = gsi.SortKey.Name
				skKind = gsi.SortKey.Kind
			}

			for _, m := range match.Entity.GSIMappings {
				if strings.EqualFold(m.GSI, *gsiName) {
					skPattern = m.SortPattern
					break
				}
			}
		} else {
			pkParams = ddbcli.RequiredPKParams(match.Entity)
			skParams = ddbcli.RequiredSKParams(match.Entity)
			pkAttrName = match.Table.PartitionKey.Name
			pkKind = match.Table.PartitionKey.Kind
			if match.Table.SortKey != nil {
				skAttrName = match.Table.SortKey.Name
				skKind = match.Table.SortKey.Kind
			}
			skPattern = match.Entity.SortKeyPattern
		}

		// Parse PK values and SK conditions from args
		pkFieldNames := make(map[string]bool, len(pkParams))
		for _, p := range pkParams {
			pkFieldNames[p.Name] = true
		}

		skFieldNames := make(map[string]bool, len(skParams))
		for _, p := range skParams {
			skFieldNames[p.Name] = true
		}

		for _, arg := range kvArgs {
			field, cond, isPlain := parseSkCondition(arg)
			if cond == nil {
				return fmt.Errorf("invalid argument %q", arg)
			}
			if pkFieldNames[field] && isPlain {
				pkValues[field] = cond.value
			} else if skFieldNames[field] || !isPlain {
				skConditions = append(skConditions, *cond)
			} else {
				if pkFieldNames[field] {
					return fmt.Errorf("partition key field %q only supports equality (=)", field)
				}
				pkValues[field] = cond.value
			}
		}

		if err := validateParams(pkParams, pkValues); err != nil {
			return fmt.Errorf("partition key: %w", err)
		}
	}

	// Build the partition key value
	var pkPattern string
	if indexName != "" {
		for _, m := range match.Entity.GSIMappings {
			if strings.EqualFold(m.GSI, indexName) {
				pkPattern = m.PartitionPattern
				break
			}
		}
	} else {
		pkPattern = match.Entity.PartitionKeyPattern
	}

	pkValue, err := ddbcli.BuildKeyFromEntity(pkPattern, match.Entity, pkValues)
	if err != nil {
		return fmt.Errorf("building partition key: %w", err)
	}

	// Build the KeyConditionExpression
	exprNames := map[string]string{"#pk": pkAttrName}
	exprValues := map[string]types.AttributeValue{":pk": makeAttributeValue(pkValue, pkKind)}
	keyCondExpr := "#pk = :pk"

	if skAttrName != "" && len(skConditions) > 0 {
		exprNames["#sk"] = skAttrName
		skExpr, err := buildSKExpression(skConditions, skPattern, skKind, match.Entity, exprValues)
		if err != nil {
			return err
		}
		keyCondExpr += " AND " + skExpr
	} else if skAttrName != "" && len(skConditions) == 0 && skPattern != "" {
		prefix := ddbcli.LiteralPrefix(skPattern)
		if prefix == skPattern && prefix != "" {
			exprNames["#sk"] = skAttrName
			exprValues[":sk"] = makeAttributeValue(prefix, skKind)
			keyCondExpr += " AND #sk = :sk"
		}
	}

	// Build QueryInput
	input := &dynamodb.QueryInput{
		TableName:                 &match.Table.Name,
		KeyConditionExpression:    &keyCondExpr,
		ExpressionAttributeNames:  exprNames,
		ExpressionAttributeValues: exprValues,
	}

	if indexName != "" {
		input.IndexName = &indexName
	}
	if *limit > 0 {
		input.Limit = aws.Int32(int32(*limit))
	}
	if *reverse {
		input.ScanIndexForward = aws.Bool(false)
	}
	if *consistent {
		if indexName != "" {
			return fmt.Errorf("--consistent is not supported on GSI queries")
		}
		input.ConsistentRead = consistent
	}

	// Connect and execute
	ctx := context.Background()
	client, cleanup, err := connFlags.Connect(ctx, schemas)
	if err != nil {
		return err
	}
	defer cleanup()

	// Paginated fetch
	// For interactive mode: stream items as NDJSON (one JSON object per line)
	// For non-interactive: accumulate and output as a single JSON envelope
	var allItems []map[string]types.AttributeValue
	var totalCount, totalScanned int32
	page := 0
	enc := json.NewEncoder(os.Stdout)

	for {
		out, err := client.Query(ctx, input)
		if err != nil {
			return fmt.Errorf("Query: %w", err)
		}

		page++
		totalCount += out.Count
		totalScanned += out.ScannedCount

		if interactive {
			for _, item := range out.Items {
				if err := enc.Encode(ddbcli.ItemToJSON(item)); err != nil {
					return fmt.Errorf("writing item: %w", err)
				}
			}
		} else {
			allItems = append(allItems, out.Items...)
		}

		hasMore := len(out.LastEvaluatedKey) > 0

		if interactive && hasMore {
			fmt.Fprintf(os.Stderr, "→ page %d: %d items (scanned %d) | total so far: %d items\n", page, out.Count, out.ScannedCount, totalCount)
			if !promptNextPage() {
				break
			}
			input.ExclusiveStartKey = out.LastEvaluatedKey
			continue
		}

		if !hasMore {
			break
		}

		if *maxPages > 0 && page >= *maxPages {
			break
		}

		input.ExclusiveStartKey = out.LastEvaluatedKey
	}

	fmt.Fprintf(os.Stderr, "→ %d items (scanned %d)\n", totalCount, totalScanned)

	// Record in history
	var histKV []string
	for k, v := range pkValues {
		histKV = append(histKV, k+"="+v)
	}
	for _, c := range skConditions {
		if c.op == "=" {
			histKV = append(histKV, c.field+"="+c.value)
		} else {
			histKV = append(histKV, c.field+"."+c.op+"="+c.value)
		}
	}
	var histFlags []string
	if indexName != "" {
		histFlags = append(histFlags, "--gsi", indexName)
	}
	if *limit != 25 {
		histFlags = append(histFlags, fmt.Sprintf("--limit=%d", *limit))
	}
	if *reverse {
		histFlags = append(histFlags, "--reverse")
	}
	he := buildHistoryEntry("query", match.Entity.Type, histKV, histFlags)
	he.Count = &totalCount
	appendHistory(he)

	if !interactive {
		result := struct {
			Count        int32            `json:"count"`
			ScannedCount int32            `json:"scannedCount"`
			Items        []map[string]any `json:"items"`
		}{
			Count:        totalCount,
			ScannedCount: totalScanned,
			Items:        ddbcli.ItemsToJSON(allItems),
		}
		return writeJSONStdout(result)
	}

	return nil
}

// buildSKExpression builds the sort key part of a KeyConditionExpression
// from parsed conditions.
func buildSKExpression(conditions []skCondition, skPattern, skKind string, entity schema.Entity, exprValues map[string]types.AttributeValue) (string, error) {
	// Separate start/end (BETWEEN) from single-condition operators
	var singles []skCondition
	var startCond, endCond *skCondition

	for i := range conditions {
		switch conditions[i].op {
		case "start":
			if startCond != nil {
				return "", fmt.Errorf("duplicate .start condition for field %q", conditions[i].field)
			}
			startCond = &conditions[i]
		case "end":
			if endCond != nil {
				return "", fmt.Errorf("duplicate .end condition for field %q", conditions[i].field)
			}
			endCond = &conditions[i]
		default:
			singles = append(singles, conditions[i])
		}
	}

	// Handle BETWEEN (start + end)
	if startCond != nil || endCond != nil {
		if startCond == nil || endCond == nil {
			return "", fmt.Errorf("BETWEEN requires both .start and .end (got only one)")
		}
		if startCond.field != endCond.field {
			return "", fmt.Errorf("BETWEEN requires .start and .end on the same field, got %q and %q", startCond.field, endCond.field)
		}
		if len(singles) > 0 {
			return "", fmt.Errorf("cannot combine .start/.end with other sort key operators")
		}

		loVal, err := buildPartialSKValue(startCond.value, startCond.field, skPattern, entity)
		if err != nil {
			return "", err
		}
		hiVal, err := buildPartialSKValue(endCond.value, endCond.field, skPattern, entity)
		if err != nil {
			return "", err
		}

		exprValues[":sklo"] = makeAttributeValue(loVal, skKind)
		exprValues[":skhi"] = makeAttributeValue(hiVal, skKind)
		return "#sk BETWEEN :sklo AND :skhi", nil
	}

	// Single condition
	if len(singles) != 1 {
		return "", fmt.Errorf("expected exactly 1 sort key condition (or .start/.end pair), got %d", len(singles))
	}

	c := singles[0]
	skVal, err := buildPartialSKValue(c.value, c.field, skPattern, entity)
	if err != nil {
		return "", err
	}

	switch c.op {
	case "=":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "#sk = :sk", nil
	case "begins_with":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "begins_with(#sk, :sk)", nil
	case "gt":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "#sk > :sk", nil
	case "gte":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "#sk >= :sk", nil
	case "lt":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "#sk < :sk", nil
	case "lte":
		exprValues[":sk"] = makeAttributeValue(skVal, skKind)
		return "#sk <= :sk", nil
	default:
		return "", fmt.Errorf("unsupported sort key operator %q", c.op)
	}
}

// buildPartialSKValue substitutes a single field value into the SK pattern,
// producing the full sort key value. For example, with pattern "ORDER#{orderID}"
// and value "order-1", it produces "ORDER#order-1".
func buildPartialSKValue(rawValue, fieldName, skPattern string, entity schema.Entity) (string, error) {
	values := map[string]string{fieldName: rawValue}

	// Try the full key builder first (works for single-field patterns).
	result, err := ddbcli.BuildKeyFromEntity(skPattern, entity, values)
	if err != nil {
		// Multi-field pattern with missing fields — use prefix builder.
		result, err = ddbcli.BuildKeyPrefix(skPattern, entity, values)
		if err != nil {
			return "", fmt.Errorf("building sort key value: %w", err)
		}
	}
	return result, nil
}

func findGSI(table schema.Table, name string) *schema.GSI {
	for i := range table.GSIs {
		if strings.EqualFold(table.GSIs[i].Name, name) {
			return &table.GSIs[i]
		}
	}
	return nil
}

func printQueryUsage() {
	fmt.Print(`ddb query - Query items by entity type and key conditions

Usage:
  ddb query <EntityType> <pk_field=value> [sk_conditions...] [flags]

Sort Key Operators:
  field=value              Exact match (equality)
  field.begins_with=prefix Begins with
  field.gte=value          Greater than or equal (>=)
  field.gt=value           Greater than (>)
  field.lte=value          Less than or equal (<=)
  field.lt=value           Less than (<)
  field.start=A field.end=Z  BETWEEN A and Z (inclusive)

Flags:
  -i, --interactive Use interactive mode (prompts for entity, index, fields, streams items, page-by-page pagination)
  --gsi NAME        Query a Global Secondary Index
  --limit N         Max items per page (default 25). Also limited to 1MB per page by DynamoDB.
  --max-pages N     Max pages to fetch (default 1, 0 = unlimited)
  --reverse         Reverse sort key order (descending)
  --consistent      Use strongly consistent read (primary index only)
  --aws             Connect to AWS DynamoDB (default)
  --region STRING   AWS region
  --profile STRING  AWS profile name
  --endpoint URL    Custom DynamoDB endpoint
  --db PATH         Path to local database directory
  --memory          Use in-memory database

Pagination:
  By default, a single page is fetched. Use --max-pages to fetch multiple
  pages automatically, or use -i for interactive page-by-page control.
  In -i mode, items stream to stdout as NDJSON (one JSON object per line)
  and you are prompted between pages.

Examples:
`)
	if examples := generateQueryExamples(); len(examples) > 0 {
		fmt.Print(formatExamples(examples))
	} else {
		fmt.Print(`  ddb query Order tenantID=tenant-42
  ddb query Order tenantID=tenant-42 orderID.begins_with=2024
  ddb query Order tenantID=tenant-42 orderID.start=2024-01 orderID.end=2024-12
  ddb query User --gsi GSI1 email=foo@bar.com
  ddb query Order tenantID=tenant-42 --max-pages 0
`)
	}
	fmt.Println(`
Tip: use -i for interactive mode with page-by-page pagination`)
}

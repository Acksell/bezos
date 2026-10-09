package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/acksell/bezos/dynamodb/ddbcli"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func runScan() error {
	// Check for -i/--interactive and help before entity extraction
	interactive, entityName, rest := extractInteractiveAndEntity(os.Args[1:])

	if !interactive && entityName == "" {
		printScanUsage()
		return nil
	}
	if entityName == "--help" || entityName == "-h" || entityName == "help" {
		printScanUsage()
		return nil
	}

	fs := flag.NewFlagSet("scan", flag.ContinueOnError)
	connFlags := RegisterConnectionFlags(fs)
	limit := fs.Int("limit", 25, "max items to return (applied after filter)")
	maxPages := fs.Int("max-pages", 1, "max pages to fetch (0 = unlimited)")
	gsiName := fs.String("gsi", "", "scan a Global Secondary Index")
	consistent := fs.Bool("consistent", false, "use strongly consistent read (not supported on GSIs)")
	if err := fs.Parse(rest); err != nil {
		return err
	}

	// Load schemas
	schemas, err := loadSchemas()
	if err != nil {
		return err
	}

	var match ddbcli.EntityMatch

	if interactive {
		match, err = interactiveScan(schemas, entityName)
		if err != nil {
			return err
		}
	} else {
		var ok bool
		match, ok = ddbcli.FindEntity(schemas, entityName)
		if !ok {
			return fmt.Errorf("entity %q not found in schema\n\nRun 'ddb schema entities' to see available entity types", entityName)
		}
	}

	// Build a filter expression using the entity's PK and SK prefixes.
	pkPrefix := ddbcli.LiteralPrefix(match.Entity.PartitionKeyPattern)
	skPrefix := ddbcli.LiteralPrefix(match.Entity.SortKeyPattern)

	var filterParts []string
	exprNames := map[string]string{}
	exprValues := map[string]types.AttributeValue{}

	if pkPrefix != "" {
		exprNames["#pk"] = match.Table.PartitionKey.Name
		exprValues[":pkprefix"] = makeAttributeValue(pkPrefix, match.Table.PartitionKey.Kind)
		filterParts = append(filterParts, "begins_with(#pk, :pkprefix)")
	}

	if skPrefix != "" && match.Table.SortKey != nil {
		exprNames["#sk"] = match.Table.SortKey.Name
		if skPrefix == match.Entity.SortKeyPattern {
			// Fully literal SK (e.g. "metadata") — use exact match
			exprValues[":skval"] = makeAttributeValue(skPrefix, match.Table.SortKey.Kind)
			filterParts = append(filterParts, "#sk = :skval")
		} else {
			// Partial prefix (e.g. "chat#" from "chat#{timestamp}#{role}")
			exprValues[":skprefix"] = makeAttributeValue(skPrefix, match.Table.SortKey.Kind)
			filterParts = append(filterParts, "begins_with(#sk, :skprefix)")
		}
	}

	input := &dynamodb.ScanInput{
		TableName: &match.Table.Name,
	}

	if len(filterParts) > 0 {
		expr := filterParts[0]
		for _, p := range filterParts[1:] {
			expr += " AND " + p
		}
		input.FilterExpression = &expr
		input.ExpressionAttributeNames = exprNames
		input.ExpressionAttributeValues = exprValues
	}

	if *gsiName != "" {
		gsi := findGSI(match.Table, *gsiName)
		if gsi == nil {
			return fmt.Errorf("table %q has no GSI %q", match.Table.Name, *gsiName)
		}
		input.IndexName = gsiName
	}

	// Note: we do NOT set input.Limit here. Scan uses a FilterExpression
	// (begins_with on PK prefix), and DynamoDB's Limit applies BEFORE the
	// filter. Setting a small Limit would cause many near-empty pages in
	// single-table designs. Instead we let DynamoDB return up to 1MB per
	// page and apply --limit as an application-level cap on returned items.

	if *consistent {
		if *gsiName != "" {
			return fmt.Errorf("--consistent is not supported on GSI scans")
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
		out, err := client.Scan(ctx, input)
		if err != nil {
			return fmt.Errorf("Scan: %w", err)
		}

		page++
		totalCount += out.Count
		totalScanned += out.ScannedCount

		if interactive {
			// Stream items immediately as NDJSON
			for _, item := range out.Items {
				if err := enc.Encode(ddbcli.ItemToJSON(item)); err != nil {
					return fmt.Errorf("writing item: %w", err)
				}
			}
		} else {
			allItems = append(allItems, out.Items...)
		}

		hasMore := len(out.LastEvaluatedKey) > 0

		// Check application-level item limit
		if *limit > 0 && int(totalCount) >= *limit {
			break
		}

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
	var histFlags []string
	if *gsiName != "" {
		histFlags = append(histFlags, "--gsi", *gsiName)
	}
	if *limit != 25 {
		histFlags = append(histFlags, fmt.Sprintf("--limit=%d", *limit))
	}
	he := buildHistoryEntry("scan", match.Entity.Type, nil, histFlags)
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

func printScanUsage() {
	fmt.Print(`ddb scan - Scan items by entity type

Usage:
  ddb scan <EntityType> [flags]

The scan automatically filters to only return items matching the entity's
partition key prefix pattern.

Flags:
  -i, --interactive Use interactive mode (prompts for entity, streams items, page-by-page pagination)
  --limit N         Max items to return (default 25). Applied after filter expression.
  --max-pages N     Max pages to fetch (default 1, 0 = unlimited)
  --gsi NAME        Scan a Global Secondary Index
  --consistent      Use strongly consistent read (primary index only)
  --aws             Connect to AWS DynamoDB (default)
  --region STRING   AWS region
  --profile STRING  AWS profile name
  --endpoint URL    Custom DynamoDB endpoint
  --db PATH         Path to local database directory
  --memory          Use in-memory database

Pagination:
  Each DynamoDB page reads up to 1MB. With filter expressions (e.g. entity
  type filtering), scanned items may far exceed returned items. --limit caps
  the total returned items and may auto-paginate to collect enough matches.
  --max-pages caps the number of API calls for cost control.
  In -i mode, items stream to stdout as NDJSON (one JSON object per line)
  and you are prompted between pages.

Examples:
`)
	if examples := generateScanExamples(); len(examples) > 0 {
		fmt.Print(formatExamples(examples))
	} else {
		fmt.Print(`  ddb scan User
  ddb scan User --limit 10
  ddb scan Order --max-pages 5
`)
	}
	fmt.Println(`
Tip: use -i for interactive mode with page-by-page pagination`)
}

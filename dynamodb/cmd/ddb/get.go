package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbcli"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func runGet() error {
	// Check for -i/--interactive and help before entity extraction
	interactive, entityName, rest := extractInteractiveAndEntity(os.Args[1:])

	if !interactive && entityName == "" {
		printGetUsage()
		return nil
	}
	if entityName == "--help" || entityName == "-h" || entityName == "help" {
		printGetUsage()
		return nil
	}

	// Separate key=value args from flags
	kvArgs, flagArgs := splitKVAndFlags(rest)

	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	connFlags := RegisterConnectionFlags(fs)
	consistent := fs.Bool("consistent", false, "use strongly consistent read")
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}

	// Load schemas
	schemas, err := loadSchemas()
	if err != nil {
		return err
	}

	var match ddbcli.EntityMatch
	var values map[string]string

	if interactive {
		match, values, err = interactiveGet(schemas, entityName)
		if err != nil {
			return err
		}
	} else {
		var ok bool
		match, ok = ddbcli.FindEntity(schemas, entityName)
		if !ok {
			return fmt.Errorf("entity %q not found in schema\n\nRun 'ddb schema entities' to see available entity types", entityName)
		}

		values, err = parseKVArgs(kvArgs)
		if err != nil {
			return err
		}

		params := ddbcli.RequiredParams(match.Entity)
		if err := validateParams(params, values); err != nil {
			return err
		}
	}

	// Build the key
	key, err := buildEntityKey(match, values)
	if err != nil {
		return err
	}

	// Connect and execute
	ctx := context.Background()
	client, cleanup, err := connFlags.Connect(ctx, schemas)
	if err != nil {
		return err
	}
	defer cleanup()

	input := &dynamodb.GetItemInput{
		TableName: &match.Table.Name,
		Key:       key,
	}
	if *consistent {
		input.ConsistentRead = consistent
	}

	out, err := client.GetItem(ctx, input)
	if err != nil {
		return fmt.Errorf("GetItem: %w", err)
	}

	if out.Item == nil {
		fmt.Fprintln(os.Stderr, "item not found")
		os.Exit(1)
	}

	// Record in history
	var histKV []string
	for k, v := range values {
		histKV = append(histKV, k+"="+v)
	}
	appendHistory(buildHistoryEntry("get", match.Entity.Type, histKV, nil))

	return writeJSONStdout(ddbcli.ItemToJSON(out.Item))
}

// buildEntityKey constructs the DynamoDB key map from entity patterns and user values.
func buildEntityKey(match ddbcli.EntityMatch, values map[string]string) (map[string]types.AttributeValue, error) {
	entity := match.Entity
	table := match.Table

	pkValue, err := ddbcli.BuildKeyFromEntity(entity.PartitionKeyPattern, entity, values)
	if err != nil {
		return nil, fmt.Errorf("building partition key: %w", err)
	}

	key := make(map[string]types.AttributeValue)
	key[table.PartitionKey.Name] = makeAttributeValue(pkValue, table.PartitionKey.Kind)

	if table.SortKey != nil && entity.SortKeyPattern != "" {
		skValue, err := ddbcli.BuildKeyFromEntity(entity.SortKeyPattern, entity, values)
		if err != nil {
			return nil, fmt.Errorf("building sort key: %w", err)
		}
		key[table.SortKey.Name] = makeAttributeValue(skValue, table.SortKey.Kind)
	}

	return key, nil
}

// makeAttributeValue creates an AttributeValue of the given kind (S, N, B).
func makeAttributeValue(value string, kind string) types.AttributeValue {
	switch kind {
	case "N":
		return &types.AttributeValueMemberN{Value: value}
	case "B":
		b, err := base64.StdEncoding.DecodeString(value)
		if err != nil {
			// If not valid base64, use raw bytes
			b = []byte(value)
		}
		return &types.AttributeValueMemberB{Value: b}
	default: // "S"
		return &types.AttributeValueMemberS{Value: value}
	}
}

// splitKVAndFlags separates key=value positional args from flag args (starting with -).
func splitKVAndFlags(args []string) (kvArgs, flagArgs []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if strings.HasPrefix(arg, "-") {
			flagArgs = append(flagArgs, arg)
			// If this flag takes a value and the value is the next arg, keep the pair together.
			if !isBoolFlag(arg) && i+1 < len(args) {
				i++
				flagArgs = append(flagArgs, args[i])
			}
		} else if strings.Contains(arg, "=") {
			kvArgs = append(kvArgs, arg)
		} else {
			// Unknown positional arg — treat as flag arg for error reporting
			flagArgs = append(flagArgs, arg)
		}
	}
	return
}

// knownBoolFlags is the set of flags that do NOT take a value argument.
// All other flags starting with - are assumed to take the next arg as a value.
var knownBoolFlags = map[string]bool{
	"-i": true, "--interactive": true,
	"-aws": true, "--aws": true,
	"-memory": true, "--memory": true,
	"-reverse": true, "--reverse": true,
	"-consistent": true, "--consistent": true,
	"-h": true, "--help": true,
}

// isBoolFlag returns true if the flag does not consume a following value argument.
func isBoolFlag(arg string) bool {
	// Handle --flag=value syntax: always self-contained.
	if strings.Contains(arg, "=") {
		return true // value is embedded, no next-arg consumed
	}
	return knownBoolFlags[arg]
}

// extractInteractiveAndEntity scans the args for -i/--interactive and an entity name.
// Returns (interactive, entityName, remainingArgs).
// The entity name is the first positional arg that is not -i/--interactive.
// -i/--interactive is stripped from remaining args.
// Value-bearing flags (e.g. -db path) are kept as pairs in rest.
func extractInteractiveAndEntity(args []string) (interactive bool, entityName string, rest []string) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "-i" || arg == "--interactive" {
			interactive = true
			continue
		}
		if strings.HasPrefix(arg, "-") {
			// It's a flag. Pass it through to rest.
			rest = append(rest, arg)
			// If it takes a value and the value is the next arg, pass that too.
			if !isBoolFlag(arg) && i+1 < len(args) {
				i++
				rest = append(rest, args[i])
			}
			continue
		}
		if entityName == "" && !strings.Contains(arg, "=") {
			entityName = arg
			continue
		}
		rest = append(rest, arg)
	}
	return
}

// parseKVArgs parses key=value strings into a map.
func parseKVArgs(args []string) (map[string]string, error) {
	values := make(map[string]string, len(args))
	for _, arg := range args {
		k, v, ok := strings.Cut(arg, "=")
		if !ok {
			return nil, fmt.Errorf("invalid argument %q (expected key=value)", arg)
		}
		if k == "" {
			return nil, fmt.Errorf("empty key in %q", arg)
		}
		values[k] = v
	}
	return values, nil
}

// validateParams checks that all required parameters have been provided.
func validateParams(params []ddbcli.Param, values map[string]string) error {
	var missing []string
	for _, p := range params {
		if _, ok := values[p.Name]; !ok {
			missing = append(missing, p.Name+" ("+p.Type+")")
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required fields: %s", strings.Join(missing, ", "))
	}
	return nil
}

func printGetUsage() {
	fmt.Print(`ddb get - Get an item by entity type and key fields

Usage:
  ddb get <EntityType> <field=value> [...] [flags]

Flags:
  -i, --interactive Use interactive mode (prompts for entity and fields)
  --consistent      Use strongly consistent read
  --aws             Connect to AWS DynamoDB (default)
  --region STRING   AWS region
  --profile STRING  AWS profile name
  --endpoint URL    Custom DynamoDB endpoint
  --db PATH         Path to local database directory
  --memory          Use in-memory database

Examples:
`)
	if examples := generateGetExamples(); len(examples) > 0 {
		fmt.Print(formatExamples(examples))
	} else {
		fmt.Print(`  ddb get User id=abc123
  ddb get Order tenantID=tenant-42 orderID=order-1
`)
	}
	fmt.Println(`
Tip: use -i for interactive mode`)
}

package main

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbcli"
	"github.com/acksell/bezos/dynamodb/schema"
	"github.com/manifoldco/promptui"
)

// errBack is returned when the user selects "← back" in any interactive prompt.
var errBack = errors.New("back")

// backLabel is the sentinel item appended to Select menus for navigation.
const backLabel = "← back"

// selectTemplatesWithBack provides custom rendering that shows the "← back"
// item in faint/gray to avoid distracting from the real options.
var selectTemplatesWithBack = &promptui.SelectTemplates{
	Active:   `{{ if eq . "← back" }}▸ {{ . | faint }}{{ else }}▸ {{ . | underline }}{{ end }}`,
	Inactive: `{{ if eq . "← back" }}  {{ . | faint }}{{ else }}  {{ . }}{{ end }}`,
	Selected: `{{ . | faint }}`,
}

// selectWithBack runs a promptui.Select with a "← back" option appended.
// Returns errBack if the user selects it.
func selectWithBack(label string, items []string) (int, string, error) {
	allItems := make([]string, len(items)+1)
	copy(allItems, items)
	allItems[len(items)] = backLabel

	sel := promptui.Select{
		Label:     label,
		Items:     allItems,
		Templates: selectTemplatesWithBack,
	}

	idx, result, err := sel.Run()
	if err != nil {
		return 0, "", err
	}
	if result == backLabel {
		return 0, "", errBack
	}
	return idx, result, nil
}

// promptEntity prompts the user to select an entity type from all schemas.
// Returns the selected EntityMatch.
func promptEntity(schemas []schema.Schema) (ddbcli.EntityMatch, error) {
	type entry struct {
		name  string
		match ddbcli.EntityMatch
	}

	var entries []entry
	for _, s := range schemas {
		for _, t := range s.Tables {
			for _, e := range t.Entities {
				entries = append(entries, entry{
					name:  e.Type,
					match: ddbcli.EntityMatch{Entity: e, Table: t},
				})
			}
		}
	}

	if len(entries) == 0 {
		return ddbcli.EntityMatch{}, fmt.Errorf("no entities found in schema")
	}

	if len(entries) == 1 {
		// Only one entity — select it automatically
		fmt.Fprintf(os.Stderr, "Entity: %s\n", entries[0].name)
		return entries[0].match, nil
	}

	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.name
	}

	idx, _, err := selectWithBack("Entity", names)
	if err != nil {
		return ddbcli.EntityMatch{}, err
	}

	return entries[idx].match, nil
}

// indexChoice represents a selectable index (primary or GSI).
type indexChoice struct {
	Name      string // "" for primary, GSI name for GSIs
	IsGSI     bool
	PKPattern string
	SKPattern string
}

// promptIndex prompts the user to choose between primary index and available GSIs.
// Returns the selected index choice.
func promptIndex(match ddbcli.EntityMatch) (indexChoice, error) {
	choices := []indexChoice{
		{
			Name:      "primary",
			IsGSI:     false,
			PKPattern: match.Entity.PartitionKeyPattern,
			SKPattern: match.Entity.SortKeyPattern,
		},
	}

	for _, m := range match.Entity.GSIMappings {
		choices = append(choices, indexChoice{
			Name:      m.GSI,
			IsGSI:     true,
			PKPattern: m.PartitionPattern,
			SKPattern: m.SortPattern,
		})
	}

	if len(choices) == 1 {
		// Only primary index — select it automatically
		fmt.Fprintf(os.Stderr, "Index: primary\n")
		return choices[0], nil
	}

	labels := make([]string, len(choices))
	for i, c := range choices {
		if c.IsGSI {
			labels[i] = fmt.Sprintf("%s (GSI)", c.Name)
		} else {
			labels[i] = "primary"
		}
	}

	idx, _, err := selectWithBack("Index", labels)
	if err != nil {
		return indexChoice{}, err
	}

	return choices[idx], nil
}

// promptFieldValues prompts for each field value sequentially.
// Returns a map of field name → user-provided value.
// If the user enters empty on the first field, returns errBack.
func promptFieldValues(params []ddbcli.Param) (map[string]string, error) {
	values := make(map[string]string, len(params))
	for i := 0; i < len(params); i++ {
		p := params[i]
		label := p.Name
		if i == 0 {
			label += " \033[2m(empty to go back)\033[0m"
		}
		prompt := promptui.Prompt{
			Label: label,
		}
		val, err := prompt.Run()
		if err != nil {
			return nil, err
		}
		if val == "" {
			if i == 0 {
				return nil, errBack
			}
			// Re-prompt non-first required fields
			i--
			continue
		}
		values[p.Name] = val
	}
	return values, nil
}

// promptSKFieldValues prompts for sort key field values, supporting partial entry
// for begins_with mode (user can leave trailing fields blank).
// Returns the collected values.
// If the user enters empty on the first field, returns errBack.
func promptSKFieldValues(params []ddbcli.Param, allowPartial bool) (map[string]string, error) {
	values := make(map[string]string, len(params))
	for i, p := range params {
		label := p.Name
		if allowPartial {
			label += " (enter to skip)"
		}
		if i == 0 {
			label += " \033[2m(empty to go back)\033[0m"
		}
		prompt := promptui.Prompt{
			Label:     label,
			AllowEdit: allowPartial,
		}
		val, err := prompt.Run()
		if err != nil {
			return nil, err
		}
		if val == "" {
			if i == 0 {
				return nil, errBack
			}
			if allowPartial {
				// Stop at first empty field for prefix building
				break
			}
		}
		values[p.Name] = val
	}
	return values, nil
}

// SK operator names for the interactive selector.
// "begins with" is first (default) since it's the most common query pattern.
var skOperatorNames = []string{
	"begins with",
	"equals",
	"greater than or equal (>=)",
	"greater than (>)",
	"less than or equal (<=)",
	"less than (<)",
	"between",
}

// skOpFromLabel maps the human-readable label to the internal operator name.
var skOpFromLabel = map[string]string{
	"equals":                     "=",
	"begins with":                "begins_with",
	"greater than or equal (>=)": "gte",
	"greater than (>)":           "gt",
	"less than or equal (<=)":    "lte",
	"less than (<)":              "lt",
	"between":                    "between",
}

// promptSKOperator prompts the user to select a sort key operator.
// Returns the internal operator name.
func promptSKOperator() (string, error) {
	_, result, err := selectWithBack("SK condition", skOperatorNames)
	if err != nil {
		return "", err
	}

	return skOpFromLabel[result], nil
}

// printKeyPreview prints the resolved key values to stderr for visual confirmation.
func printKeyPreview(label, value string) {
	fmt.Fprintf(os.Stderr, "  %s = %s\n", label, value)
}

// interactiveGet runs the interactive flow for `ddb get`.
// Prompts for entity (if not provided), then field values, shows key preview, returns match + values.
// Supports back navigation from field values to entity selection.
func interactiveGet(schemas []schema.Schema, entityName string) (ddbcli.EntityMatch, map[string]string, error) {
	var match ddbcli.EntityMatch
	entityFixed := entityName != ""

selectEntity:
	if entityFixed {
		m, ok := ddbcli.FindEntity(schemas, entityName)
		if !ok {
			return ddbcli.EntityMatch{}, nil, fmt.Errorf("entity %q not found in schema", entityName)
		}
		match = m
	} else {
		m, err := promptEntity(schemas)
		if err != nil {
			return ddbcli.EntityMatch{}, nil, err
		}
		match = m
	}

	// Prompt for all required field values
	params := ddbcli.RequiredParams(match.Entity)
	values, err := promptFieldValues(params)
	if err != nil {
		if errors.Is(err, errBack) {
			if entityFixed {
				return ddbcli.EntityMatch{}, nil, err
			}
			goto selectEntity
		}
		return ddbcli.EntityMatch{}, nil, err
	}

	// Show key preview
	pk, err := ddbcli.BuildKeyFromEntity(match.Entity.PartitionKeyPattern, match.Entity, values)
	if err == nil {
		printKeyPreview("pk", pk)
	}
	if match.Table.SortKey != nil && match.Entity.SortKeyPattern != "" {
		sk, err := ddbcli.BuildKeyFromEntity(match.Entity.SortKeyPattern, match.Entity, values)
		if err == nil {
			printKeyPreview("sk", sk)
		}
	}

	return match, values, nil
}

// interactiveQuery runs the interactive flow for `ddb query`.
// Prompts for entity, index, PK fields, SK operator + fields, shows key preview.
// Returns match, index info, PK values, SK conditions.
// Supports "← back" navigation between entity → index → SK operator steps.
func interactiveQuery(schemas []schema.Schema, entityName string) (
	match ddbcli.EntityMatch,
	idxChoice indexChoice,
	pkValues map[string]string,
	skConds []skCondition,
	err error,
) {
	entityFixed := entityName != ""

selectEntity:
	if entityFixed {
		var ok bool
		match, ok = ddbcli.FindEntity(schemas, entityName)
		if !ok {
			err = fmt.Errorf("entity %q not found in schema", entityName)
			return
		}
	} else {
		match, err = promptEntity(schemas)
		if err != nil {
			return
		}
	}

selectIndex:
	// Prompt for index
	idxChoice, err = promptIndex(match)
	if err != nil {
		if errors.Is(err, errBack) {
			if entityFixed {
				// Can't go back past the fixed entity — treat as cancel
				return
			}
			goto selectEntity
		}
		return
	}

	// Determine PK and SK params based on chosen index
	var pkParams, skParams []ddbcli.Param
	if idxChoice.IsGSI {
		pkParams, skParams, err = ddbcli.GSIParams(match.Entity, idxChoice.Name)
		if err != nil {
			return
		}
	} else {
		pkParams = ddbcli.RequiredPKParams(match.Entity)
		skParams = ddbcli.RequiredSKParams(match.Entity)
	}

	// Prompt for PK values
	pkValues, err = promptFieldValues(pkParams)
	if err != nil {
		if errors.Is(err, errBack) {
			goto selectIndex
		}
		return
	}

	// Show PK preview
	pkVal, buildErr := ddbcli.BuildKeyFromEntity(idxChoice.PKPattern, match.Entity, pkValues)
	if buildErr == nil {
		printKeyPreview("pk", pkVal)
	}

	// If there are SK fields, prompt for operator and values
	if len(skParams) > 0 {
		// Reset skConds each time we re-enter operator selection (from back)
		skConds = nil
		var op string
	selectOp:
		op, err = promptSKOperator()
		if err != nil {
			if errors.Is(err, errBack) {
				goto selectIndex
			}
			return
		}

		switch op {
		case "between":
			// Prompt start values
			fmt.Fprintf(os.Stderr, "Start from:\n")
			var startVals map[string]string
			startVals, err = promptFieldValues(skParams)
			if err != nil {
				if errors.Is(err, errBack) {
					goto selectOp
				}
				return
			}
			fmt.Fprintf(os.Stderr, "End at:\n")
			var endVals map[string]string
			endVals, err = promptFieldValues(skParams)
			if err != nil {
				if errors.Is(err, errBack) {
					goto selectOp
				}
				return
			}
			// Build conditions using the first SK field's name
			field := skParams[0].Name
			skConds = append(skConds,
				skCondition{field: field, op: "start", value: startVals[field]},
				skCondition{field: field, op: "end", value: endVals[field]},
			)
			// Preview
			startSK, e1 := ddbcli.BuildKeyFromEntity(idxChoice.SKPattern, match.Entity, startVals)
			endSK, e2 := ddbcli.BuildKeyFromEntity(idxChoice.SKPattern, match.Entity, endVals)
			if e1 == nil && e2 == nil {
				printKeyPreview("sk between", startSK+" AND "+endSK)
			}

		case "begins_with":
			// Allow partial field entry
			var skVals map[string]string
			skVals, err = promptSKFieldValues(skParams, true)
			if err != nil {
				if errors.Is(err, errBack) {
					goto selectOp
				}
				return
			}
			if len(skVals) > 0 {
				field := skParams[0].Name
				skConds = append(skConds, skCondition{field: field, op: "begins_with", value: skVals[field]})
				prefix, _ := ddbcli.BuildKeyPrefix(idxChoice.SKPattern, match.Entity, skVals)
				printKeyPreview("sk begins_with", prefix)
			}

		default:
			// Single-value operators: =, gt, gte, lt, lte
			var skVals map[string]string
			skVals, err = promptFieldValues(skParams)
			if err != nil {
				if errors.Is(err, errBack) {
					goto selectOp
				}
				return
			}
			field := skParams[0].Name
			skConds = append(skConds, skCondition{field: field, op: op, value: skVals[field]})
			skVal, buildErr := ddbcli.BuildKeyFromEntity(idxChoice.SKPattern, match.Entity, skVals)
			if buildErr == nil {
				opLabel := op
				if op == "=" {
					opLabel = "="
				}
				printKeyPreview("sk "+opLabel, skVal)
			}
		}
	} else if idxChoice.SKPattern != "" {
		// Literal SK pattern — show it
		prefix := ddbcli.LiteralPrefix(idxChoice.SKPattern)
		if prefix == idxChoice.SKPattern && prefix != "" {
			printKeyPreview("sk", prefix)
		}
	}

	return
}

// interactiveScan runs the interactive flow for `ddb scan`.
// Prompts for entity (if not provided).
func interactiveScan(schemas []schema.Schema, entityName string) (ddbcli.EntityMatch, error) {
	if entityName != "" {
		match, ok := ddbcli.FindEntity(schemas, entityName)
		if !ok {
			return ddbcli.EntityMatch{}, fmt.Errorf("entity %q not found in schema", entityName)
		}
		return match, nil
	}
	return promptEntity(schemas)
}

// allEntityNames returns all entity type names from schemas.
func allEntityNames(schemas []schema.Schema) []string {
	var names []string
	for _, s := range schemas {
		for _, t := range s.Tables {
			for _, e := range t.Entities {
				names = append(names, e.Type)
			}
		}
	}
	return names
}

// generateGetExamples generates schema-aware example commands for `ddb get`.
// Returns example lines (without leading "  ") or nil if schemas can't be loaded.
func generateGetExamples() []string {
	schemas, err := loadSchemas()
	if err != nil {
		return nil
	}

	var examples []string
	seen := 0
	for _, s := range schemas {
		for _, t := range s.Tables {
			for _, e := range t.Entities {
				if seen >= 3 {
					break
				}
				params := ddbcli.RequiredParams(e)
				var args []string
				for _, p := range params {
					args = append(args, p.Name+"=<"+p.Name+">")
				}
				examples = append(examples, fmt.Sprintf("ddb get %s %s", e.Type, strings.Join(args, " ")))
				seen++
			}
		}
	}
	return examples
}

// generateQueryExamples generates schema-aware example commands for `ddb query`.
func generateQueryExamples() []string {
	schemas, err := loadSchemas()
	if err != nil {
		return nil
	}

	var examples []string
	for _, s := range schemas {
		for _, t := range s.Tables {
			for _, e := range t.Entities {
				pkParams := ddbcli.RequiredPKParams(e)
				skParams := ddbcli.RequiredSKParams(e)

				var pkArgs []string
				for _, p := range pkParams {
					pkArgs = append(pkArgs, p.Name+"=<"+p.Name+">")
				}
				base := fmt.Sprintf("ddb query %s %s", e.Type, strings.Join(pkArgs, " "))

				// PK-only query
				examples = append(examples, base)

				// If there are SK fields, show begins_with example
				if len(skParams) > 0 {
					examples = append(examples, fmt.Sprintf("%s %s.begins_with=<prefix>", base, skParams[0].Name))
				}

				// GSI examples
				for _, m := range e.GSIMappings {
					gsiPK, _, _ := ddbcli.GSIParams(e, m.GSI)
					var gsiArgs []string
					for _, p := range gsiPK {
						gsiArgs = append(gsiArgs, p.Name+"=<"+p.Name+">")
					}
					examples = append(examples, fmt.Sprintf("ddb query %s --gsi %s %s", e.Type, m.GSI, strings.Join(gsiArgs, " ")))
				}

				if len(examples) >= 6 {
					return examples
				}
			}
		}
	}
	return examples
}

// generateScanExamples generates schema-aware example commands for `ddb scan`.
func generateScanExamples() []string {
	schemas, err := loadSchemas()
	if err != nil {
		return nil
	}

	var examples []string
	seen := 0
	for _, s := range schemas {
		for _, t := range s.Tables {
			for _, e := range t.Entities {
				if seen >= 3 {
					break
				}
				examples = append(examples, fmt.Sprintf("ddb scan %s", e.Type))
				seen++
			}
		}
	}
	return examples
}

// formatExamples formats example lines with 2-space indent.
func formatExamples(examples []string) string {
	var b strings.Builder
	for _, ex := range examples {
		b.WriteString("  ")
		b.WriteString(ex)
		b.WriteString("\n")
	}
	return b.String()
}

// promptNextPage asks the user whether to fetch the next page of results.
// Returns true if the user wants to continue, false to stop.
func promptNextPage() bool {
	fmt.Fprintf(os.Stderr, "Fetch next page? [Y/n] ")
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		return false
	}
	answer := strings.TrimSpace(strings.ToLower(scanner.Text()))
	return answer == "" || answer == "y" || answer == "yes"
}

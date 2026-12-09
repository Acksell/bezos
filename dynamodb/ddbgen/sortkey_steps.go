package ddbgen

import (
	"fmt"
	"slices"
	"strings"
)

// sortKeyStep is the template data of the query methods of one field of a
// sort key.
//
// A sort key such as "ORDER#{orderID}#LINE#{line}" has one step per field.
// The methods of the first step are on the query that Partition returns.
// Setting a field returns the type of the next step, so a later field can
// only be reached with every field before it set.
type sortKeyStep struct {
	// Type is the generated type the methods of the step are on.
	Type string
	// First is true for the first field. Its Type is the query that
	// Partition returns, which the step does not declare.
	First bool
	// Last is true for the last field. Setting it gives the whole sort key.
	Last bool
	// Next is the Type of the next step, empty for the last one.
	Next string

	// indexDoc names the index in comments: "the primary index".
	indexDoc string
	// QueryDef is the type of the final query, without its type argument.
	QueryDef string
	// finalDoc names that type in comments.
	finalDoc string
	// Entity is the type the query decodes its items into.
	Entity string
	GSI    bool

	// Name begins the names of the methods that compare the field. It is
	// the field's param with a capital: "OrderID" for OrderIDBetween.
	Name string
	// Setter is the name of the method that sets the field: "SetOrderID".
	Setter string
	Param  paramData
	// set and later are the names of the fields before and after this one.
	set   []string
	later []string
	// insideDoc is a sentence for the comment of a range method of the
	// first field, on the literal text the range stays inside. It is empty
	// when the sort key begins with none.
	insideDoc string

	// NextPrefix is the Go expression of the sort key up to the next field,
	// with this field set to its param. It is empty for the last field.
	NextPrefix string
	// EqualsCond is the Go expression of the sort key condition that sets
	// the last field. It is empty for an earlier one.
	EqualsCond string
	// The Go expressions of the sort key condition of each other method.
	BeginsWithCond         string
	BetweenCond            string
	GreaterThanCond        string
	GreaterThanOrEqualCond string
	LessThanCond           string
	LessThanOrEqualCond    string
}

// goTerm is one operand of a Go string concatenation: literal text, or a Go
// expression.
type goTerm struct {
	text    string
	literal bool
}

func lit(s string) goTerm  { return goTerm{text: s, literal: true} }
func code(s string) goTerm { return goTerm{text: s} }

// concat is the Go expression that joins terms. Literal text next to
// literal text becomes one string literal.
func concat(terms ...goTerm) string {
	var exprs []string
	var text string
	flush := func() {
		if text != "" {
			exprs = append(exprs, fmt.Sprintf("%q", text))
			text = ""
		}
	}
	for _, term := range terms {
		if term.literal {
			text += term.text
			continue
		}
		flush()
		exprs = append(exprs, term.text)
	}
	flush()
	return joinExprParts(exprs)
}

// setterPrefix begins the name of the method that sets a field. Without it
// that method would be named after the field alone, and the method of a
// field named Build or Projection would be one of the methods every
// generated query has. The other methods of a field end in what they
// compare with, such as Between, so they need no prefix.
const setterPrefix = "Set"

// sortKeySteps are the steps of the sort key kd of a query. typePrefix
// begins the names of its generated types: "OrderPrimary" gives
// OrderPrimaryQuery for the first step. A key without fields has no steps.
//
// gsi is the name of the GSI the query is on, empty for the primary index.
func sortKeySteps(kd *keyData, typePrefix, entity, gsi string, discriminated, ambiguous bool) ([]sortKeyStep, error) {
	if kd == nil || kd.IsConstant {
		return nil, nil
	}
	// fields are the field parts of the key, each with the literal text
	// that follows it. leading is the literal text before the first one.
	type field struct {
		part  keyPart
		after string
	}
	var leading string
	var fields []field
	for _, part := range kd.parts {
		switch {
		case part.spec != nil:
			fields = append(fields, field{part: part})
		case len(fields) == 0:
			leading += part.literal
		default:
			fields[len(fields)-1].after += part.literal
		}
	}

	stepType := func(i int) string {
		if i == 0 {
			return typePrefix + "Query"
		}
		return typePrefix + capitalize(kd.Params[fields[i-1].part.param].Name) + "Query"
	}
	names := make([]string, len(fields))
	for i, f := range fields {
		names[i] = kd.Params[f.part.param].Name
	}

	steps := make([]sortKeyStep, 0, len(fields))
	for i, f := range fields {
		p := kd.Params[f.part.param]
		step := sortKeyStep{
			Type:     stepType(i),
			First:    i == 0,
			Last:     i == len(fields)-1,
			indexDoc: "the primary index",
			QueryDef: "ddbsdk.QueryDef",
			finalDoc: "QueryDef",
			Entity:   entity,
			GSI:      gsi != "",
			Name:     capitalize(p.Name),
			Setter:   setterPrefix + capitalize(p.Name),
			Param:    p,
			set:      names[:i],
			later:    names[i+1:],
		}
		if step.GSI {
			step.indexDoc = "the " + gsi + " GSI"
			step.QueryDef = "ddbsdk.GSIQueryDef"
			step.finalDoc = "query"
		}
		if !step.Last {
			step.Next = stepType(i + 1)
		}

		// prefix is the sort key before the field: literal text for the
		// first field, and what the fields set so far give for a later one.
		prefix, prefixed := lit(leading), leading != ""
		if i > 0 {
			prefix, prefixed = code("q.skPrefix"), true
		}
		after, last := lit(f.after), lit(lastRune)

		value := func(suffix string) (goTerm, error) {
			res, err := kd.fieldExpr(f.part, p.Name+suffix)
			return code(res.Expr), err
		}
		v, err := value("")
		if err != nil {
			return nil, err
		}
		start, err := value("Start")
		if err != nil {
			return nil, err
		}
		end, err := value("End")
		if err != nil {
			return nil, err
		}

		// The bounds of a range on the field. On the last field a bound is
		// one sort key. On an earlier field the fields after it are open:
		// a bound that includes the value starts at the first sort key
		// with that value or ends at the last one, and a bound that
		// excludes it does the opposite.
		lowIncl := func(a goTerm) string { return concat(prefix, a) }
		lowExcl := func(a goTerm) string { return concat(prefix, a, after, last) }
		highIncl := func(b goTerm) string { return concat(prefix, b, after, last) }
		highExcl := func(b goTerm) string { return concat(prefix, b, after) }
		if step.Last {
			exact := func(x goTerm) string { return concat(prefix, x, after) }
			lowIncl, lowExcl, highIncl, highExcl = exact, exact, exact, exact
		}
		// floor and ceil are the first and the last sort key that begin
		// with prefix. A range with one bound ends there, so it does not
		// leave the sort keys that begin with prefix.
		floor, ceil := concat(prefix), concat(prefix, last)

		if step.Last {
			step.EqualsCond = fmt.Sprintf("ddbsdk.Equals(%s)", concat(prefix, v, after))
		} else {
			step.NextPrefix = concat(prefix, v, after)
		}
		step.BeginsWithCond = fmt.Sprintf("ddbsdk.BeginsWith(%s)", concat(prefix, code("prefix")))
		step.BetweenCond = fmt.Sprintf("ddbsdk.Between(%s, %s)", lowIncl(start), highIncl(end))
		if prefixed {
			step.GreaterThanCond = fmt.Sprintf("ddbsdk.BetweenExcludingStart(%s, %s)", lowExcl(v), ceil)
			step.GreaterThanOrEqualCond = fmt.Sprintf("ddbsdk.Between(%s, %s)", lowIncl(v), ceil)
			step.LessThanCond = fmt.Sprintf("ddbsdk.BetweenExcludingEnd(%s, %s)", floor, highExcl(v))
			step.LessThanOrEqualCond = fmt.Sprintf("ddbsdk.Between(%s, %s)", floor, highIncl(v))
		} else {
			step.GreaterThanCond = fmt.Sprintf("ddbsdk.GreaterThan(%s)", lowExcl(v))
			step.GreaterThanOrEqualCond = fmt.Sprintf("ddbsdk.GreaterThanOrEqual(%s)", lowIncl(v))
			step.LessThanCond = fmt.Sprintf("ddbsdk.LessThan(%s)", highExcl(v))
			step.LessThanOrEqualCond = fmt.Sprintf("ddbsdk.LessThanOrEqual(%s)", highIncl(v))
		}

		if step.First && prefixed {
			step.insideDoc = fmt.Sprintf("The query still reads only sort keys that begin with %q, %s",
				leading, otherEntitiesDoc(discriminated, ambiguous))
		}
		steps = append(steps, step)
	}
	return steps, nil
}

// TypeDoc is the comment of the type of the step, as comment lines.
func (s sortKeyStep) TypeDoc() string {
	set := listDoc(s.set)
	return commentLines(fmt.Sprintf("%s is a query builder for %s with the %s of the sort key set. "+
		"It reads every sort key with that %s. Its methods narrow it by %s.",
		s.Type, s.indexDoc, set, set, s.Param.Name))
}

// Doc is the comment of a method of the step, as comment lines. method is
// what follows Name in the name of the method, and empty for the method
// that sets the field.
func (s sortKeyStep) Doc(method string) (string, error) {
	n := s.Param.Name
	// first says what the method does. rest are the sentences of a second
	// paragraph, on the other fields of the sort key.
	var first string
	var rest []string
	if method == "" {
		set := listDoc(append(slices.Clip(s.set), n))
		if s.Last {
			first = fmt.Sprintf("%s sets the %s of the sort key and returns the final %s.", s.Setter, n, s.finalDoc)
			rest = append(rest, fmt.Sprintf("The query reads only the sort key with that %s.", set))
		} else {
			first = fmt.Sprintf("%s sets the %s of the sort key.", s.Setter, n)
			rest = append(rest, fmt.Sprintf("The returned query reads every sort key with that %s. Its methods narrow it by %s.", set, s.later[0]))
		}
		return commentLines(first) + "\n//\n" + commentLines(strings.Join(rest, " ")), nil
	}

	var reads string
	switch method {
	case "BeginsWith":
		reads = "begins with prefix"
	case "Between":
		reads = fmt.Sprintf("is from %sStart to %sEnd, both included", n, n)
	case "GreaterThan":
		reads = "sorts after the given one"
	case "GreaterThanOrEqual":
		reads = "is the given one or sorts after it"
	case "LessThan":
		reads = "sorts before the given one"
	case "LessThanOrEqual":
		reads = "is the given one or sorts before it"
	default:
		return "", fmt.Errorf("no comment for the sort key method %q", method)
	}
	first = fmt.Sprintf("%s%s reads the sort keys whose %s %s. It returns the final %s.", s.Name, method, n, reads, s.finalDoc)
	if len(s.set) > 0 {
		applies := "applies"
		if len(s.set) > 1 {
			applies = "apply"
		}
		rest = append(rest, fmt.Sprintf("The %s set before still %s.", listDoc(s.set), applies))
	}
	if len(s.later) > 0 {
		rest = append(rest, fmt.Sprintf("The %s can be anything.", listDoc(s.later)))
	}
	if s.insideDoc != "" && method != "BeginsWith" && method != "Between" {
		rest = append(rest, s.insideDoc)
	}
	if len(rest) == 0 {
		return commentLines(first), nil
	}
	return commentLines(first) + "\n//\n" + commentLines(strings.Join(rest, " ")), nil
}

// capitalize is s with a capital first letter.
func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// listDoc names the fields in a comment: "region", "region and day",
// "region, day and id".
func listDoc(names []string) string {
	switch len(names) {
	case 0:
		return ""
	case 1:
		return names[0]
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

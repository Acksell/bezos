// Package ast contains the AST for condition expressions: the
// ConditionExpression of a write and the FilterExpression of a query or
// scan. Key conditions, update expressions and projections have their own
// packages.
package ast

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/acksell/bezos/dynamodb/ddbstore/astutil"
	"github.com/acksell/bezos/dynamodb/ddbstore/internal/number"
)

// Condition is the root interface for all AST nodes for Conditions.
//
// DB uses parser for conditionexpression
// which returns this AST to use for
// interpreting and evaluating the condition
// against a given DDB document
type Condition interface {
	// Eval evaluates the condition against a given document
	Eval(input Input, doc map[string]AttributeValue) bool

	// Traverse(visitor Visitor, input Input)
}

// Expression is an interface for that is used as operands in comparisons and function calls.
type Expression interface {
	// GetValue returns an operand to be used in conditions.
	// The bool indicates whether the value exists/could be resolved.
	GetValue(input Input, doc map[string]AttributeValue) (*Operand, bool)

	// Traverse(visitor Visitor, input Input)
}

// todo only use in parser?
type Input struct {
	ExpressionNames  map[string]string
	ExpressionValues map[string]AttributeValue
}

type AttributeValue struct {
	Value any
	Type  AttributeType
}

// Operand is a resolved value: an attribute of the item, or a value from
// the request.
type Operand = AttributeValue

// A value is held as its Type and one of these Go types:
//
//	STRING      string
//	NUMBER      string, in any notation DynamoDB accepts
//	BINARY      []byte
//	BOOL        bool
//	NULL        nil
//	STRING_SET  []string
//	NUMBER_SET  []string
//	BINARY_SET  [][]byte
//	LIST        []AttributeValue
//	MAP         map[string]AttributeValue

// invalid aborts evaluation with a message for the caller. The parser and
// conditionexpr.Compile recover it and return it as an error.
func invalid(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}

func toNumber(v any) number.Number {
	n, err := number.Parse(astutil.CastTo[string](v, "number"))
	if err != nil {
		invalid("%v", err)
	}
	return n
}

// equal reports whether two values are the same DynamoDB value. Values of
// different types are never equal, numbers are compared as numbers whatever
// their notation, and sets are compared without regard to order.
func equal(a, b AttributeValue) bool {
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case STRING:
		return a.Value.(string) == b.Value.(string)
	case NUMBER:
		return toNumber(a.Value) == toNumber(b.Value)
	case BINARY:
		return bytes.Equal(a.Value.([]byte), b.Value.([]byte))
	case BOOL:
		return a.Value.(bool) == b.Value.(bool)
	case NULL:
		return true
	case STRING_SET, NUMBER_SET, BINARY_SET:
		as, bs := setMembers(a), setMembers(b)
		if len(as) != len(bs) {
			return false
		}
		for _, member := range as {
			if !contains(bs, member) {
				return false
			}
		}
		return true
	case LIST:
		al, bl := a.Value.([]AttributeValue), b.Value.([]AttributeValue)
		if len(al) != len(bl) {
			return false
		}
		for i := range al {
			if !equal(al[i], bl[i]) {
				return false
			}
		}
		return true
	case MAP:
		am, bm := a.Value.(map[string]AttributeValue), b.Value.(map[string]AttributeValue)
		if len(am) != len(bm) {
			return false
		}
		for k, av := range am {
			bv, ok := bm[k]
			if !ok || !equal(av, bv) {
				return false
			}
		}
		return true
	default:
		invalid("unsupported attribute type %s", a.Type)
		return false
	}
}

// setMembers returns the members of a set as scalar values.
func setMembers(set AttributeValue) []AttributeValue {
	var members []AttributeValue
	switch set.Type {
	case STRING_SET:
		for _, s := range set.Value.([]string) {
			members = append(members, AttributeValue{Value: s, Type: STRING})
		}
	case NUMBER_SET:
		for _, n := range set.Value.([]string) {
			members = append(members, AttributeValue{Value: n, Type: NUMBER})
		}
	case BINARY_SET:
		for _, b := range set.Value.([][]byte) {
			members = append(members, AttributeValue{Value: b, Type: BINARY})
		}
	}
	return members
}

func contains(values []AttributeValue, v AttributeValue) bool {
	for _, candidate := range values {
		if equal(candidate, v) {
			return true
		}
	}
	return false
}

// compare orders two values. Only strings, numbers and binary values have
// an order, and only against a value of their own type; ok is false for
// every other pair, and a comparison of such a pair does not hold.
func compare(a, b AttributeValue) (cmp int, ok bool) {
	if a.Type != b.Type {
		return 0, false
	}
	switch a.Type {
	case STRING:
		return strings.Compare(a.Value.(string), b.Value.(string)), true
	case NUMBER:
		return toNumber(a.Value).Cmp(toNumber(b.Value)), true
	case BINARY:
		return bytes.Compare(a.Value.([]byte), b.Value.([]byte)), true
	default:
		return 0, false
	}
}

func NewComparison(operator, left, right any) *Comparison {
	op := astutil.String(operator)
	l := astutil.CastTo[Expression](left)
	r := astutil.CastTo[Expression](right)
	return &Comparison{Operator: op, Left: l, Right: r}
}

// Comparison represents binary comparison operations (e.g. =, <, >)
type Comparison struct {
	Operator string     // e.g., "=" or ">"
	Left     Expression // left operand
	Right    Expression // right operand
}

const (
	// Comparison operators
	Equal          = "="
	NotEqual       = "<>"
	LessThan       = "<"
	LessOrEqual    = "<="
	GreaterThan    = ">"
	GreaterOrEqual = ">="
)

func (c *Comparison) Eval(input Input, doc map[string]AttributeValue) bool {
	left, leftOk := c.Left.GetValue(input, doc)
	right, rightOk := c.Right.GetValue(input, doc)
	exist := leftOk && rightOk

	switch c.Operator {
	case Equal:
		return exist && equal(*left, *right)
	case NotEqual:
		// The negation of "=": a missing attribute is not equal to anything.
		return !(exist && equal(*left, *right))
	}
	if !exist {
		return false
	}
	cmp, ok := compare(*left, *right)
	if !ok {
		return false
	}
	switch c.Operator {
	case GreaterThan:
		return cmp > 0
	case LessThan:
		return cmp < 0
	case GreaterOrEqual:
		return cmp >= 0
	case LessOrEqual:
		return cmp <= 0
	default:
		invalid("unsupported operator %s", c.Operator)
		return false
	}
}

func NewBetweenExpr(val, low, high any) *BetweenExpr {
	v := astutil.CastTo[Expression](val)
	lo := astutil.CastTo[Expression](low)
	hi := astutil.CastTo[Expression](high)
	return &BetweenExpr{v, lo, hi}
}

func (b *BetweenExpr) Eval(input Input, doc map[string]AttributeValue) bool {
	lo, loOk := b.Low.GetValue(input, doc)
	hi, hiOk := b.High.GetValue(input, doc)
	if loOk && hiOk && isValue(b.Low) && isValue(b.High) {
		// DynamoDB rejects bounds it can see are the wrong way round.
		if cmp, ok := compare(*lo, *hi); ok && cmp > 0 {
			invalid("The BETWEEN operator requires upper bound to be greater than or equal to lower bound")
		}
	}
	val, valOk := b.Val.GetValue(input, doc)
	if !loOk || !hiOk || !valOk {
		return false
	}
	aboveLow, ok1 := compare(*val, *lo)
	belowHigh, ok2 := compare(*val, *hi)
	return ok1 && ok2 && aboveLow >= 0 && belowHigh <= 0
}

func isValue(e Expression) bool {
	_, ok := e.(*ExpressionAttributeValue)
	return ok
}

type BetweenExpr struct {
	Val  Expression
	Low  Expression
	High Expression
}

func NewContainsExpr(container, val any) *ContainsExpr {
	c := astutil.CastTo[[]Expression](container)
	v := astutil.CastTo[Expression](val)
	return &ContainsExpr{c, v}
}

func (c *ContainsExpr) Eval(input Input, doc map[string]AttributeValue) bool {
	val, valOk := c.Val.GetValue(input, doc)
	if !valOk {
		return false
	}
	for _, item := range c.Container {
		itemVal, itemOk := item.GetValue(input, doc)
		if itemOk && equal(*val, *itemVal) {
			return true
		}
	}
	return false
}

// ContainsExpr is the IN operator: Val IN (Container...).
type ContainsExpr struct {
	Container []Expression
	Val       Expression
}

func NewAndCondition(left, right any) *LogicalOp {
	l := astutil.CastTo[Condition](left)
	r := astutil.CastTo[Condition](right)
	return &LogicalOp{Operator: "AND", Left: l, Right: r}
}

func NewOrCondition(left, right any) *LogicalOp {
	l := astutil.CastTo[Condition](left)
	r := astutil.CastTo[Condition](right)
	return &LogicalOp{Operator: "OR", Left: l, Right: r}
}

func NewNotCondition(cond any) *LogicalOp {
	c := astutil.CastTo[Condition](cond)
	return &LogicalOp{Operator: "NOT", Left: c}
}

// LogicalOp represents logical operations like AND, OR, NOT
type LogicalOp struct {
	Operator string // "AND", "OR", or "NOT"
	Left     Condition
	Right    Condition
}

const (
	// Logical operators
	AND = "AND"
	OR  = "OR"
	NOT = "NOT"
)

func (l *LogicalOp) Eval(input Input, doc map[string]AttributeValue) bool {
	switch l.Operator {
	case "AND":
		return l.Left.Eval(input, doc) && l.Right.Eval(input, doc)
	case "OR":
		return l.Left.Eval(input, doc) || l.Right.Eval(input, doc)
	case "NOT":
		return !l.Left.Eval(input, doc)
	}
	invalid("unsupported logical operator %s", l.Operator)
	return false
}

func NewAttributePathExpr(head, tail any) *AttributePath {
	parts := []*AttributePathPart{
		NewAttributePathPart(head),
	}
	switch t := tail.(type) {
	case string:
		parts = append(parts, NewAttributePathPart(tail))
	case int:
		parts = append(parts, NewAttributePathPart(tail))
	case []any:
		for _, v := range t {
			parts = append(parts, NewAttributePathPart(v))
		}
	}
	return &AttributePath{Parts: parts}
}

// AttributePath represents a document path (e.g., "user.profile.age")
type AttributePath struct {
	Parts []*AttributePathPart
}

// Ensure AttributePath implements Expression
func (p *AttributePath) GetValue(input Input, doc map[string]AttributeValue) (*Operand, bool) {
	v, exists := resolvePath(p.Parts, input, doc)
	if !exists {
		return nil, false
	}
	return &Operand{Value: v.Value, Type: v.Type}, true
}

func NewAttributePathPart(p any) *AttributePathPart {
	switch v := p.(type) {
	case string:
		// todo: verify that each pathpart needs validation, or if just the first pathpart needs it.
		// e.g. it's unclear whether the path "comment.text" is valid (both comment and text are reserved words).
		if astutil.IsReservedName(v) {
			panic(fmt.Sprintf("attribute name %q is reserved, use ExpressionAttributeNames instead", v))
		}
		return &AttributePathPart{Identifier: &Identifier{Name: &v}}
	case int:
		return &AttributePathPart{Index: &v}
	case *ExpressionAttributeName:
		return &AttributePathPart{Identifier: &Identifier{NameExpression: v}}
	default:
		panic(fmt.Sprintf("unsupported path part %T", p))
	}
}

type AttributePathPart struct {
	// only one is non-nil
	Identifier *Identifier
	Index      *int
}

// resolvePath follows a document path into the item. A path that does not
// lead anywhere, because an attribute is missing, a list is too short, or a
// step goes through a value that is not a map or list, does not exist.
func resolvePath(path []*AttributePathPart, input Input, doc map[string]AttributeValue) (AttributeValue, bool) {
	if len(path) == 0 {
		panic("empty path")
	}
	attr := AttributeValue{Value: doc, Type: MAP}
	for _, part := range path {
		switch {
		case part.Identifier != nil:
			if attr.Type != MAP {
				return AttributeValue{}, false
			}
			next, exists := attr.Value.(map[string]AttributeValue)[part.Identifier.GetName(input)]
			if !exists {
				return AttributeValue{}, false
			}
			attr = next
		case part.Index != nil:
			if attr.Type != LIST {
				return AttributeValue{}, false
			}
			list := attr.Value.([]AttributeValue)
			if *part.Index < 0 || *part.Index >= len(list) {
				return AttributeValue{}, false
			}
			attr = list[*part.Index]
		default:
			panic("path part has neither a name nor an index")
		}
	}
	return attr, true
}

type AttributeType string

const (
	STRING     AttributeType = "S"
	NUMBER     AttributeType = "N"
	BINARY     AttributeType = "B"
	NUMBER_SET AttributeType = "NS"
	STRING_SET AttributeType = "SS"
	BINARY_SET AttributeType = "BS"
	BOOL       AttributeType = "BOOL"
	NULL       AttributeType = "NULL"
	LIST       AttributeType = "L"
	MAP        AttributeType = "M"
)

type funcDef struct {
	nArgs int
	typ   AttributeType
}

var funcs = map[string]funcDef{
	"attribute_exists":     {nArgs: 1, typ: BOOL},
	"attribute_not_exists": {nArgs: 1, typ: BOOL},
	"attribute_type":       {nArgs: 2, typ: BOOL},
	"begins_with":          {nArgs: 2, typ: BOOL},
	"contains":             {nArgs: 2, typ: BOOL},
	"size":                 {nArgs: 1, typ: NUMBER},
}

// FunctionCall represents function calls like "attribute_exists" or "begins_with"
type FunctionCall struct {
	FunctionName  string
	Args          []Expression
	AttributeType AttributeType
}

func NewFunctionCallExpr(namev, argsv any) *FunctionCall {
	name := astutil.String(namev)
	args := astutil.CastTo[[]Expression](argsv)
	def, found := funcs[name]
	if !found {
		invalid("Invalid function name; function: %s", name)
	}
	if len(args) != def.nArgs {
		invalid("Incorrect number of operands for operator or function; operator or function: %s, number of operands: %d", name, len(args))
	}
	if _, ok := args[0].(*AttributePath); !ok {
		invalid("The first operand of %s must be a document path", name)
	}
	return &FunctionCall{FunctionName: name, Args: args, AttributeType: def.typ}
}

// path returns the document path every function takes as first operand.
func (f *FunctionCall) path() *AttributePath {
	return f.Args[0].(*AttributePath)
}

// GetValue evaluates a function used as an operand. Only size returns a
// value; the others are conditions, see Eval.
func (f *FunctionCall) GetValue(input Input, doc map[string]AttributeValue) (*Operand, bool) {
	if f.FunctionName != "size" {
		invalid("The function is not allowed to be used this way in an expression; function: %s", f.FunctionName)
	}
	attr, exists := resolvePath(f.path().Parts, input, doc)
	if !exists {
		return nil, false
	}
	var size int
	switch attr.Type {
	case STRING:
		size = utf8.RuneCountInString(attr.Value.(string))
	case BINARY:
		size = len(attr.Value.([]byte))
	case STRING_SET, NUMBER_SET:
		size = len(attr.Value.([]string))
	case BINARY_SET:
		size = len(attr.Value.([][]byte))
	case LIST:
		size = len(attr.Value.([]AttributeValue))
	case MAP:
		size = len(attr.Value.(map[string]AttributeValue))
	default:
		// Numbers, booleans and nulls have no size.
		return nil, false
	}
	return &Operand{Value: strconv.Itoa(size), Type: NUMBER}, true
}

// Eval evaluates a function used as a condition.
func (f *FunctionCall) Eval(input Input, doc map[string]AttributeValue) bool {
	if f.FunctionName == "size" {
		invalid("The function is not allowed to be used this way in an expression; function: size")
	}
	attr, exists := resolvePath(f.path().Parts, input, doc)

	switch f.FunctionName {
	case "attribute_exists":
		return exists
	case "attribute_not_exists":
		return !exists
	}

	operand, operandOk := f.Args[1].GetValue(input, doc)
	if f.FunctionName == "attribute_type" {
		// The type is checked even when the attribute is missing.
		if !operandOk || operand.Type != STRING || !isTypeName(operand.Value.(string)) {
			invalid("Invalid attribute type name found; the second operand of attribute_type must be one of S, N, B, SS, NS, BS, BOOL, NULL, L, M")
		}
		return exists && string(attr.Type) == operand.Value.(string)
	}
	if !exists || !operandOk {
		return false
	}

	switch f.FunctionName {
	case "begins_with":
		switch {
		case attr.Type == STRING && operand.Type == STRING:
			return strings.HasPrefix(attr.Value.(string), operand.Value.(string))
		case attr.Type == BINARY && operand.Type == BINARY:
			return bytes.HasPrefix(attr.Value.([]byte), operand.Value.([]byte))
		}
		return false
	case "contains":
		switch attr.Type {
		case STRING:
			return operand.Type == STRING && strings.Contains(attr.Value.(string), operand.Value.(string))
		case BINARY:
			return operand.Type == BINARY && bytes.Contains(attr.Value.([]byte), operand.Value.([]byte))
		case STRING_SET, NUMBER_SET, BINARY_SET:
			return contains(setMembers(attr), *operand)
		case LIST:
			return contains(attr.Value.([]AttributeValue), *operand)
		}
		return false
	default:
		invalid("unsupported function %s", f.FunctionName)
		return false
	}
}

func isTypeName(s string) bool {
	switch AttributeType(s) {
	case STRING, NUMBER, BINARY, STRING_SET, NUMBER_SET, BINARY_SET, BOOL, NULL, LIST, MAP:
		return true
	}
	return false
}

type Identifier struct {
	Name           *string
	NameExpression *ExpressionAttributeName
}

func (i *Identifier) GetName(input Input) string {
	if i.Name != nil {
		return *i.Name
	}

	if i.NameExpression == nil {
		panic("got both nil NameExpression and Identifier")
	}
	return i.NameExpression.resolve(input)
}

func NewExpressionAttributeName(alias string) *ExpressionAttributeName {
	return &ExpressionAttributeName{Alias: alias}
}

type ExpressionAttributeName struct {
	Alias string
}

func (n *ExpressionAttributeName) resolve(input Input) string {
	name, found := input.ExpressionNames[n.Alias]
	if !found {
		invalid("An expression attribute name used in the document path is not defined; attribute name: %s", n.Alias)
	}
	return name
}

func NewExpressionAttributeValue(alias string) *ExpressionAttributeValue {
	return &ExpressionAttributeValue{Alias: alias}
}

type ExpressionAttributeValue struct {
	Alias string
}

func (v *ExpressionAttributeValue) GetValue(input Input, doc map[string]AttributeValue) (*Operand, bool) {
	val, found := input.ExpressionValues[v.Alias]
	if !found {
		invalid("An expression attribute value used in expression is not defined; attribute value: %s", v.Alias)
	}
	return &Operand{Value: val.Value, Type: val.Type}, true
}

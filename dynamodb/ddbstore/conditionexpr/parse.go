package conditionexpr

import (
	"fmt"

	"github.com/acksell/bezos/dynamodb/ddbstore/conditionexpr/ast"
	"github.com/acksell/bezos/dynamodb/ddbstore/conditionexpr/parser"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Parse parses a condition: the ConditionExpression of a write, or the
// FilterExpression of a query or scan. Both use the same language.
func Parse(condition string) (ast.Condition, error) {
	return parser.ParseExpr(condition)
}

type EvalInput struct {
	ExpressionNames  map[string]string
	ExpressionValues map[string]types.AttributeValue
}

// Compiled is a condition that has been parsed and validated, and can be
// evaluated against any number of items.
type Compiled struct {
	cond  ast.Condition
	input ast.Input
	used  ast.Placeholders
}

// Compile parses a condition and validates it against the names and values
// of the request. Compile once per request, then Eval once per item.
func Compile(condition string, input EvalInput) (c *Compiled, err error) {
	// The AST reports problems by panicking with a message.
	defer recoverInto(&err)
	cond, err := Parse(condition)
	if err != nil {
		return nil, err
	}
	astInput := ast.Input{
		ExpressionNames:  input.ExpressionNames,
		ExpressionValues: convertToASTVals(input.ExpressionValues),
	}
	return &Compiled{cond: cond, input: astInput, used: ast.Check(cond, astInput)}, nil
}

// Eval reports whether the item satisfies the condition. A nil item stands
// for an item that does not exist.
func (c *Compiled) Eval(doc map[string]types.AttributeValue) (match bool, err error) {
	defer recoverInto(&err)
	return c.cond.Eval(c.input, convertToASTVals(doc)), nil
}

// Names returns the expression attribute names (#name) the condition uses.
func (c *Compiled) Names() map[string]struct{} { return c.used.Names }

// Values returns the expression attribute values (:value) the condition uses.
func (c *Compiled) Values() map[string]struct{} { return c.used.Values }

// Attributes returns the top-level attributes the condition reads.
func (c *Compiled) Attributes() map[string]struct{} { return c.used.Attributes }

// Eval compiles the condition and evaluates it against one item.
func Eval(condition string, input EvalInput, doc map[string]types.AttributeValue) (bool, error) {
	c, err := Compile(condition, input)
	if err != nil {
		return false, err
	}
	return c.Eval(doc)
}

func recoverInto(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("%v", r)
	}
}

// AST package uses internal types in order to decouple it from AWS DDB SDK versions.
func convertToASTVals(vals map[string]types.AttributeValue) map[string]ast.AttributeValue {
	astMap := make(map[string]ast.AttributeValue)
	for k, v := range vals {
		astMap[k] = convertToASTVal(v)
	}
	return astMap
}

func convertToASTVal(val types.AttributeValue) ast.AttributeValue {
	switch v := val.(type) {
	case *types.AttributeValueMemberM:
		return ast.AttributeValue{
			Value: convertToASTVals(v.Value),
			Type:  ast.MAP,
		}
	case *types.AttributeValueMemberL:
		values := make([]ast.AttributeValue, 0, len(v.Value))
		for _, val := range v.Value {
			values = append(values, convertToASTVal(val))
		}
		return ast.AttributeValue{
			Value: values,
			Type:  ast.LIST,
		}
	case *types.AttributeValueMemberS:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.STRING,
		}
	case *types.AttributeValueMemberN:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.NUMBER,
		}
	case *types.AttributeValueMemberB:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.BINARY,
		}
	case *types.AttributeValueMemberBOOL:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.BOOL,
		}
	case *types.AttributeValueMemberNULL:
		return ast.AttributeValue{
			Value: nil,
			Type:  ast.NULL,
		}
	case *types.AttributeValueMemberSS:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.STRING_SET,
		}
	case *types.AttributeValueMemberNS:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.NUMBER_SET,
		}
	case *types.AttributeValueMemberBS:
		return ast.AttributeValue{
			Value: v.Value,
			Type:  ast.BINARY_SET,
		}
	default:
		panic(fmt.Sprintf("unsupported attribute type %T", v))
	}
}

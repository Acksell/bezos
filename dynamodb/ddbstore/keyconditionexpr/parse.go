package keyconditionexpr

import (
	"github.com/acksell/bezos/dynamodb/ddbstore/keyconditionexpr/ast"
	"github.com/acksell/bezos/dynamodb/ddbstore/keyconditionexpr/parser"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// External API for the parser.
type ParseParams struct {
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]types.AttributeValue
	TableKeys                 TableKeys
}

// TableKeys names the key attributes of the table or index being queried.
// SortKey is empty when the table or index has no sort key.
type TableKeys = parser.TableKeys

func Parse(expr string, params ParseParams) (*ast.KeyCondition, error) {
	parserParams := toParserParams(params)
	return parser.ParseExpr(expr, *parserParams)
}

func toParserParams(params ParseParams) *parser.KeyConditionParserParams {
	return &parser.KeyConditionParserParams{
		ExpressionKeyNames:  params.ExpressionAttributeNames,
		ExpressionKeyValues: toKeyValues(params.ExpressionAttributeValues),
		TableKeys:           params.TableKeys,
	}
}

// toKeyValues keeps the values that can be a key: strings, numbers and
// binary. ExpressionAttributeValues is shared with the filter expression, so
// it may hold values of any other type; the key condition cannot use those,
// and referring to one fails as an unknown value.
func toKeyValues(attrs map[string]types.AttributeValue) map[string]ast.KeyValue {
	res := make(map[string]ast.KeyValue)
	for k, v := range attrs {
		if kv, ok := toKeyValue(v); ok {
			res[k] = kv
		}
	}
	return res
}

func toKeyValue(attr types.AttributeValue) (ast.KeyValue, bool) {
	switch v := attr.(type) {
	case *types.AttributeValueMemberS:
		return ast.KeyValue{Value: v.Value, Type: ast.STRING}, true
	case *types.AttributeValueMemberN:
		return ast.KeyValue{Value: v.Value, Type: ast.NUMBER}, true
	case *types.AttributeValueMemberB:
		return ast.KeyValue{Value: v.Value, Type: ast.BINARY}, true
	default:
		return ast.KeyValue{}, false
	}
}

// Placeholders returns the expression attribute names (#name) and values
// (:value) a key condition uses.
func Placeholders(cond *ast.KeyCondition) (names, values []string) {
	name := func(id ast.Identifier) {
		if n, ok := id.(*ast.ExpressionAttributeName); ok {
			names = append(names, n.Alias)
		}
	}
	value := func(v ast.Value) {
		if ev, ok := v.(*ast.ExpressionAttributeValue); ok {
			values = append(values, ev.Alias)
		}
	}
	name(cond.PartitionKeyCond.KeyName)
	value(cond.PartitionKeyCond.EqualsValue)
	if sk := cond.SortKeyCond; sk != nil {
		switch {
		case sk.Between != nil:
			name(sk.Between.KeyName)
			value(sk.Between.Lower)
			value(sk.Between.Upper)
		case sk.BeginsWith != nil:
			name(sk.BeginsWith.KeyName)
			value(sk.BeginsWith.Prefix)
		case sk.Compare != nil:
			name(sk.Compare.KeyName)
			value(sk.Compare.Value)
		}
	}
	return names, values
}

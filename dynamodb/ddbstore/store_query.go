package ddbstore

import (
	"context"

	"github.com/acksell/bezos/dynamodb/ddbstore/keyconditionexpr"
	"github.com/acksell/bezos/dynamodb/ddbstore/keyconditionexpr/ast"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Query retrieves the items of one partition of a table or index, in sort
// key order.
func (s *Store) Query(ctx context.Context, params *dynamodb.QueryInput, optFns ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := firstError(
		errLegacyParameter(params.KeyConditions != nil, "KeyConditions", "KeyConditionExpression"),
		errLegacyParameter(params.QueryFilter != nil, "QueryFilter", "FilterExpression"),
		errLegacyParameter(params.ConditionalOperator != "", "ConditionalOperator", "FilterExpression"),
		errLegacyParameter(params.AttributesToGet != nil, "AttributesToGet", "ProjectionExpression"),
	); err != nil {
		return nil, err
	}
	read, err := s.readTarget(params.TableName, params.IndexName, params.ConsistentRead)
	if err != nil {
		return nil, err
	}
	if params.KeyConditionExpression == nil {
		return nil, validationErrorf("Either the KeyConditions or KeyConditionExpression parameter must be specified in the request")
	}
	values, err := normalizeItem(params.ExpressionAttributeValues)
	if err != nil {
		return nil, err
	}

	// The key condition selects one partition, and optionally a range of
	// sort keys within it.
	keys := read.keys()[0]
	keyCond, err := keyconditionexpr.Parse(*params.KeyConditionExpression, keyconditionexpr.ParseParams{
		ExpressionAttributeNames:  params.ExpressionAttributeNames,
		ExpressionAttributeValues: values,
		TableKeys: keyconditionexpr.TableKeys{
			PartitionKey: keys.PartitionKey.Name,
			SortKey:      keys.SortKey.Name,
		},
	})
	if err != nil {
		return nil, asValidation("KeyConditionExpression", err)
	}
	partition, err := conditionComponent(keyCond.PartitionKeyCond.EqualsValue, keys.PartitionKey)
	if err != nil {
		return nil, err
	}
	read.prefix = append(append(read.prefix, partition...), keySeparator)
	if keyCond.SortKeyCond != nil {
		if read.sortKey, err = sortKeyRange(keyCond.SortKeyCond, keys.SortKey); err != nil {
			return nil, err
		}
	}

	read.filter, err = compileCondition("FilterExpression", params.FilterExpression, params.ExpressionAttributeNames, values)
	if err != nil {
		return nil, err
	}
	if read.filter != nil {
		for name := range read.filter.Attributes() {
			if keys.has(name) {
				return nil, validationErrorf("Filter Expression can only contain non-primary key attributes: Primary key attribute: %s", name)
			}
		}
	}
	var use placeholderUse
	use.add(keyconditionexpr.Placeholders(keyCond))
	use.addCondition(read.filter)
	if err := use.addProjection(params.ProjectionExpression); err != nil {
		return nil, err
	}
	if err := use.check(params.ExpressionAttributeNames, params.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	read.backward = params.ScanIndexForward != nil && !*params.ScanIndexForward
	read.startKey = params.ExclusiveStartKey
	read.limit = params.Limit

	result, err := s.run(read)
	if err != nil {
		return nil, err
	}
	out := &dynamodb.QueryOutput{
		Count:            int32(len(result.items)),
		ScannedCount:     result.scanned,
		LastEvaluatedKey: result.lastKey,
	}
	out.Items, err = selectItems(params.Select, read.gsi != nil, params.ProjectionExpression, params.ExpressionAttributeNames, result.items)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// conditionComponent encodes a value of a key condition as a key component
// of the given key attribute.
func conditionComponent(value ast.Value, def keyDef) ([]byte, error) {
	var av types.AttributeValue
	switch kv := value.GetValue(); kv.Type {
	case ast.STRING:
		av = &types.AttributeValueMemberS{Value: kv.Value.(string)}
	case ast.NUMBER:
		av = &types.AttributeValueMemberN{Value: kv.Value.(string)}
	case ast.BINARY:
		av = &types.AttributeValueMemberB{Value: kv.Value.([]byte)}
	}
	component, err := encodeKeyComponent(av, def)
	if err != nil {
		return nil, validationErrorf("One or more parameter values were invalid: Condition parameter type does not match schema type: %v", err)
	}
	return component, nil
}

// sortKeyRange turns a sort key condition into the range of key components
// it selects. Components sort the way their values do, so comparing the
// encoded bytes is the same as comparing the values.
func sortKeyRange(cond *ast.SortKeyCondition, def keyDef) (componentRange, error) {
	var r componentRange
	var err error
	switch {
	case cond.Compare != nil:
		var bound []byte
		if bound, err = conditionComponent(cond.Compare.Value, def); err != nil {
			return r, err
		}
		switch cond.Compare.Comp {
		case ast.Equal:
			r.low, r.high = bound, bound
		case ast.LessThan:
			r.high, r.highOpen = bound, true
		case ast.LessOrEqual:
			r.high = bound
		case ast.GreaterThan:
			r.low, r.lowOpen = bound, true
		case ast.GreaterOrEqual:
			r.low = bound
		default:
			return r, validationErrorf("Invalid KeyConditionExpression: unsupported operator %s", cond.Compare.Comp)
		}
	case cond.Between != nil:
		if r.low, err = conditionComponent(cond.Between.Lower, def); err != nil {
			return r, err
		}
		if r.high, err = conditionComponent(cond.Between.Upper, def); err != nil {
			return r, err
		}
	case cond.BeginsWith != nil:
		prefix := cond.BeginsWith.Prefix.GetValue()
		switch {
		case def.Kind == keyKindS && prefix.Type == ast.STRING:
			r.prefix = append([]byte{keyTypeString}, escapeBytes([]byte(prefix.Value.(string)))...)
		case def.Kind == keyKindB && prefix.Type == ast.BINARY:
			r.prefix = append([]byte{keyTypeBinary}, escapeBytes(prefix.Value.([]byte))...)
		default:
			return r, validationErrorf("Invalid KeyConditionExpression: begins_with needs a string or binary sort key and a prefix of the same type")
		}
	}
	return r, nil
}

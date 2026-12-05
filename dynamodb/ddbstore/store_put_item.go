package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// PutItem creates or replaces an item.
func (s *Store) PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if params.Item == nil {
		return nil, validationErrorf("Item is required")
	}
	if err := firstError(
		errLegacyParameter(params.Expected != nil, "Expected", "ConditionExpression"),
		errLegacyParameter(params.ConditionalOperator != "", "ConditionalOperator", "ConditionExpression"),
	); err != nil {
		return nil, err
	}
	switch params.ReturnValues {
	case "", types.ReturnValueNone, types.ReturnValueAllOld:
	default:
		return nil, validationErrorf("ReturnValues can only be ALL_OLD or NONE")
	}
	if err := checkReturnOnFailure(params.ReturnValuesOnConditionCheckFailure); err != nil {
		return nil, err
	}

	tabl, err := s.getTable(params.TableName)
	if err != nil {
		return nil, err
	}
	put, err := s.preparePut(tabl, params.Item, params.ConditionExpression, params.ExpressionAttributeNames, params.ExpressionAttributeValues)
	if err != nil {
		return nil, err
	}

	var result *outcome
	err = s.update(func(txn *badger.Txn) error {
		result, err = put.plan(txn, "", params.ReturnValuesOnConditionCheckFailure)
		if err != nil {
			return err
		}
		return s.commit(txn, put, result)
	})
	if err != nil {
		return nil, err
	}

	out := &dynamodb.PutItemOutput{}
	if params.ReturnValues == types.ReturnValueAllOld {
		out.Attributes = result.oldItem
	}
	return out, nil
}

// returnOnFailure is the item to attach to a failed condition check.
func returnOnFailure(setting types.ReturnValuesOnConditionCheckFailure, oldItem map[string]types.AttributeValue) map[string]types.AttributeValue {
	if setting == types.ReturnValuesOnConditionCheckFailureAllOld {
		return oldItem
	}
	return nil
}

// checkReturnOnFailure rejects a ReturnValuesOnConditionCheckFailure that
// DynamoDB does not know.
func checkReturnOnFailure(setting types.ReturnValuesOnConditionCheckFailure) error {
	switch setting {
	case "", types.ReturnValuesOnConditionCheckFailureNone, types.ReturnValuesOnConditionCheckFailureAllOld:
		return nil
	}
	return validationErrorf("ReturnValuesOnConditionCheckFailure can only be ALL_OLD or NONE")
}

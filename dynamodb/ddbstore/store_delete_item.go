package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// DeleteItem removes an item by its primary key.
func (s *Store) DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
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
	del, err := s.prepareDelete(tabl, params.Key, params.ConditionExpression, params.ExpressionAttributeNames, params.ExpressionAttributeValues)
	if err != nil {
		return nil, err
	}

	var result *outcome
	err = s.update(func(txn *badger.Txn) error {
		result, err = del.plan(txn, "", params.ReturnValuesOnConditionCheckFailure)
		if err != nil {
			return err
		}
		return s.commit(txn, del, result)
	})
	if err != nil {
		return nil, err
	}

	out := &dynamodb.DeleteItemOutput{}
	if params.ReturnValues == types.ReturnValueAllOld {
		out.Attributes = result.oldItem
	}
	return out, nil
}

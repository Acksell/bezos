package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// UpdateItem updates an existing item or creates a new one.
func (s *Store) UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := firstError(
		errLegacyParameter(params.AttributeUpdates != nil, "AttributeUpdates", "UpdateExpression"),
		errLegacyParameter(params.Expected != nil, "Expected", "ConditionExpression"),
		errLegacyParameter(params.ConditionalOperator != "", "ConditionalOperator", "ConditionExpression"),
	); err != nil {
		return nil, err
	}
	switch params.ReturnValues {
	case "", types.ReturnValueNone, types.ReturnValueAllOld, types.ReturnValueUpdatedOld, types.ReturnValueAllNew, types.ReturnValueUpdatedNew:
	default:
		return nil, validationErrorf("ReturnValues must be one of NONE, ALL_OLD, UPDATED_OLD, ALL_NEW or UPDATED_NEW")
	}
	if err := checkReturnOnFailure(params.ReturnValuesOnConditionCheckFailure); err != nil {
		return nil, err
	}
	tabl, err := s.getTable(params.TableName)
	if err != nil {
		return nil, err
	}
	update, err := s.prepareUpdate(tabl, params.Key, params.UpdateExpression, params.ConditionExpression, params.ExpressionAttributeNames, params.ExpressionAttributeValues)
	if err != nil {
		return nil, err
	}

	var result *outcome
	err = s.update(func(txn *badger.Txn) error {
		result, err = update.plan(txn, params.ReturnValues, params.ReturnValuesOnConditionCheckFailure)
		if err != nil {
			return err
		}
		return s.commit(txn, update, result)
	})
	if err != nil {
		return nil, err
	}
	return &dynamodb.UpdateItemOutput{Attributes: result.returned}, nil
}

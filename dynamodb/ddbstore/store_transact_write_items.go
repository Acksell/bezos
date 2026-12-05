package ddbstore

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/dgraph-io/badger/v4"
)

// maxTransactItems is the most actions DynamoDB accepts in one transaction.
const maxTransactItems = 100

// TransactWriteItems applies all of its actions, or none of them.
func (s *Store) TransactWriteItems(ctx context.Context, params *dynamodb.TransactWriteItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	// TODO(ai-review): ClientRequestToken is ignored, so a retried transaction applies twice https://github.com/Acksell/bezos/pull/7#discussion_r4812381802
	// TODO(ai-review): the 400 KB item and 4 MB transaction size limits are not enforced https://github.com/Acksell/bezos/pull/7#discussion_r4812381902
	if len(params.TransactItems) == 0 {
		return nil, validationErrorf("TransactItems must hold at least one action")
	}
	if len(params.TransactItems) > maxTransactItems {
		return nil, validationErrorf("TransactItems can hold at most %d actions", maxTransactItems)
	}

	actions := make([]*action, len(params.TransactItems))
	onFailure := make([]types.ReturnValuesOnConditionCheckFailure, len(params.TransactItems))
	targets := make(map[string]struct{}, len(params.TransactItems))
	for i, item := range params.TransactItems {
		a, err := s.prepareTransactItem(item)
		if err != nil {
			return nil, err
		}
		if err := checkReturnOnFailure(returnSettingOf(item)); err != nil {
			return nil, err
		}
		if _, dup := targets[string(a.key)]; dup {
			return nil, validationErrorf("Transaction request cannot include multiple operations on one item")
		}
		targets[string(a.key)] = struct{}{}
		actions[i] = a
		onFailure[i] = returnSettingOf(item)
	}

	err := s.update(func(txn *badger.Txn) error {
		// Work out every action first. Nothing is written unless all of
		// them can go ahead.
		outcomes := make([]*outcome, len(actions))
		reasons := make([]types.CancellationReason, len(actions))
		cancelled := false
		for i, a := range actions {
			out, err := a.plan(txn, "", onFailure[i])
			reason, isReason := cancellationReason(err)
			if !isReason {
				return err
			}
			if err != nil {
				cancelled = true
			}
			outcomes[i], reasons[i] = out, reason
		}
		if cancelled {
			return errTransactionCancelled(reasons)
		}
		for i, a := range actions {
			if err := s.commit(txn, a, outcomes[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (s *Store) prepareTransactItem(item types.TransactWriteItem) (*action, error) {
	set := 0
	for _, present := range []bool{item.Put != nil, item.Update != nil, item.Delete != nil, item.ConditionCheck != nil} {
		if present {
			set++
		}
	}
	if set != 1 {
		return nil, validationErrorf("TransactItems can only contain one of Check, Put, Update or Delete")
	}

	switch {
	case item.Put != nil:
		tabl, err := s.getTable(item.Put.TableName)
		if err != nil {
			return nil, err
		}
		if item.Put.Item == nil {
			return nil, validationErrorf("Item is required")
		}
		return s.preparePut(tabl, item.Put.Item, item.Put.ConditionExpression, item.Put.ExpressionAttributeNames, item.Put.ExpressionAttributeValues)
	case item.Update != nil:
		tabl, err := s.getTable(item.Update.TableName)
		if err != nil {
			return nil, err
		}
		if item.Update.UpdateExpression == nil {
			return nil, validationErrorf("UpdateExpression is required")
		}
		return s.prepareUpdate(tabl, item.Update.Key, item.Update.UpdateExpression, item.Update.ConditionExpression, item.Update.ExpressionAttributeNames, item.Update.ExpressionAttributeValues)
	case item.Delete != nil:
		tabl, err := s.getTable(item.Delete.TableName)
		if err != nil {
			return nil, err
		}
		return s.prepareDelete(tabl, item.Delete.Key, item.Delete.ConditionExpression, item.Delete.ExpressionAttributeNames, item.Delete.ExpressionAttributeValues)
	default:
		tabl, err := s.getTable(item.ConditionCheck.TableName)
		if err != nil {
			return nil, err
		}
		if item.ConditionCheck.ConditionExpression == nil {
			return nil, validationErrorf("ConditionExpression is required")
		}
		return s.prepareCheck(tabl, item.ConditionCheck.Key, item.ConditionCheck.ConditionExpression, item.ConditionCheck.ExpressionAttributeNames, item.ConditionCheck.ExpressionAttributeValues)
	}
}

func returnSettingOf(item types.TransactWriteItem) types.ReturnValuesOnConditionCheckFailure {
	switch {
	case item.Put != nil:
		return item.Put.ReturnValuesOnConditionCheckFailure
	case item.Update != nil:
		return item.Update.ReturnValuesOnConditionCheckFailure
	case item.Delete != nil:
		return item.Delete.ReturnValuesOnConditionCheckFailure
	case item.ConditionCheck != nil:
		return item.ConditionCheck.ReturnValuesOnConditionCheckFailure
	}
	return ""
}

// cancellationReason turns the error of one action into the reason DynamoDB
// reports for it. A nil error is the reason "None". ok is false for errors
// that are not about the request, such as a storage failure.
func cancellationReason(err error) (reason types.CancellationReason, ok bool) {
	if err == nil {
		return types.CancellationReason{Code: aws.String("None")}, true
	}
	var failed *types.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		return types.CancellationReason{
			Code:    aws.String("ConditionalCheckFailed"),
			Message: aws.String("The conditional request failed"),
			Item:    failed.Item,
		}, true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() == "ValidationException" {
		return types.CancellationReason{
			Code:    aws.String("ValidationError"),
			Message: aws.String(apiErr.ErrorMessage()),
		}, true
	}
	return types.CancellationReason{}, false
}

func errTransactionCancelled(reasons []types.CancellationReason) error {
	codes := make([]string, len(reasons))
	for i, r := range reasons {
		codes[i] = aws.ToString(r.Code)
	}
	return &types.TransactionCanceledException{
		Message:             aws.String(fmt.Sprintf("Transaction cancelled, please refer cancellation reasons for specific reasons [%s]", strings.Join(codes, ", "))),
		CancellationReasons: reasons,
	}
}

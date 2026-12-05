package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// TransactGetItems retrieves several items as of one moment. The responses
// are in request order; an item that does not exist gets an empty response.
func (s *Store) TransactGetItems(ctx context.Context, params *dynamodb.TransactGetItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactGetItemsOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	// TODO(ai-review): the 4 MB limit on the items of one transaction is not enforced https://github.com/Acksell/bezos/pull/7#discussion_r4812381872
	if len(params.TransactItems) == 0 {
		return nil, validationErrorf("TransactItems must hold at least one action")
	}
	if len(params.TransactItems) > maxTransactItems {
		return nil, validationErrorf("TransactItems can hold at most %d actions", maxTransactItems)
	}

	response := &dynamodb.TransactGetItemsOutput{
		Responses: make([]types.ItemResponse, 0, len(params.TransactItems)),
	}
	targets := make(map[string]struct{}, len(params.TransactItems))
	err := s.db.View(func(txn *badger.Txn) error {
		for _, action := range params.TransactItems {
			if action.Get == nil {
				return validationErrorf("Get is required")
			}
			badgerKey, err := s.requestKey(action.Get.TableName, action.Get.Key)
			if err != nil {
				return err
			}
			if _, dup := targets[string(badgerKey)]; dup {
				return validationErrorf("Transaction request cannot include multiple operations on one item")
			}
			targets[string(badgerKey)] = struct{}{}
			item, err := s.getItemAt(txn, badgerKey, action.Get.ProjectionExpression, action.Get.ExpressionAttributeNames)
			if err != nil {
				return err
			}
			response.Responses = append(response.Responses, types.ItemResponse{Item: item})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// maxBatchGetItems is the most keys DynamoDB accepts in one batch.
const maxBatchGetItems = 100

// BatchGetItem retrieves several items by key. Items that do not exist are
// left out of the response. The store always processes every key, so
// UnprocessedKeys is never set.
func (s *Store) BatchGetItem(ctx context.Context, params *dynamodb.BatchGetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, request := range params.RequestItems {
		if err := errLegacyParameter(request.AttributesToGet != nil, "AttributesToGet", "ProjectionExpression"); err != nil {
			return nil, err
		}
		if len(request.Keys) == 0 {
			return nil, validationErrorf("The list of keys for a table cannot be null or empty")
		}
		total += len(request.Keys)
	}
	if total == 0 {
		return nil, validationErrorf("RequestItems must hold at least one key")
	}
	if total > maxBatchGetItems {
		return nil, validationErrorf("Too many items requested for the BatchGetItem call")
	}

	response := &dynamodb.BatchGetItemOutput{
		Responses: make(map[string][]map[string]types.AttributeValue),
	}
	err := s.db.View(func(txn *badger.Txn) error {
		for tableName, request := range params.RequestItems {
			// A table that was asked for is in the response, even if
			// none of its keys matched.
			response.Responses[tableName] = []map[string]types.AttributeValue{}
			seen := make(map[string]struct{}, len(request.Keys))
			for _, key := range request.Keys {
				badgerKey, err := s.requestKey(&tableName, key)
				if err != nil {
					return err
				}
				if _, dup := seen[string(badgerKey)]; dup {
					return validationErrorf("Provided list of item keys contains duplicates")
				}
				seen[string(badgerKey)] = struct{}{}
				item, err := s.getItemAt(txn, badgerKey, request.ProjectionExpression, request.ExpressionAttributeNames)
				if err != nil {
					return err
				}
				if item != nil {
					response.Responses[tableName] = append(response.Responses[tableName], item)
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

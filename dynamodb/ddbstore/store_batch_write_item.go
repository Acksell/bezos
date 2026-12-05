package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/dgraph-io/badger/v4"
)

// maxBatchWriteItems is the most requests DynamoDB accepts in one batch.
const maxBatchWriteItems = 25

// BatchWriteItem puts and deletes several items. The store always processes
// every request, so UnprocessedItems is never set.
func (s *Store) BatchWriteItem(ctx context.Context, params *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	// TODO(ai-review): the 400 KB item and 16 MB request size limits are not enforced https://github.com/Acksell/bezos/pull/7#discussion_r4812381817
	var actions []*action
	targets := map[string]struct{}{}
	for tableName, requests := range params.RequestItems {
		tabl, err := s.getTable(&tableName)
		if err != nil {
			return nil, err
		}
		if len(requests) == 0 {
			return nil, validationErrorf("The batch write request list for a table cannot be null or empty: %s", tableName)
		}
		for _, req := range requests {
			var a *action
			switch {
			case req.PutRequest != nil && req.DeleteRequest == nil:
				if req.PutRequest.Item == nil {
					return nil, validationErrorf("Item is required")
				}
				a, err = s.preparePut(tabl, req.PutRequest.Item, nil, nil, nil)
			case req.DeleteRequest != nil && req.PutRequest == nil:
				a, err = s.prepareDelete(tabl, req.DeleteRequest.Key, nil, nil, nil)
			default:
				return nil, validationErrorf("Supplied WriteRequest must hold exactly one of PutRequest and DeleteRequest")
			}
			if err != nil {
				return nil, err
			}
			if _, dup := targets[string(a.key)]; dup {
				return nil, validationErrorf("Provided list of item keys contains duplicates")
			}
			targets[string(a.key)] = struct{}{}
			actions = append(actions, a)
		}
	}
	if len(actions) == 0 {
		return nil, validationErrorf("RequestItems must hold at least one request")
	}
	if len(actions) > maxBatchWriteItems {
		return nil, validationErrorf("Too many items requested for the BatchWriteItem call")
	}

	// Real DynamoDB applies the requests of a batch independently. Applying
	// them together is one of the orders it could have chosen.
	err := s.update(func(txn *badger.Txn) error {
		for _, a := range actions {
			out, err := a.plan(txn, "", "")
			if err != nil {
				return err
			}
			if err := s.commit(txn, a, out); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &dynamodb.BatchWriteItemOutput{}, nil
}

package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// GetItem retrieves a single item by its primary key.
func (s *Store) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	if err := errLegacyParameter(params.AttributesToGet != nil, "AttributesToGet", "ProjectionExpression"); err != nil {
		return nil, err
	}
	var item map[string]types.AttributeValue
	err := s.db.View(func(txn *badger.Txn) (err error) {
		item, err = s.getItem(txn, params.TableName, params.Key, params.ProjectionExpression, params.ExpressionAttributeNames)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &dynamodb.GetItemOutput{Item: item}, nil
}

// getItem reads one item and applies the projection. It returns nil when
// the item does not exist.
func (s *Store) getItem(txn *badger.Txn, tableName *string, key map[string]types.AttributeValue, projection *string, names map[string]string) (map[string]types.AttributeValue, error) {
	tabl, err := s.getTable(tableName)
	if err != nil {
		return nil, err
	}
	var use placeholderUse
	if err := use.addProjection(projection); err != nil {
		return nil, err
	}
	if err := use.check(names, nil); err != nil {
		return nil, err
	}
	if key == nil {
		return nil, validationErrorf("Key is required")
	}
	key, err = normalizeItem(key)
	if err != nil {
		return nil, err
	}
	badgerKey, err := tabl.keyOnlyKey(key)
	if err != nil {
		return nil, err
	}
	item, err := loadItem(txn, badgerKey)
	if err != nil || item == nil {
		return nil, err
	}
	return project(projection, names, item)
}

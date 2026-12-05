package ddbstore

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// DeleteTable removes a table, its indexes and all of its items.
func (s *Store) DeleteTable(_ context.Context, params *dynamodb.DeleteTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteTableOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if params.TableName == nil {
		return nil, validationErrorf("TableName is required")
	}
	schema, ok := s.tables[*params.TableName]
	if !ok {
		return nil, errTableNotFound()
	}
	for _, prefix := range [][]byte{tablePrefix(*params.TableName), tableIndexesPrefix(*params.TableName)} {
		if err := s.deletePrefix(prefix); err != nil {
			return nil, err
		}
	}
	delete(s.tables, *params.TableName)

	desc := buildTableDescription(schema)
	desc.TableStatus = types.TableStatusDeleting
	return &dynamodb.DeleteTableOutput{TableDescription: &desc}, nil
}

// deletePrefix deletes every entry whose key starts with prefix. It does not
// use Badger's DropPrefix, which makes writes to the rest of the database
// fail while it runs.
func (s *Store) deletePrefix(prefix []byte) error {
	const batchSize = 10000
	for {
		var keys [][]byte
		err := s.db.View(func(txn *badger.Txn) error {
			opts := badger.DefaultIteratorOptions
			opts.Prefix = prefix
			opts.PrefetchValues = false
			it := txn.NewIterator(opts)
			defer it.Close()
			for it.Seek(prefix); it.Valid() && len(keys) < batchSize; it.Next() {
				keys = append(keys, it.Item().KeyCopy(nil))
			}
			return nil
		})
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		batch := s.db.NewWriteBatch()
		for _, key := range keys {
			if err := batch.Delete(key); err != nil {
				batch.Cancel()
				return err
			}
		}
		if err := batch.Flush(); err != nil {
			return err
		}
	}
}

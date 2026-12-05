package ddbstore

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// Store is a DynamoDB-compatible store backed by BadgerDB. It implements the
// method set of the AWS SDK's DynamoDB client for the operations it supports.
type Store struct {
	db     *badger.DB
	mu     sync.RWMutex
	tables map[string]*tableSchema
}

// StoreOptions configures the BadgerDB store.
type StoreOptions struct {
	// Path to the database directory. If empty, uses in-memory mode.
	Path string
	// InMemory forces in-memory mode even if Path is set.
	InMemory bool
	// Logger for BadgerDB. If nil, logging is disabled.
	Logger badger.Logger
}

// New creates a new BadgerDB-backed DynamoDB store.
//
// Tables are described with the AWS SDK's own CreateTableInput, the same
// value you would send to real DynamoDB. Passing them here is shorthand for
// calling CreateTable once per table after the store is opened.
func New(opts StoreOptions, tables ...*dynamodb.CreateTableInput) (*Store, error) {
	badgerOpts := badger.DefaultOptions(opts.Path)

	if opts.Path == "" || opts.InMemory {
		badgerOpts = badgerOpts.WithInMemory(true)
	}

	if opts.Logger != nil {
		badgerOpts = badgerOpts.WithLogger(opts.Logger)
	} else {
		badgerOpts = badgerOpts.WithLogger(nil)
	}

	db, err := badger.Open(badgerOpts)
	if err != nil {
		return nil, fmt.Errorf("open badger db: %w", err)
	}

	s := &Store{
		db:     db,
		tables: make(map[string]*tableSchema),
	}
	for _, input := range tables {
		if _, err := s.CreateTable(context.Background(), input); err != nil {
			db.Close()
			return nil, fmt.Errorf("create table: %w", err)
		}
	}
	return s, nil
}

// Close closes the BadgerDB database.
func (s *Store) Close() error {
	return s.db.Close()
}

// getTable looks up a table. The caller holds s.mu: every item operation
// takes the read lock for its whole duration, so that CreateTable and
// DeleteTable, which take the write lock, never run alongside a read or a
// write of the table they change.
func (s *Store) getTable(tableName *string) (*tableSchema, error) {
	if tableName == nil || *tableName == "" {
		return nil, validationErrorf("TableName is required")
	}
	schema, ok := s.tables[*tableName]
	if !ok {
		return nil, errTableNotFound()
	}
	return schema, nil
}

// update runs fn in a read-write transaction. Badger aborts a transaction
// that read something another transaction changed in the meantime; DynamoDB
// would simply apply the two writes one after the other, so update retries.
func (s *Store) update(fn func(txn *badger.Txn) error) error {
	const attempts = 50
	var err error
	for i := 0; i < attempts; i++ {
		if err = s.db.Update(fn); !errors.Is(err, badger.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("gave up after %d conflicting attempts: %w", attempts, err)
}

type tableSchema struct {
	definition tableDefinition
	gsis       map[string]*gsiSchema
}

// itemKey returns the Badger key of the item that has doc's key attributes.
// doc may be a whole item.
func (t *tableSchema) itemKey(doc map[string]types.AttributeValue) ([]byte, error) {
	key, err := t.definition.KeyDefinitions.appendKey(tablePrefix(t.definition.Name), doc)
	if err != nil {
		return nil, validationErrorf("One or more parameter values were invalid: %v", err)
	}
	return key, nil
}

// keyOnlyKey is itemKey for the Key of a request, which must hold the key
// attributes and nothing else.
func (t *tableSchema) keyOnlyKey(key map[string]types.AttributeValue) ([]byte, error) {
	if len(key) != len(t.definition.KeyDefinitions.attributes()) {
		return nil, validationErrorf("The provided key element does not match the schema")
	}
	for _, def := range t.definition.KeyDefinitions.attributes() {
		if _, ok := key[def.Name]; !ok {
			return nil, validationErrorf("The provided key element does not match the schema")
		}
	}
	return t.itemKey(key)
}

// index returns the named index.
func (t *tableSchema) index(name string) (*gsiSchema, error) {
	gsi, ok := t.gsis[name]
	if !ok {
		return nil, validationErrorf("The table does not have the specified index: %s", name)
	}
	return gsi, nil
}

// checkIndexKeys rejects an item whose value for an index key attribute has
// the wrong type. An item that lacks an index key attribute is fine: it is
// just not part of that index.
func (t *tableSchema) checkIndexKeys(doc map[string]types.AttributeValue) error {
	for _, gsi := range t.gsis {
		if _, _, err := gsi.entryKey(t, doc); err != nil {
			return err
		}
	}
	return nil
}

type gsiSchema struct {
	tableName  string
	definition gsiDefinition
}

func (g *gsiSchema) prefix() []byte {
	return indexPrefix(g.tableName, g.definition.Name)
}

// entryKey returns the Badger key of doc's entry in the index. indexed is
// false when doc lacks one of the index's key attributes, in which case it
// has no entry.
func (g *gsiSchema) entryKey(t *tableSchema, doc map[string]types.AttributeValue) (key []byte, indexed bool, err error) {
	key, err = g.definition.KeyDefinitions.appendKey(g.prefix(), doc)
	if errors.Is(err, errKeyMissing) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, validationErrorf("One or more parameter values were invalid: index %s: %v", g.definition.Name, err)
	}
	key, err = t.definition.KeyDefinitions.appendKey(key, doc)
	if err != nil {
		return nil, false, validationErrorf("One or more parameter values were invalid: %v", err)
	}
	return key, true, nil
}

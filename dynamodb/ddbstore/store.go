package ddbstore

import (
	"context"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/dgraph-io/badger/v4"
)

// Store is a DynamoDB-compatible store backed by BadgerDB.
// It provides full ACID guarantees and supports all major DynamoDB operations.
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

func (s *Store) getTable(tableName *string) (*tableSchema, error) {
	if tableName == nil {
		return nil, fmt.Errorf("table name is required")
	}
	s.mu.RLock()
	schema, ok := s.tables[*tableName]
	s.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table not found: %s", *tableName)
	}
	return schema, nil
}

// Used in query/scan to get the appropriate key encoder based on table and index name.
func (s *Store) getBadgerKeyEncoder(tableName *string, indexName *string) (*badgerKeyEncoder, error) {
	schema, err := s.getTable(tableName)
	if err != nil {
		return nil, err
	}
	if indexName == nil || *indexName == "" {
		return &badgerKeyEncoder{
			tableName: schema.definition.Name,
			indexName: "",
			keyDefs:   schema.definition.KeyDefinitions,
		}, nil
	}
	gsi, ok := schema.gsis[*indexName]
	if !ok {
		return nil, fmt.Errorf("GSI not found: %s", *indexName)
	}
	return &badgerKeyEncoder{
		tableName: gsi.tableName,
		indexName: gsi.definition.Name,
		keyDefs:   gsi.definition.KeyDefinitions,
	}, nil
}

type tableSchema struct {
	definition tableDefinition
	gsis       map[string]*gsiSchema
}

func (t *tableSchema) encodeKey(pk primaryKey) ([]byte, error) {
	return encodeBadgerKey(t.definition.Name, "", pk)
}

type gsiSchema struct {
	tableName  string
	definition gsiDefinition
}

func (g *gsiSchema) encodeKey(pk primaryKey) ([]byte, error) {
	return encodeBadgerKey(g.tableName, g.definition.Name, pk)
}

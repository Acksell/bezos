// Package ddbtest provides ddbsdk clients backed by the embedded DynamoDB
// store instead of AWS, for unit tests and local development.
//
// It lives in its own package so that importing ddbsdk in production code
// does not pull in the embedded store. Swap the client it returns for
// ddbsdk.NewClient(awsClient) to run the same code against real DynamoDB.
package ddbtest

import (
	"github.com/acksell/bezos/dynamodb/ddbsdk"
	"github.com/acksell/bezos/dynamodb/ddbstore"
	"github.com/acksell/bezos/dynamodb/table"
)

// NewMemoryClient returns a client backed by an in-memory DynamoDB holding
// the given tables. The data lives until the process exits.
//
// It panics if the tables cannot be created, which makes it convenient to
// call from test setup.
func NewMemoryClient(defs ...table.TableDefinition) *ddbsdk.Client {
	return ddbsdk.NewClient(mustOpen(ddbstore.StoreOptions{InMemory: true}, defs))
}

// NewDiskClient returns a client backed by a DynamoDB stored on disk at
// path, holding the given tables. Items survive restarts; pass the same
// table definitions each time the store is opened.
//
// Call closeStore when done. It flushes and releases the store, which holds
// a lock on path: the same path cannot be opened again until it is closed.
//
// It panics if the store cannot be opened or the tables cannot be created.
func NewDiskClient(path string, defs ...table.TableDefinition) (db *ddbsdk.Client, closeStore func() error) {
	store := mustOpen(ddbstore.StoreOptions{Path: path}, defs)
	return ddbsdk.NewClient(store), store.Close
}

func mustOpen(opts ddbstore.StoreOptions, defs []table.TableDefinition) *ddbstore.Store {
	store, err := ddbstore.New(opts, table.CreateTableInputs(defs...)...)
	if err != nil {
		panic(err)
	}
	return store
}

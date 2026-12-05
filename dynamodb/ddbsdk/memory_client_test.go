package ddbsdk

import (
	"github.com/acksell/bezos/dynamodb/ddbiface"
	"github.com/acksell/bezos/dynamodb/ddbstore"
	"github.com/acksell/bezos/dynamodb/table"
)

// The embedded store is only a test dependency of the SDK: it stands in for
// DynamoDB so these tests run without a network or a container.
var _ ddbiface.Client = (*ddbstore.Store)(nil)

// NewMemoryClient returns a Client backed by an in-memory DynamoDB.
//
// Users get the same thing from the ddbtest package. These tests cannot
// import it, because ddbtest imports ddbsdk and that would be a cycle.
func NewMemoryClient(defs ...table.TableDefinition) *Client {
	store, err := ddbstore.New(ddbstore.StoreOptions{InMemory: true}, table.CreateTableInputs(defs...)...)
	if err != nil {
		panic(err)
	}
	return NewClient(store)
}

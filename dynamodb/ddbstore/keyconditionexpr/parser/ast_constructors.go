package parser

import (
	"fmt"

	"github.com/acksell/bezos/dynamodb/ddbstore/astutil"
	"github.com/acksell/bezos/dynamodb/ddbstore/keyconditionexpr/ast"
)

//todo add some more of these, instead of defining them inline in the peg file, so that we can test them.

func fromPKSK(part, sort any, keys TableKeys) (*ast.KeyCondition, error) {
	pk := astutil.CastTo[ast.PartitionKeyCondition](part)
	if err := verifyPK(pk.KeyName.GetName(), keys); err != nil {
		return nil, err
	}
	if sort == nil {
		return ast.New(pk, nil), nil
	}
	sk := astutil.CastTo[*ast.SortKeyCondition](sort)
	return ast.New(pk, sk), verifySK(sk.KeyName(), keys)
}

func verifyIdentifierAgainstTable(name string, keys TableKeys) error {
	if astutil.IsReservedName(name) {
		return fmt.Errorf("name %q is a reserved word", name)
	}
	if keys.PartitionKey != name && keys.SortKey != name {
		return fmt.Errorf("name %q is not a key in this table", name)
	}
	return nil
}

func verifyPK(name string, keys TableKeys) error {
	if astutil.IsReservedName(name) {
		return fmt.Errorf("name %q is a reserved word", name)
	}
	if got, want := keys.PartitionKey, name; got != want {
		return fmt.Errorf("name %q is not a partition key in this table, expected %q", got, want)
	}
	return nil
}

func verifySK(name string, keys TableKeys) error {
	if astutil.IsReservedName(name) {
		return fmt.Errorf("name %q is a reserved word", name)
	}
	if got, want := keys.SortKey, name; got != want {
		return fmt.Errorf("name %q is not a sort key in this table, expected %q", got, want)
	}
	return nil
}

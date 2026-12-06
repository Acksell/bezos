package ddbsdk

import (
	"errors"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
)

// ErrItemNotFound is returned by an update of an item that does not exist.
// An update creates no item unless it is made with
// [UnsafeUpdate.WithAllowItemCreation].
var ErrItemNotFound = errors.New("ddbsdk: the item does not exist")

// andCondition returns a AND b, where either may be unset.
func andCondition(a, b expression2.ConditionBuilder) expression2.ConditionBuilder {
	switch {
	case !a.IsSet():
		return b
	case !b.IsSet():
		return a
	}
	return a.And(b)
}

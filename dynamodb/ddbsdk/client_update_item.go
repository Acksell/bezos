package ddbsdk

import (
	"context"
	"errors"
	"fmt"

	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// UpdateItem applies the update u to one item. An [UnsafeUpdate] of an item
// that does not exist fails with [ErrItemNotFound], unless it is made with
// [UnsafeUpdate.WithAllowItemCreation], and an update of an item that does
// not hold a fixed attribute fails with [ErrAttributeMismatch]. In a
// transaction, either failure is reported as a failed condition.
func (c *Client) UpdateItem(ctx context.Context, u UpdateItemAction) error {
	update, err := u.ToUpdateItem()
	if err != nil {
		return fmt.Errorf("failed to convert update to update item: %w", err)
	}
	uu, explains := u.(*UnsafeUpdate)
	if explains && update.ReturnValuesOnConditionCheckFailure == "" {
		// Tells a missing item apart from a failed condition.
		update.ReturnValuesOnConditionCheckFailure = types.ReturnValuesOnConditionCheckFailureAllOld
	}
	_, err = c.awsddb.UpdateItem(ctx, update)
	if err != nil {
		var failed *types.ConditionalCheckFailedException
		if explains && errors.As(err, &failed) {
			if cause := uu.conditionFailure(failed.Item); cause != nil {
				return fmt.Errorf("failed to update item: %w (%w)", cause, err)
			}
		}
		return fmt.Errorf("failed to update item: %w", err)
	}
	return nil
}

type UpdateItemAction interface {
	ToUpdateItem() (*dynamodbv2.UpdateItemInput, error)
}

var _ UpdateItemAction = &UnsafeUpdate{}

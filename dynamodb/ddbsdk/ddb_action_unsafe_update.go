package ddbsdk

import (
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/table"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func NewUnsafeUpdate(table table.TableDefinition, pk table.PrimaryKey) *UnsafeUpdate {
	return &UnsafeUpdate{
		Table: table,
		Key:   pk,
	}
}

func (u *UnsafeUpdate) TableName() *string {
	return &u.Table.Name
}

func (u *UnsafeUpdate) PrimaryKey() table.PrimaryKey {
	return u.Key
}

func (u *UnsafeUpdate) AddOp(op UpdateOp) *UnsafeUpdate {
	if u.Fields == nil {
		u.Fields = make(map[string]UpdateOp)
	}
	if _, ok := u.Fields[op.Field()]; ok {
		panic(fmt.Sprintf("adding operation: field %s already exists in update of type %T", op.Field(), op))
	}
	u.Fields[op.Field()] = op
	return u
}

// Update the expiry of the item. Can be used standalone, without calling AddOp.
// Example:
//
//	NewUnsafeUpdate(table, pk).RefreshTTL(time.Now().Add(24 * time.Hour))
func (u *UnsafeUpdate) RefreshTTL(expiry time.Time) *UnsafeUpdate {
	u.ttlExpiry = &expiry
	return u
}

// WithAllowItemCreation lets the update create the item when it does not
// exist. Without it, an update of a missing item fails with
// [ErrItemNotFound].
func (u *UnsafeUpdate) WithAllowItemCreation() *UnsafeUpdate {
	u.allowCreation = true
	return u
}

// WithFixedAttribute makes the update fail with [ErrAttributeMismatch] on an
// item that does not hold value at path, such as an item of another entity
// that has the same key. With [UnsafeUpdate.WithAllowItemCreation], the
// update also writes value, so that an item it creates holds it; path must
// then name a top-level attribute, since DynamoDB cannot update a nested
// path below a missing map.
//
// Generated code calls it for an index with a discriminator.
func (u *UnsafeUpdate) WithFixedAttribute(path string, value any) *UnsafeUpdate {
	u.fixed = append(u.fixed, fixedAttribute{path: path, value: value})
	return u
}

func (u *UnsafeUpdate) WithCondition(c expression2.ConditionBuilder) *UnsafeUpdate {
	if u.c.IsSet() {
		u.c = u.c.And(c)
		return u
	}
	u.c = c
	return u
}

// WithRawUpdate allows you to use dynamo expressions directly.
// However, it is recommended to use the methods provided by this package
// to ensure that the update is idempotent and conforms to the schema.
//
// Any AddOp calls should be made after this method. If you use AddOp together with this
// there may be fields that conflict. This is not surfaced until the update is built.
func (u *UnsafeUpdate) WithRawUpdate(up expression2.UpdateBuilder) *UnsafeUpdate {
	if u.Fields != nil {
		panic("cannot use WithRawUpdate after AddOp")
	}
	u.u = up
	return u
}

// WithAccidentalIdempotency allows non-idempotent updates to be executed.
// These updates are not recommended as they can lead to data inconsistencies or prevent reprocessing.
// Use this method only if you are sure that what you're doing is OK. Consider a redesign if possible.
//
// Operations that are non-idempotent, and thus can only be accidentally idempotent are:
// - AddNumberOp
// - AppendToListOp
//
// It is called AccidentalIdempotency because a ClientRequestToken could be
// used to make each request idempotent, but they only last 10 minutes in Dynamo.
// Hence if you are using an idempotency token that is valid longer than that,
// for example an event ID, then idempotency is not guaranteed.
//
// If you're using lists, consider using sets instead if possible.
// If you're using counters, consider recording the unique increments instead.
func (u *UnsafeUpdate) WithAccidentalIdempotency() *UnsafeUpdate {
	u.allowNonIdempotent = true
	return u
}

func (u *UnsafeUpdate) Build() (expression2.Expression, error) {
	if u.ttlExpiry != nil {
		// todo inject time.Now dependency instead
		u.u = u.u.Set(expression2.Name(u.Table.TimeToLiveKey), expression2.Value(ttlDDB(*u.ttlExpiry)))
	}
	if u.Fields != nil {
		for _, op := range u.Fields {
			if !u.allowNonIdempotent && !op.IsIdempotent() {
				return expression2.Expression{}, fmt.Errorf("can't apply non-idempotent operation unless explicitly allowed: %T", op)
			}
			u.u = op.Apply(u.u)
		}
	}
	up, own, err := u.ownUpdate(u.u)
	if err != nil {
		return expression2.Expression{}, err
	}
	cond := andCondition(u.c, own)
	b := expression2.NewBuilder()
	if cond.IsSet() {
		b = b.WithCondition(cond)
	}
	b = b.WithUpdate(up)
	e, err := b.Build()
	if err != nil {
		return expression2.Expression{}, fmt.Errorf("build: %w", err)
	}
	return e, nil
}

// ownUpdate adds what the update itself needs to up and returns its own
// condition:
//
//   - by default, the item must exist and hold the fixed values;
//   - with item creation, a missing item is created holding the fixed values,
//     and an existing one must hold them.
func (u *UnsafeUpdate) ownUpdate(up expression2.UpdateBuilder) (expression2.UpdateBuilder, expression2.ConditionBuilder, error) {
	for _, f := range u.fixed {
		names, err := f.names()
		if err != nil {
			return up, expression2.ConditionBuilder{}, err
		}
		if u.allowCreation && len(names) > 1 {
			return up, expression2.ConditionBuilder{}, fmt.Errorf(
				"fixed attribute %q: an update that may create the item can only write a top-level attribute", f.path)
		}
	}
	exists := expression2.Name(u.Table.KeyDefinitions.PartitionKey.Name).AttributeExists()
	if !u.allowCreation {
		return up, andCondition(exists, allConditions(u.fixed)), nil
	}
	if len(u.fixed) == 0 {
		return up, expression2.ConditionBuilder{}, nil
	}
	for _, f := range u.fixed {
		up = up.Set(expression2.Name(f.path), expression2.Value(f.value))
	}
	missing := expression2.Name(u.Table.KeyDefinitions.PartitionKey.Name).AttributeNotExists()
	return up, expression2.Or(missing, allConditions(u.fixed)), nil
}

// conditionFailure explains why the update's condition failed on item, the
// item as it was (nil when it did not exist). It returns nil when the cause
// is a condition of the caller's.
func (u *UnsafeUpdate) conditionFailure(item Item) error {
	if item == nil {
		if u.allowCreation {
			return nil
		}
		return ErrItemNotFound
	}
	return checkFixed(item, u.fixed)
}

func (u *UnsafeUpdate) ToUpdateItem() (*dynamodbv2.UpdateItemInput, error) {
	e, err := u.Build()
	if err != nil {
		return nil, fmt.Errorf("failed to build update: %w", err)
	}
	return &dynamodbv2.UpdateItemInput{
		TableName:                 u.TableName(),
		Key:                       u.PrimaryKey().DDB(),
		UpdateExpression:          e.Update(),
		ConditionExpression:       e.Condition(),
		ExpressionAttributeValues: e.Values(),
		ExpressionAttributeNames:  e.Names(),
	}, nil
}

func (u *UnsafeUpdate) ToTransactWriteItem() (types.TransactWriteItem, error) {
	e, err := u.Build()
	if err != nil {
		return types.TransactWriteItem{}, fmt.Errorf("failed to build update: %w", err)
	}
	return types.TransactWriteItem{
		Update: &types.Update{
			TableName:                 u.TableName(),
			Key:                       u.PrimaryKey().DDB(),
			UpdateExpression:          e.Update(),
			ConditionExpression:       e.Condition(),
			ExpressionAttributeValues: e.Values(),
			ExpressionAttributeNames:  e.Names(),
		},
	}, nil
}

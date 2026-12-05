package ddbsdk

import (
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/index"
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

// WithDiscriminator writes the value d declares into the item, because an
// update creates the item when it does not exist yet. The attribute is set
// only where it is missing, and the update fails its condition on an item
// that holds another value: an item of another entity. A nil d writes
// nothing. Generated code sets it from the index definition.
//
// A nested attribute such as "meta.type" can only be set when its parent
// map exists: DynamoDB rejects an update of a path below a missing map.
func (u *UnsafeUpdate) WithDiscriminator(d *index.Discriminator) *UnsafeUpdate {
	u.discriminator = d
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
	up, cond := u.u, u.c
	if d := u.discriminator; d != nil {
		name := expression2.Name(d.Attribute)
		up = up.Set(name, name.IfNotExists(expression2.Value(d.Equals)))
		own := expression2.Or(name.AttributeNotExists(), discriminatorCondition(d))
		if cond.IsSet() {
			cond = cond.And(own)
		} else {
			cond = own
		}
	}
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

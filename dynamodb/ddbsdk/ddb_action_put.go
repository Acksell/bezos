package ddbsdk

import (
	"fmt"
	"time"

	"github.com/acksell/bezos/dynamodb/table"

	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	dynamodbv2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// See NewSafePut and NewUnsafePut instead for the public API.
func newPut(table table.TableDefinition, key table.PrimaryKey, e DynamoEntity) *Put {
	return &Put{
		Table:  table,
		Key:    key,
		Entity: e,
	}
}

func (p *Put) TableName() *string {
	return &p.Table.Name
}

func (p *Put) PrimaryKey() table.PrimaryKey {
	return p.Key
}

func (p *Put) WithTTL(expiry time.Time) *Put {
	p.ttlExpiry = &expiry
	return p
}

// WithGSIKeys adds GSI key values to be written with the item,
// and validates that the GSI key definitions match the table's GSIs.
//
// If your entity already contains the GSI keys after marshalling,
// then you don't need this method which just adds them as extra fields.
func (p *Put) WithGSIKeys(keys ...table.PrimaryKey) *Put {
	p.gsiKeys = append(p.gsiKeys, keys...)
	return p
}

// WithFixedAttribute writes value at path into the item. The put fills in
// the attribute when the entity leaves it missing, NULL or an empty string,
// and fails with [ErrAttributeMismatch] when the entity holds another value.
// Path names a top-level attribute, or a nested one with dots, such as
// "meta.type"; missing parent maps are created.
//
// Generated code calls it for an index with a discriminator.
func (p *Put) WithFixedAttribute(path string, value any) *Put {
	p.fixed = append(p.fixed, fixedAttribute{path: path, value: value})
	return p
}

// WithTagKey encodes the entity with the struct tag tagKey, such as "json",
// instead of "dynamodbav". Generated code sets it from the index definition.
func (p *Put) WithTagKey(tagKey string) *Put {
	p.tagKey = tagKey
	return p
}

// WithCondition adds a condition expression and returns a PutWithCondition.
// PutWithCondition cannot be used with BatchWriteItem.
func (p *Put) WithCondition(c expression2.ConditionBuilder) *PutWithCondition {
	p.c = c
	return &PutWithCondition{put: p}
}

func (p *Put) Build() (expression2.Expression, map[string]types.AttributeValue, error) {
	entity, err := encodeEntity(p.Entity, p.tagKey)
	if err != nil {
		return expression2.Expression{}, nil, fmt.Errorf("failed to marshal entity to dynamodb map: %w", err)
	}
	// Add primary keys to the entity map
	for k, v := range p.PrimaryKey().DDB() {
		if val, exists := entity[k]; exists {
			if !isAttrEqual(val, v) {
				return expression2.Expression{}, nil, fmt.Errorf(
					"primary key attribute %q already exists in entity with a different value, got %#v vs %#v",
					k, val, v,
				)
			}
		}
		entity[k] = v
	}
	if err := fillFixed(entity, p.fixed); err != nil {
		return expression2.Expression{}, nil, err
	}
	if p.ttlExpiry != nil {
		entity[p.Table.TimeToLiveKey] = ttlDDB(*p.ttlExpiry)
	}
	for _, gsiKey := range p.gsiKeys {
		if err := p.validateGSIKey(gsiKey); err != nil {
			return expression2.Expression{}, nil, err
		}
		for k, v := range gsiKey.DDB() {
			entity[k] = v
		}
	}

	// Only build expression if there's a condition set
	var exp expression2.Expression
	if p.c.IsSet() {
		b := expression2.NewBuilder().WithCondition(p.c)
		exp, err = b.Build()
		if err != nil {
			return expression2.Expression{}, nil, fmt.Errorf("build: %w", err)
		}
	}

	return exp, entity, nil
}

func isAttrEqual(a, b types.AttributeValue) bool {
	switch existing := a.(type) {
	case *types.AttributeValueMemberS:
		if incoming, ok := b.(*types.AttributeValueMemberS); ok && existing.Value == incoming.Value {
			return true
		}
	case *types.AttributeValueMemberN:
		if incoming, ok := b.(*types.AttributeValueMemberN); ok && existing.Value == incoming.Value {
			return true
		}
	case *types.AttributeValueMemberB:
		if incoming, ok := b.(*types.AttributeValueMemberB); ok && len(existing.Value) == len(incoming.Value) {
			for i := range existing.Value {
				if existing.Value[i] != incoming.Value[i] {
					return false
				}
			}
			return true
		}
	}
	return false
}

// validateGSIKey checks that the GSI key definition matches one of the table's GSI definitions.
func (p *Put) validateGSIKey(gsiKey table.PrimaryKey) error {
	for _, gsi := range p.Table.GSIs {
		if gsiKey.Definition.PartitionKey.Name == gsi.KeyDefinitions.PartitionKey.Name &&
			gsiKey.Definition.PartitionKey.Kind == gsi.KeyDefinitions.PartitionKey.Kind {
			// Partition key matches, check sort key if defined
			if gsiKey.Definition.SortKey.Name == "" && gsi.KeyDefinitions.SortKey.Name == "" {
				return nil // Both have no sort key
			}
			if gsiKey.Definition.SortKey.Name == gsi.KeyDefinitions.SortKey.Name &&
				gsiKey.Definition.SortKey.Kind == gsi.KeyDefinitions.SortKey.Kind {
				return nil // Sort key matches
			}
		}
	}
	return fmt.Errorf("GSI key definition {PK: %q (%s), SK: %q (%s)} does not match any GSI on table %q",
		gsiKey.Definition.PartitionKey.Name, gsiKey.Definition.PartitionKey.Kind,
		gsiKey.Definition.SortKey.Name, gsiKey.Definition.SortKey.Kind,
		p.Table.Name)
}

func (p *Put) ToPutItem() (*dynamodbv2.PutItemInput, error) {
	e, entity, err := p.Build()
	if err != nil {
		return nil, fmt.Errorf("failed to build put: %w", err)
	}
	return &dynamodbv2.PutItemInput{
		TableName:                 p.TableName(),
		Item:                      entity,
		ConditionExpression:       e.Condition(),
		ExpressionAttributeValues: e.Values(),
		ExpressionAttributeNames:  e.Names(),
	}, nil
}

func (p *Put) ToTransactWriteItem() (types.TransactWriteItem, error) {
	e, entity, err := p.Build()
	if err != nil {
		return types.TransactWriteItem{}, fmt.Errorf("failed to build put: %w", err)
	}
	return types.TransactWriteItem{
		Put: &types.Put{
			TableName:                 p.TableName(),
			Item:                      entity,
			ConditionExpression:       e.Condition(),
			ExpressionAttributeValues: e.Values(),
			ExpressionAttributeNames:  e.Names(),
		},
	}, nil
}

// batchWritable implements BatchAction.
func (p *Put) batchWritable() {}

// ToBatchWriteRequest converts the Put to a WriteRequest for BatchWriteItem.
func (p *Put) ToBatchWriteRequest() (types.WriteRequest, error) {
	_, entity, err := p.Build()
	if err != nil {
		return types.WriteRequest{}, fmt.Errorf("failed to build put: %w", err)
	}
	return types.WriteRequest{
		PutRequest: &types.PutRequest{
			Item: entity,
		},
	}, nil
}

// PutWithCondition methods - delegates to the underlying Put

func (p *PutWithCondition) TableName() *string {
	return p.put.TableName()
}

func (p *PutWithCondition) PrimaryKey() table.PrimaryKey {
	return p.put.PrimaryKey()
}

func (p *PutWithCondition) WithTTL(expiry time.Time) *PutWithCondition {
	p.put.WithTTL(expiry)
	return p
}

// WithGSIKeys adds GSI key values to be written with the item,
// and validates that the GSI key definitions match the table's GSIs.
//
// If your entity already contains the GSI keys after marshalling,
// then you don't need this method which just adds them as extra fields.
func (p *PutWithCondition) WithGSIKeys(keys ...table.PrimaryKey) *PutWithCondition {
	p.put.WithGSIKeys(keys...)
	return p
}

// WithFixedAttribute is [Put.WithFixedAttribute].
func (p *PutWithCondition) WithFixedAttribute(path string, value any) *PutWithCondition {
	p.put.WithFixedAttribute(path, value)
	return p
}

// WithTagKey is [Put.WithTagKey].
func (p *PutWithCondition) WithTagKey(tagKey string) *PutWithCondition {
	p.put.WithTagKey(tagKey)
	return p
}

// WithCondition adds an additional condition expression (AND).
func (p *PutWithCondition) WithCondition(c expression2.ConditionBuilder) *PutWithCondition {
	if p.put.c.IsSet() {
		p.put.c = p.put.c.And(c)
	} else {
		p.put.c = c
	}
	return p
}

func (p *PutWithCondition) Build() (expression2.Expression, map[string]types.AttributeValue, error) {
	return p.put.Build()
}

func (p *PutWithCondition) ToPutItem() (*dynamodbv2.PutItemInput, error) {
	return p.put.ToPutItem()
}

func (p *PutWithCondition) ToTransactWriteItem() (types.TransactWriteItem, error) {
	return p.put.ToTransactWriteItem()
}

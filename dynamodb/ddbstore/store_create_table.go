package ddbstore

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// CreateTable creates a new table in the store.
func (s *Store) CreateTable(_ context.Context, params *dynamodb.CreateTableInput, _ ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	schema, err := newTableSchema(params)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	if _, exists := s.tables[*params.TableName]; exists {
		s.mu.Unlock()
		return nil, &types.ResourceInUseException{
			Message: aws.String(fmt.Sprintf("Table already exists: %s", *params.TableName)),
		}
	}
	s.tables[*params.TableName] = schema
	s.mu.Unlock()

	desc := buildTableDescription(schema)
	return &dynamodb.CreateTableOutput{
		TableDescription: &desc,
	}, nil
}

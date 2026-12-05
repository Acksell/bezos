package ddbstore

import (
	"context"

	"github.com/acksell/bezos/dynamodb/ddbstore/projectionexpr"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Scan retrieves every item of a table or index, optionally filtered.
//
// The store returns the items in key order. Real DynamoDB returns them in
// an order of its own, so do not rely on the order of a scan.
func (s *Store) Scan(ctx context.Context, params *dynamodb.ScanInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	if params == nil {
		return nil, validationErrorf("params is required")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := firstError(
		errLegacyParameter(params.ScanFilter != nil, "ScanFilter", "FilterExpression"),
		errLegacyParameter(params.ConditionalOperator != "", "ConditionalOperator", "FilterExpression"),
		errLegacyParameter(params.AttributesToGet != nil, "AttributesToGet", "ProjectionExpression"),
	); err != nil {
		return nil, err
	}
	read, err := s.readTarget(params.TableName, params.IndexName, params.ConsistentRead)
	if err != nil {
		return nil, err
	}
	values, err := normalizeItem(params.ExpressionAttributeValues)
	if err != nil {
		return nil, err
	}
	read.filter, err = compileCondition("FilterExpression", params.FilterExpression, params.ExpressionAttributeNames, values)
	if err != nil {
		return nil, err
	}
	var use placeholderUse
	use.addCondition(read.filter)
	if err := use.addProjection(params.ProjectionExpression); err != nil {
		return nil, err
	}
	if err := use.check(params.ExpressionAttributeNames, params.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	read.startKey = params.ExclusiveStartKey
	read.limit = params.Limit
	read.segment, read.totalSegments = params.Segment, params.TotalSegments

	result, err := s.run(read)
	if err != nil {
		return nil, err
	}
	out := &dynamodb.ScanOutput{
		Count:            int32(len(result.items)),
		ScannedCount:     result.scanned,
		LastEvaluatedKey: result.lastKey,
	}
	out.Items, err = selectItems(params.Select, read.gsi != nil, params.ProjectionExpression, params.ExpressionAttributeNames, result.items)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// readTarget resolves the table, or the index of it, that a Query or Scan
// reads. The returned read covers the whole table or index.
func (s *Store) readTarget(tableName, indexName *string, consistentRead *bool) (*rangeRead, error) {
	tabl, err := s.getTable(tableName)
	if err != nil {
		return nil, err
	}
	if indexName == nil {
		return &rangeRead{tabl: tabl, prefix: tablePrefix(tabl.definition.Name)}, nil
	}
	gsi, err := tabl.index(*indexName)
	if err != nil {
		return nil, err
	}
	if aws.ToBool(consistentRead) {
		return nil, validationErrorf("Consistent reads are not supported on global secondary indexes")
	}
	return &rangeRead{tabl: tabl, gsi: gsi, prefix: gsi.prefix()}, nil
}

// selectItems shapes the items of a Query or Scan response: none at all for
// Select COUNT, otherwise the projected attributes.
func selectItems(sel types.Select, onIndex bool, projection *string, names map[string]string, items []map[string]types.AttributeValue) ([]map[string]types.AttributeValue, error) {
	switch sel {
	case "":
	case types.SelectCount:
		if projection != nil {
			return nil, validationErrorf("Cannot specify the ProjectionExpression when choosing to get only the Count")
		}
		return nil, nil
	case types.SelectSpecificAttributes:
		if projection == nil {
			return nil, validationErrorf("Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES")
		}
	case types.SelectAllAttributes:
		if projection != nil {
			return nil, validationErrorf("Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES")
		}
	case types.SelectAllProjectedAttributes:
		if !onIndex {
			return nil, validationErrorf("ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName")
		}
		if projection != nil {
			return nil, validationErrorf("Cannot specify the ProjectionExpression when choosing to get ALL_PROJECTED_ATTRIBUTES")
		}
	default:
		return nil, validationErrorf("Select must be one of ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES, SPECIFIC_ATTRIBUTES or COUNT")
	}
	out, err := projectionexpr.ProjectAll(projection, names, items)
	return out, asValidation("ProjectionExpression", err)
}

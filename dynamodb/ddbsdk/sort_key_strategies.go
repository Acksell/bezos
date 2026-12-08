package ddbsdk

import (
	expression2 "github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
)

// SortKeyCondition limits a query to some of the sort keys of a partition.
// Create one with the functions of this file, such as [BeginsWith] and
// [Between].
type SortKeyCondition struct {
	keyCondition func(skName string) expression2.KeyConditionBuilder

	// excluded holds the ends of the range that the result leaves out. The
	// query reads the items at those sort keys, and the Querier drops them.
	excluded []any
}

// isSet reports whether c is a condition, not the zero value.
func (c SortKeyCondition) isSet() bool {
	return c.keyCondition != nil
}

// Equals returns items where the sort key equals the provided value.
func Equals[T any](v T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyEqual(expression2.Key(skName), expression2.Value(v))
	}}
}

// BeginsWith returns items where the sort key starts with the provided prefix.
func BeginsWith(prefix string) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyBeginsWith(expression2.Key(skName), prefix)
	}}
}

// Between returns items where the sort key is between start and end (inclusive).
func Between[T any](start, end T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyBetween(
			expression2.Key(skName),
			expression2.Value(start),
			expression2.Value(end),
		)
	}}
}

// BetweenExcludingStart returns items where the sort key is greater than
// start, and less than or equal to end.
//
// DynamoDB has no such condition. The query reads from start, and the item
// at start is left out of the result. So a page can hold fewer items than
// the page size even when more follow.
func BetweenExcludingStart[T any](start, end T) SortKeyCondition {
	c := Between(start, end)
	c.excluded = []any{start}
	return c
}

// BetweenExcludingEnd returns items where the sort key is greater than or
// equal to start, and less than end.
//
// DynamoDB has no such condition. The query reads up to end, and the item
// at end is left out of the result. So a page can hold fewer items than the
// page size even when more follow.
func BetweenExcludingEnd[T any](start, end T) SortKeyCondition {
	c := Between(start, end)
	c.excluded = []any{end}
	return c
}

// BetweenExclusive returns items where the sort key is greater than start
// and less than end.
//
// DynamoDB has no such condition. The query reads from start to end, and
// the items at start and at end are left out of the result. So a page can
// hold fewer items than the page size even when more follow.
func BetweenExclusive[T any](start, end T) SortKeyCondition {
	c := Between(start, end)
	c.excluded = []any{start, end}
	return c
}

// GreaterThan returns items where the sort key is greater than the provided value.
func GreaterThan[T any](v T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyGreaterThan(expression2.Key(skName), expression2.Value(v))
	}}
}

// GreaterThanOrEqual returns items where the sort key is greater than or equal to the provided value.
func GreaterThanOrEqual[T any](v T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyGreaterThanEqual(expression2.Key(skName), expression2.Value(v))
	}}
}

// LessThan returns items where the sort key is less than the provided value.
func LessThan[T any](v T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyLessThan(expression2.Key(skName), expression2.Value(v))
	}}
}

// LessThanOrEqual returns items where the sort key is less than or equal to the provided value.
func LessThanOrEqual[T any](v T) SortKeyCondition {
	return SortKeyCondition{keyCondition: func(skName string) expression2.KeyConditionBuilder {
		return expression2.KeyLessThanEqual(expression2.Key(skName), expression2.Value(v))
	}}
}

func ptr[T any](v T) *T {
	return &v
}

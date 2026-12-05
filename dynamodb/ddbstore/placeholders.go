package ddbstore

import (
	"sort"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbstore/conditionexpr"
	"github.com/acksell/bezos/dynamodb/ddbstore/projectionexpr"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// placeholderUse records which expression attribute names (#name) and
// values (:value) the expressions of one request use. DynamoDB rejects a
// request that supplies a placeholder no expression uses, which catches
// typos and leftovers that would otherwise go unnoticed.
type placeholderUse struct {
	names  map[string]struct{}
	values map[string]struct{}
}

func (u *placeholderUse) add(names, values []string) {
	if u.names == nil {
		u.names, u.values = map[string]struct{}{}, map[string]struct{}{}
	}
	for _, n := range names {
		u.names[n] = struct{}{}
	}
	for _, v := range values {
		u.values[v] = struct{}{}
	}
}

// addCondition records the placeholders of a compiled condition, if any.
func (u *placeholderUse) addCondition(c *conditionexpr.Compiled) {
	if c == nil {
		return
	}
	u.add(keysOf(c.Names()), keysOf(c.Values()))
}

// addProjection records the placeholders of a ProjectionExpression, if any.
func (u *placeholderUse) addProjection(expr *string) error {
	if expr == nil || *expr == "" {
		return nil
	}
	parsed, err := projectionexpr.Parse(*expr)
	if err != nil {
		return asValidation("ProjectionExpression", err)
	}
	u.add(projectionexpr.Placeholders(parsed), nil)
	return nil
}

// check fails when the request supplies a placeholder that was not used.
func (u *placeholderUse) check(names map[string]string, values map[string]types.AttributeValue) error {
	var unused []string
	for name := range names {
		if _, ok := u.names[name]; !ok {
			unused = append(unused, name)
		}
	}
	if len(unused) > 0 {
		sort.Strings(unused)
		return validationErrorf("Value provided in ExpressionAttributeNames unused in expressions: keys: {%s}", strings.Join(unused, ", "))
	}
	for value := range values {
		if _, ok := u.values[value]; !ok {
			unused = append(unused, value)
		}
	}
	if len(unused) > 0 {
		sort.Strings(unused)
		return validationErrorf("Value provided in ExpressionAttributeValues unused in expressions: keys: {%s}", strings.Join(unused, ", "))
	}
	return nil
}

func keysOf(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	return keys
}

package ddbstore

import (
	"fmt"
	"reflect"

	"github.com/acksell/bezos/dynamodb/ddbstore/internal/number"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// normalizeItem checks attribute values the way DynamoDB does when it
// receives them, and returns a copy in which every number is in normal form
// ("5.0" becomes "5"). Everything the store keeps or compares has been
// through here, so equal numbers are always equal strings.
//
// It is used for items, for keys and for ExpressionAttributeValues.
func normalizeItem(item map[string]types.AttributeValue) (map[string]types.AttributeValue, error) {
	if item == nil {
		return nil, nil
	}
	out := make(map[string]types.AttributeValue, len(item))
	for name, av := range item {
		v, err := normalizeValue(av)
		if err != nil {
			return nil, validationErrorf("One or more parameter values were invalid: %v (attribute %s)", err, name)
		}
		out[name] = v
	}
	return out, nil
}

func normalizeValue(av types.AttributeValue) (types.AttributeValue, error) {
	// TODO(ai-review): documents nested deeper than 32 levels are accepted https://github.com/Acksell/bezos/pull/7#discussion_r4812381826
	// A nil pointer of a member type would be dereferenced below.
	if rv := reflect.ValueOf(av); rv.Kind() == reflect.Pointer && rv.IsNil() {
		av = nil
	}
	switch v := av.(type) {
	case *types.AttributeValueMemberS, *types.AttributeValueMemberB, *types.AttributeValueMemberBOOL:
		return av, nil
	case *types.AttributeValueMemberNULL:
		if !v.Value {
			return nil, fmt.Errorf("Null attribute value types must have the value of true")
		}
		return av, nil
	case *types.AttributeValueMemberN:
		n, err := number.Parse(v.Value)
		if err != nil {
			return nil, err
		}
		return &types.AttributeValueMemberN{Value: n.String()}, nil
	case *types.AttributeValueMemberSS:
		if len(v.Value) == 0 {
			return nil, fmt.Errorf("a string set may not be empty")
		}
		seen := make(map[string]struct{}, len(v.Value))
		for _, s := range v.Value {
			if _, dup := seen[s]; dup {
				return nil, fmt.Errorf("input collection %q contains duplicates", v.Value)
			}
			seen[s] = struct{}{}
		}
		return av, nil
	case *types.AttributeValueMemberNS:
		if len(v.Value) == 0 {
			return nil, fmt.Errorf("a number set may not be empty")
		}
		out := make([]string, len(v.Value))
		seen := make(map[string]struct{}, len(v.Value))
		for i, s := range v.Value {
			n, err := number.Parse(s)
			if err != nil {
				return nil, err
			}
			out[i] = n.String()
			if _, dup := seen[out[i]]; dup {
				return nil, fmt.Errorf("input collection %v contains duplicates", v.Value)
			}
			seen[out[i]] = struct{}{}
		}
		return &types.AttributeValueMemberNS{Value: out}, nil
	case *types.AttributeValueMemberBS:
		if len(v.Value) == 0 {
			return nil, fmt.Errorf("a binary set may not be empty")
		}
		seen := make(map[string]struct{}, len(v.Value))
		for _, b := range v.Value {
			if _, dup := seen[string(b)]; dup {
				return nil, fmt.Errorf("input collection contains duplicates")
			}
			seen[string(b)] = struct{}{}
		}
		return av, nil
	case *types.AttributeValueMemberL:
		out := make([]types.AttributeValue, len(v.Value))
		for i, elem := range v.Value {
			e, err := normalizeValue(elem)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return &types.AttributeValueMemberL{Value: out}, nil
	case *types.AttributeValueMemberM:
		out := make(map[string]types.AttributeValue, len(v.Value))
		for k, elem := range v.Value {
			e, err := normalizeValue(elem)
			if err != nil {
				return nil, err
			}
			out[k] = e
		}
		return &types.AttributeValueMemberM{Value: out}, nil
	case nil:
		return nil, fmt.Errorf("supplied AttributeValue is empty, must contain exactly one of the supported datatypes")
	default:
		return nil, fmt.Errorf("unsupported attribute value type %T", av)
	}
}

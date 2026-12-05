package ddbsdk

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
)

// decodeItem turns a raw item into a T, the way [attributevalue.UnmarshalMap]
// does. When T is [Item] itself, the item is returned as it is.
func decodeItem[T any](item Item) (T, error) {
	var v T
	if raw, ok := any(&v).(*Item); ok {
		*raw = item
		return v, nil
	}
	if err := attributevalue.UnmarshalMap(item, &v); err != nil {
		return v, fmt.Errorf("failed to decode item into %T: %w", v, err)
	}
	return v, nil
}

func decodeItems[T any](items []Item) ([]T, error) {
	if raw, ok := any(items).([]T); ok {
		return raw, nil
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		v, err := decodeItem[T](item)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

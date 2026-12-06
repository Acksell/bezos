package ddbsdk

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
)

// decodeItem turns a raw item into a T, the way [attributevalue.UnmarshalMap]
// does, reading the struct tag tagKey ("dynamodbav" when empty). When T is
// [Item] itself, the item is returned as it is.
func decodeItem[T any](item Item, tagKey string) (T, error) {
	var v T
	if raw, ok := any(&v).(*Item); ok {
		*raw = item
		return v, nil
	}
	err := attributevalue.UnmarshalMapWithOptions(item, &v, func(o *attributevalue.DecoderOptions) {
		if tagKey != "" {
			o.TagKey = tagKey
		}
	})
	if err != nil {
		return v, fmt.Errorf("failed to decode item into %T: %w", v, err)
	}
	return v, nil
}

func decodeItems[T any](items []Item, tagKey string) ([]T, error) {
	if raw, ok := any(items).([]T); ok {
		return raw, nil
	}
	out := make([]T, 0, len(items))
	for _, item := range items {
		v, err := decodeItem[T](item, tagKey)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// encodeEntity turns an entity into a raw item, reading the struct tag
// tagKey ("dynamodbav" when empty).
func encodeEntity(e any, tagKey string) (Item, error) {
	return attributevalue.MarshalMapWithOptions(e, func(o *attributevalue.EncoderOptions) {
		if tagKey != "" {
			o.TagKey = tagKey
		}
	})
}

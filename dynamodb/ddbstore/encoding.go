package ddbstore

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/acksell/bezos/dynamodb/ddbstore/internal/number"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Every item is one Badger entry, and so is every index entry. Badger keeps
// its entries sorted by key, so the keys are built to sort the way DynamoDB
// orders items: by partition key, then by sort key.
//
//	table item:   't' 0x00 table 0x00 partitionKey 0x00 [sortKey 0x00]
//	index entry:  'i' 0x00 table 0x00 index 0x00 indexPartitionKey 0x00 [indexSortKey 0x00]
//	                  tablePartitionKey 0x00 [tableSortKey 0x00]
//
// An index entry ends with the key of the item in the table. Many items can
// share an index key; the table key keeps their entries apart, and it is
// what DynamoDB returns as part of an index's LastEvaluatedKey.
//
// Each key value is written as a component: a type marker followed by bytes
// that sort the way the values do. A component never contains 0x00, so the
// 0x00 after it is unambiguous and a shorter value sorts before any longer
// value it is a prefix of.

const (
	keySeparator byte = 0x00

	spaceTable byte = 't'
	spaceIndex byte = 'i'
)

// Key type markers for encoding
const (
	keyTypeString byte = 'S'
	keyTypeNumber byte = 'N'
	keyTypeBinary byte = 'B'
)

// tablePrefix is the prefix of every item of a table.
func tablePrefix(table string) []byte {
	key := []byte{spaceTable, keySeparator}
	key = append(key, table...)
	return append(key, keySeparator)
}

// indexPrefix is the prefix of every entry of an index.
func indexPrefix(table, index string) []byte {
	key := []byte{spaceIndex, keySeparator}
	key = append(key, table...)
	key = append(key, keySeparator)
	key = append(key, index...)
	return append(key, keySeparator)
}

// tableIndexesPrefix is the prefix of the entries of every index of a table.
func tableIndexesPrefix(table string) []byte {
	key := []byte{spaceIndex, keySeparator}
	key = append(key, table...)
	return append(key, keySeparator)
}

// errKeyMissing reports that an item has no value for a key attribute.
var errKeyMissing = errors.New("Missing the key")

// encodeKeyComponent encodes the value of one key attribute. It fails when
// the value is not of the type the key schema declares, or is empty.
func encodeKeyComponent(av types.AttributeValue, def keyDef) ([]byte, error) {
	switch v := av.(type) {
	case nil:
		return nil, errKeyMissing
	case *types.AttributeValueMemberS:
		if def.Kind != keyKindS {
			break
		}
		if v.Value == "" {
			return nil, fmt.Errorf("the AttributeValue for a key attribute cannot contain an empty string value. Key: %s", def.Name)
		}
		return append([]byte{keyTypeString}, escapeBytes([]byte(v.Value))...), nil
	case *types.AttributeValueMemberN:
		if def.Kind != keyKindN {
			break
		}
		n, err := number.Parse(v.Value)
		if err != nil {
			return nil, err
		}
		return append([]byte{keyTypeNumber}, n.SortKey()...), nil
	case *types.AttributeValueMemberB:
		if def.Kind != keyKindB {
			break
		}
		if len(v.Value) == 0 {
			return nil, fmt.Errorf("the AttributeValue for a key attribute cannot contain an empty binary value. Key: %s", def.Name)
		}
		return append([]byte{keyTypeBinary}, escapeBytes(v.Value)...), nil
	}
	return nil, fmt.Errorf("type mismatch for key %s expected: %s actual: %s", def.Name, def.Kind, attributeTypeName(av))
}

// appendKey appends the components of the key that doc has in this schema,
// each followed by the separator.
func (k keySchema) appendKey(dst []byte, doc map[string]types.AttributeValue) ([]byte, error) {
	for _, def := range k.attributes() {
		component, err := encodeKeyComponent(doc[def.Name], def)
		if err != nil {
			if errors.Is(err, errKeyMissing) {
				return nil, fmt.Errorf("%w %s in the item", errKeyMissing, def.Name)
			}
			return nil, err
		}
		dst = append(dst, component...)
		dst = append(dst, keySeparator)
	}
	return dst, nil
}

// firstComponent returns the first key component of a key, given what
// precedes it.
func firstComponent(key, prefix []byte) []byte {
	rest := key[len(prefix):]
	if i := bytes.IndexByte(rest, keySeparator); i >= 0 {
		return rest[:i]
	}
	return rest
}

func attributeTypeName(av types.AttributeValue) string {
	switch av.(type) {
	case *types.AttributeValueMemberS:
		return "S"
	case *types.AttributeValueMemberN:
		return "N"
	case *types.AttributeValueMemberB:
		return "B"
	case *types.AttributeValueMemberBOOL:
		return "BOOL"
	case *types.AttributeValueMemberNULL:
		return "NULL"
	case *types.AttributeValueMemberSS:
		return "SS"
	case *types.AttributeValueMemberNS:
		return "NS"
	case *types.AttributeValueMemberBS:
		return "BS"
	case *types.AttributeValueMemberL:
		return "L"
	case *types.AttributeValueMemberM:
		return "M"
	default:
		return fmt.Sprintf("%T", av)
	}
}

// escapeBytes rewrites bytes so that the result contains no 0x00 and still
// sorts the way the input does: 0x00 becomes 0x01 0x01, and 0x01 becomes
// 0x01 0x02. Escaping works byte by byte, so the escaped form of a prefix is
// a prefix of the escaped form.
func escapeBytes(b []byte) []byte {
	var buf bytes.Buffer
	for _, c := range b {
		switch c {
		case 0x00:
			buf.WriteByte(0x01)
			buf.WriteByte(0x01)
		case 0x01:
			buf.WriteByte(0x01)
			buf.WriteByte(0x02)
		default:
			buf.WriteByte(c)
		}
	}
	return buf.Bytes()
}

// Item serialization for BadgerDB values

// SerializeItem serializes a DynamoDB item to bytes for storage.
func SerializeItem(item map[string]types.AttributeValue) ([]byte, error) {
	// Convert to a serializable format
	serializable := make(map[string]serializableAV)
	for k, v := range item {
		serializable[k] = toSerializable(v)
	}

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(serializable); err != nil {
		return nil, fmt.Errorf("encode item: %w", err)
	}
	return buf.Bytes(), nil
}

// DeserializeItem deserializes bytes back to a DynamoDB item.
func DeserializeItem(data []byte) (map[string]types.AttributeValue, error) {
	var serializable map[string]serializableAV
	dec := gob.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&serializable); err != nil {
		return nil, fmt.Errorf("decode item: %w", err)
	}

	result := make(map[string]types.AttributeValue)
	for k, v := range serializable {
		result[k] = fromSerializable(v)
	}
	return result, nil
}

// serializableAV is a gob-encodable representation of AttributeValue
type serializableAV struct {
	Type  string
	Value any
}

func init() {
	// Register types for gob encoding
	gob.Register(map[string]serializableAV{})
	gob.Register([]serializableAV{})
	gob.Register([]string{})
	gob.Register([][]byte{})
}

func toSerializable(av types.AttributeValue) serializableAV {
	switch v := av.(type) {
	case *types.AttributeValueMemberS:
		return serializableAV{Type: "S", Value: v.Value}
	case *types.AttributeValueMemberN:
		return serializableAV{Type: "N", Value: v.Value}
	case *types.AttributeValueMemberB:
		return serializableAV{Type: "B", Value: v.Value}
	case *types.AttributeValueMemberBOOL:
		return serializableAV{Type: "BOOL", Value: v.Value}
	case *types.AttributeValueMemberNULL:
		return serializableAV{Type: "NULL", Value: v.Value}
	case *types.AttributeValueMemberSS:
		return serializableAV{Type: "SS", Value: v.Value}
	case *types.AttributeValueMemberNS:
		return serializableAV{Type: "NS", Value: v.Value}
	case *types.AttributeValueMemberBS:
		return serializableAV{Type: "BS", Value: v.Value}
	case *types.AttributeValueMemberM:
		m := make(map[string]serializableAV)
		for k, val := range v.Value {
			m[k] = toSerializable(val)
		}
		return serializableAV{Type: "M", Value: m}
	case *types.AttributeValueMemberL:
		l := make([]serializableAV, len(v.Value))
		for i, val := range v.Value {
			l[i] = toSerializable(val)
		}
		return serializableAV{Type: "L", Value: l}
	default:
		panic(fmt.Sprintf("unsupported attribute value type: %T", av))
	}
}

func fromSerializable(sav serializableAV) types.AttributeValue {
	switch sav.Type {
	case "S":
		return &types.AttributeValueMemberS{Value: sav.Value.(string)}
	case "N":
		return &types.AttributeValueMemberN{Value: sav.Value.(string)}
	case "B":
		return &types.AttributeValueMemberB{Value: sav.Value.([]byte)}
	case "BOOL":
		return &types.AttributeValueMemberBOOL{Value: sav.Value.(bool)}
	case "NULL":
		return &types.AttributeValueMemberNULL{Value: sav.Value.(bool)}
	case "SS":
		return &types.AttributeValueMemberSS{Value: sav.Value.([]string)}
	case "NS":
		return &types.AttributeValueMemberNS{Value: sav.Value.([]string)}
	case "BS":
		return &types.AttributeValueMemberBS{Value: sav.Value.([][]byte)}
	case "M":
		m := make(map[string]types.AttributeValue)
		for k, v := range sav.Value.(map[string]serializableAV) {
			m[k] = fromSerializable(v)
		}
		return &types.AttributeValueMemberM{Value: m}
	case "L":
		l := make([]types.AttributeValue, len(sav.Value.([]serializableAV)))
		for i, v := range sav.Value.([]serializableAV) {
			l[i] = fromSerializable(v)
		}
		return &types.AttributeValueMemberL{Value: l}
	default:
		panic(fmt.Sprintf("unsupported serializable type: %s", sav.Type))
	}
}

// SerializeItemJSON provides JSON serialization as an alternative.
// Useful for debugging and human-readable storage.
func SerializeItemJSON(item map[string]types.AttributeValue) ([]byte, error) {
	serializable := make(map[string]serializableAV)
	for k, v := range item {
		serializable[k] = toSerializable(v)
	}
	return json.Marshal(serializable)
}

// DeserializeItemJSON deserializes JSON back to a DynamoDB item.
func DeserializeItemJSON(data []byte) (map[string]types.AttributeValue, error) {
	var serializable map[string]serializableAV
	if err := json.Unmarshal(data, &serializable); err != nil {
		return nil, err
	}

	result := make(map[string]types.AttributeValue)
	for k, v := range serializable {
		result[k] = fromSerializableJSON(v)
	}
	return result, nil
}

func fromSerializableJSON(sav serializableAV) types.AttributeValue {
	switch sav.Type {
	case "S":
		return &types.AttributeValueMemberS{Value: sav.Value.(string)}
	case "N":
		return &types.AttributeValueMemberN{Value: sav.Value.(string)}
	case "B":
		// JSON decodes []byte as base64 string
		if s, ok := sav.Value.(string); ok {
			return &types.AttributeValueMemberB{Value: []byte(s)}
		}
		return &types.AttributeValueMemberB{Value: sav.Value.([]byte)}
	case "BOOL":
		return &types.AttributeValueMemberBOOL{Value: sav.Value.(bool)}
	case "NULL":
		return &types.AttributeValueMemberNULL{Value: sav.Value.(bool)}
	case "SS":
		arr := sav.Value.([]any)
		ss := make([]string, len(arr))
		for i, v := range arr {
			ss[i] = v.(string)
		}
		return &types.AttributeValueMemberSS{Value: ss}
	case "NS":
		arr := sav.Value.([]any)
		ns := make([]string, len(arr))
		for i, v := range arr {
			ns[i] = v.(string)
		}
		return &types.AttributeValueMemberNS{Value: ns}
	case "BS":
		arr := sav.Value.([]any)
		bs := make([][]byte, len(arr))
		for i, v := range arr {
			bs[i] = []byte(v.(string))
		}
		return &types.AttributeValueMemberBS{Value: bs}
	case "M":
		m := make(map[string]types.AttributeValue)
		for k, v := range sav.Value.(map[string]any) {
			vMap := v.(map[string]any)
			m[k] = fromSerializableJSON(serializableAV{
				Type:  vMap["Type"].(string),
				Value: vMap["Value"],
			})
		}
		return &types.AttributeValueMemberM{Value: m}
	case "L":
		arr := sav.Value.([]any)
		l := make([]types.AttributeValue, len(arr))
		for i, v := range arr {
			vMap := v.(map[string]any)
			l[i] = fromSerializableJSON(serializableAV{
				Type:  vMap["Type"].(string),
				Value: vMap["Value"],
			})
		}
		return &types.AttributeValueMemberL{Value: l}
	default:
		panic(fmt.Sprintf("unsupported serializable type: %s", sav.Type))
	}
}

package val

import (
	"encoding/base64"

	"github.com/acksell/bezos/dynamodb/table"
	"golang.org/x/exp/constraints"
)

// Value is a key value of the type K, such as table.String. [Fmt] and
// [String] give a string, [Number] a number and [Bytes] binary data.
type Value[K any] struct {
	ValDef
}

// Def returns the definition of the value without its type.
func (v Value[K]) Def() ValDef { return v.ValDef }

// Field is a key value that is copied from a field of the entity. Create
// one with [FromField].
type Field struct {
	ValDef
}

// Def returns the definition of the value.
func (f Field) Def() ValDef { return f.ValDef }

// For is a key value for a key attribute of the type K: a [Value] of that
// type, or a [Field]. The compiler checks a Value. It cannot see the type of
// a Field, so ddb gen checks that.
type For[K any] interface {
	Value[K] | Field
	Def() ValDef
}

// NoSortKey is the sort key value of an index whose table or GSI has no
// sort key.
var NoSortKey = Value[table.NoSort]{}

// ValDef defines how to derive a key value.
// Exactly one of Format, FromField, or Const should be set.
type ValDef struct {
	// Format specifies a format pattern for the key value.
	// Created via keys.Fmt(), keys.NumFmt(), or keys.ByteFmt().
	Format *FmtSpec

	// FromField specifies that the key value should be copied directly
	// from the named field on the entity. Supports dot notation for
	// nested fields (e.g., "user.id").
	// Created via keys.FromField().
	FromField string

	// Const specifies a constant value for the key.
	// Created via keys.String(), keys.Number(), or keys.Bytes().
	Const *ConstValue
}

// Ptr returns a pointer to a copy of this ValDef.
// Useful for optional sort keys.
func (v ValDef) Ptr() *ValDef {
	return &v
}

// HasValueSource returns true if the ValDef has a value source defined.
func (v ValDef) HasValueSource() bool {
	return v.Format != nil || v.FromField != "" || v.Const != nil
}

// IsZero returns true if this is a zero-value (uninitialized) ValDef.
func (v ValDef) IsZero() bool {
	return !v.HasValueSource()
}

// ConstValue represents a constant key value.
type ConstValue struct {
	Kind  SpecKind // DynamoDB attribute type (S, N, B)
	Value any      // string, numeric, or []byte
}

// String is a constant string key value.
func String(v string) Value[table.String] {
	return Value[table.String]{ValDef{Const: &ConstValue{Kind: SpecKindS, Value: v}}}
}

// Numeric is a constraint for all numeric types.
type Numeric interface {
	constraints.Integer | constraints.Float
}

// Number is a constant number key value. It accepts any numeric type (int,
// float64, etc.).
func Number[T Numeric](v T) Value[table.Number] {
	return Value[table.Number]{ValDef{Const: &ConstValue{Kind: SpecKindN, Value: v}}}
}

// Bytes is a constant binary key value. The input should be a
// base64-encoded string.
func Bytes(b64 string) Value[table.Binary] {
	decoded, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		panic("val.Bytes: invalid base64 string: " + err.Error())
	}
	return Value[table.Binary]{ValDef{Const: &ConstValue{Kind: SpecKindB, Value: decoded}}}
}

// GetKind returns the DynamoDB attribute type for this constant.
func (c *ConstValue) GetKind() SpecKind {
	return c.Kind
}

// GetValue returns the constant value.
func (c *ConstValue) GetValue() any {
	return c.Value
}

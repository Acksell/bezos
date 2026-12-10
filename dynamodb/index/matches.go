package index

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"math/big"
	"strings"

	"github.com/acksell/bezos/dynamodb/index/val"
	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Matches reports whether item can be an item of this entity. It can when
// its key attributes fit the key patterns of the PrimaryIndex. If the
// PrimaryIndex has a [Discriminator], the item must also hold it.
//
// A field in a key pattern fits any text. So "ORDER#{id}" fits "ORDER#7",
// and "{id}" fits every string key. Only a discriminator tells the items of
// such an entity from the items of others.
//
// Matches reads the item as DynamoDB returns it. So it does not matter which
// program or language wrote the item. The item must hold its key attributes
// and its discriminator. An item that was read with a projection that
// leaves one of them out fits no entity.
//
// Text is compared exactly. Letter case counts. So does the way a character
// is encoded: "é" as one code point is not "e" followed by a combining
// accent. Numbers are compared by value, so 100, 100.0 and 1e2 are the same
// number. A value must have the type the PrimaryIndex gives it: the string
// "7" is not the number 7.
func (pi *PrimaryIndex[E]) Matches(item map[string]types.AttributeValue) bool {
	keys := pi.Table.KeyDefinitions
	if !keyFits(&pi.PartitionKey, keys.PartitionKey, item) {
		return false
	}
	if keys.SortKey.Name != "" && !keyFits(pi.SortKey, keys.SortKey, item) {
		return false
	}
	return pi.Discriminator == nil || pi.Discriminator.heldBy(item)
}

// What the functions below rely on in DynamoDB. Each point was checked
// against real DynamoDB, with items written by generated puts and with items
// written by hand in other notations.
//
//   - DynamoDB returns a string and binary data byte for byte as they were
//     written. It does not change letter case or the encoding of a
//     character.
//   - DynamoDB returns a number in one form, whatever form it was written
//     in: 1e2 and 100.0 come back as 100. The functions compare numbers by
//     value, so they do not depend on that form. They compare every digit:
//     a number of DynamoDB has up to 38 of them, more than a float64 holds.
//   - A key attribute has the type its table defines. So the key of a string
//     key attribute never arrives as a number.
//   - A nested attribute is a value inside a map. The discriminator
//     "meta.kind" is the attribute kind inside the map meta. An attribute
//     whose own name is "meta.kind" is another attribute.

// keyFits reports whether item has the key attribute def and its value fits
// vd. Any value fits when vd is missing or copies a field.
func keyFits(vd *val.ValDef, def table.KeyDef, item map[string]types.AttributeValue) bool {
	av, ok := item[def.Name]
	if !ok {
		return false
	}
	switch {
	case vd == nil || vd.IsZero() || vd.FromField != "":
		return true
	case vd.Const != nil:
		return constantFits(vd.Const.Kind, vd.Const.Value, av)
	case vd.Format.IsConstant():
		return constantFits(vd.Format.Kind, vd.Format.Raw, av)
	}
	s, ok := av.(*types.AttributeValueMemberS)
	if !ok {
		// A pattern with fields builds a string.
		return false
	}
	return patternFits(vd.Format.Parts, s.Value)
}

// constantFits reports whether av is the constant c of the given kind.
// Numbers are equal when their values are, so 1e2 fits 100. A binary
// constant is bytes, or their base64 text.
func constantFits(kind val.SpecKind, c any, av types.AttributeValue) bool {
	switch av := av.(type) {
	case *types.AttributeValueMemberS:
		return kind == val.SpecKindS && av.Value == fmt.Sprint(c)
	case *types.AttributeValueMemberN:
		return kind == val.SpecKindN && sameNumber(av.Value, fmt.Sprint(c))
	case *types.AttributeValueMemberB:
		if kind != val.SpecKindB {
			return false
		}
		if want, ok := c.([]byte); ok {
			return bytes.Equal(av.Value, want)
		}
		want, err := base64.StdEncoding.DecodeString(fmt.Sprint(c))
		return err == nil && bytes.Equal(av.Value, want)
	}
	return false
}

// sameNumber reports whether a and b are the same number, as 1e2 and 100
// are.
func sameNumber(a, b string) bool {
	x, okX := new(big.Rat).SetString(a)
	y, okY := new(big.Rat).SetString(b)
	return okX && okY && x.Cmp(y) == 0
}

// patternFits reports whether s can be built from parts: their literal
// text in order, with any text, also none, in place of each field.
//
// The parts of "ORDER#{id}#LINE#{line}" are the literal "ORDER#", the field
// id, the literal "#LINE#" and the field line. They fit these keys:
//
//	"ORDER#7#LINE#2"         id is "7" and line is "2"
//	"ORDER##LINE#"           both fields are empty
//	"ORDER#a#LINE#b#LINE#c"  for one, id is "a" and line is "b#LINE#c"
//
// They do not fit "ORDER#7", which has no "#LINE#", and they do not fit
// "X#ORDER#7#LINE#2", which does not begin with "ORDER#".
//
// No two literals in parts may be next to each other. The parser of key
// patterns never builds such parts.
func patternFits(parts []val.SpecPart, s string) bool {
	// The literal text before the first field must begin s.
	for len(parts) > 0 && parts[0].IsLiteral {
		rest, ok := strings.CutPrefix(s, parts[0].Value)
		if !ok {
			return false
		}
		s, parts = rest, parts[1:]
	}
	if len(parts) == 0 {
		// The pattern has no field, so nothing of s may be left.
		return s == ""
	}
	// The literal text after the last field must end s.
	for parts[len(parts)-1].IsLiteral {
		rest, ok := strings.CutSuffix(s, parts[len(parts)-1].Value)
		if !ok {
			return false
		}
		s, parts = rest, parts[:len(parts)-1]
	}
	// The literal text between fields must follow in order in what is left.
	// Taking the first place each one appears leaves the most room for the
	// rest.
	for _, part := range parts {
		if !part.IsLiteral {
			continue
		}
		_, rest, ok := strings.Cut(s, part.Value)
		if !ok {
			return false
		}
		s = rest
	}
	return true
}

// heldBy reports whether item holds the discriminator: its attribute, which
// can be nested in maps, with its value.
func (d Discriminator) heldBy(item map[string]types.AttributeValue) bool {
	path := d.Path()
	for _, name := range path[:len(path)-1] {
		m, ok := item[name].(*types.AttributeValueMemberM)
		if !ok {
			return false
		}
		item = m.Value
	}
	switch av := item[path[len(path)-1]].(type) {
	case *types.AttributeValueMemberS:
		return !d.IsNumber() && av.Value == d.Text()
	case *types.AttributeValueMemberN:
		return d.IsNumber() && sameNumber(av.Value, d.Text())
	}
	return false
}

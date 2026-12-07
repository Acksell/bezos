package ddbsdk

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/acksell/bezos/dynamodb/table"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ErrNotAProjection is returned for a read projected onto a struct that is
// not a projection of the entity read: it has an attribute the entity does
// not have, or has it with another type.
var ErrNotAProjection = errors.New("ddbsdk: not a projection of the entity")

// CodecOption configures how structs are encoded and decoded outside of a
// read or write that generated code describes. See [TagKey].
type CodecOption func(*codecOpts)

type codecOpts struct {
	tagKey string
}

// TagKey reads the struct tag tagKey, such as "json", instead of
// "dynamodbav". Use the TagKey of the entity's index.
func TagKey(tagKey string) CodecOption {
	return func(o *codecOpts) { o.tagKey = tagKey }
}

func applyCodecOptions(opts []CodecOption) codecOpts {
	var o codecOpts
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// Decode turns a raw item into a T, where T is an entity or a projection of
// one. Use it when you have an item but no lookup for it, such as an item
// of a raw query:
//
//	name, err := ddbsdk.Decode[UserName](item)
//
// To decode a whole entity, use the Decode method of its generated index,
// such as UserIndex.Decode(item).
//
// Decode does not check that the item is a T. It fills in the attributes
// that the item and T have in common. To get the item of a lookup from a
// batch or a transaction, use [GetDef.Find].
func Decode[T any](item map[string]types.AttributeValue, opts ...CodecOption) (T, error) {
	return decodeItem[T](item, applyCodecOptions(opts).tagKey)
}

// DecodeMany turns the items of a batch or a transaction into a list of T,
// in the order of the items. Use it when every item is a T, such as the
// items read for many lookups of one projection:
//
//	names, err := ddbsdk.DecodeMany[UserName](items)
//
// To decode whole entities, use the DecodeMany method of their generated
// index, such as UserIndex.DecodeMany(items). [Client.GetItemsBatch] shows
// the whole read.
//
// Like [Decode], it does not check that an item is a T. When the items are
// of different entities, use [GetDef.Find] for each lookup instead.
func DecodeMany[T any](items []TableItem, opts ...CodecOption) ([]T, error) {
	tagKey := applyCodecOptions(opts).tagKey
	out := make([]T, 0, len(items))
	for i, it := range items {
		v, err := decodeItem[T](it.Item, tagKey)
		if err != nil {
			return nil, fmt.Errorf("item %d, of table %s: %w", i, it.Table, err)
		}
		out = append(out, v)
	}
	return out, nil
}

// CheckProjection returns [ErrNotAProjection] unless every attribute of P is
// an attribute of the entity E, with the same type. A projected read runs
// the same check; this runs it ahead of time, for a test.
func CheckProjection[E, P any](opts ...CodecOption) error {
	_, err := projectionAttributes[E, P](applyCodecOptions(opts).tagKey)
	return err
}

// MustBeProjectionOf panics unless P is a projection of the entity E; see
// [CheckProjection]. Assign it to a package variable to check at start-up:
//
//	var _ = ddbsdk.MustBeProjectionOf[User, UserName]()
func MustBeProjectionOf[E, P any](opts ...CodecOption) bool {
	if err := CheckProjection[E, P](opts...); err != nil {
		panic(err)
	}
	return true
}

// projector returns the attributes a projection reads, under a tag key.
// It runs when the read runs, so that the tag key can be set before or
// after the projection.
type projector func(tagKey string) ([]string, error)

// projectOnto projects onto P what parent projected, or T itself when
// parent is nil, checking both steps.
func projectOnto[T, P any](parent projector) projector {
	return func(tagKey string) ([]string, error) {
		if parent != nil {
			if _, err := parent(tagKey); err != nil {
				return nil, err
			}
		}
		return projectionAttributes[T, P](tagKey)
	}
}

type projectionKey struct {
	e, p   reflect.Type
	tagKey string
}

type projectionAnswer struct {
	attrs []string
	err   error
}

// projections remembers the answers of projectionAttributes, so that a read
// does not walk the structs again each time it runs.
var projections sync.Map // projectionKey -> projectionAnswer

// projectionAttributes returns the attributes P holds, after checking that
// each of them is an attribute of E with the same type. When E is the raw item
// type map[string]types.AttributeValue, there is nothing to check against.
// Do not change the slice it returns.
func projectionAttributes[E, P any](tagKey string) ([]string, error) {
	key := projectionKey{reflect.TypeFor[E](), reflect.TypeFor[P](), tagKey}
	if a, ok := projections.Load(key); ok {
		return a.(projectionAnswer).attrs, a.(projectionAnswer).err
	}
	attrs, err := checkProjection[E, P](tagKey)
	projections.Store(key, projectionAnswer{attrs, err})
	return attrs, err
}

func checkProjection[E, P any](tagKey string) ([]string, error) {
	pType := reflect.TypeFor[P]()
	if pType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: %s is not a struct", ErrNotAProjection, pType)
	}
	names, pFields := attributeFields(pType, tagKey)
	eType := reflect.TypeFor[E]()
	if eType == reflect.TypeFor[map[string]types.AttributeValue]() {
		return names, nil
	}
	if eType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: %s is not a struct", ErrNotAProjection, eType)
	}
	_, eFields := attributeFields(eType, tagKey)
	var problems []string
	for _, name := range names {
		want, ok := eFields[name]
		switch {
		case !ok:
			problems = append(problems, fmt.Sprintf("%s has attribute %q, which %s does not have", pType, name, eType))
		case want != pFields[name]:
			problems = append(problems, fmt.Sprintf("%s has attribute %q as %s, %s has it as %s", pType, name, pFields[name], eType, want))
		}
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotAProjection, strings.Join(problems, "; "))
	}
	return names, nil
}

// attributeFields lists the attributes a struct type is encoded into, the
// way the AWS encoder does it: the tag's name, or the field's name when
// untagged; "-" skipped; untagged embedded structs flattened. Where fields
// share a name, the shallowest one wins, a tagged one breaking a tie; a tie
// left after that leaves the name out.
func attributeFields(t reflect.Type, tagKey string) ([]string, map[string]reflect.Type) {
	if tagKey == "" {
		tagKey = "dynamodbav"
	}
	type field struct {
		name   string
		typ    reflect.Type
		index  []int
		tagged bool
	}
	type embedded struct {
		typ   reflect.Type
		index []int
	}
	byName := map[string][]field{}
	visited := map[reflect.Type]bool{}
	level := []embedded{{typ: t}}
	for len(level) > 0 {
		var next []embedded
		for _, e := range level {
			if visited[e.typ] {
				continue
			}
			for i := 0; i < e.typ.NumField(); i++ {
				f := e.typ.Field(i)
				tag := f.Tag.Get(tagKey)
				if tag == "-" {
					continue
				}
				name, _, _ := strings.Cut(tag, ",")
				index := append(append([]int(nil), e.index...), i)
				if f.Anonymous && name == "" {
					ft := f.Type
					if ft.Kind() == reflect.Pointer {
						ft = ft.Elem()
					}
					if ft.Kind() == reflect.Struct {
						next = append(next, embedded{typ: ft, index: index})
						continue
					}
				}
				if !f.IsExported() {
					continue
				}
				tagged := name != ""
				if !tagged {
					name = f.Name
				}
				byName[name] = append(byName[name], field{name: name, typ: f.Type, index: index, tagged: tagged})
			}
		}
		// A type embedded twice at one depth is walked twice, so that its
		// fields tie; one embedded again deeper down is not walked again.
		for _, e := range level {
			visited[e.typ] = true
		}
		level = next
	}

	var winners []field
	for _, fs := range byName {
		slices.SortStableFunc(fs, func(a, b field) int {
			if c := cmp.Compare(len(a.index), len(b.index)); c != 0 {
				return c
			}
			switch {
			case a.tagged && !b.tagged:
				return -1
			case !a.tagged && b.tagged:
				return 1
			}
			return 0
		})
		if len(fs) > 1 && len(fs[0].index) == len(fs[1].index) && fs[0].tagged == fs[1].tagged {
			continue
		}
		winners = append(winners, fs[0])
	}
	slices.SortFunc(winners, func(a, b field) int { return slices.Compare(a.index, b.index) })
	names := make([]string, len(winners))
	types := make(map[string]reflect.Type, len(winners))
	for i, f := range winners {
		names[i] = f.name
		types[f.name] = f.typ
	}
	return names, types
}

// withKeyAttributes adds the key attributes of the table to a projection, so
// that a projected item can be matched to its lookup by key.
func withKeyAttributes(attrs []string, t table.TableDefinition) []string {
	out := append([]string(nil), attrs...)
	for _, k := range []string{t.KeyDefinitions.PartitionKey.Name, t.KeyDefinitions.SortKey.Name} {
		if k != "" {
			out = appendUnique(out, k)
		}
	}
	return out
}

func appendUnique(attrs []string, name string) []string {
	for _, a := range attrs {
		if a == name {
			return attrs
		}
	}
	return append(attrs, name)
}

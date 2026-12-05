package ddbstore

import (
	"bytes"
	"hash/fnv"

	"github.com/acksell/bezos/dynamodb/ddbstore/conditionexpr"
	"github.com/acksell/bezos/dynamodb/ddbstore/projectionexpr"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// project applies a ProjectionExpression to an item.
func project(expr *string, names map[string]string, item map[string]types.AttributeValue) (map[string]types.AttributeValue, error) {
	out, err := projectionexpr.Project(expr, names, item)
	return out, asValidation("ProjectionExpression", err)
}

// rangeRead describes the items a Query or Scan visits, and how.
type rangeRead struct {
	tabl *tableSchema
	// gsi is the index to read, or nil to read the table.
	gsi *gsiSchema
	// prefix selects the entries to visit: a whole table or index for a
	// scan, one partition of it for a query.
	prefix []byte
	// sortKey narrows a query to part of the partition.
	sortKey componentRange
	// backward visits the entries in descending key order.
	backward bool
	// startKey is the request's ExclusiveStartKey, or nil.
	startKey map[string]types.AttributeValue
	// limit is the request's Limit, or nil.
	limit *int32
	// filter is the request's FilterExpression, or nil.
	filter *conditionexpr.Compiled
	// segment and totalSegments split a scan into parts that can be read
	// in parallel. Both are nil for an undivided read.
	segment, totalSegments *int32
}

type rangeResult struct {
	items []map[string]types.AttributeValue
	// scanned counts the items read, whether or not the filter kept them.
	scanned int32
	// lastKey is set when the read stopped at the limit.
	lastKey map[string]types.AttributeValue
}

// keys returns the key schemas an entry of the read target is identified
// by: the table's, preceded by the index's when reading an index.
func (r *rangeRead) keys() []keySchema {
	if r.gsi == nil {
		return []keySchema{r.tabl.definition.KeyDefinitions}
	}
	return []keySchema{r.gsi.definition.KeyDefinitions, r.tabl.definition.KeyDefinitions}
}

// keyOf returns the attributes that identify an item in the read target.
// It is what DynamoDB returns as LastEvaluatedKey.
func (r *rangeRead) keyOf(item map[string]types.AttributeValue) map[string]types.AttributeValue {
	key := map[string]types.AttributeValue{}
	for _, schema := range r.keys() {
		for _, def := range schema.attributes() {
			key[def.Name] = item[def.Name]
		}
	}
	return key
}

// startAfter returns the Badger key of the request's ExclusiveStartKey.
func (r *rangeRead) startAfter() ([]byte, error) {
	names := map[string]struct{}{}
	for _, schema := range r.keys() {
		for _, def := range schema.attributes() {
			names[def.Name] = struct{}{}
		}
	}
	if len(r.startKey) != len(names) {
		return nil, validationErrorf("The provided starting key is invalid")
	}
	start, err := normalizeItem(r.startKey)
	if err != nil {
		return nil, err
	}
	if r.gsi == nil {
		key, err := r.tabl.itemKey(start)
		if err != nil {
			return nil, validationErrorf("The provided starting key is invalid: %v", err)
		}
		return key, nil
	}
	key, indexed, err := r.gsi.entryKey(r.tabl, start)
	if err != nil || !indexed {
		return nil, validationErrorf("The provided starting key is invalid")
	}
	return key, nil
}

// inSegment reports whether an entry belongs to the segment being scanned.
// Items are assigned to segments by partition key, so that the segments of
// a parallel scan together hold every item exactly once.
func (r *rangeRead) inSegment(key []byte) bool {
	if r.totalSegments == nil {
		return true
	}
	h := fnv.New32a()
	h.Write(firstComponent(key, r.prefix))
	return h.Sum32()%uint32(*r.totalSegments) == uint32(*r.segment)
}

// run visits the entries in key order and collects the items.
func (s *Store) run(r *rangeRead) (*rangeResult, error) {
	if r.limit != nil && *r.limit < 1 {
		return nil, validationErrorf("Limit must be greater than or equal to 1")
	}
	if (r.segment == nil) != (r.totalSegments == nil) {
		return nil, validationErrorf("Segment and TotalSegments must be given together")
	}
	if r.totalSegments != nil && (*r.totalSegments < 1 || *r.segment < 0 || *r.segment >= *r.totalSegments) {
		return nil, validationErrorf("Segment must be at least 0 and less than TotalSegments")
	}
	var start []byte
	if r.startKey != nil {
		var err error
		if start, err = r.startAfter(); err != nil {
			return nil, err
		}
		if !bytes.HasPrefix(start, r.prefix) {
			return nil, validationErrorf("The provided starting key is outside query boundaries based on provided conditions")
		}
	}

	result := &rangeResult{}
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = r.prefix
		opts.Reverse = r.backward
		it := txn.NewIterator(opts)
		defer it.Close()

		switch {
		case start != nil:
			// Seek lands on the start key if an entry has it, and
			// otherwise on the next entry in the direction of travel. The
			// start key is exclusive, and need not belong to any entry.
			it.Seek(start)
			if it.Valid() && bytes.Equal(it.Item().Key(), start) {
				it.Next()
			}
		case r.backward:
			// Every key component starts with a type marker below 0xFF.
			it.Seek(append(append([]byte{}, r.prefix...), 0xFF))
		default:
			it.Seek(r.prefix)
		}

		// The limit counts the items read, not the items kept. Reaching it
		// yields a key to continue from, with one exception that DynamoDB
		// makes too: when the next item of the partition lies beyond the
		// sort key range, the read is known to be complete and there is no
		// key. When the limit lands on the very last item, DynamoDB usually
		// returns a key and sometimes does not, for the same request. The
		// store always returns one, so that code which pages has to cope
		// with an empty last page.
		var last map[string]types.AttributeValue
		full := func() bool { return r.limit != nil && result.scanned >= *r.limit }
		for ; it.Valid(); it.Next() {
			if !r.inSegment(it.Item().Key()) {
				continue
			}
			switch r.sortKey.position(firstComponent(it.Item().Key(), r.prefix)) {
			case 0:
			case -1:
				if r.backward {
					return nil // everything further is below the range too
				}
				continue
			case 1:
				if !r.backward {
					return nil
				}
				continue
			}

			if full() {
				// Another item of the range follows.
				result.lastKey = r.keyOf(last)
				return nil
			}

			var item map[string]types.AttributeValue
			err := it.Item().Value(func(val []byte) (err error) {
				item, err = DeserializeItem(val)
				return err
			})
			if err != nil {
				return err
			}

			// TODO(ai-review): index reads return the whole item whatever the index projects (KEYS_ONLY, INCLUDE) https://github.com/Acksell/bezos/pull/7#discussion_r4812381830
			result.scanned++
			last = item
			keep := true
			if r.filter != nil {
				if keep, err = r.filter.Eval(item); err != nil {
					return asValidation("FilterExpression", err)
				}
			}
			if keep {
				result.items = append(result.items, item)
			}
		}
		if full() {
			result.lastKey = r.keyOf(last)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// componentRange is a range of key components, as a sort key condition
// selects it. The zero value selects everything.
type componentRange struct {
	// low and high bound the range. A nil bound is open.
	low, high         []byte
	lowOpen, highOpen bool // the bound itself is excluded
	// prefix selects the components that start with it (begins_with).
	prefix []byte
}

// position reports where a component lies relative to the range: -1 below
// it, 0 inside it, +1 above it.
func (r componentRange) position(component []byte) int {
	if r.prefix != nil {
		if bytes.HasPrefix(component, r.prefix) {
			return 0
		}
		return bytes.Compare(component, r.prefix)
	}
	if r.low != nil {
		if cmp := bytes.Compare(component, r.low); cmp < 0 || (cmp == 0 && r.lowOpen) {
			return -1
		}
	}
	if r.high != nil {
		if cmp := bytes.Compare(component, r.high); cmp > 0 || (cmp == 0 && r.highOpen) {
			return 1
		}
	}
	return 0
}

package ddbstore

import (
	"bytes"
	"errors"

	"github.com/acksell/bezos/dynamodb/ddbstore/conditionexpr"
	"github.com/acksell/bezos/dynamodb/ddbstore/updateexpr"
	updateast "github.com/acksell/bezos/dynamodb/ddbstore/updateexpr/ast"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/dgraph-io/badger/v4"
)

// compileCondition prepares a ConditionExpression or FilterExpression. It
// returns nil when there is none.
func compileCondition(what string, expr *string, names map[string]string, values map[string]types.AttributeValue) (*conditionexpr.Compiled, error) {
	if expr == nil {
		return nil, nil
	}
	cond, err := conditionexpr.Compile(*expr, conditionexpr.EvalInput{ExpressionNames: names, ExpressionValues: values})
	return cond, asValidation(what, err)
}

// holds reports whether an item satisfies a condition. A nil condition
// always holds; a nil item stands for an item that does not exist.
func holds(cond *conditionexpr.Compiled, item map[string]types.AttributeValue) (bool, error) {
	if cond == nil {
		return true, nil
	}
	ok, err := cond.Eval(item)
	return ok, asValidation("ConditionExpression", err)
}

// loadItem reads the item stored under key. It returns nil when there is
// none.
func loadItem(txn *badger.Txn, key []byte) (map[string]types.AttributeValue, error) {
	entry, err := txn.Get(key)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var item map[string]types.AttributeValue
	err = entry.Value(func(val []byte) error {
		item, err = DeserializeItem(val)
		return err
	})
	return item, err
}

// writeItem replaces the item stored under key and brings every index of
// the table in line. oldItem is what is stored now and newItem what should
// be; either can be nil, for an item that did not or will not exist.
func (s *Store) writeItem(txn *badger.Txn, tabl *tableSchema, key []byte, oldItem, newItem map[string]types.AttributeValue) error {
	var newBytes []byte
	if newItem == nil {
		if oldItem == nil {
			return nil
		}
		if err := txn.Delete(key); err != nil {
			return err
		}
	} else {
		var err error
		if newBytes, err = SerializeItem(newItem); err != nil {
			return err
		}
		if err := txn.Set(key, newBytes); err != nil {
			return err
		}
	}

	for _, gsi := range tabl.gsis {
		var oldKey, newKey []byte
		var hadEntry, hasEntry bool
		var err error
		if oldItem != nil {
			if oldKey, hadEntry, err = gsi.entryKey(tabl, oldItem); err != nil {
				return err
			}
		}
		if newItem != nil {
			if newKey, hasEntry, err = gsi.entryKey(tabl, newItem); err != nil {
				return err
			}
		}
		if hadEntry && !(hasEntry && bytes.Equal(oldKey, newKey)) {
			if err := txn.Delete(oldKey); err != nil {
				return err
			}
		}
		if hasEntry {
			// An index entry holds a copy of the whole item.
			if err := txn.Set(newKey, newBytes); err != nil {
				return err
			}
		}
	}
	return nil
}

// action is one write that has passed validation and is ready to run inside
// a transaction. PutItem, UpdateItem and DeleteItem run one action;
// TransactWriteItems runs several.
type action struct {
	tabl *tableSchema
	key  []byte
	cond *conditionexpr.Compiled

	// What the action does. For a condition check all three are unset.
	put    map[string]types.AttributeValue
	delete bool
	update *updateAction
}

type updateAction struct {
	key    map[string]types.AttributeValue
	expr   *updateast.UpdateExpression // nil when there is nothing to change
	names  map[string]string
	values map[string]types.AttributeValue
}

func (s *Store) preparePut(tabl *tableSchema, item map[string]types.AttributeValue, cond *string, names map[string]string, values map[string]types.AttributeValue) (*action, error) {
	item, err := normalizeItem(item)
	if err != nil {
		return nil, err
	}
	key, err := tabl.itemKey(item)
	if err != nil {
		return nil, err
	}
	if err := tabl.checkIndexKeys(item); err != nil {
		return nil, err
	}
	compiled, err := prepareCondition(cond, names, values)
	if err != nil {
		return nil, err
	}
	var use placeholderUse
	use.addCondition(compiled)
	if err := use.check(names, values); err != nil {
		return nil, err
	}
	return &action{tabl: tabl, key: key, cond: compiled, put: item}, nil
}

func (s *Store) prepareDelete(tabl *tableSchema, key map[string]types.AttributeValue, cond *string, names map[string]string, values map[string]types.AttributeValue) (*action, error) {
	a, err := s.prepareCheck(tabl, key, cond, names, values)
	if err != nil {
		return nil, err
	}
	a.delete = true
	return a, nil
}

// prepareCheck prepares an action that only evaluates a condition.
func (s *Store) prepareCheck(tabl *tableSchema, key map[string]types.AttributeValue, cond *string, names map[string]string, values map[string]types.AttributeValue) (*action, error) {
	a, err := s.prepareKeyed(tabl, key, cond, names, values)
	if err != nil {
		return nil, err
	}
	var use placeholderUse
	use.addCondition(a.cond)
	if err := use.check(names, values); err != nil {
		return nil, err
	}
	return a, nil
}

// prepareKeyed prepares the part that every action on an existing key
// shares: the key and the condition. It leaves checking for unused
// placeholders to its caller, which knows the other expressions.
func (s *Store) prepareKeyed(tabl *tableSchema, key map[string]types.AttributeValue, cond *string, names map[string]string, values map[string]types.AttributeValue) (*action, error) {
	if key == nil {
		return nil, validationErrorf("Key is required")
	}
	key, err := normalizeItem(key)
	if err != nil {
		return nil, err
	}
	keyBytes, err := tabl.keyOnlyKey(key)
	if err != nil {
		return nil, err
	}
	compiled, err := prepareCondition(cond, names, values)
	if err != nil {
		return nil, err
	}
	return &action{tabl: tabl, key: keyBytes, cond: compiled}, nil
}

func (s *Store) prepareUpdate(tabl *tableSchema, key map[string]types.AttributeValue, update, cond *string, names map[string]string, values map[string]types.AttributeValue) (*action, error) {
	a, err := s.prepareKeyed(tabl, key, cond, names, values)
	if err != nil {
		return nil, err
	}
	var use placeholderUse
	use.addCondition(a.cond)

	key, _ = normalizeItem(key)
	normalized, err := normalizeItem(values)
	if err != nil {
		return nil, err
	}
	a.update = &updateAction{key: key, names: names, values: normalized}
	if update != nil {
		expr, err := updateexpr.Parse(*update)
		if err != nil {
			return nil, asValidation("UpdateExpression", err)
		}
		written, err := updateexpr.TopLevelNames(expr, names)
		if err != nil {
			return nil, asValidation("UpdateExpression", err)
		}
		for _, name := range written {
			if tabl.definition.KeyDefinitions.has(name) {
				return nil, validationErrorf("One or more parameter values were invalid: Cannot update attribute %s. This attribute is part of the key", name)
			}
		}
		a.update.expr = expr
		use.add(updateexpr.Placeholders(expr))
	}
	if err := use.check(names, values); err != nil {
		return nil, err
	}
	return a, nil
}

func prepareCondition(cond *string, names map[string]string, values map[string]types.AttributeValue) (*conditionexpr.Compiled, error) {
	values, err := normalizeItem(values)
	if err != nil {
		return nil, err
	}
	return compileCondition("ConditionExpression", cond, names, values)
}

// outcome is what an action will do to its item.
type outcome struct {
	oldItem map[string]types.AttributeValue
	newItem map[string]types.AttributeValue
	// returned holds the attributes an update returns for ReturnValues.
	returned map[string]types.AttributeValue
	// write is false for a condition check, which leaves the item alone.
	write bool
}

// plan reads the action's item and works out what the action does to it,
// without writing anything. It returns errConditionFailed when the action's
// condition does not hold.
func (a *action) plan(txn *badger.Txn, returnValues types.ReturnValue, onFailure types.ReturnValuesOnConditionCheckFailure) (*outcome, error) {
	oldItem, err := loadItem(txn, a.key)
	if err != nil {
		return nil, err
	}
	ok, err := holds(a.cond, oldItem)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errConditionFailed(returnOnFailure(onFailure, oldItem))
	}

	out := &outcome{oldItem: oldItem, newItem: oldItem}
	switch {
	case a.put != nil:
		out.newItem, out.write = a.put, true
	case a.delete:
		out.newItem, out.write = nil, true
	case a.update != nil:
		out.write = true
		if err := a.update.apply(a.tabl, out, returnValues); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (u *updateAction) apply(tabl *tableSchema, out *outcome, returnValues types.ReturnValue) error {
	// An update of an item that does not exist starts from its key.
	base := make(map[string]types.AttributeValue, len(out.oldItem)+len(u.key))
	for k, v := range out.oldItem {
		base[k] = v
	}
	for k, v := range u.key {
		base[k] = v
	}
	if u.expr == nil {
		out.newItem = base
		return nil
	}

	result, err := updateexpr.Apply(u.expr, updateexpr.EvalInput{
		ExpressionNames:  u.names,
		ExpressionValues: u.values,
		ReturnValues:     returnValues,
	}, base)
	if err != nil {
		return asValidation("UpdateExpression", err)
	}
	newItem, err := normalizeItem(result.Item)
	if err != nil {
		return err
	}
	if err := tabl.checkIndexKeys(newItem); err != nil {
		return err
	}
	out.newItem = newItem
	out.returned = result.ReturnAttributes
	if out.oldItem == nil && (returnValues == types.ReturnValueAllOld || returnValues == types.ReturnValueUpdatedOld) {
		// There was no item, so there are no old attributes.
		out.returned = nil
	}
	return nil
}

// commit writes the outcome of an action.
func (s *Store) commit(txn *badger.Txn, a *action, out *outcome) error {
	if !out.write {
		return nil
	}
	return s.writeItem(txn, a.tabl, a.key, out.oldItem, out.newItem)
}

// Package updateexpressions provides parsing and evaluation of DynamoDB UpdateExpressions.
package updateexpr

import (
	"fmt"
	"sort"
	"strings"

	"github.com/acksell/bezos/dynamodb/ddbstore/internal/number"
	"github.com/acksell/bezos/dynamodb/ddbstore/updateexpr/ast"
	"github.com/acksell/bezos/dynamodb/ddbstore/updateexpr/parser"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Parse parses an UpdateExpression string into an AST.
func Parse(expr string) (*ast.UpdateExpression, error) {
	return parser.ParseExpr(expr)
}

// EvalInput contains the expression attribute names and values.
type EvalInput struct {
	ExpressionNames  map[string]string
	ExpressionValues map[string]types.AttributeValue
	ReturnValues     types.ReturnValue
}

// EvalOutput contains the result of applying an update expression.
// Note: Note thread safe.
type EvalOutput struct {
	// Item is the document after the update expression has been applied.
	Item map[string]types.AttributeValue
	// ReturnAttributes contains the attributes to return based on ReturnValues setting.
	// For NONE: nil
	// For ALL_OLD: the entire old item
	// For ALL_NEW: the entire new item
	// For UPDATED_OLD: only the updated attributes from the old item
	// For UPDATED_NEW: only the updated attributes from the new item
	ReturnAttributes map[string]types.AttributeValue
}

// Apply applies the parsed UpdateExpression to a document, returning the modified document
// and any return attributes based on the ReturnValues setting.
// The oldItem parameter is the item before any modifications (can be nil for new items).
func Apply(expr *ast.UpdateExpression, input EvalInput, oldItem map[string]types.AttributeValue) (_ *EvalOutput, err error) {
	// The AST reports an undefined placeholder by panicking with a message.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()

	// Work on a copy. Nested values are changed in place, so the copy has
	// to go all the way down: oldItem must stay as it was, both for the
	// caller and for the ALL_OLD and UPDATED_OLD return values.
	doc := make(map[string]types.AttributeValue, len(oldItem))
	for k, v := range oldItem {
		doc[k] = copyValue(v)
	}

	// Validate that no two paths overlap
	if err := validateNoPathOverlap(expr, input.ExpressionNames); err != nil {
		return nil, err
	}

	// Process SET actions
	for _, action := range expr.SetActions {
		val, err := evaluateSetValue(action.Value, input, doc)
		if err != nil {
			return nil, fmt.Errorf("SET: %w", err)
		}
		if err := setPath(action.Path, input.ExpressionNames, doc, val); err != nil {
			return nil, fmt.Errorf("SET: %w", err)
		}
	}

	// Process REMOVE actions
	for _, action := range expr.RemoveActions {
		if err := removePath(action.Path, input.ExpressionNames, doc); err != nil {
			return nil, fmt.Errorf("REMOVE: %w", err)
		}
	}

	// Process ADD actions
	for _, action := range expr.AddActions {
		val, err := evaluateOperand(action.Value, input, doc)
		if err != nil {
			return nil, fmt.Errorf("ADD: %w", err)
		}
		if err := addToPath(action.Path, input.ExpressionNames, doc, val); err != nil {
			return nil, fmt.Errorf("ADD: %w", err)
		}
	}

	// Process DELETE actions
	for _, action := range expr.DeleteActions {
		val, err := evaluateOperand(action.Value, input, doc)
		if err != nil {
			return nil, fmt.Errorf("DELETE: %w", err)
		}
		if err := deleteFromPath(action.Path, input.ExpressionNames, doc, val); err != nil {
			return nil, fmt.Errorf("DELETE: %w", err)
		}
	}

	// Compute return attributes based on ReturnValues setting
	var returnAttrs map[string]types.AttributeValue
	switch input.ReturnValues {
	case types.ReturnValueAllOld:
		returnAttrs = oldItem
	case types.ReturnValueAllNew:
		returnAttrs = doc
	case types.ReturnValueUpdatedOld:
		returnAttrs = extractUpdatedAttributes(expr, input.ExpressionNames, oldItem)
	case types.ReturnValueUpdatedNew:
		returnAttrs = extractUpdatedAttributes(expr, input.ExpressionNames, doc)
	}

	return &EvalOutput{
		Item:             doc,
		ReturnAttributes: returnAttrs,
	}, nil
}

// touched is the set of document paths an update expression changes, as a
// tree: a path is a walk from the root, and a leaf marks where one ends.
type touched struct {
	leaf    bool
	names   map[string]*touched
	indexes map[int]*touched
}

func (n *touched) add(path *ast.AttributePath, names map[string]string) {
	for _, part := range path.Parts {
		var next *touched
		switch {
		case part.Index != nil:
			if n.indexes == nil {
				n.indexes = map[int]*touched{}
			}
			if next = n.indexes[*part.Index]; next == nil {
				next = &touched{}
				n.indexes[*part.Index] = next
			}
		case part.Identifier != nil:
			name := part.Identifier.GetName(names)
			if n.names == nil {
				n.names = map[string]*touched{}
			}
			if next = n.names[name]; next == nil {
				next = &touched{}
				n.names[name] = next
			}
		default:
			continue
		}
		n = next
	}
	n.leaf = true
}

// extract returns the part of a value that the touched paths lead to, or nil
// when they lead nowhere. A map keeps only its touched entries, and a list
// only its touched elements, in order.
func (n *touched) extract(av types.AttributeValue) types.AttributeValue {
	if n.leaf {
		return av
	}
	switch v := av.(type) {
	case *types.AttributeValueMemberM:
		if out := n.extractMap(v.Value); len(out) > 0 {
			return &types.AttributeValueMemberM{Value: out}
		}
	case *types.AttributeValueMemberL:
		indexes := make([]int, 0, len(n.indexes))
		for i := range n.indexes {
			indexes = append(indexes, i)
		}
		sort.Ints(indexes)
		var out []types.AttributeValue
		// TODO(ai-review): UPDATED_NEW reads list indexes from the updated list, which a REMOVE in the same update has shifted https://github.com/Acksell/bezos/pull/10#discussion_r4812375084
		for _, i := range indexes {
			if i < 0 || i >= len(v.Value) {
				continue
			}
			if element := n.indexes[i].extract(v.Value[i]); element != nil {
				out = append(out, element)
			}
		}
		if len(out) > 0 {
			return &types.AttributeValueMemberL{Value: out}
		}
	}
	return nil
}

func (n *touched) extractMap(doc map[string]types.AttributeValue) map[string]types.AttributeValue {
	out := map[string]types.AttributeValue{}
	for name, child := range n.names {
		av, ok := doc[name]
		if !ok {
			continue
		}
		if part := child.extract(av); part != nil {
			out[name] = part
		}
	}
	return out
}

// extractUpdatedAttributes returns the parts of an item that the update
// expression changes: what UPDATED_OLD and UPDATED_NEW return. An update of
// a.b returns only b inside a, not the rest of a.
func extractUpdatedAttributes(expr *ast.UpdateExpression, names map[string]string, item map[string]types.AttributeValue) map[string]types.AttributeValue {
	if item == nil {
		return nil
	}
	root := &touched{}
	for _, action := range expr.SetActions {
		root.add(action.Path, names)
	}
	for _, action := range expr.RemoveActions {
		root.add(action.Path, names)
	}
	for _, action := range expr.AddActions {
		root.add(action.Path, names)
	}
	for _, action := range expr.DeleteActions {
		root.add(action.Path, names)
	}
	return root.extractMap(item)
}

// TopLevelNames returns the top-level attributes the expression writes to.
// An update of a.b[2] writes to a.
func TopLevelNames(expr *ast.UpdateExpression, names map[string]string) (out []string, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	add := func(path *ast.AttributePath) {
		if name := getTopLevelName(path, names); name != "" {
			out = append(out, name)
		}
	}
	for _, action := range expr.SetActions {
		add(action.Path)
	}
	for _, action := range expr.RemoveActions {
		add(action.Path)
	}
	for _, action := range expr.AddActions {
		add(action.Path)
	}
	for _, action := range expr.DeleteActions {
		add(action.Path)
	}
	return out, nil
}

// Placeholders returns the expression attribute names (#name) and values
// (:value) an update expression uses.
func Placeholders(expr *ast.UpdateExpression) (names, values []string) {
	path := func(p *ast.AttributePath) {
		for _, part := range p.Parts {
			if part.Identifier != nil && part.Identifier.NameExpression != nil {
				names = append(names, part.Identifier.NameExpression.Alias)
			}
		}
	}
	var operand func(v ast.SetValue)
	operand = func(v ast.SetValue) {
		switch o := v.(type) {
		case *ast.ExpressionAttributeValue:
			values = append(values, o.Alias)
		case *ast.AttributePath:
			path(o)
		case *ast.ArithmeticOp:
			operand(o.Left)
			operand(o.Right)
		case *ast.IfNotExists:
			path(o.Path)
			operand(o.Value)
		case *ast.ListAppend:
			operand(o.List1)
			operand(o.List2)
		}
	}
	for _, action := range expr.SetActions {
		path(action.Path)
		operand(action.Value)
	}
	for _, action := range expr.RemoveActions {
		path(action.Path)
	}
	for _, action := range expr.AddActions {
		path(action.Path)
		operand(action.Value)
	}
	for _, action := range expr.DeleteActions {
		path(action.Path)
		operand(action.Value)
	}
	return names, values
}

// getTopLevelName returns the top-level attribute name from a path.
func getTopLevelName(path *ast.AttributePath, names map[string]string) string {
	if len(path.Parts) > 0 && path.Parts[0].Identifier != nil {
		return path.Parts[0].Identifier.GetName(names)
	}
	return ""
}

// Update parses and applies an update expression in one step.
// This is a convenience function for when you don't need to reuse the parsed expression.
func Update(updateExpr string, input EvalInput, oldItem map[string]types.AttributeValue) (*EvalOutput, error) {
	expr, err := Parse(updateExpr)
	if err != nil {
		return nil, fmt.Errorf("parse update expression: %w", err)
	}
	return Apply(expr, input, oldItem)
}

// UpdateFromParams is a convenience function that extracts parameters from UpdateItemInput.
func UpdateFromParams(params *dynamodb.UpdateItemInput, oldItem map[string]types.AttributeValue) (*EvalOutput, error) {
	if params.UpdateExpression == nil {
		return nil, fmt.Errorf("UpdateExpression is required")
	}
	return Update(*params.UpdateExpression, EvalInput{
		ExpressionNames:  params.ExpressionAttributeNames,
		ExpressionValues: params.ExpressionAttributeValues,
		ReturnValues:     params.ReturnValues,
	}, oldItem)
}

func evaluateSetValue(v ast.SetValue, input EvalInput, doc map[string]types.AttributeValue) (types.AttributeValue, error) {
	switch val := v.(type) {
	case *ast.ArithmeticOp:
		left, err := evaluateOperand(val.Left, input, doc)
		if err != nil {
			return nil, err
		}
		right, err := evaluateOperand(val.Right, input, doc)
		if err != nil {
			return nil, err
		}
		return applyArithmetic(val.Operator, left, right)

	case ast.Operand:
		return evaluateOperand(val, input, doc)

	default:
		return nil, fmt.Errorf("unsupported SetValue type: %T", v)
	}
}

func evaluateOperand(op ast.Operand, input EvalInput, doc map[string]types.AttributeValue) (types.AttributeValue, error) {
	switch o := op.(type) {
	case *ast.ExpressionAttributeValue:
		val, ok := input.ExpressionValues[o.Alias]
		if !ok {
			return nil, fmt.Errorf("expression attribute value %s not found", o.Alias)
		}
		return val, nil

	case *ast.AttributePath:
		return getPathValue(o, input.ExpressionNames, doc)

	case *ast.IfNotExists:
		val, err := getPathValue(o.Path, input.ExpressionNames, doc)
		if err != nil {
			// Path doesn't exist, return the default value
			return evaluateOperand(o.Value, input, doc)
		}
		return val, nil

	case *ast.ListAppend:
		list1, err := evaluateOperand(o.List1, input, doc)
		if err != nil {
			return nil, err
		}
		list2, err := evaluateOperand(o.List2, input, doc)
		if err != nil {
			return nil, err
		}
		return appendLists(list1, list2)

	default:
		return nil, fmt.Errorf("unsupported Operand type: %T", op)
	}
}

func applyArithmetic(op string, left, right types.AttributeValue) (types.AttributeValue, error) {
	// Check for list concatenation with "+"
	if op == "+" {
		if leftList, ok := left.(*types.AttributeValueMemberL); ok {
			if rightList, ok := right.(*types.AttributeValueMemberL); ok {
				result := make([]types.AttributeValue, 0, len(leftList.Value)+len(rightList.Value))
				result = append(result, leftList.Value...)
				result = append(result, rightList.Value...)
				return &types.AttributeValueMemberL{Value: result}, nil
			}
		}
	}

	// Numeric arithmetic
	leftNum, ok := left.(*types.AttributeValueMemberN)
	if !ok {
		return nil, fmt.Errorf("left operand must be a number for arithmetic, got %T", left)
	}
	rightNum, ok := right.(*types.AttributeValueMemberN)
	if !ok {
		return nil, fmt.Errorf("right operand must be a number for arithmetic, got %T", right)
	}

	leftVal, err := number.Parse(leftNum.Value)
	if err != nil {
		return nil, err
	}
	rightVal, err := number.Parse(rightNum.Value)
	if err != nil {
		return nil, err
	}

	var result number.Number
	switch op {
	case "+":
		result, err = leftVal.Add(rightVal)
	case "-":
		result, err = leftVal.Sub(rightVal)
	default:
		return nil, fmt.Errorf("unsupported arithmetic operator: %s", op)
	}
	if err != nil {
		return nil, err
	}
	return &types.AttributeValueMemberN{Value: result.String()}, nil
}

func appendLists(left, right types.AttributeValue) (types.AttributeValue, error) {
	leftList, ok := left.(*types.AttributeValueMemberL)
	if !ok {
		return nil, fmt.Errorf("list_append: first argument must be a list, got %T", left)
	}
	rightList, ok := right.(*types.AttributeValueMemberL)
	if !ok {
		return nil, fmt.Errorf("list_append: second argument must be a list, got %T", right)
	}

	result := make([]types.AttributeValue, 0, len(leftList.Value)+len(rightList.Value))
	result = append(result, leftList.Value...)
	result = append(result, rightList.Value...)
	return &types.AttributeValueMemberL{Value: result}, nil
}

func getPathValue(path *ast.AttributePath, names map[string]string, doc map[string]types.AttributeValue) (types.AttributeValue, error) {
	if len(path.Parts) == 0 {
		return nil, fmt.Errorf("empty path")
	}

	current := types.AttributeValue(&types.AttributeValueMemberM{Value: doc})

	for i, part := range path.Parts {
		if part.Identifier != nil {
			name := part.Identifier.GetName(names)
			m, ok := current.(*types.AttributeValueMemberM)
			if !ok {
				return nil, fmt.Errorf("cannot access attribute %q on non-map type", name)
			}
			val, ok := m.Value[name]
			if !ok {
				return nil, fmt.Errorf("attribute %q not found", name)
			}
			current = val
		} else if part.Index != nil {
			l, ok := current.(*types.AttributeValueMemberL)
			if !ok {
				return nil, fmt.Errorf("cannot index non-list type at part %d", i)
			}
			idx := *part.Index
			if idx < 0 || idx >= len(l.Value) {
				return nil, fmt.Errorf("index %d out of bounds", idx)
			}
			current = l.Value[idx]
		}
	}

	return current, nil
}

func setPath(path *ast.AttributePath, names map[string]string, doc map[string]types.AttributeValue, value types.AttributeValue) error {
	if len(path.Parts) == 0 {
		return fmt.Errorf("empty path")
	}

	if len(path.Parts) == 1 {
		part := path.Parts[0]
		if part.Identifier != nil {
			name := part.Identifier.GetName(names)
			doc[name] = value
			return nil
		}
		return fmt.Errorf("cannot set index on root document")
	}

	// Navigate to the parent
	parent := types.AttributeValue(&types.AttributeValueMemberM{Value: doc})
	for i := 0; i < len(path.Parts)-1; i++ {
		part := path.Parts[i]
		if part.Identifier != nil {
			name := part.Identifier.GetName(names)
			m, ok := parent.(*types.AttributeValueMemberM)
			if !ok {
				return fmt.Errorf("cannot access attribute %q on non-map type", name)
			}
			val, ok := m.Value[name]
			if !ok {
				// Create intermediate maps if they don't exist
				newMap := &types.AttributeValueMemberM{Value: make(map[string]types.AttributeValue)}
				m.Value[name] = newMap
				val = newMap
			}
			parent = val
		} else if part.Index != nil {
			l, ok := parent.(*types.AttributeValueMemberL)
			if !ok {
				return fmt.Errorf("cannot index non-list type at part %d", i)
			}
			idx := *part.Index
			if idx < 0 || idx >= len(l.Value) {
				return fmt.Errorf("index %d out of bounds", idx)
			}
			parent = l.Value[idx]
		}
	}

	// Set the final value
	lastPart := path.Parts[len(path.Parts)-1]
	if lastPart.Identifier != nil {
		name := lastPart.Identifier.GetName(names)
		m, ok := parent.(*types.AttributeValueMemberM)
		if !ok {
			return fmt.Errorf("cannot set attribute %q on non-map type", name)
		}
		m.Value[name] = value
	} else if lastPart.Index != nil {
		l, ok := parent.(*types.AttributeValueMemberL)
		if !ok {
			return fmt.Errorf("cannot set index on non-list type")
		}
		idx := *lastPart.Index
		if idx < 0 || idx >= len(l.Value) {
			return fmt.Errorf("index %d out of bounds", idx)
		}
		l.Value[idx] = value
	}

	return nil
}

func removePath(path *ast.AttributePath, names map[string]string, doc map[string]types.AttributeValue) error {
	if len(path.Parts) == 0 {
		return fmt.Errorf("empty path")
	}

	if len(path.Parts) == 1 {
		part := path.Parts[0]
		if part.Identifier != nil {
			name := part.Identifier.GetName(names)
			delete(doc, name)
			return nil
		}
		return fmt.Errorf("cannot remove index from root document")
	}

	// Navigate to the parent
	parent := types.AttributeValue(&types.AttributeValueMemberM{Value: doc})
	for i := 0; i < len(path.Parts)-1; i++ {
		part := path.Parts[i]
		if part.Identifier != nil {
			name := part.Identifier.GetName(names)
			m, ok := parent.(*types.AttributeValueMemberM)
			if !ok {
				return fmt.Errorf("cannot access attribute %q on non-map type", name)
			}
			val, ok := m.Value[name]
			if !ok {
				// Path doesn't exist, nothing to remove
				return nil
			}
			parent = val
		} else if part.Index != nil {
			l, ok := parent.(*types.AttributeValueMemberL)
			if !ok {
				return fmt.Errorf("cannot index non-list type at part %d", i)
			}
			idx := *part.Index
			if idx < 0 || idx >= len(l.Value) {
				return nil // Index out of bounds, nothing to remove
			}
			parent = l.Value[idx]
		}
	}

	// Remove the final element
	lastPart := path.Parts[len(path.Parts)-1]
	if lastPart.Identifier != nil {
		name := lastPart.Identifier.GetName(names)
		m, ok := parent.(*types.AttributeValueMemberM)
		if !ok {
			return fmt.Errorf("cannot remove attribute %q from non-map type", name)
		}
		delete(m.Value, name)
	} else if lastPart.Index != nil {
		l, ok := parent.(*types.AttributeValueMemberL)
		if !ok {
			return fmt.Errorf("cannot remove index from non-list type")
		}
		idx := *lastPart.Index
		if idx >= 0 && idx < len(l.Value) {
			l.Value = append(l.Value[:idx], l.Value[idx+1:]...)
		}
	}

	return nil
}

func addToPath(path *ast.AttributePath, names map[string]string, doc map[string]types.AttributeValue, value types.AttributeValue) error {
	existing, err := getPathValue(path, names, doc)
	if err != nil {
		// If the attribute doesn't exist, SET it to the value
		return setPath(path, names, doc, value)
	}

	// ADD for numbers: adds the value to the existing number
	if existingNum, ok := existing.(*types.AttributeValueMemberN); ok {
		addNum, ok := value.(*types.AttributeValueMemberN)
		if !ok {
			return fmt.Errorf("ADD: cannot add non-number to number attribute")
		}
		existingVal, err := number.Parse(existingNum.Value)
		if err != nil {
			return err
		}
		addVal, err := number.Parse(addNum.Value)
		if err != nil {
			return err
		}
		sum, err := existingVal.Add(addVal)
		if err != nil {
			return err
		}
		return setPath(path, names, doc, &types.AttributeValueMemberN{Value: sum.String()})
	}

	// ADD for sets: adds elements to the set
	switch existingSet := existing.(type) {
	case *types.AttributeValueMemberSS:
		addSet, ok := value.(*types.AttributeValueMemberSS)
		if !ok {
			return fmt.Errorf("ADD: cannot add non-string-set to string set")
		}
		// Use a map to deduplicate
		m := make(map[string]struct{})
		for _, s := range existingSet.Value {
			m[s] = struct{}{}
		}
		for _, s := range addSet.Value {
			m[s] = struct{}{}
		}
		result := make([]string, 0, len(m))
		for s := range m {
			result = append(result, s)
		}
		return setPath(path, names, doc, &types.AttributeValueMemberSS{Value: result})

	case *types.AttributeValueMemberNS:
		addSet, ok := value.(*types.AttributeValueMemberNS)
		if !ok {
			return fmt.Errorf("ADD: cannot add non-number-set to number set")
		}
		m := make(map[string]struct{})
		for _, s := range existingSet.Value {
			m[s] = struct{}{}
		}
		for _, s := range addSet.Value {
			m[s] = struct{}{}
		}
		result := make([]string, 0, len(m))
		for s := range m {
			result = append(result, s)
		}
		return setPath(path, names, doc, &types.AttributeValueMemberNS{Value: result})

	case *types.AttributeValueMemberBS:
		addSet, ok := value.(*types.AttributeValueMemberBS)
		if !ok {
			return fmt.Errorf("ADD: cannot add non-binary-set to binary set")
		}
		// For binary sets, we need to compare byte slices
		result := make([][]byte, len(existingSet.Value))
		copy(result, existingSet.Value)
		for _, b := range addSet.Value {
			found := false
			for _, existing := range result {
				if bytesEqual(existing, b) {
					found = true
					break
				}
			}
			if !found {
				result = append(result, b)
			}
		}
		return setPath(path, names, doc, &types.AttributeValueMemberBS{Value: result})

	default:
		return fmt.Errorf("ADD: unsupported attribute type %T", existing)
	}
}

func deleteFromPath(path *ast.AttributePath, names map[string]string, doc map[string]types.AttributeValue, value types.AttributeValue) error {
	existing, err := getPathValue(path, names, doc)
	if err != nil {
		// If attribute doesn't exist, nothing to delete
		return nil
	}

	// DELETE is only for sets
	switch existingSet := existing.(type) {
	case *types.AttributeValueMemberSS:
		deleteSet, ok := value.(*types.AttributeValueMemberSS)
		if !ok {
			return fmt.Errorf("DELETE: cannot delete non-string-set from string set")
		}
		toDelete := make(map[string]struct{})
		for _, s := range deleteSet.Value {
			toDelete[s] = struct{}{}
		}
		result := make([]string, 0)
		for _, s := range existingSet.Value {
			if _, found := toDelete[s]; !found {
				result = append(result, s)
			}
		}
		return setPath(path, names, doc, &types.AttributeValueMemberSS{Value: result})

	case *types.AttributeValueMemberNS:
		deleteSet, ok := value.(*types.AttributeValueMemberNS)
		if !ok {
			return fmt.Errorf("DELETE: cannot delete non-number-set from number set")
		}
		toDelete := make(map[string]struct{})
		for _, s := range deleteSet.Value {
			toDelete[s] = struct{}{}
		}
		result := make([]string, 0)
		for _, s := range existingSet.Value {
			if _, found := toDelete[s]; !found {
				result = append(result, s)
			}
		}
		return setPath(path, names, doc, &types.AttributeValueMemberNS{Value: result})

	case *types.AttributeValueMemberBS:
		deleteSet, ok := value.(*types.AttributeValueMemberBS)
		if !ok {
			return fmt.Errorf("DELETE: cannot delete non-binary-set from binary set")
		}
		result := make([][]byte, 0)
		for _, existing := range existingSet.Value {
			found := false
			for _, toDelete := range deleteSet.Value {
				if bytesEqual(existing, toDelete) {
					found = true
					break
				}
			}
			if !found {
				result = append(result, existing)
			}
		}
		return setPath(path, names, doc, &types.AttributeValueMemberBS{Value: result})

	default:
		return fmt.Errorf("DELETE: unsupported attribute type %T", existing)
	}
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// validateNoPathOverlap checks that no two paths of the expression overlap.
// DynamoDB rejects expressions like "SET a = :v REMOVE a" and
// "SET a.b = :v, a = :w" with "Two document paths overlap with each other".
func validateNoPathOverlap(expr *ast.UpdateExpression, names map[string]string) error {
	type pathEntry struct {
		path      resolvedPath
		clauseIdx int // 0=SET, 1=REMOVE, 2=ADD, 3=DELETE
	}

	clauseNames := []string{"SET", "REMOVE", "ADD", "DELETE"}
	var allPaths []pathEntry

	// Collect paths from SET actions
	for _, action := range expr.SetActions {
		allPaths = append(allPaths, pathEntry{
			path:      resolvePath(action.Path, names),
			clauseIdx: 0,
		})
	}

	// Collect paths from REMOVE actions
	for _, action := range expr.RemoveActions {
		allPaths = append(allPaths, pathEntry{
			path:      resolvePath(action.Path, names),
			clauseIdx: 1,
		})
	}

	// Collect paths from ADD actions
	for _, action := range expr.AddActions {
		allPaths = append(allPaths, pathEntry{
			path:      resolvePath(action.Path, names),
			clauseIdx: 2,
		})
	}

	// Collect paths from DELETE actions
	for _, action := range expr.DeleteActions {
		allPaths = append(allPaths, pathEntry{
			path:      resolvePath(action.Path, names),
			clauseIdx: 3,
		})
	}

	for i := 0; i < len(allPaths); i++ {
		for j := i + 1; j < len(allPaths); j++ {
			if pathsOverlap(allPaths[i].path, allPaths[j].path) {
				return fmt.Errorf(
					"Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [%s] via %s clause, path two: [%s] via %s clause",
					allPaths[i].path, clauseNames[allPaths[i].clauseIdx],
					allPaths[j].path, clauseNames[allPaths[j].clauseIdx],
				)
			}
		}
	}

	return nil
}

// resolvedPath is a document path with its name placeholders filled in.
// It keeps the path's steps apart: an attribute may be called "a.b" or
// "[0]", and that is one step, not two.
type resolvedPath []pathStep

type pathStep struct {
	name  string
	index *int
}

func (s pathStep) equal(o pathStep) bool {
	if s.index != nil || o.index != nil {
		return s.index != nil && o.index != nil && *s.index == *o.index
	}
	return s.name == o.name
}

func (p resolvedPath) String() string {
	var b strings.Builder
	for i, step := range p {
		switch {
		case step.index != nil:
			fmt.Fprintf(&b, "[%d]", *step.index)
		case i == 0:
			b.WriteString(step.name)
		default:
			b.WriteString("." + step.name)
		}
	}
	return b.String()
}

// resolvePath fills in the name placeholders of a path.
func resolvePath(path *ast.AttributePath, names map[string]string) resolvedPath {
	var steps resolvedPath
	for _, part := range path.Parts {
		if part.Index != nil {
			steps = append(steps, pathStep{index: part.Index})
		} else if part.Identifier != nil {
			steps = append(steps, pathStep{name: part.Identifier.GetName(names)})
		}
	}
	return steps
}

// pathsOverlap reports whether one path leads to the other: "a.b" overlaps
// with "a.b", "a.b.c" and "a.b[0]", but not with "a.c".
func pathsOverlap(path1, path2 resolvedPath) bool {
	shorter, longer := path1, path2
	if len(shorter) > len(longer) {
		shorter, longer = longer, shorter
	}
	if len(shorter) == 0 {
		return false
	}
	for i, step := range shorter {
		if !step.equal(longer[i]) {
			return false
		}
	}
	return true
}

// copyValue copies the maps and lists of a value. Scalars and sets are
// shared: they are replaced, never modified in place.
func copyValue(av types.AttributeValue) types.AttributeValue {
	switch v := av.(type) {
	case *types.AttributeValueMemberL:
		out := make([]types.AttributeValue, len(v.Value))
		for i, elem := range v.Value {
			out[i] = copyValue(elem)
		}
		return &types.AttributeValueMemberL{Value: out}
	case *types.AttributeValueMemberM:
		out := make(map[string]types.AttributeValue, len(v.Value))
		for k, elem := range v.Value {
			out[k] = copyValue(elem)
		}
		return &types.AttributeValueMemberM{Value: out}
	default:
		return av
	}
}

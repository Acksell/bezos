package ast

// Placeholders are the expression attribute names (#name) and values
// (:value) an expression refers to.
type Placeholders struct {
	Names  map[string]struct{}
	Values map[string]struct{}
	// Attributes are the top-level attributes the expression reads, by
	// their real names: a.b[2] and #a.b both read "a" when #a stands for a.
	Attributes map[string]struct{}
}

// Check validates what can be known about a condition without an item: every
// placeholder it uses is defined, and functions are used where they are
// allowed. It returns the placeholders the condition uses.
//
// DynamoDB validates the whole expression before it evaluates anything, so a
// mistake in a branch that evaluation would skip is still an error. Like the
// rest of this package, Check reports a problem by panicking with a message.
func Check(cond Condition, input Input) Placeholders {
	used := Placeholders{Names: map[string]struct{}{}, Values: map[string]struct{}{}, Attributes: map[string]struct{}{}}
	checkCondition(cond, input, used)
	return used
}

func checkCondition(cond Condition, input Input, used Placeholders) {
	switch c := cond.(type) {
	case *LogicalOp:
		checkCondition(c.Left, input, used)
		if c.Right != nil {
			checkCondition(c.Right, input, used)
		}
	case *Comparison:
		checkOperand(c.Left, input, used)
		checkOperand(c.Right, input, used)
		if c.Operator != Equal && c.Operator != NotEqual {
			requireOrdered(c.Operator, input, c.Left, c.Right)
		}
	case *BetweenExpr:
		checkOperand(c.Val, input, used)
		checkOperand(c.Low, input, used)
		checkOperand(c.High, input, used)
		requireOrdered("BETWEEN", input, c.Val, c.Low, c.High)
		checkBounds(c, input)
	case *ContainsExpr:
		checkOperand(c.Val, input, used)
		for _, candidate := range c.Container {
			checkOperand(candidate, input, used)
		}
	case *FunctionCall:
		if c.FunctionName == "size" {
			invalid("The function is not allowed to be used this way in an expression; function: size")
		}
		for _, arg := range c.Args {
			checkOperand(arg, input, used)
		}
		checkFunction(c, input)
	default:
		invalid("unsupported condition %T", cond)
	}
}

// known returns the value of an operand that does not depend on the item: an
// expression attribute value. DynamoDB rejects a request in which such a
// value has a type its operator cannot handle. The same type coming from the
// item is not an error; the condition just does not hold.
func known(e Expression, input Input) (AttributeValue, bool) {
	if _, ok := e.(*ExpressionAttributeValue); !ok {
		return AttributeValue{}, false
	}
	v, _ := e.GetValue(input, nil)
	return *v, true
}

// knownType is the type of an operand that does not depend on the item: an
// expression attribute value has its own type, and size always gives a
// number.
func knownType(e Expression, input Input) (AttributeType, bool) {
	if f, ok := e.(*FunctionCall); ok && f.FunctionName == "size" {
		return NUMBER, true
	}
	v, ok := known(e, input)
	return v.Type, ok
}

func incorrectOperand(operator string, typ AttributeType) {
	invalid("Incorrect operand type for operator or function; operator or function: %s, operand type: %s", operator, typ)
}

// requireOrdered rejects values written in the request that have no order:
// only strings, numbers and binary values can be compared with <, <=, >, >=
// and BETWEEN.
func requireOrdered(operator string, input Input, operands ...Expression) {
	for _, operand := range operands {
		v, ok := known(operand, input)
		if !ok {
			continue
		}
		switch v.Type {
		case STRING, NUMBER, BINARY:
		default:
			incorrectOperand(operator, v.Type)
		}
	}
}

// checkBounds rejects BETWEEN bounds that can never hold: bounds whose types
// are known and differ, and values written in the request in the wrong
// order.
func checkBounds(b *BetweenExpr, input Input) {
	loType, loTyped := knownType(b.Low, input)
	hiType, hiTyped := knownType(b.High, input)
	if loTyped && hiTyped && loType != hiType {
		invalid("The BETWEEN operator requires same data type for lower and upper bounds; lower bound operand type: %s, upper bound operand type: %s", loType, hiType)
	}
	lo, loKnown := known(b.Low, input)
	hi, hiKnown := known(b.High, input)
	if !loKnown || !hiKnown {
		return
	}
	if cmp, ok := compare(lo, hi); ok && cmp > 0 {
		invalid("The BETWEEN operator requires upper bound to be greater than or equal to lower bound")
	}
}

// checkFunction validates the operands of a function. The functions take
// more than the documentation says: begins_with, contains and size accept a
// value where it says a path is needed, and the second operand of
// begins_with and contains can be a path.
func checkFunction(f *FunctionCall, input Input) {
	first, firstKnown := known(f.Args[0], input)
	_, firstIsPath := f.Args[0].(*AttributePath)

	switch f.FunctionName {
	case "attribute_exists", "attribute_not_exists":
		if !firstIsPath {
			invalid("Operator or function requires a document path; operator or function: %s", f.FunctionName)
		}
	case "attribute_type":
		if !firstIsPath {
			invalid("Operator or function requires a document path; operator or function: %s", f.FunctionName)
		}
		typ, ok := known(f.Args[1], input)
		if !ok || typ.Type != STRING || !isTypeName(typ.Value.(string)) {
			invalid("Invalid attribute type name found; the second operand of attribute_type must be an expression attribute value that is one of S, N, B, SS, NS, BS, BOOL, NULL, L, M")
		}
	case "begins_with":
		for _, arg := range f.Args {
			if typ, ok := knownType(arg, input); ok && typ != STRING && typ != BINARY {
				incorrectOperand(f.FunctionName, typ)
			}
		}
	case "contains":
		if samePath(f.Args[0], f.Args[1], input) {
			invalid("The first operand must be distinct from the remaining operands for this operator or function; operator: contains")
		}
	case "size":
		if firstKnown {
			if _, ok := sizeOf(first); !ok {
				incorrectOperand(f.FunctionName, first.Type)
			}
		}
		if inner, ok := f.Args[0].(*FunctionCall); ok {
			// The only function that returns a value is size, and a
			// number has no size.
			incorrectOperand(f.FunctionName, inner.AttributeType)
		}
	}
}

// samePath reports whether two operands are the same document path.
func samePath(a, b Expression, input Input) bool {
	pa, ok := a.(*AttributePath)
	if !ok {
		return false
	}
	pb, ok := b.(*AttributePath)
	if !ok || len(pa.Parts) != len(pb.Parts) {
		return false
	}
	for i, part := range pa.Parts {
		other := pb.Parts[i]
		switch {
		case part.Index != nil:
			if other.Index == nil || *part.Index != *other.Index {
				return false
			}
		case other.Identifier == nil || part.Identifier.GetName(input) != other.Identifier.GetName(input):
			return false
		}
	}
	return true
}

func checkOperand(e Expression, input Input, used Placeholders) {
	switch o := e.(type) {
	case *AttributePath:
		for i, part := range o.Parts {
			if part.Identifier == nil {
				continue
			}
			if part.Identifier.NameExpression != nil {
				used.Names[part.Identifier.NameExpression.Alias] = struct{}{}
			}
			name := part.Identifier.GetName(input)
			if i == 0 {
				used.Attributes[name] = struct{}{}
			}
		}
	case *ExpressionAttributeValue:
		used.Values[o.Alias] = struct{}{}
		o.GetValue(input, nil)
	case *FunctionCall:
		if o.FunctionName != "size" {
			invalid("The function is not allowed to be used this way in an expression; function: %s", o.FunctionName)
		}
		for _, arg := range o.Args {
			checkOperand(arg, input, used)
		}
		checkFunction(o, input)
	default:
		invalid("unsupported operand %T", e)
	}
}

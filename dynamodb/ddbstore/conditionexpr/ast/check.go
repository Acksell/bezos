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
	case *BetweenExpr:
		checkOperand(c.Val, input, used)
		checkOperand(c.Low, input, used)
		checkOperand(c.High, input, used)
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
	default:
		invalid("unsupported condition %T", cond)
	}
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
	default:
		invalid("unsupported operand %T", e)
	}
}

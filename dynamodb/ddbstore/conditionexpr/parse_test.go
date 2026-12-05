package conditionexpr

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/require"
)

func TestEvalCondition(t *testing.T) {
	testCases := []struct {
		name      string
		cond      expression.ConditionBuilder
		doc       map[string]types.AttributeValue
		expected  bool
		shouldErr bool
	}{
		{
			name: "simple condition",
			cond: expression.AttributeExists(expression.Name("id")).And(expression.Name("id").Equal(expression.Value("123"))),
			doc: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberS{Value: "123"},
			},
			expected: true,
		},
		{
			name: "simple negative condition",
			cond: expression.AttributeExists(expression.Name("nope")).And(expression.Name("id").Equal(expression.Value("123"))),
			doc: map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberS{Value: "123"},
			},
			expected:  false,
			shouldErr: false, // attribute_exists returns false for missing attributes, not an error
		},
		{
			name: "nested path",
			cond: expression.Name("nested.path").AttributeExists().And(expression.Name("nested.path").Equal(expression.Value("123"))),
			doc: map[string]types.AttributeValue{
				"nested": &types.AttributeValueMemberM{
					Value: map[string]types.AttributeValue{
						"path": &types.AttributeValueMemberS{Value: "123"},
					},
				},
			},
			expected: true,
		},
		{
			name: "nested path with list",
			cond: expression.Name("nested.path[0]").AttributeExists().And(expression.Name("nested.path[0]").Equal(expression.Value("123"))),
			doc: map[string]types.AttributeValue{
				"nested": &types.AttributeValueMemberM{
					Value: map[string]types.AttributeValue{
						"path": &types.AttributeValueMemberL{
							Value: []types.AttributeValue{
								&types.AttributeValueMemberS{Value: "123"},
							},
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "too long nested path",
			cond: expression.Name("nested.path[1].another.path").AttributeExists().And(expression.Name("nested.path[0].another.path").Equal(expression.Value("123"))),
			doc: map[string]types.AttributeValue{
				"nested": &types.AttributeValueMemberM{
					Value: map[string]types.AttributeValue{
						"path": &types.AttributeValueMemberL{
							Value: []types.AttributeValue{
								&types.AttributeValueMemberS{
									Value: "123",
								},
								&types.AttributeValueMemberS{
									Value: "456",
								},
							},
						},
					},
				},
			},
			// path[1] is a string, so the rest of the path leads nowhere.
			// DynamoDB treats that as an attribute that does not exist.
			expected: false,
		},
		{
			name: "single expression attribute name comparison should work",
			// aliasedName will be converted to an expression attribute name by the expression builder.
			cond: expression.Name("aliasedName").Equal(expression.Value("123")),
			doc: map[string]types.AttributeValue{
				"aliasedName": &types.AttributeValueMemberS{Value: "123"},
			},
			expected: true,
		},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			b := expression.NewBuilder().WithCondition(tc.cond)
			expr, err := b.Build()
			if err != nil {
				t.Fatalf("failed to build expression: %v", err)
			}
			input := EvalInput{
				ExpressionNames:  expr.Names(),
				ExpressionValues: expr.Values(),
			}
			valid, err := Eval(*expr.Condition(), input, tc.doc)
			if err != nil && !tc.shouldErr {
				t.Fatalf("failed to validate condition: %v", err)
			} else if err == nil && tc.shouldErr {
				t.Fatalf("expected error, got nil")
			}

			require.Equal(t, tc.expected, valid, "condition outcome")
		})
	}
}

func TestCompile_ValidatesBranchesEvaluationWouldSkip(t *testing.T) {
	doc := map[string]types.AttributeValue{"a": &types.AttributeValueMemberS{Value: "x"}}
	values := map[string]types.AttributeValue{":v": &types.AttributeValueMemberS{Value: "x"}}

	for name, expr := range map[string]string{
		"undefined value":         "attribute_exists(a) OR b = :missing",
		"undefined name":          "attribute_exists(a) OR #missing = :v",
		"size as a condition":     "attribute_exists(a) OR size(a)",
		"condition as an operand": "attribute_exists(a) OR attribute_exists(a) = :v",
		"unknown function":        "attribute_exists(a) OR nonsense(a)",
		"wrong argument count":    "attribute_exists(a) OR begins_with(a)",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Eval(expr, EvalInput{ExpressionValues: values}, doc)
			require.Error(t, err)
		})
	}
}

func TestCompile_ReportsWhatTheConditionUses(t *testing.T) {
	c, err := Compile("#a.nested = :v AND size(plain[2]) > :n", EvalInput{
		ExpressionNames: map[string]string{"#a": "aliased", "#unused": "x"},
		ExpressionValues: map[string]types.AttributeValue{
			":v": &types.AttributeValueMemberS{Value: "x"},
			":n": &types.AttributeValueMemberN{Value: "1"},
		},
	})
	require.NoError(t, err)
	require.Equal(t, map[string]struct{}{"#a": {}}, c.Names())
	require.Equal(t, map[string]struct{}{":v": {}, ":n": {}}, c.Values())
	require.Equal(t, map[string]struct{}{"aliased": {}, "plain": {}}, c.Attributes())
}

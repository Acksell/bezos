// Package number implements DynamoDB's number type: a decimal with up to 38
// significant digits. Go's float64 holds about 16, so going through it would
// merge numbers that DynamoDB keeps apart.
package number

import (
	"errors"
	"fmt"
	"math/big"
	"strings"
)

const (
	// maxDigits is the most significant digits a DynamoDB number can have.
	maxDigits = 38
	// A non-zero number has a magnitude between 1E-130 and
	// 9.9999999999999999999999999999999999999E+125. In terms of Number.exp
	// that is an exponent between minExp and maxExp.
	minExp = -129
	maxExp = 126
)

// Number is a DynamoDB number. The zero value is the number 0.
//
// A Number is always in normal form, so two Numbers are the same number
// exactly when they are equal as Go values.
type Number struct {
	neg bool
	// digits are the significant decimal digits, without leading or
	// trailing zeros. It is empty for zero.
	digits string
	// exp places the decimal point: the value is 0.digits × 10^exp.
	exp int
}

var (
	errSyntax    = errors.New("the parameter cannot be converted to a numeric value")
	errPrecision = errors.New("number has more than 38 significant digits")
	errOverflow  = errors.New("number overflow: the magnitude is larger than supported range")
	errUnderflow = errors.New("number underflow: the magnitude is smaller than supported range")
)

// Parse reads a number as DynamoDB accepts it in a request: an optional
// sign, digits with an optional decimal point, and an optional exponent.
func Parse(s string) (Number, error) {
	rest := s
	neg := false
	if rest != "" && (rest[0] == '+' || rest[0] == '-') {
		neg = rest[0] == '-'
		rest = rest[1:]
	}

	mantissa, exponent := rest, ""
	if i := strings.IndexAny(rest, "eE"); i >= 0 {
		mantissa, exponent = rest[:i], rest[i+1:]
		if exponent == "" {
			return Number{}, fmt.Errorf("%w: %q", errSyntax, s)
		}
	}
	intPart, fracPart, _ := strings.Cut(mantissa, ".")
	if intPart == "" && fracPart == "" {
		return Number{}, fmt.Errorf("%w: %q", errSyntax, s)
	}
	if !allDigits(intPart) || !allDigits(fracPart) {
		return Number{}, fmt.Errorf("%w: %q", errSyntax, s)
	}

	exp := len(intPart)
	if exponent != "" {
		e, ok := parseExponent(exponent)
		if !ok {
			return Number{}, fmt.Errorf("%w: %q", errSyntax, s)
		}
		exp += e
	}
	return normalize(neg, intPart+fracPart, exp, s)
}

func allDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// parseExponent reads a signed decimal exponent. Exponents far outside the
// supported range are clamped, which is enough to report over- or underflow.
func parseExponent(s string) (int, bool) {
	neg := false
	if s[0] == '+' || s[0] == '-' {
		neg = s[0] == '-'
		s = s[1:]
	}
	if s == "" || !allDigits(s) {
		return 0, false
	}
	e := 0
	for i := 0; i < len(s); i++ {
		if e < 100000 {
			e = e*10 + int(s[i]-'0')
		}
	}
	if neg {
		e = -e
	}
	return e, true
}

// normalize strips the zeros from digits and checks DynamoDB's limits.
// src is only used in error messages.
func normalize(neg bool, digits string, exp int, src string) (Number, error) {
	trimmed := strings.TrimLeft(digits, "0")
	exp -= len(digits) - len(trimmed)
	trimmed = strings.TrimRight(trimmed, "0")
	if trimmed == "" {
		return Number{}, nil
	}
	switch {
	case len(trimmed) > maxDigits:
		return Number{}, fmt.Errorf("%w: %q", errPrecision, src)
	case exp > maxExp:
		return Number{}, fmt.Errorf("%w: %q", errOverflow, src)
	case exp < minExp:
		return Number{}, fmt.Errorf("%w: %q", errUnderflow, src)
	}
	return Number{neg: neg, digits: trimmed, exp: exp}, nil
}

// String writes the number in plain decimal notation, without an exponent
// and without zeros that carry no information: "5.0" reads back as "5".
func (n Number) String() string {
	if n.digits == "" {
		return "0"
	}
	var b strings.Builder
	if n.neg {
		b.WriteByte('-')
	}
	switch {
	case n.exp <= 0:
		b.WriteString("0.")
		b.WriteString(strings.Repeat("0", -n.exp))
		b.WriteString(n.digits)
	case n.exp >= len(n.digits):
		b.WriteString(n.digits)
		b.WriteString(strings.Repeat("0", n.exp-len(n.digits)))
	default:
		b.WriteString(n.digits[:n.exp])
		b.WriteByte('.')
		b.WriteString(n.digits[n.exp:])
	}
	return b.String()
}

// IsZero reports whether n is 0.
func (n Number) IsZero() bool { return n.digits == "" }

// Cmp returns -1, 0 or +1 for n less than, equal to or greater than m.
func (n Number) Cmp(m Number) int {
	switch {
	case n.sign() != m.sign():
		if n.sign() < m.sign() {
			return -1
		}
		return 1
	case n.digits == "":
		return 0
	case n.neg:
		return -cmpMagnitude(n, m)
	default:
		return cmpMagnitude(n, m)
	}
}

func (n Number) sign() int {
	switch {
	case n.digits == "":
		return 0
	case n.neg:
		return -1
	default:
		return 1
	}
}

func cmpMagnitude(n, m Number) int {
	if n.exp != m.exp {
		if n.exp < m.exp {
			return -1
		}
		return 1
	}
	return strings.Compare(n.digits, m.digits)
}

// Add returns n + m. It fails when the exact sum does not fit in a DynamoDB
// number.
func (n Number) Add(m Number) (Number, error) {
	nc, ne := n.coefficient()
	mc, me := m.coefficient()
	// Bring both to the smaller power of ten, then add the integers.
	for ne > me {
		nc.Mul(nc, big.NewInt(10))
		ne--
	}
	for me > ne {
		mc.Mul(mc, big.NewInt(10))
		me--
	}
	sum := nc.Add(nc, mc)
	digits := sum.Text(10)
	neg := false
	if digits[0] == '-' {
		neg, digits = true, digits[1:]
	}
	return normalize(neg, digits, len(digits)+ne, n.String()+" + "+m.String())
}

// Sub returns n - m, with the same limits as Add.
func (n Number) Sub(m Number) (Number, error) {
	if !m.IsZero() {
		m.neg = !m.neg
	}
	return n.Add(m)
}

// coefficient returns the number as an integer c and a power of ten e, so
// that the value is c × 10^e.
func (n Number) coefficient() (*big.Int, int) {
	if n.digits == "" {
		return new(big.Int), 0
	}
	c, _ := new(big.Int).SetString(n.digits, 10)
	if n.neg {
		c.Neg(c)
	}
	return c, n.exp - len(n.digits)
}

// SortKey returns bytes that order the same way the numbers do: comparing
// two SortKeys byte by byte gives the same answer as Cmp. No byte is 0x00,
// so the result can be followed by a 0x00 separator.
func (n Number) SortKey() []byte {
	if n.digits == "" {
		return []byte{classZero}
	}
	// The exponent is written as three digits. For a positive number a
	// larger exponent means a larger number. A shorter digit string that is
	// a prefix of a longer one is the smaller number, and it sorts first
	// because it ends first.
	exp := n.exp - minExp // 0..255
	if !n.neg {
		return fmt.Appendf([]byte{classPositive}, "%03d%s", exp, n.digits)
	}
	// For a negative number everything is reversed: exponent and digits are
	// complemented, and a terminator larger than any digit makes the
	// shorter digit string sort last.
	out := fmt.Appendf([]byte{classNegative}, "%03d", 999-exp)
	for i := 0; i < len(n.digits); i++ {
		out = append(out, '9'-(n.digits[i]-'0'))
	}
	return append(out, negativeTerminator)
}

const (
	classNegative      = 'a'
	classZero          = 'b'
	classPositive      = 'c'
	negativeTerminator = '~'
)

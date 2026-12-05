package number

import (
	"bytes"
	"fmt"
	"math/big"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustParse(t *testing.T, s string) Number {
	t.Helper()
	n, err := Parse(s)
	require.NoError(t, err, s)
	return n
}

func TestParseAndString(t *testing.T) {
	for in, want := range map[string]string{
		"0":                "0",
		"-0":               "0",
		"0.0":              "0",
		"000":              "0",
		"0e99999999999":    "0",
		"5":                "5",
		"+5":               "5",
		"5.0":              "5",
		"5.":               "5",
		".5":               "0.5",
		"0.50":             "0.5",
		"007":              "7",
		"-1.50":            "-1.5",
		"1e2":              "100",
		"1E+2":             "100",
		"15e-1":            "1.5",
		"1.5e3":            "1500",
		"12345e-2":         "123.45",
		"1e-3":             "0.001",
		"-123.456e2":       "-12345.6",
		"9007199254740993": "9007199254740993",
		"0.1234567890123456789012345678901234567800": "0.12345678901234567890123456789012345678",
		"1e125":  "1" + strings.Repeat("0", 125),
		"1e-130": "0." + strings.Repeat("0", 129) + "1",
	} {
		assert.Equal(t, want, mustParse(t, in).String(), "Parse(%q)", in)
	}
}

func TestParseRejects(t *testing.T) {
	for _, in := range []string{
		"", "+", "-", ".", "e5", "1e", "1e+", "abc", "1.2.3", "1 ", " 1", "0x10", "NaN", "Inf", "1e1.5", "--1", "1_000",
		"123456789012345678901234567890123456789", // 39 digits
		"1e126", "1e-131", "-1e126", "9.9e125e1",
	} {
		_, err := Parse(in)
		assert.Error(t, err, "Parse(%q)", in)
	}
	// The largest and smallest magnitudes DynamoDB documents.
	mustParse(t, "9.9999999999999999999999999999999999999E+125")
	mustParse(t, "-9.9999999999999999999999999999999999999E+125")
	mustParse(t, "1E-130")
	mustParse(t, "-1E-130")
}

func TestEqualNumbersAreEqualValues(t *testing.T) {
	assert.Equal(t, mustParse(t, "5"), mustParse(t, "5.0"))
	assert.Equal(t, mustParse(t, "100"), mustParse(t, "1e2"))
	assert.Equal(t, mustParse(t, "0"), mustParse(t, "-0.00"))
	assert.NotEqual(t, mustParse(t, "9007199254740992"), mustParse(t, "9007199254740993"))
}

// ordered lists numbers from smallest to largest.
var ordered = []string{
	"-9.9999999999999999999999999999999999999e125",
	"-1e100", "-1000", "-20", "-10.5", "-10", "-9", "-1.01", "-1", "-0.5", "-0.123", "-0.12", "-0.001", "-1e-130",
	"0",
	"1e-130", "0.001", "0.12", "0.123", "0.5", "1", "1.01", "2.5", "9", "10", "10.5", "20", "1000",
	"9007199254740992", "9007199254740993", "1e100",
	"9.9999999999999999999999999999999999999e125",
}

func TestCmpAndSortKeyAgree(t *testing.T) {
	for i, a := range ordered {
		for j, b := range ordered {
			want := 0
			if i < j {
				want = -1
			} else if i > j {
				want = 1
			}
			na, nb := mustParse(t, a), mustParse(t, b)
			assert.Equal(t, want, na.Cmp(nb), "%s cmp %s", a, b)
			assert.Equal(t, want, bytes.Compare(na.SortKey(), nb.SortKey()), "sort key of %s vs %s", a, b)
			// A key is followed by a 0x00 separator and more bytes.
			ka := append(na.SortKey(), 0x00, 0xFF)
			kb := append(nb.SortKey(), 0x00, 0x01)
			if want != 0 {
				assert.Equal(t, want, bytes.Compare(ka, kb), "separated sort key of %s vs %s", a, b)
			}
		}
	}
}

func TestSortKeyHasNoZeroByte(t *testing.T) {
	for _, s := range ordered {
		assert.NotContains(t, mustParse(t, s).SortKey(), byte(0), s)
	}
}

func TestSortKeyOrdersRandomNumbers(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	nums := make([]Number, 2000)
	for i := range nums {
		var b strings.Builder
		if r.Intn(2) == 0 {
			b.WriteByte('-')
		}
		for d := 1 + r.Intn(12); d > 0; d-- {
			b.WriteByte(byte('0' + r.Intn(10)))
		}
		fmt.Fprintf(&b, "e%d", r.Intn(41)-20)
		nums[i] = mustParse(t, b.String())
	}
	// Cmp agrees with exact rational arithmetic.
	for i := 1; i < len(nums); i++ {
		a, _ := new(big.Rat).SetString(nums[i-1].String())
		b, _ := new(big.Rat).SetString(nums[i].String())
		require.Equal(t, a.Cmp(b), nums[i-1].Cmp(nums[i]), "%s cmp %s", nums[i-1], nums[i])
	}
	byKey := append([]Number{}, nums...)
	sort.Slice(nums, func(i, j int) bool { return nums[i].Cmp(nums[j]) < 0 })
	sort.Slice(byKey, func(i, j int) bool { return bytes.Compare(byKey[i].SortKey(), byKey[j].SortKey()) < 0 })
	for i := range nums {
		require.Zero(t, nums[i].Cmp(byKey[i]), "position %d: %s vs %s", i, nums[i], byKey[i])
	}
}

func TestAddAndSub(t *testing.T) {
	for _, tc := range []struct{ a, op, b, want string }{
		{"0.1", "+", "0.2", "0.3"},
		{"1", "+", "1", "2"},
		{"5", "-", "5", "0"},
		{"5", "-", "7", "-2"},
		{"-5", "+", "7", "2"},
		{"0", "+", "0", "0"},
		{"0", "-", "1.5", "-1.5"},
		{"1.5", "-", "0", "1.5"},
		{"99", "+", "1", "100"},
		{"1e10", "+", "1e-10", "10000000000.0000000001"},
		{"9007199254740992", "+", "1", "9007199254740993"},
		{"100", "-", "0.01", "99.99"},
	} {
		a, b := mustParse(t, tc.a), mustParse(t, tc.b)
		var got Number
		var err error
		if tc.op == "+" {
			got, err = a.Add(b)
		} else {
			got, err = a.Sub(b)
		}
		require.NoError(t, err)
		assert.Equal(t, tc.want, got.String(), "%s %s %s", tc.a, tc.op, tc.b)
	}

	// A sum that needs more than 38 digits cannot be stored.
	_, err := mustParse(t, "1e30").Add(mustParse(t, "1e-30"))
	assert.Error(t, err)
	_, err = mustParse(t, "9e125").Add(mustParse(t, "9e125"))
	assert.Error(t, err)
}

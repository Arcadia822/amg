package model

import (
	"encoding/json"
	"math/big"
	"testing"
)

// TestCompareJSONNumbersIsExact pins the exact ordering contract: literals are
// compared as the numbers they denote, never through float64, never through a
// bounded rational that fails on a large exponent, and never by lexical form.
func TestCompareJSONNumbersIsExact(t *testing.T) {
	cases := []struct {
		left, right string
		want        int
	}{
		{"0", "0", 0},
		{"-0", "0", 0},
		{"0.000", "0e100", 0},
		{"1", "1.0", 0},
		{"100", "1e2", 0},
		{"0.5", "5e-1", 0},
		{"10e1000000", "1e1000001", 0},
		{"2.5e-3", "0.0025", 0},
		{"9007199254740993", "9007199254740992", 1},
		{"-9007199254740993", "-9007199254740992", -1},
		{"1e1000001", "1e1000000", 1},
		{"1e1000001", "0", 1},
		{"-1e1000001", "0", -1},
		{"1e-1000001", "1e-1000000", -1},
		{"1e-1000001", "0", 1},
		{"1e1000001", "1e1000002", -1},
		{"12", "12.3", -1},
		{"19", "2e1", -1},
		{"89", "9e1", -1},
		{"9e1", "89", 1},
		{"1.5e3", "1499", 1},
		// Exponents with more digits than any fixed-width integer hold stay exact
		// instead of clamping to a shared bound.
		{"1e100000000000000000000", "1e100000000000000000001", -1},
		{"1e-100000000000000000001", "1e-100000000000000000000", -1},
		{"-1e100000000000000000001", "-1e100000000000000000000", -1},
	}
	for _, tc := range cases {
		got, ok := CompareJSONNumbers(json.Number(tc.left), json.Number(tc.right))
		if !ok {
			t.Errorf("CompareJSONNumbers(%s, %s) reported a non-number", tc.left, tc.right)
			continue
		}
		if got != tc.want {
			t.Errorf("CompareJSONNumbers(%s, %s) = %d, want %d", tc.left, tc.right, got, tc.want)
		}
	}
}

// TestCompareJSONNumbersRejectsNonNumbers keeps a malformed literal unordered
// instead of comparing its bytes.
func TestCompareJSONNumbersRejectsNonNumbers(t *testing.T) {
	for _, literal := range []string{"", " 1", "1 ", "+1", ".5", "01", "1.", "1e", "1e+", "NaN", "Infinity", "0x10", "1,2", "1.2.3"} {
		if _, ok := CompareJSONNumbers(json.Number(literal), json.Number("1")); ok {
			t.Errorf("CompareJSONNumbers accepted %q as a JSON number", literal)
		}
	}
}

// TestCompareJSONNumbersAgreesWithRational cross-checks the normalization
// against an independent exact implementation for every literal a rational can
// hold, so the digit/exponent path cannot drift from ordinary numeric order.
func TestCompareJSONNumbersAgreesWithRational(t *testing.T) {
	literals := []string{
		"0", "-0", "1", "-1", "0.1", "-0.1", "1.000", "2.5", "-2.5",
		"12345678901234567890", "9007199254740993", "1e6", "1e-6", "-3.25e2", "7.0000001",
	}
	for _, left := range literals {
		for _, right := range literals {
			leftRat, leftOK := new(big.Rat).SetString(left)
			rightRat, rightOK := new(big.Rat).SetString(right)
			if !leftOK || !rightOK {
				t.Fatalf("test literal %q or %q is not a rational", left, right)
			}
			want := leftRat.Cmp(rightRat)
			got, ok := CompareJSONNumbers(json.Number(left), json.Number(right))
			if !ok {
				t.Errorf("CompareJSONNumbers(%s, %s) reported a non-number", left, right)
				continue
			}
			if got != want {
				t.Errorf("CompareJSONNumbers(%s, %s) = %d, want %d", left, right, got, want)
			}
		}
	}
}

// Package money validates decimal amounts without ever touching float64.
//
// Amounts travel as canonical decimal strings ("100.00"). All arithmetic happens in
// PostgreSQL NUMERIC; Go only validates and normalises the text.
package money

import (
	"errors"
	"strings"
)

// ErrInvalid is returned for anything that is not a positive decimal with at most 2 fractional digits.
var ErrInvalid = errors.New("amount must be a positive decimal with at most 2 fractional digits")

const maxIntDigits = 12

// Parse returns the canonical form ("N.NN") of s, or ErrInvalid.
// Rejected: empty, signs, exponents, whitespace, more than 2 decimals, zero.
func Parse(s string) (string, error) {
	intPart, frac, hasDot := strings.Cut(s, ".")
	if intPart == "" || len(intPart) > maxIntDigits || !digits(intPart) {
		return "", ErrInvalid
	}
	if hasDot {
		if frac == "" || len(frac) > 2 || !digits(frac) {
			return "", ErrInvalid
		}
	}
	for len(frac) < 2 {
		frac += "0"
	}
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	if intPart == "0" && frac == "00" {
		return "", ErrInvalid // must be > 0
	}
	return intPart + "." + frac, nil
}

func digits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

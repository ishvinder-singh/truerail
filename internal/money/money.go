// Package money holds currencies, amount limits and fee arithmetic.
// Amounts are integers in the currency's minor unit.
package money

import (
	"errors"
	"fmt"
)

type Currency string

const (
	EUR Currency = "EUR"
	USD Currency = "USD"
	JPY Currency = "JPY"
)

const (
	MinAmount int64 = 1
	MaxAmount int64 = 99_999_999
)

var (
	ErrUnknownCurrency  = errors.New("unknown currency")
	ErrAmountOutOfRange = errors.New("amount out of range")
)

func ParseCurrency(s string) (Currency, error) {
	switch c := Currency(s); c {
	case EUR, USD, JPY:
		return c, nil
	}
	return "", fmt.Errorf("%w: %q", ErrUnknownCurrency, s)
}

func CheckAmount(amount int64) error {
	if amount < MinAmount || amount > MaxAmount {
		return fmt.Errorf("%w: %d is not between %d and %d", ErrAmountOutOfRange, amount, MinAmount, MaxAmount)
	}
	return nil
}

const basisPoints = 10_000

type FeeSchedule struct {
	BasisPoints int64
	Fixed       int64
}

// Fee rounds the percentage part half up and never exceeds amount.
func (s FeeSchedule) Fee(amount int64) int64 {
	percentage := (amount*s.BasisPoints + basisPoints/2) / basisPoints
	return min(percentage+s.Fixed, amount)
}

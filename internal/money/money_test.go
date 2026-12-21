package money

import (
	"errors"
	"testing"

	"pgregory.net/rapid"
)

func TestParseCurrency(t *testing.T) {
	for _, valid := range []string{"EUR", "USD", "JPY"} {
		if got, err := ParseCurrency(valid); err != nil || string(got) != valid {
			t.Errorf("ParseCurrency(%q) = %q, %v", valid, got, err)
		}
	}
	for _, invalid := range []string{"", "eur", "GBP", "EUR "} {
		if _, err := ParseCurrency(invalid); !errors.Is(err, ErrUnknownCurrency) {
			t.Errorf("ParseCurrency(%q) error = %v, want ErrUnknownCurrency", invalid, err)
		}
	}
}

func TestCheckAmount(t *testing.T) {
	for _, valid := range []int64{MinAmount, 100, MaxAmount} {
		if err := CheckAmount(valid); err != nil {
			t.Errorf("CheckAmount(%d) = %v", valid, err)
		}
	}
	for _, invalid := range []int64{-1, 0, MaxAmount + 1} {
		if err := CheckAmount(invalid); !errors.Is(err, ErrAmountOutOfRange) {
			t.Errorf("CheckAmount(%d) = %v, want ErrAmountOutOfRange", invalid, err)
		}
	}
}

func TestFee(t *testing.T) {
	tests := []struct {
		name     string
		schedule FeeSchedule
		amount   int64
		want     int64
	}{
		{"percentage and fixed", FeeSchedule{BasisPoints: 270, Fixed: 30}, 10_000, 300},
		{"rounds half up", FeeSchedule{BasisPoints: 50}, 100, 1},
		{"rounds below half down", FeeSchedule{BasisPoints: 49}, 100, 0},
		{"free", FeeSchedule{}, 10_000, 0},
		{"capped at the amount", FeeSchedule{BasisPoints: 100, Fixed: 30}, 10, 10},
		{"largest amount", FeeSchedule{BasisPoints: 10_000, Fixed: MaxAmount}, MaxAmount, MaxAmount},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.schedule.Fee(tt.amount); got != tt.want {
				t.Errorf("Fee(%d) = %d, want %d", tt.amount, got, tt.want)
			}
		})
	}
}

func TestFeeStaysWithinAmount(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		schedule := FeeSchedule{
			BasisPoints: rapid.Int64Range(0, basisPoints).Draw(t, "bps"),
			Fixed:       rapid.Int64Range(0, MaxAmount).Draw(t, "fixed"),
		}
		amount := rapid.Int64Range(MinAmount, MaxAmount).Draw(t, "amount")
		if fee := schedule.Fee(amount); fee < 0 || fee > amount {
			t.Fatalf("Fee(%d) = %d with %+v", amount, fee, schedule)
		}
	})
}

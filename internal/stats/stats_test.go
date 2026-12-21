package stats_test

import (
	"encoding/json/v2"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/stats"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestHandle(t *testing.T) {
	pool := testkit.NewDatabase(t).App
	merchant := testkit.NewMerchant(t, pool)
	day := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	// 23:30 in New York is already the next day in UTC.
	evening := time.Date(2026, 12, 22, 23, 30, 0, 0, time.FixedZone("EST", -5*3600))
	captured := payment.Snapshot{Currency: "EUR", AmountCaptured: 1000, Fee: 57}

	for _, e := range []payment.Event{
		{Type: payment.EventPaymentCaptured, CreatedAt: day, Payment: captured},
		{Type: payment.EventPaymentCaptured, CreatedAt: day.Add(24*time.Hour - time.Nanosecond), Payment: captured},
		{Type: payment.EventPaymentCaptured, CreatedAt: evening, Payment: captured},
		{Type: payment.EventPaymentCaptured, CreatedAt: day, Payment: payment.Snapshot{Currency: "JPY", AmountCaptured: 5}},
		{Type: payment.EventPaymentFailed, CreatedAt: day, Payment: payment.Snapshot{Currency: "EUR", Amount: 9}},
		{Type: payment.EventRefundSucceeded, CreatedAt: day, Payment: captured, Refund: &payment.RefundSnapshot{Amount: 300}},
		{Type: payment.EventRefundFailed, CreatedAt: day, Payment: captured, Refund: &payment.RefundSnapshot{Amount: 300}},
		{Type: payment.EventPaymentAuthorized, CreatedAt: day, Payment: captured},
	} {
		payload, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
			return stats.Handle(t.Context(), tx, events.Event{ID: uuid.New(), MerchantID: merchant, Type: e.Type, Payload: payload})
		}); err != nil {
			t.Fatal(err)
		}
	}
	got, err := dbgen.New(pool).ListDailyStats(t.Context(), dbgen.ListDailyStatsParams{MerchantID: merchant, FromDay: day, ToDay: day.AddDate(0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	want := []dbgen.DailyStat{
		{MerchantID: merchant, Day: day, Currency: "EUR", CapturedCount: 2, CapturedAmount: 2000, FeeAmount: 114, RefundedCount: 1, RefundedAmount: 300, FailedCount: 1},
		{MerchantID: merchant, Day: day, Currency: "JPY", CapturedCount: 1, CapturedAmount: 5},
		{MerchantID: merchant, Day: day.AddDate(0, 0, 1), Currency: "EUR", CapturedCount: 1, CapturedAmount: 1000, FeeAmount: 57},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d rows, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	for _, payload := range []string{`{`, `{"type":"refund.succeeded","payment":{"currency":"EUR"}}`} {
		if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
			return stats.Handle(t.Context(), tx, events.Event{MerchantID: merchant, Payload: []byte(payload)})
		}); err == nil {
			t.Errorf("no error for %s", payload)
		}
	}
}

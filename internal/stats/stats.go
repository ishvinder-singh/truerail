// Package stats keeps daily totals per merchant, built from payment events.
package stats

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/payment"
)

const ConsumerName = "stats"

// Handle adds an event to the totals of the UTC day on which it happened.
func Handle(ctx context.Context, tx pgx.Tx, e events.Event) error {
	var event payment.Event
	if err := json.Unmarshal(e.Payload, &event); err != nil {
		return fmt.Errorf("decode event: %w", err)
	}
	add := dbgen.AddDailyStatsParams{
		MerchantID: e.MerchantID, Currency: event.Payment.Currency, Day: event.CreatedAt.UTC().Truncate(24 * time.Hour),
	}
	switch event.Type {
	case payment.EventPaymentCaptured:
		add.CapturedCount, add.CapturedAmount, add.FeeAmount = 1, event.Payment.AmountCaptured, event.Payment.Fee
	case payment.EventPaymentFailed:
		add.FailedCount = 1
	case payment.EventRefundSucceeded:
		if event.Refund == nil {
			return fmt.Errorf("event %s has no refund", event.ID)
		}
		add.RefundedCount, add.RefundedAmount = 1, event.Refund.Amount
	default:
		return nil
	}
	if err := dbgen.New(tx).AddDailyStats(ctx, add); err != nil {
		return fmt.Errorf("add daily stats: %w", err)
	}
	return nil
}

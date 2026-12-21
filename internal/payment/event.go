package payment

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
)

const (
	EventPaymentAuthorized = "payment.authorized"
	EventPaymentCaptured   = "payment.captured"
	EventPaymentCancelled  = "payment.cancelled"
	EventPaymentFailed     = "payment.failed"
	EventRefundSucceeded   = "refund.succeeded"
	EventRefundFailed      = "refund.failed"
)

var statusEvents = map[string]string{
	StatusAuthorized: EventPaymentAuthorized,
	StatusCaptured:   EventPaymentCaptured,
	StatusCancelled:  EventPaymentCancelled,
	StatusFailed:     EventPaymentFailed,
}

// Snapshot is a payment as the API and webhooks show it.
type Snapshot struct {
	ID                  uuid.UUID      `json:"id"`
	Status              string         `json:"status"`
	Amount              int64          `json:"amount"`
	Currency            string         `json:"currency"`
	AmountCaptured      int64          `json:"amount_captured"`
	AmountRefundPending int64          `json:"amount_refund_pending"`
	AmountRefunded      int64          `json:"amount_refunded"`
	Fee                 int64          `json:"fee"`
	CaptureMethod       string         `json:"capture_method"`
	Provider            *string        `json:"provider"`
	FailureCode         *string        `json:"failure_code"`
	Reference           *string        `json:"reference"`
	Metadata            jsontext.Value `json:"metadata"`
	Version             int64          `json:"version"`
	ExpiresAt           time.Time      `json:"expires_at"`
	CreatedAt           time.Time      `json:"created_at"`
	UpdatedAt           time.Time      `json:"updated_at"`
}

func NewSnapshot(p dbgen.Payment) Snapshot {
	return Snapshot{
		ID: p.ID, Status: p.Status, Amount: p.Amount, Currency: p.Currency,
		AmountCaptured: p.AmountCaptured, AmountRefundPending: p.AmountRefundPending, AmountRefunded: p.AmountRefunded,
		Fee: p.Fee, CaptureMethod: p.CaptureMethod, Provider: p.Provider, FailureCode: p.FailureCode,
		Reference: p.Reference, Metadata: p.Metadata, Version: p.Version,
		ExpiresAt: p.ExpiresAt.UTC(), CreatedAt: p.CreatedAt.UTC(), UpdatedAt: p.UpdatedAt.UTC(),
	}
}

type RefundSnapshot struct {
	ID          uuid.UUID `json:"id"`
	PaymentID   uuid.UUID `json:"payment_id"`
	Status      string    `json:"status"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
	FailureCode *string   `json:"failure_code"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func NewRefundSnapshot(r dbgen.Refund) RefundSnapshot {
	return RefundSnapshot{
		ID: r.ID, PaymentID: r.PaymentID, Status: r.Status, Amount: r.Amount, Currency: r.Currency,
		FailureCode: r.FailureCode, CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(),
	}
}

type Event struct {
	ID        uuid.UUID       `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Payment   Snapshot        `json:"payment"`
	Refund    *RefundSnapshot `json:"refund,omitempty"`
}

// emit stores an event in the transaction that changed the payment.
func emit(ctx context.Context, q *dbgen.Queries, eventType string, p dbgen.Payment, refund *dbgen.Refund) error {
	event := Event{ID: uuid.NewV7(), Type: eventType, CreatedAt: time.Now().UTC(), Payment: NewSnapshot(p)}
	if refund != nil {
		event.Refund = new(NewRefundSnapshot(*refund))
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	if err := q.InsertOutboxEvent(ctx, dbgen.InsertOutboxEventParams{
		ID: event.ID, MerchantID: p.MerchantID, PaymentID: p.ID, Type: eventType, Payload: payload,
		Traceparent: telemetry.Traceparent(ctx),
	}); err != nil {
		return fmt.Errorf("store event: %w", err)
	}
	return nil
}

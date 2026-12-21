package provider

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"
	"uuid"
)

// Bravo repeats authorizations and refunds that are sent twice.
type Bravo struct {
	client client
	window time.Duration
}

func NewBravo(config Config, acceptanceWindow time.Duration) *Bravo {
	return &Bravo{client: newClient(config), window: acceptanceWindow}
}

func (*Bravo) Name() string { return BravoName }

func (b *Bravo) Capabilities() Capabilities { return Capabilities{AcceptanceWindow: b.window} }

type bravoRequest struct {
	Type        string    `json:"type"`
	MerchantRef uuid.UUID `json:"merchant_ref"`
	OriginalID  string    `json:"original_id,omitempty"`
	Value       int64     `json:"value"`
	Currency    string    `json:"currency"`
	CardToken   string    `json:"card_token,omitempty"`
}

type bravoTransaction struct {
	TransactionID string    `json:"transaction_id"`
	MerchantRef   uuid.UUID `json:"merchant_ref"`
	ResponseCode  string    `json:"response_code"`
}

func (t bravoTransaction) result(reference uuid.UUID) (Result, error) {
	if t.MerchantRef != reference || t.TransactionID == "" {
		return Result{}, fmt.Errorf("%w: transaction %q for %s", errUnreadableResponse, t.TransactionID, t.MerchantRef)
	}
	// ISO 8583 response codes.
	switch t.ResponseCode {
	case "00":
		return Result{Outcome: Approved, TransactionID: t.TransactionID}, nil
	case "05":
		return declined(t.TransactionID, CodeDoNotHonor), nil
	case "43":
		return declined(t.TransactionID, CodeStolenCard), nil
	case "51":
		return declined(t.TransactionID, CodeInsufficientFunds), nil
	case "91":
		return declined(t.TransactionID, CodeIssuerUnavailable), nil
	}
	return Result{}, fmt.Errorf("%w: response code %q", errUnreadableResponse, t.ResponseCode)
}

// Execute must not send an Idempotency-Key header. Go's HTTP transport resends a
// POST that carries one after some connection errors, and bravo would charge twice.
func (b *Bravo) Execute(ctx context.Context, r Request) Result {
	body := bravoRequest{
		MerchantRef: r.Reference, OriginalID: r.TargetTransactionID,
		Value: r.Amount, Currency: string(r.Currency),
	}
	switch r.Kind {
	case Authorize:
		body.Type, body.CardToken = "AUTH", r.Token
	case Capture:
		body.Type = "CAPTURE"
	case Void:
		body.Type = "VOID"
	case Refund:
		body.Type = "REFUND"
	}
	return b.client.execute(ctx, "/bravo/transactions", body, nil, func(reply response) (Result, error) {
		var transaction bravoTransaction
		if err := reply.decode(&transaction); err != nil {
			return Result{}, err
		}
		return transaction.result(r.Reference)
	})
}

func (b *Bravo) Lookup(ctx context.Context, reference uuid.UUID) (Result, error) {
	query := url.Values{"merchant_ref": {reference.String()}}
	reply, _, err := b.client.do(ctx, http.MethodGet, "/bravo/transactions?"+query.Encode(), nil, nil)
	if err != nil {
		return Result{}, err
	}
	if reply.status != http.StatusOK {
		return Result{}, unexpectedStatus(reply.status)
	}
	var body struct {
		Transactions []bravoTransaction `json:"transactions"`
	}
	if err := reply.decode(&body); err != nil {
		return Result{}, err
	}
	if len(body.Transactions) == 0 {
		return Result{}, ErrNotFound
	}
	return body.Transactions[0].result(reference)
}

func (*Bravo) CancelReference(context.Context, uuid.UUID) (Result, error) {
	return Result{}, ErrCancelUnsupported
}

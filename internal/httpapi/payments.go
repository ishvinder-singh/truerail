package httpapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/payment"
)

// idempotent runs act once per key and stores its response. show reads the current
// state of the resource when the first request ended without storing one.
func idempotent[T any](
	s *Server, w http.ResponseWriter, r *http.Request, header string, body any, status int,
	act func(idempotency.Request) (T, error),
	show func(id uuid.UUID) (T, error),
) {
	key, err := parseIdempotencyKey(header)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	// Encoding the decoded body again makes the comparison ignore formatting.
	canonical, err := json.Marshal(body, json.Deterministic(true))
	if err != nil {
		s.fail(w, r, fmt.Errorf("encode request: %w", err))
		return
	}
	request := idempotency.NewRequest(merchantID(r), key, r.Method, r.URL.Path, canonical)
	result, err := act(request)
	if duplicate, ok := errors.AsType[*idempotency.Duplicate](err); ok {
		w.Header().Set("Idempotency-Replayed", "true")
		if duplicate.Body != nil {
			s.writeRaw(w, duplicate.Status, duplicate.Body)
			return
		}
		if result, err = show(duplicate.ResourceID); err == nil {
			s.write(w, r, status, result)
			return
		}
		w.Header().Del("Idempotency-Replayed")
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	encoded, err := json.Marshal(result, json.Deterministic(true))
	if err != nil {
		s.fail(w, r, fmt.Errorf("encode response: %w", err))
		return
	}
	if err := idempotency.Complete(context.WithoutCancel(r.Context()), s.Pool, request, status, encoded); err != nil {
		// The key's lease expires, and later requests then read the current state.
		s.Log.ErrorContext(r.Context(), "idempotent response not stored", "error", err)
	}
	s.writeRaw(w, status, encoded)
}

func (s *Server) paymentAction(
	w http.ResponseWriter, r *http.Request, header string, body any, status int,
	act func(idempotency.Request) (dbgen.Payment, error),
) {
	idempotent(s, w, r, header, body, status,
		func(request idempotency.Request) (payment.Snapshot, error) {
			p, err := act(request)
			return payment.NewSnapshot(p), err
		},
		func(id uuid.UUID) (payment.Snapshot, error) {
			p, err := s.Payments.Get(r.Context(), merchantID(r), id)
			return payment.NewSnapshot(p), err
		})
}

func (s *Server) CreatePayment(w http.ResponseWriter, r *http.Request, params api.CreatePaymentParams) {
	var body api.CreatePayment
	if err := decode(r, &body, false); err != nil {
		s.fail(w, r, err)
		return
	}
	create, err := validateCreate(body)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	create.Metadata = []byte("{}")
	if body.Metadata != nil {
		if create.Metadata, err = json.Marshal(*body.Metadata); err != nil {
			s.fail(w, r, fmt.Errorf("encode metadata: %w", err))
			return
		}
	}
	s.paymentAction(w, r, params.IdempotencyKey, body, http.StatusCreated, func(request idempotency.Request) (dbgen.Payment, error) {
		return s.Payments.Create(r.Context(), request, create)
	})
}

func (s *Server) CapturePayment(w http.ResponseWriter, r *http.Request, id api.ID, params api.CapturePaymentParams) {
	body, ok := s.decodeAmount(w, r)
	if !ok {
		return
	}
	s.paymentAction(w, r, params.IdempotencyKey, body, http.StatusOK, func(request idempotency.Request) (dbgen.Payment, error) {
		return s.Payments.Capture(r.Context(), request, id, body.Amount)
	})
}

func (s *Server) CancelPayment(w http.ResponseWriter, r *http.Request, id api.ID, params api.CancelPaymentParams) {
	s.paymentAction(w, r, params.IdempotencyKey, nil, http.StatusOK, func(request idempotency.Request) (dbgen.Payment, error) {
		return s.Payments.Cancel(r.Context(), request, id)
	})
}

func (s *Server) CreateRefund(w http.ResponseWriter, r *http.Request, id api.ID, params api.CreateRefundParams) {
	body, ok := s.decodeAmount(w, r)
	if !ok {
		return
	}
	idempotent(s, w, r, params.IdempotencyKey, body, http.StatusCreated,
		func(request idempotency.Request) (payment.RefundSnapshot, error) {
			refund, err := s.Payments.Refund(r.Context(), request, id, body.Amount)
			return payment.NewRefundSnapshot(refund), err
		},
		func(refundID uuid.UUID) (payment.RefundSnapshot, error) {
			refund, err := s.Payments.GetRefund(r.Context(), merchantID(r), refundID)
			return payment.NewRefundSnapshot(refund), err
		})
}

func (s *Server) decodeAmount(w http.ResponseWriter, r *http.Request) (api.AmountRequest, bool) {
	var body api.AmountRequest
	err := decode(r, &body, true)
	if err == nil {
		err = checkAmount(body.Amount)
	}
	if err != nil {
		s.fail(w, r, err)
		return body, false
	}
	return body, true
}

func (s *Server) GetPayment(w http.ResponseWriter, r *http.Request, id api.ID) {
	p, err := s.Payments.Get(r.Context(), merchantID(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, payment.NewSnapshot(p))
}

func (s *Server) GetRefund(w http.ResponseWriter, r *http.Request, id api.ID) {
	refund, err := s.Payments.GetRefund(r.Context(), merchantID(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, payment.NewRefundSnapshot(refund))
}

type list[T any] struct {
	Data    []T  `json:"data"`
	HasMore bool `json:"has_more"`
}

func (s *Server) ListPayments(w http.ResponseWriter, r *http.Request, params api.ListPaymentsParams) {
	limit, err := pageSize(params.Limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	query := dbgen.ListPaymentsParams{MerchantID: merchantID(r), Before: params.StartingAfter, PageSize: limit + 1}
	if params.Status != nil {
		if !params.Status.Valid() {
			s.fail(w, r, invalidf("unknown status %q", *params.Status))
			return
		}
		query.Status = new(string(*params.Status))
	}
	rows, err := dbgen.New(s.Pool).ListPayments(r.Context(), query)
	if err != nil {
		s.fail(w, r, fmt.Errorf("list payments: %w", err))
		return
	}
	var out list[payment.Snapshot]
	rows, out.HasMore = page(rows, int(limit))
	for _, p := range rows {
		out.Data = append(out.Data, payment.NewSnapshot(p))
	}
	s.write(w, r, http.StatusOK, out)
}

type timelineTransition struct {
	From   *string   `json:"from"`
	To     string    `json:"to"`
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

type timelineOperation struct {
	ID                    uuid.UUID `json:"id"`
	Kind                  string    `json:"kind"`
	Provider              string    `json:"provider"`
	State                 string    `json:"state"`
	Amount                int64     `json:"amount"`
	Attempts              int32     `json:"attempts"`
	ProviderTransactionID *string   `json:"provider_transaction_id"`
	DeclineCode           *string   `json:"decline_code"`
	Error                 *string   `json:"error"`
	NeedsReview           bool      `json:"needs_review"`
	CreatedAt             time.Time `json:"created_at"`
	UpdatedAt             time.Time `json:"updated_at"`
}

type timeline struct {
	Transitions []timelineTransition     `json:"transitions"`
	Operations  []timelineOperation      `json:"operations"`
	Refunds     []payment.RefundSnapshot `json:"refunds"`
}

func (s *Server) GetPaymentTimeline(w http.ResponseWriter, r *http.Request, id api.ID) {
	out, err := s.readTimeline(r.Context(), merchantID(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) readTimeline(ctx context.Context, merchant, id uuid.UUID) (timeline, error) {
	var out timeline
	if _, err := s.Payments.Get(ctx, merchant, id); err != nil {
		return out, err
	}
	q := dbgen.New(s.Pool)
	transitions, err := q.ListTransitions(ctx, id)
	if err != nil {
		return out, fmt.Errorf("list transitions: %w", err)
	}
	for _, t := range transitions {
		out.Transitions = append(out.Transitions, timelineTransition{From: t.FromStatus, To: t.ToStatus, Reason: t.Reason, At: t.CreatedAt.UTC()})
	}
	operations, err := q.ListOperations(ctx, id)
	if err != nil {
		return out, fmt.Errorf("list operations: %w", err)
	}
	for _, op := range operations {
		out.Operations = append(out.Operations, timelineOperation{
			ID: op.ID, Kind: op.Kind, Provider: op.Provider, State: op.State, Amount: op.Amount, Attempts: op.Attempts,
			ProviderTransactionID: op.ProviderTransactionID, DeclineCode: op.DeclineCode, Error: op.Error,
			NeedsReview: op.NeedsReview, CreatedAt: op.CreatedAt.UTC(), UpdatedAt: op.UpdatedAt.UTC(),
		})
	}
	refunds, err := q.ListRefunds(ctx, id)
	if err != nil {
		return out, fmt.Errorf("list refunds: %w", err)
	}
	for _, refund := range refunds {
		out.Refunds = append(out.Refunds, payment.NewRefundSnapshot(refund))
	}
	return out, nil
}

type balance struct {
	Currency      string `json:"currency"`
	Available     int64  `json:"available"`
	RefundReserve int64  `json:"refund_reserve"`
}

func (s *Server) GetBalances(w http.ResponseWriter, r *http.Request) {
	rows, err := dbgen.New(s.Pool).ListMerchantBalances(r.Context(), merchantID(r))
	if err != nil {
		s.fail(w, r, fmt.Errorf("list balances: %w", err))
		return
	}
	var out struct {
		Data []balance `json:"data"`
	}
	for _, row := range rows {
		out.Data = append(out.Data, balance{Currency: row.Currency, Available: row.Available, RefundReserve: row.RefundReserve})
	}
	s.write(w, r, http.StatusOK, out)
}

type ledgerEntry struct {
	ID            int64     `json:"id"`
	TransactionID uuid.UUID `json:"transaction_id"`
	Account       string    `json:"account"`
	Side          string    `json:"side"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	SourceType    string    `json:"source_type"`
	SourceID      uuid.UUID `json:"source_id"`
	Kind          string    `json:"kind"`
	CreatedAt     time.Time `json:"created_at"`
}

func (s *Server) ListLedgerEntries(w http.ResponseWriter, r *http.Request, params api.ListLedgerEntriesParams) {
	limit, err := pageSize(params.Limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	rows, err := dbgen.New(s.Pool).ListMerchantLedgerEntries(r.Context(), dbgen.ListMerchantLedgerEntriesParams{
		Owner: merchantID(r).String(), Before: params.StartingAfter, PageSize: limit + 1,
	})
	if err != nil {
		s.fail(w, r, fmt.Errorf("list ledger entries: %w", err))
		return
	}
	var out list[ledgerEntry]
	rows, out.HasMore = page(rows, int(limit))
	for _, e := range rows {
		out.Data = append(out.Data, ledgerEntry{
			ID: e.ID, TransactionID: e.TransactionID, Account: e.Account, Side: e.Side, Amount: e.Amount, Currency: e.Currency,
			SourceType: e.SourceType, SourceID: e.SourceID, Kind: e.Kind, CreatedAt: e.CreatedAt.UTC(),
		})
	}
	s.write(w, r, http.StatusOK, out)
}

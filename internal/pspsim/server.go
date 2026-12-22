package pspsim

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Config struct {
	APIKey string
	// HangFor is how long a timeout fault keeps the connection open.
	HangFor time.Duration
	// LateDelay is when a late operation takes effect.
	LateDelay time.Duration
	// WebhookURL receives a notification for each operation, at a path that ends with
	// the provider's name. Without it, no notifications are sent.
	WebhookURL    string
	WebhookSecret string
}

type Server struct {
	config   Config
	engine   *engine
	log      *slog.Logger
	notifier *http.Client
	// background runs late operations and notifications.
	background *tasks

	mu        sync.Mutex
	faultRate float64
}

func New(ctx context.Context, pool *pgxpool.Pool, config Config, log *slog.Logger) (*Server, error) {
	engine, err := newEngine(ctx, pool)
	if err != nil {
		return nil, err
	}
	// By default, only two connections per host stay open. Under load, almost every
	// notification would then open a new one, until no port is free.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 64
	return &Server{
		config: config, engine: engine, log: log, background: newTasks(),
		notifier: &http.Client{Transport: transport},
	}, nil
}

// Wait blocks until every late operation and notification is done.
func (s *Server) Wait() { s.background.wait() }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /alpha/v1/authorizations", s.authenticated(s.alphaAuthorize))
	mux.Handle("POST /alpha/v1/authorizations/{id}/{action}", s.authenticated(s.alphaFollowUp))
	mux.Handle("GET /alpha/v1/operations/{reference}", s.authenticated(s.alphaLookup))
	mux.Handle("POST /alpha/v1/operations/{reference}/cancel", s.authenticated(s.alphaCancel))
	mux.Handle("POST /bravo/transactions", s.authenticated(s.bravoExecute))
	mux.Handle("GET /bravo/transactions", s.authenticated(s.bravoLookup))
	mux.HandleFunc("PUT /sim/fault-rate", s.setFaultRate)
	mux.HandleFunc("POST /sim/settlements/{provider}", s.closeSettlement)
	mux.HandleFunc("GET /sim/settlements/{provider}/{id}", s.getSettlement)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	return mux
}

func (s *Server) authenticated(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+s.config.APIKey {
			s.write(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next(w, r)
	})
}

func (s *Server) setFaultRate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Rate float64 `json:"rate"`
	}
	if err := json.UnmarshalRead(r.Body, &body); err != nil || body.Rate < 0 || body.Rate > 1 {
		s.write(w, http.StatusBadRequest, map[string]string{"error": "rate must be between 0 and 1"})
		return
	}
	s.mu.Lock()
	s.faultRate = body.Rate
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) randomFault() fault {
	s.mu.Lock()
	rate := s.faultRate
	s.mu.Unlock()
	if rand.Float64() >= rate {
		return faultNone
	}
	return randomFaults[rand.IntN(len(randomFaults))]
}

// pickFault applies a token's fault to the first call for a reference, so a resend succeeds.
func (s *Server) pickFault(ctx context.Context, r request) (fault, error) {
	count, err := s.engine.countCall(ctx, r.Provider, r.Reference)
	if err != nil {
		return faultNone, err
	}
	token := r.Token
	if r.Kind != Authorize {
		if token, err = s.engine.chargeToken(ctx, r.ChargeID); err != nil {
			return faultNone, err
		}
	}
	if f := tokenFault(token, r.Provider, r.Kind); f != faultNone && count == 1 {
		return f, nil
	}
	f := s.randomFault()
	if f == faultRejected && count > 1 {
		// A provider does not reject the resend of a request it already processed.
		return faultNone, nil
	}
	return f, nil
}

type responder func(w http.ResponseWriter, op operation)

func (s *Server) handle(w http.ResponseWriter, httpRequest *http.Request, r request, respond responder) {
	// A provider finishes work it has accepted even if the caller disconnects.
	ctx := context.WithoutCancel(httpRequest.Context())
	f, err := s.pickFault(ctx, r)
	if err != nil {
		s.fail(w, err)
		return
	}
	declineCode := ""
	switch f {
	case faultTimeoutLost:
		s.hang(httpRequest)
	case faultErrorLost:
		s.write(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
		return
	case faultRejected:
		s.write(w, http.StatusUnprocessableEntity, map[string]string{"error": "rejected"})
		return
	case faultLate:
		s.background.start(func() {
			time.Sleep(s.config.LateDelay)
			_, err := s.engine.execute(ctx, r, "")
			switch {
			case err == nil:
				s.notify(ctx, r)
			case !errors.Is(err, errRejected):
				s.log.Error("late operation failed", "reference", r.Reference, "error", err)
			}
		})
		s.hang(httpRequest)
	case faultDeclinedSoft:
		declineCode = declineIssuerUnavailable
	case faultDeclinedFinal:
		declineCode = declineInsufficientFunds
	case faultNone, faultTimeoutDone, faultErrorDone, faultGarbledDone:
	default:
		s.write(w, http.StatusUnprocessableEntity, map[string]string{"error": "unknown test token"})
		return
	}

	op, err := s.engine.execute(ctx, r, declineCode)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.background.start(func() { s.notify(ctx, r) })
	switch f {
	case faultTimeoutDone:
		s.hang(httpRequest)
	case faultErrorDone:
		s.write(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
	case faultGarbledDone:
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "<html>gateway")
	default:
		respond(w, op)
	}
}

// hang holds the connection, then drops it without a response.
func (s *Server) hang(r *http.Request) {
	select {
	case <-r.Context().Done():
	case <-time.After(s.config.HangFor):
	}
	panic(http.ErrAbortHandler)
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errRejected):
		s.write(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
	case errors.Is(err, errNotFound):
		s.write(w, http.StatusNotFound, map[string]string{"error": "not_found"})
	default:
		s.log.Error("simulator request failed", "error", err)
		s.write(w, http.StatusInternalServerError, map[string]string{"error": "internal"})
	}
}

func (s *Server) write(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.MarshalWrite(w, body); err != nil {
		s.log.Warn("write response", "error", err)
	}
}

type alphaOperation struct {
	ID          uuid.UUID `json:"id"`
	Reference   uuid.UUID `json:"reference"`
	Type        Kind      `json:"type"`
	Status      string    `json:"status"`
	DeclineCode string    `json:"decline_code,omitempty"`
	Amount      int64     `json:"amount"`
	Currency    string    `json:"currency"`
}

func (s *Server) alphaRespond(w http.ResponseWriter, op operation) {
	status := "approved"
	if op.DeclineCode != "" {
		status = "declined"
	}
	s.write(w, http.StatusOK, alphaOperation{
		ID: op.transactionID(), Reference: op.Reference, Type: op.Kind, Status: status,
		DeclineCode: op.DeclineCode, Amount: op.Amount, Currency: op.Currency,
	})
}

func (s *Server) alphaAuthorize(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reference uuid.UUID `json:"reference"`
		Amount    int64     `json:"amount"`
		Currency  string    `json:"currency"`
		Source    string    `json:"source"`
	}
	if err := json.UnmarshalRead(r.Body, &body); err != nil || body.Amount < 1 {
		s.write(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	s.handle(w, r, request{
		Provider: Alpha, Kind: Authorize, Reference: body.Reference,
		Amount: body.Amount, Currency: body.Currency, Token: body.Source,
	}, s.alphaRespond)
}

func (s *Server) alphaFollowUp(w http.ResponseWriter, r *http.Request) {
	kind, known := map[string]Kind{"capture": Capture, "void": Void, "refunds": Refund}[r.PathValue("action")]
	chargeID, err := uuid.Parse(r.PathValue("id"))
	if !known || err != nil {
		s.write(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		return
	}
	var body struct {
		Reference uuid.UUID `json:"reference"`
		Amount    int64     `json:"amount"`
	}
	if err := json.UnmarshalRead(r.Body, &body); err != nil {
		s.write(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	s.handle(w, r, request{
		Provider: Alpha, Kind: kind, Reference: body.Reference, ChargeID: chargeID, Amount: body.Amount,
	}, s.alphaRespond)
}

func (s *Server) alphaLookup(w http.ResponseWriter, r *http.Request) {
	reference, err := uuid.Parse(r.PathValue("reference"))
	if err != nil {
		s.fail(w, errNotFound)
		return
	}
	op, err := s.engine.lookup(r.Context(), Alpha, reference)
	if err != nil {
		s.fail(w, err)
		return
	}
	s.alphaRespond(w, op)
}

func (s *Server) alphaCancel(w http.ResponseWriter, r *http.Request) {
	reference, err := uuid.Parse(r.PathValue("reference"))
	if err != nil {
		s.fail(w, errNotFound)
		return
	}
	op, cancelled, err := s.engine.cancelReference(r.Context(), Alpha, reference)
	if err != nil {
		s.fail(w, err)
		return
	}
	if !cancelled {
		s.alphaRespond(w, op)
		return
	}
	s.write(w, http.StatusOK, map[string]any{"reference": reference, "status": "cancelled"})
}

// Bravo answers with ISO 8583 response codes.
var bravoCodes = map[string]string{
	"":                       "00",
	declineInsufficientFunds: "51",
	declineIssuerUnavailable: "91",
}

var bravoTypes = map[string]Kind{"AUTH": Authorize, "CAPTURE": Capture, "VOID": Void, "REFUND": Refund}

type bravoTransaction struct {
	TransactionID uuid.UUID `json:"transaction_id"`
	MerchantRef   uuid.UUID `json:"merchant_ref"`
	ResponseCode  string    `json:"response_code"`
}

func (s *Server) bravoRespond(w http.ResponseWriter, op operation) {
	s.write(w, http.StatusOK, newBravoTransaction(op))
}

func newBravoTransaction(op operation) bravoTransaction {
	return bravoTransaction{
		TransactionID: op.transactionID(), MerchantRef: op.Reference, ResponseCode: bravoCodes[op.DeclineCode],
	}
}

func (s *Server) bravoExecute(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Type        string    `json:"type"`
		MerchantRef uuid.UUID `json:"merchant_ref"`
		OriginalID  uuid.UUID `json:"original_id"`
		Value       int64     `json:"value"`
		Currency    string    `json:"currency"`
		CardToken   string    `json:"card_token"`
	}
	err := json.UnmarshalRead(r.Body, &body)
	kind, known := bravoTypes[body.Type]
	if err != nil || !known || (kind == Authorize && body.Value < 1) {
		s.write(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
		return
	}
	s.handle(w, r, request{
		Provider: Bravo, Kind: kind, Reference: body.MerchantRef, ChargeID: body.OriginalID,
		Amount: body.Value, Currency: body.Currency, Token: body.CardToken,
	}, s.bravoRespond)
}

func (s *Server) bravoLookup(w http.ResponseWriter, r *http.Request) {
	transactions := []bravoTransaction{}
	reference, err := uuid.Parse(r.URL.Query().Get("merchant_ref"))
	if err != nil {
		s.write(w, http.StatusBadRequest, map[string]string{"error": "invalid merchant_ref"})
		return
	}
	op, err := s.engine.lookup(r.Context(), Bravo, reference)
	switch {
	case err == nil:
		transactions = append(transactions, newBravoTransaction(op))
	case !errors.Is(err, errNotFound):
		s.fail(w, err)
		return
	}
	s.write(w, http.StatusOK, map[string]any{"transactions": transactions})
}

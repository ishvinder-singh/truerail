package httpapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/recon"
	"github.com/ishvinder-singh/truerail/internal/routing"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

// statusClientGone appears only in logs and metrics. nginx uses the same code.
const statusClientGone = 499

func (s *Server) write(w http.ResponseWriter, r *http.Request, status int, body any) {
	encoded, err := json.Marshal(body, json.Deterministic(true))
	if err != nil {
		s.fail(w, r, fmt.Errorf("encode response: %w", err))
		return
	}
	s.writeRaw(w, status, encoded)
}

func (s *Server) writeRaw(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (s *Server) problem(w http.ResponseWriter, r *http.Request, status int, code, detail string) {
	p := api.Problem{Type: "about:blank", Title: http.StatusText(status), Status: int32(status), Code: code} //nolint:gosec // HTTP status codes fit in int32.
	if detail != "" {
		p.Detail = &detail
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	if err := json.MarshalWrite(w, p); err != nil {
		s.Log.WarnContext(r.Context(), "write response", "error", err)
	}
}

type invalidRequest struct{ detail string }

func (e invalidRequest) Error() string { return e.detail }

func invalidf(format string, args ...any) error { return invalidRequest{fmt.Sprintf(format, args...)} }

var knownErrors = []struct {
	err    error
	status int
	code   string
}{
	{payment.ErrNotFound, http.StatusNotFound, "not_found"},
	{merchant.ErrNotFound, http.StatusNotFound, "not_found"},
	{routing.ErrMerchantNotFound, http.StatusNotFound, "not_found"},
	{webhook.ErrNotFound, http.StatusNotFound, "not_found"},
	{recon.ErrNotFound, http.StatusNotFound, "not_found"},
	{recon.ErrUnknownProvider, http.StatusBadRequest, "invalid_request"},
	{recon.ErrInvalidFile, http.StatusUnprocessableEntity, "invalid_settlement_file"},
	{recon.ErrFileChanged, http.StatusConflict, "settlement_changed"},
	{recon.ErrAlreadyResolved, http.StatusConflict, "already_resolved"},
	{recon.ErrInvalidAction, http.StatusUnprocessableEntity, "invalid_action"},
	{webhook.ErrInvalidURL, http.StatusBadRequest, "invalid_request"},
	{webhook.ErrTooManyEndpoints, http.StatusConflict, "too_many_webhook_endpoints"},
	{provider.ErrInvalidWebhook, http.StatusUnauthorized, "invalid_signature"},
	{payment.ErrInvalidState, http.StatusConflict, "invalid_state"},
	{payment.ErrAmountTooLarge, http.StatusUnprocessableEntity, "amount_too_large"},
	{payment.ErrCurrencyUnsupported, http.StatusUnprocessableEntity, "currency_not_supported"},
	{ledger.ErrInsufficientBalance, http.StatusUnprocessableEntity, "insufficient_balance"},
	{idempotency.ErrMismatch, http.StatusUnprocessableEntity, "idempotency_key_reused"},
	{routing.ErrInvalidRule, http.StatusUnprocessableEntity, "invalid_routing_rule"},
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	if invalid, ok := errors.AsType[invalidRequest](err); ok {
		s.problem(w, r, http.StatusBadRequest, "invalid_request", invalid.detail)
		return
	}
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		s.problem(w, r, http.StatusRequestEntityTooLarge, "request_too_large", fmt.Sprintf("the body may have %d KiB at most", tooLarge.Limit>>10))
		return
	}
	for _, known := range knownErrors {
		if errors.Is(err, known.err) {
			s.problem(w, r, known.status, known.code, err.Error())
			return
		}
	}
	if errors.Is(err, idempotency.ErrInProgress) {
		setRetryAfter(w, time.Second)
		s.problem(w, r, http.StatusConflict, "request_in_progress", err.Error())
		return
	}
	if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
		w.WriteHeader(statusClientGone)
		return
	}
	s.Log.ErrorContext(r.Context(), "request failed", "path", r.URL.Path, "error", err)
	if postgres.IsTransient(err) {
		setRetryAfter(w, time.Second)
		s.problem(w, r, http.StatusServiceUnavailable, "unavailable", "send the request again with the same Idempotency-Key")
		return
	}
	s.problem(w, r, http.StatusInternalServerError, "internal", "")
}

func (s *Server) badParameter(w http.ResponseWriter, r *http.Request, err error) {
	if missing, ok := errors.AsType[*api.RequiredHeaderError](err); ok && missing.ParamName == "Idempotency-Key" {
		s.problem(w, r, http.StatusBadRequest, "idempotency_key_missing", "send a unique Idempotency-Key header")
		return
	}
	detail := err.Error()
	if invalid, ok := errors.AsType[*api.InvalidParamFormatError](err); ok {
		detail = fmt.Sprintf("parameter %s has the wrong format", invalid.ParamName)
	}
	s.problem(w, r, http.StatusBadRequest, "invalid_request", detail)
}

func setRetryAfter(w http.ResponseWriter, wait time.Duration) {
	w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
}

// decode reads a JSON body and rejects unknown fields. An empty body is allowed if
// optional is true.
func decode(r *http.Request, target any, optional bool) error {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return fmt.Errorf("read request: %w", err)
	}
	if len(body) == 0 && optional {
		return nil
	}
	err = json.Unmarshal(body, target, json.RejectUnknownMembers(true))
	if err == nil {
		return nil
	}
	if semantic, ok := errors.AsType[*json.SemanticError](err); ok {
		if errors.Is(err, json.ErrUnknownName) {
			return invalidf("unknown field %s", semantic.JSONPointer)
		}
		return invalidf("wrong type at %q", semantic.JSONPointer)
	}
	return invalidf("the body is not valid JSON")
}

type list[T any] struct {
	Data    []T  `json:"data"`
	HasMore bool `json:"has_more"`
}

// page expects up to limit+1 rows. The last one only shows that there are more.
func page[Row, T any](rows []Row, limit int32, show func(Row) T) list[T] {
	hasMore := len(rows) > int(limit)
	if hasMore {
		rows = rows[:limit]
	}
	return list[T]{Data: convert(rows, show), HasMore: hasMore}
}

func convert[Row, T any](rows []Row, show func(Row) T) []T {
	out := make([]T, 0, len(rows))
	for _, row := range rows {
		out = append(out, show(row))
	}
	return out
}

const defaultPageSize = 20

func pageSize(limit *api.Limit) (int32, error) {
	if limit == nil {
		return defaultPageSize, nil
	}
	if *limit < 1 || *limit > 100 {
		return 0, invalidf("limit must be between 1 and 100")
	}
	return *limit, nil
}

// Package httpapi serves the merchant and admin API described in api/openapi.yaml.
package httpapi

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/swaggest/swgui/v5emb"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/trace"

	openapi "github.com/ishvinder-singh/truerail/api"
	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/ratelimit"
	"github.com/ishvinder-singh/truerail/internal/recon"
	"github.com/ishvinder-singh/truerail/internal/routing"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

const (
	maxBodyBytes       = 64 << 10
	maxSettlementBytes = 10 << 20
	readyTimeout       = 2 * time.Second

	adminPrefix           = "/v1/admin/"
	settlementsPath       = adminPrefix + "settlements"
	providerWebhookPrefix = "/v1/provider-webhooks/"
)

type Server struct {
	Pool      *pgxpool.Pool
	Payments  *payment.Service
	Merchants *merchant.Service
	Router    *routing.Router
	Limiter   *ratelimit.Limiter
	Webhooks  *webhook.Service
	Recon     *recon.Service
	// ProviderSecrets sign inbound webhooks, by provider name.
	ProviderSecrets map[string]string
	Log             *slog.Logger
}

var _ api.ServerInterface = (*Server)(nil)

func (s *Server) Handler() http.Handler {
	v1 := http.NewServeMux()
	api.HandlerWithOptions(s, api.StdHTTPServerOptions{BaseRouter: v1, ErrorHandlerFunc: s.badParameter})

	mux := http.NewServeMux()
	mux.Handle("/v1/", s.authenticate(s.limit(problemsForUnmatched(s, v1))))
	// Providers prove themselves with a signature instead of an API key.
	mux.Handle(providerWebhookPrefix, problemsForUnmatched(s, v1))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(openapi.Document)
	})
	mux.Handle("GET /docs/", v5emb.New("Truerail API", "/openapi.yaml", "/docs/"))
	mux.Handle("GET /docs", http.RedirectHandler("/docs/", http.StatusMovedPermanently))
	return otelhttp.NewHandler(s.observe(s.recover(limitBody(problemsForUnmatched(s, mux)))), "request",
		// Merchants cannot attach requests to a trace or turn tracing off.
		otelhttp.WithPublicEndpointFn(func(*http.Request) bool { return true }),
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" && r.URL.Path != "/readyz" }))
}

func limitBody(next http.Handler) http.Handler {
	normal, settlement := http.MaxBytesHandler(next, maxBodyBytes), http.MaxBytesHandler(next, maxSettlementBytes)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == settlementsPath {
			settlement.ServeHTTP(w, r)
			return
		}
		normal.ServeHTTP(w, r)
	})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()
	if err := s.Pool.Ping(ctx); err != nil {
		s.problem(w, r, http.StatusServiceUnavailable, "unavailable", "the database is unreachable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type contextKey int

const (
	identityKey contextKey = iota
	routeKey
)

func identityOf(ctx context.Context) merchant.Identity {
	identity, _ := ctx.Value(identityKey).(merchant.Identity)
	return identity
}

func merchantID(r *http.Request) uuid.UUID { return identityOf(r.Context()).MerchantID }

func (s *Server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			s.unauthorized(w, r)
			return
		}
		identity, err := s.Merchants.Authenticate(r.Context(), key)
		switch {
		case errors.Is(err, merchant.ErrUnauthorized):
			s.unauthorized(w, r)
			return
		case errors.Is(err, merchant.ErrSuspended):
			s.problem(w, r, http.StatusForbidden, "merchant_suspended", err.Error())
			return
		case err != nil:
			s.fail(w, r, err)
			return
		}
		if isAdminPath := strings.HasPrefix(r.URL.Path, adminPrefix); isAdminPath != (identity.Role == merchant.RoleAdmin) {
			s.problem(w, r, http.StatusForbidden, "wrong_key_role", "admin keys work only under "+adminPrefix+", merchant keys only elsewhere")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityKey, identity)))
	})
}

func (s *Server) unauthorized(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	s.problem(w, r, http.StatusUnauthorized, "unauthorized", "send a valid API key as a bearer token")
}

// limit lets requests through if Redis fails. Rejecting every payment would do more
// harm than a short time without limits.
func (s *Server) limit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wait, err := s.Limiter.Take(r.Context(), identityOf(r.Context()).KeyID.String())
		if err != nil {
			s.Log.WarnContext(r.Context(), "rate limiter unavailable", "error", err)
		}
		if wait > 0 {
			setRetryAfter(w, wait)
			s.problem(w, r, http.StatusTooManyRequests, "rate_limited", "too many requests")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { //nolint:contextcheck // The handler already has the request context.
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler { //nolint:errorlint // net/http compares this value directly too.
					panic(v)
				}
				s.Log.ErrorContext(r.Context(), "handler panicked", "panic", v, "path", r.URL.Path)
				s.problem(w, r, http.StatusInternalServerError, "internal", "")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		id := uuid.New().String()
		w.Header().Set("X-Request-Id", id)
		recorder := &statusRecorder{ResponseWriter: w}
		route := "unmatched"
		next.ServeHTTP(recorder, r.WithContext(context.WithValue(r.Context(), routeKey, &route)))
		took := time.Since(started)
		trace.SpanFromContext(r.Context()).SetName(route)
		telemetry.HTTPRequests.WithLabelValues(route, strconv.Itoa(recorder.status)).Observe(took.Seconds())
		s.Log.InfoContext(r.Context(), "request", "id", id, "method", r.Method, "path", r.URL.Path,
			"status", recorder.status, "duration_ms", took.Milliseconds())
	})
}

type headerOnly struct {
	header http.Header
	status int
}

func (w *headerOnly) Header() http.Header         { return w.header }
func (w *headerOnly) Write(b []byte) (int, error) { return len(b), nil }
func (w *headerOnly) WriteHeader(status int)      { w.status = status }

// problemsForUnmatched replaces the plain-text 404 and 405 responses of mux.
func problemsForUnmatched(s *Server, mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler, pattern := mux.Handler(r)
		if pattern != "" {
			// An inner mux overwrites the route of the outer one.
			if route, ok := r.Context().Value(routeKey).(*string); ok {
				*route = pattern
			}
			mux.ServeHTTP(w, r)
			return
		}
		unmatched := &headerOnly{header: http.Header{}}
		handler.ServeHTTP(unmatched, r)
		if unmatched.status == http.StatusMethodNotAllowed {
			w.Header().Set("Allow", unmatched.header.Get("Allow"))
			s.problem(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "")
			return
		}
		s.problem(w, r, http.StatusNotFound, "not_found", "no such endpoint")
	})
}

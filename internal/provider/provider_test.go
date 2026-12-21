package provider_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

const (
	apiKey    = "secret"
	timeout   = 1200 * time.Millisecond
	lateDelay = 2800 * time.Millisecond
)

type fixture struct {
	providers map[string]provider.Provider
	sim       *pspsim.Server
	records   *pgxpool.Pool
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	pool := testkit.NewEmptyDatabase(t)
	sim, err := pspsim.New(t.Context(), pool, pspsim.Config{
		APIKey: apiKey, HangFor: 20 * time.Second, LateDelay: lateDelay,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(sim.Handler())
	t.Cleanup(func() {
		server.Close()
		sim.Wait()
	})
	config := provider.Config{BaseURL: server.URL, APIKey: apiKey, Timeout: timeout}
	return fixture{
		providers: map[string]provider.Provider{
			"alpha": provider.NewAlpha(config),
			"bravo": provider.NewBravo(config, time.Second),
		},
		sim: sim, records: pool,
	}
}

func (f fixture) charges(t *testing.T, reference uuid.UUID) int {
	t.Helper()
	var count int
	if err := f.records.QueryRow(t.Context(), "SELECT count(*) FROM charges WHERE reference = $1", reference).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func authorization(token string) provider.Request {
	return provider.Request{
		Reference: uuid.New(), Kind: provider.Authorize, Amount: 1_000, Currency: money.EUR, Token: token,
	}
}

func followUp(kind provider.Kind, target string, amount int64) provider.Request {
	return provider.Request{
		Reference: uuid.New(), Kind: kind, TargetTransactionID: target, Amount: amount, Currency: money.EUR,
	}
}

func execute(t *testing.T, p provider.Provider, r provider.Request, want provider.Outcome) provider.Result {
	t.Helper()
	result := p.Execute(t.Context(), r)
	if result.Outcome != want {
		t.Fatalf("%s %s = %+v, want %s", p.Name(), r.Kind, result, want)
	}
	return result
}

func TestLifecycle(t *testing.T) {
	f := newFixture(t)
	for name, p := range f.providers {
		t.Run(name, func(t *testing.T) {
			auth := execute(t, p, authorization("tok_ok"), provider.Approved)
			execute(t, p, followUp(provider.Refund, auth.TransactionID, 100), provider.Rejected)
			capture := followUp(provider.Capture, auth.TransactionID, 800)
			first := execute(t, p, capture, provider.Approved)
			if again := execute(t, p, capture, provider.Approved); again.TransactionID != first.TransactionID {
				t.Errorf("resent capture returned %s, want %s", again.TransactionID, first.TransactionID)
			}
			execute(t, p, followUp(provider.Capture, auth.TransactionID, 100), provider.Rejected)
			execute(t, p, followUp(provider.Void, auth.TransactionID, 1_000), provider.Rejected)
			execute(t, p, followUp(provider.Refund, auth.TransactionID, 800), provider.Approved)
			execute(t, p, followUp(provider.Refund, auth.TransactionID, 1), provider.Rejected)

			held := execute(t, p, authorization("tok_ok"), provider.Approved)
			void := followUp(provider.Void, held.TransactionID, 1_000)
			execute(t, p, void, provider.Approved)
			execute(t, p, void, provider.Approved)
			execute(t, p, followUp(provider.Capture, held.TransactionID, 100), provider.Rejected)
		})
	}
}

func TestFaultClassification(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		fault       string
		want        provider.Outcome
		wantCharges int
	}{
		{"timeout_done", provider.Unknown, 1},
		{"timeout_lost", provider.Unknown, 0},
		{"error_done", provider.Unknown, 1},
		{"error_lost", provider.Unknown, 0},
		{"garbled_done", provider.Unknown, 1},
		{"rejected", provider.Rejected, 0},
		{"declined_soft", provider.Declined, 0},
		{"declined_final", provider.Declined, 0},
	}
	for name, p := range f.providers {
		for _, tt := range tests {
			t.Run(name+"/"+tt.fault, func(t *testing.T) {
				t.Parallel()
				r := authorization("tok_" + name + "_authorize_" + tt.fault)
				result := execute(t, p, r, tt.want)
				if final := tt.fault == "declined_final"; result.DeclineIsFinal != final {
					t.Errorf("DeclineIsFinal = %v, want %v", result.DeclineIsFinal, final)
				}
				if got := f.charges(t, r.Reference); got != tt.wantCharges {
					t.Errorf("provider recorded %d charges, want %d", got, tt.wantCharges)
				}
				found, err := p.Lookup(t.Context(), r.Reference)
				switch {
				case tt.wantCharges == 1 && (err != nil || found.Outcome != provider.Approved):
					t.Errorf("lookup = %+v, %v, want approved", found, err)
				case tt.want == provider.Declined && (err != nil || found.Outcome != provider.Declined):
					t.Errorf("lookup = %+v, %v, want declined", found, err)
				case tt.wantCharges == 0 && tt.want != provider.Declined && !errors.Is(err, provider.ErrNotFound):
					t.Errorf("lookup error = %v, want ErrNotFound", err)
				}
			})
		}
	}
}

func TestResendingAnAuthorization(t *testing.T) {
	f := newFixture(t)
	for name, want := range map[string]int{"alpha": 1, "bravo": 2} {
		r := authorization("tok_ok")
		execute(t, f.providers[name], r, provider.Approved)
		execute(t, f.providers[name], r, provider.Approved)
		if got := f.charges(t, r.Reference); got != want {
			t.Errorf("%s recorded %d charges, want %d", name, got, want)
		}
	}
}

func TestLateApproval(t *testing.T) {
	f := newFixture(t)
	for name, p := range f.providers {
		t.Run(name, func(t *testing.T) {
			r := authorization("tok_" + name + "_authorize_late")
			execute(t, p, r, provider.Unknown)
			if _, err := p.Lookup(t.Context(), r.Reference); !errors.Is(err, provider.ErrNotFound) {
				t.Fatalf("lookup before arrival: error = %v, want ErrNotFound", err)
			}
			if p.Capabilities().CancelsReferences {
				if result, err := p.CancelReference(t.Context(), r.Reference); err != nil || result.Outcome != provider.Rejected {
					t.Fatalf("cancel reference = %+v, %v", result, err)
				}
			}
			f.sim.Wait()
			want := 1
			if p.Capabilities().CancelsReferences {
				want = 0
			}
			if got := f.charges(t, r.Reference); got != want {
				t.Errorf("provider recorded %d charges, want %d", got, want)
			}
		})
	}
}

func TestCancelReferenceAfterApproval(t *testing.T) {
	f := newFixture(t)
	r := authorization("tok_alpha_authorize_timeout_done")
	execute(t, f.providers["alpha"], r, provider.Unknown)
	result, err := f.providers["alpha"].CancelReference(t.Context(), r.Reference)
	if err != nil || result.Outcome != provider.Approved {
		t.Errorf("cancel reference = %+v, %v, want the recorded approval", result, err)
	}
	if _, err := f.providers["bravo"].CancelReference(t.Context(), r.Reference); !errors.Is(err, provider.ErrCancelUnsupported) {
		t.Errorf("bravo cancel error = %v, want ErrCancelUnsupported", err)
	}
}

func TestStatusClassification(t *testing.T) {
	var status atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	config := provider.Config{BaseURL: server.URL, Timeout: time.Second}

	for code, want := range map[int]provider.Outcome{
		200: provider.Unknown, 302: provider.Unknown, 400: provider.Rejected, 401: provider.Rejected,
		404: provider.Rejected, 408: provider.Unknown, 409: provider.Unknown, 422: provider.Rejected,
		425: provider.Unknown, 429: provider.NotSent, 500: provider.Unknown, 503: provider.Unknown,
	} {
		status.Store(int64(code))
		for _, p := range []provider.Provider{provider.NewAlpha(config), provider.NewBravo(config, 0)} {
			if got := p.Execute(t.Context(), authorization("tok_ok")); got.Outcome != want {
				t.Errorf("%s: HTTP %d = %s, want %s", p.Name(), code, got.Outcome, want)
			}
		}
	}
}

func TestConnectionFailures(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	refused := provider.NewBravo(provider.Config{BaseURL: closed.URL, Timeout: time.Second}, 0)
	execute(t, refused, authorization("tok_ok"), provider.NotSent)

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if got := refused.Execute(cancelled, authorization("tok_ok")); got.Outcome != provider.NotSent {
		t.Errorf("cancelled before connecting = %s, want %s", got.Outcome, provider.NotSent)
	}
}

// Go's transport resends requests on a reused connection that breaks, if they look
// idempotent. This test breaks the second request and counts what bravo receives.
func TestBravoIsNeverResentByTheTransport(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, sent := r.Header["Idempotency-Key"]; sent {
			t.Error("bravo received an Idempotency-Key header")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	p := provider.NewBravo(provider.Config{BaseURL: server.URL, Timeout: time.Second}, 0)
	execute(t, p, authorization("tok_ok"), provider.Unknown)
	execute(t, p, authorization("tok_ok"), provider.Unknown)
	if got := calls.Load(); got != 2 {
		t.Errorf("bravo received %d requests, want 2", got)
	}
}

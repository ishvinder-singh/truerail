package payment_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

// The simulator ends a hanging call after hangFor, and the client waits longer than that.
// So a busy machine does not turn an ordinary answer into an unknown result. A late
// approval must arrive after bravo's window and before the last follow-up.
const (
	hangFor   = time.Second
	window    = 1200 * time.Millisecond
	lateDelay = 3600 * time.Millisecond
)

func testConfig() payment.Config {
	return payment.Config{
		PaymentTTL: time.Minute, AuthorizationTTL: time.Hour, InlineBudget: 20 * time.Second,
		SendTimeout: hangFor, StaleAfter: 2400 * time.Millisecond,
		RetryBase: 20 * time.Millisecond, RetryMax: 100 * time.Millisecond, ReviewAfter: time.Minute,
		FollowUps: []time.Duration{800 * time.Millisecond, 2400 * time.Millisecond},
	}
}

type fixedRoute []string

func (r fixedRoute) Route(context.Context, dbgen.DBTX, uuid.UUID, int64, money.Currency) ([]string, error) {
	return r, nil
}

type alwaysHealthy struct{}

func (alwaysHealthy) Available(context.Context) func(string) bool {
	return func(string) bool { return true }
}
func (alwaysHealthy) Report(context.Context, string, bool) {}

// onlyHealthy names the providers that may get new payments.
type onlyHealthy []string

func (h onlyHealthy) Available(context.Context) func(string) bool {
	return func(name string) bool { return slices.Contains(h, name) }
}
func (onlyHealthy) Report(context.Context, string, bool) {}

type fixture struct {
	db        testkit.Database
	simulator *pgxpool.Pool
	sim       *pspsim.Server
	providers []provider.Provider
	merchant  uuid.UUID
	service   *payment.Service
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func newFixture(t *testing.T) *fixture {
	t.Helper()
	return newFixtureWithDelay(t, lateDelay)
}

func newFixtureWithDelay(t *testing.T, lateDelay time.Duration) *fixture {
	t.Helper()
	f := &fixture{db: testkit.NewDatabase(t), simulator: testkit.NewEmptyDatabase(t), merchant: uuid.New()}
	var err error
	f.sim, err = pspsim.New(t.Context(), f.simulator, pspsim.Config{APIKey: "secret", HangFor: hangFor, LateDelay: lateDelay}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewUnstartedServer(f.sim.Handler())
	// When a reused connection drops, Go resends a request that has an Idempotency-Key.
	server.Config.SetKeepAlivesEnabled(false)
	server.Start()
	t.Cleanup(func() {
		server.Close()
		f.sim.Wait()
	})
	config := provider.Config{BaseURL: server.URL, APIKey: "secret", Timeout: 15 * time.Second}
	f.providers = []provider.Provider{provider.NewAlpha(config), provider.NewBravo(config, window)}
	if _, err := f.db.App.Exec(t.Context(), `INSERT INTO merchants (id, name) VALUES ($1, 'test')`, f.merchant); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.App.Exec(t.Context(),
		`INSERT INTO merchant_currencies (merchant_id, currency, fee_bps, fee_fixed, negative_balance_limit)
		 VALUES ($1, 'EUR', 270, 30, 1000)`, f.merchant); err != nil {
		t.Fatal(err)
	}
	f.service = f.newService(f.providers, "alpha", "bravo")
	return f
}

func (f *fixture) newService(providers []provider.Provider, route ...string) *payment.Service {
	return payment.NewService(f.db.App, providers, fixedRoute(route), alwaysHealthy{}, testConfig(), quiet)
}

func (f *fixture) request() idempotency.Request {
	return idempotency.NewRequest(f.merchant, uuid.New().String(), "POST", "/", nil)
}

func params(token, captureMethod string) payment.CreateParams {
	return payment.CreateParams{
		Amount: 10_000, Currency: money.EUR, CaptureMethod: captureMethod, Token: token, Metadata: []byte("{}"),
	}
}

func (f *fixture) create(t *testing.T, token, captureMethod string) dbgen.Payment {
	t.Helper()
	p, err := f.service.Create(t.Context(), f.request(), params(token, captureMethod))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// settle runs the worker until no operation is scheduled.
func (f *fixture) settle(t *testing.T) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(15 * time.Millisecond) {
		if _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); err != nil {
			t.Fatal(err)
		}
		var scheduled int
		if err := f.db.App.QueryRow(t.Context(),
			"SELECT count(*) FROM provider_operations WHERE next_run_at IS NOT NULL").Scan(&scheduled); err != nil {
			t.Fatal(err)
		}
		if scheduled == 0 {
			return
		}
	}
	t.Fatal("operations are still scheduled after a minute")
}

func (f *fixture) checkBooks(t *testing.T) {
	t.Helper()
	f.sim.Wait()
	problems, err := testkit.CompareBooks(t.Context(), f.db.App, f.simulator)
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range problems {
		t.Error(problem)
	}
}

func (f *fixture) get(t *testing.T, id uuid.UUID) dbgen.Payment {
	t.Helper()
	p, err := f.service.Get(t.Context(), f.merchant, id)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func wantPayment(t *testing.T, p dbgen.Payment, status, provider, failure string) {
	t.Helper()
	gotProvider, gotFailure := "", ""
	if p.Provider != nil {
		gotProvider = *p.Provider
	}
	if p.FailureCode != nil {
		gotFailure = *p.FailureCode
	}
	if p.Status != status || gotProvider != provider || gotFailure != failure {
		t.Errorf("payment = %s at %q with failure %q, want %s at %q with failure %q",
			p.Status, gotProvider, gotFailure, status, provider, failure)
	}
}

func TestCreate(t *testing.T) {
	tests := []struct {
		token string
		// immediate is the status in the response, before any recovery.
		immediate string
		final     string
		provider  string
		failure   string
	}{
		{"tok_ok", "captured", "captured", "alpha", ""},
		{"tok_any_authorize_declined_final", "failed", "failed", "", "insufficient_funds"},
		{"tok_any_authorize_declined_soft", "failed", "failed", "", "issuer_unavailable"},
		{"tok_any_authorize_rejected", "failed", "failed", "", "provider_error"},
		{"tok_alpha_authorize_declined_soft", "captured", "captured", "bravo", ""},
		{"tok_alpha_authorize_rejected", "captured", "captured", "bravo", ""},
		{"tok_alpha_authorize_timeout_done", "processing", "captured", "alpha", ""},
		{"tok_alpha_authorize_timeout_lost", "processing", "captured", "bravo", ""},
		{"tok_alpha_authorize_error_done", "processing", "captured", "alpha", ""},
		{"tok_alpha_authorize_error_lost", "processing", "captured", "bravo", ""},
		{"tok_alpha_authorize_garbled_done", "processing", "captured", "alpha", ""},
		{"tok_alpha_authorize_late", "processing", "captured", "bravo", ""},
		{"tok_bravo_authorize_timeout_done", "processing", "captured", "bravo", ""},
		{"tok_bravo_authorize_timeout_lost", "processing", "failed", "", "provider_error"},
		{"tok_bravo_authorize_late", "processing", "failed", "", "provider_error"},
		{"tok_any_capture_timeout_done", "capture_pending", "captured", "alpha", ""},
		{"tok_any_capture_timeout_lost", "capture_pending", "captured", "alpha", ""},
		{"tok_any_capture_error_lost", "capture_pending", "captured", "alpha", ""},
		{"tok_bravo_capture_timeout_done", "capture_pending", "captured", "bravo", ""},
		{"tok_bravo_capture_late", "capture_pending", "captured", "bravo", ""},
		{"tok_any_capture_rejected", "failed", "failed", "alpha", "capture_rejected"},
		{"tok_any_capture_declined_final", "failed", "failed", "alpha", "capture_rejected"},
	}
	for _, tt := range tests {
		t.Run(tt.token, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			p := f.create(t, tt.token, payment.CaptureAutomatic)
			if p.Status != tt.immediate {
				t.Errorf("immediate status = %s, want %s", p.Status, tt.immediate)
			}
			f.settle(t)
			p = f.get(t, p.ID)
			wantPayment(t, p, tt.final, tt.provider, tt.failure)
			if tt.final == "captured" && (p.AmountCaptured != 10_000 || p.Fee != 300) {
				t.Errorf("captured %d with fee %d, want 10000 with fee 300", p.AmountCaptured, p.Fee)
			}
			f.checkBooks(t)
		})
	}
}

// An approval that arrives inside bravo's acceptance window must be kept, even though
// earlier lookups found nothing.
func TestApprovalInsideAcceptanceWindow(t *testing.T) {
	f := newFixtureWithDelay(t, 1600*time.Millisecond)
	p := f.create(t, "tok_bravo_authorize_late", payment.CaptureAutomatic)
	wantPayment(t, p, payment.StatusProcessing, "", "")
	f.settle(t)
	wantPayment(t, f.get(t, p.ID), payment.StatusCaptured, "bravo", "")
	f.checkBooks(t)
}

func TestManualCaptureAndCancel(t *testing.T) {
	f := newFixture(t)

	partial := f.create(t, "tok_ok", payment.CaptureManual)
	wantPayment(t, partial, payment.StatusAuthorized, "alpha", "")
	if _, err := f.service.Capture(t.Context(), f.request(), partial.ID, new(int64(10_001))); !errors.Is(err, payment.ErrAmountTooLarge) {
		t.Errorf("capture above the authorization: error = %v", err)
	}
	partial, err := f.service.Capture(t.Context(), f.request(), partial.ID, new(int64(4_000)))
	if err != nil {
		t.Fatal(err)
	}
	wantPayment(t, partial, payment.StatusCaptured, "alpha", "")
	if partial.AmountCaptured != 4_000 {
		t.Errorf("captured %d, want 4000", partial.AmountCaptured)
	}
	if _, err := f.service.Capture(t.Context(), f.request(), partial.ID, nil); !errors.Is(err, payment.ErrInvalidState) {
		t.Errorf("second capture: error = %v, want ErrInvalidState", err)
	}
	if _, err := f.service.Cancel(t.Context(), f.request(), partial.ID); !errors.Is(err, payment.ErrInvalidState) {
		t.Errorf("cancel after capture: error = %v, want ErrInvalidState", err)
	}

	for _, token := range []string{"tok_ok", "tok_any_void_timeout_done", "tok_any_void_timeout_lost", "tok_any_void_rejected"} {
		p := f.create(t, token, payment.CaptureManual)
		if _, err := f.service.Cancel(t.Context(), f.request(), p.ID); err != nil {
			t.Fatal(err)
		}
		f.settle(t)
		wantPayment(t, f.get(t, p.ID), payment.StatusCancelled, "alpha", "")
	}
	f.checkBooks(t)
}

func TestCancelWhileOutcomeIsUnknown(t *testing.T) {
	for token, wantProvider := range map[string]string{
		"tok_alpha_authorize_timeout_done": "alpha",
		"tok_alpha_authorize_timeout_lost": "",
	} {
		t.Run(token, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			p := f.create(t, token, payment.CaptureAutomatic)
			p, err := f.service.Cancel(t.Context(), f.request(), p.ID)
			if err != nil {
				t.Fatal(err)
			}
			wantPayment(t, p, payment.StatusProcessing, "", "")
			f.settle(t)
			wantPayment(t, f.get(t, p.ID), payment.StatusCancelled, wantProvider, "")
			f.checkBooks(t)
		})
	}
}

func TestExpiredAuthorizationIsVoided(t *testing.T) {
	f := newFixture(t)
	p := f.create(t, "tok_ok", payment.CaptureManual)
	if n, err := f.service.VoidExpiredAuthorizations(t.Context(), 10); err != nil || n != 0 {
		t.Fatalf("voided %d authorizations that had not expired, error %v", n, err)
	}
	if _, err := f.db.App.Exec(t.Context(), "UPDATE payments SET authorization_expires_at = now()"); err != nil {
		t.Fatal(err)
	}
	if n, err := f.service.VoidExpiredAuthorizations(t.Context(), 10); err != nil || n != 1 {
		t.Fatalf("voided %d authorizations, error %v, want 1", n, err)
	}
	f.settle(t)
	wantPayment(t, f.get(t, p.ID), payment.StatusCancelled, "alpha", "")
	f.checkBooks(t)
}

func TestOneFailureDoesNotKeepOtherAuthorizations(t *testing.T) {
	f := newFixture(t)
	broken := f.create(t, "tok_ok", payment.CaptureManual)
	healthy := f.create(t, "tok_ok", payment.CaptureManual)
	if _, err := f.db.App.Exec(t.Context(), "UPDATE payments SET authorization_expires_at = created_at"); err != nil {
		t.Fatal(err)
	}
	owner, err := pgx.Connect(t.Context(), f.db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Close(t.Context()) }()
	if _, err := owner.Exec(t.Context(), `
		CREATE FUNCTION fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'broken payment'; END $$;
		CREATE TRIGGER fail BEFORE UPDATE ON payments FOR EACH ROW WHEN (OLD.id = '`+broken.ID.String()+`') EXECUTE FUNCTION fail()`); err != nil {
		t.Fatal(err)
	}

	n, err := f.service.VoidExpiredAuthorizations(t.Context(), 10)
	if err == nil || !strings.Contains(err.Error(), "broken payment") || n != 1 {
		t.Errorf("voided %d authorizations, error %v, want 1 and the error of the broken payment", n, err)
	}
	f.settle(t)
	wantPayment(t, f.get(t, healthy.ID), payment.StatusCancelled, "alpha", "")
	wantPayment(t, f.get(t, broken.ID), payment.StatusAuthorized, "alpha", "")
}

func TestRefunds(t *testing.T) {
	tests := []struct {
		token     string
		immediate string
		final     string
	}{
		{"tok_ok", payment.RefundSucceeded, payment.RefundSucceeded},
		{"tok_alpha_refund_timeout_done", payment.RefundPending, payment.RefundSucceeded},
		{"tok_alpha_refund_timeout_lost", payment.RefundPending, payment.RefundSucceeded},
		{"tok_bravo_refund_timeout_done", payment.RefundPending, payment.RefundSucceeded},
		{"tok_any_refund_rejected", payment.RefundFailed, payment.RefundFailed},
		{"tok_any_refund_declined_final", payment.RefundFailed, payment.RefundFailed},
	}
	for _, tt := range tests {
		t.Run(tt.token, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			p := f.create(t, tt.token, payment.CaptureAutomatic)
			wantPayment(t, p, payment.StatusCaptured, *p.Provider, "")
			refund, err := f.service.Refund(t.Context(), f.request(), p.ID, new(int64(2_500)))
			if err != nil {
				t.Fatal(err)
			}
			if refund.Status != tt.immediate {
				t.Errorf("immediate status = %s, want %s", refund.Status, tt.immediate)
			}
			f.settle(t)
			if refund, err = f.service.GetRefund(t.Context(), f.merchant, refund.ID); err != nil || refund.Status != tt.final {
				t.Errorf("final refund = %+v, %v, want %s", refund, err, tt.final)
			}
			payable, err := ledger.Balance(t.Context(), f.db.App, ledger.MerchantPayable(f.merchant, money.EUR))
			if err != nil {
				t.Fatal(err)
			}
			want := int64(9_700)
			if tt.final == payment.RefundSucceeded {
				want -= 2_500
			}
			if payable != want {
				t.Errorf("merchant balance = %d, want %d", payable, want)
			}
			f.checkBooks(t)
		})
	}
}

// A lost refund at bravo cannot be repeated or disproved, so it must stay pending.
func TestLostRefundAtBravoStaysPending(t *testing.T) {
	f := newFixture(t)
	p := f.create(t, "tok_bravo_refund_timeout_lost", payment.CaptureAutomatic)
	refund, err := f.service.Refund(t.Context(), f.request(), p.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 10)); err != nil {
			t.Fatal(err)
		}
	}
	if refund, err = f.service.GetRefund(t.Context(), f.merchant, refund.ID); err != nil || refund.Status != payment.RefundPending {
		t.Errorf("refund = %+v, %v, want pending", refund, err)
	}
	var calls int
	if err := f.simulator.QueryRow(t.Context(), "SELECT count FROM calls ORDER BY count DESC LIMIT 1").Scan(&calls); err != nil || calls != 1 {
		t.Errorf("most calls for one reference = %d, %v, want 1", calls, err)
	}
}

func TestRefundLimits(t *testing.T) {
	f := newFixture(t)
	p := f.create(t, "tok_ok", payment.CaptureAutomatic)

	var wg sync.WaitGroup
	var succeeded atomic.Int64
	for range 15 {
		wg.Go(func() {
			_, err := f.service.Refund(t.Context(), f.request(), p.ID, new(int64(1_000)))
			switch {
			case err == nil:
				succeeded.Add(1)
			case !errors.Is(err, payment.ErrAmountTooLarge):
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()
	if got := succeeded.Load(); got != 10 {
		t.Errorf("%d refunds of 1000 succeeded on a payment of 10000, want 10", got)
	}
	f.settle(t)
	if p = f.get(t, p.ID); p.AmountRefunded != 10_000 || p.AmountRefundPending != 0 {
		t.Errorf("refunded %d with %d pending, want 10000 with 0", p.AmountRefunded, p.AmountRefundPending)
	}
	if _, err := f.service.Refund(t.Context(), f.request(), p.ID, nil); !errors.Is(err, payment.ErrAmountTooLarge) {
		t.Errorf("refund of nothing: error = %v, want ErrAmountTooLarge", err)
	}

	authorized := f.create(t, "tok_ok", payment.CaptureManual)
	if _, err := f.service.Refund(t.Context(), f.request(), authorized.ID, nil); !errors.Is(err, payment.ErrInvalidState) {
		t.Errorf("refund before capture: error = %v, want ErrInvalidState", err)
	}
	f.checkBooks(t)
}

func TestRefundBelowNegativeLimit(t *testing.T) {
	f := newFixture(t)
	if _, err := f.db.App.Exec(t.Context(), "UPDATE merchant_currencies SET negative_balance_limit = 299"); err != nil {
		t.Fatal(err)
	}
	p := f.create(t, "tok_ok", payment.CaptureAutomatic)
	if _, err := f.service.Refund(t.Context(), f.request(), p.ID, nil); !errors.Is(err, ledger.ErrInsufficientBalance) {
		t.Errorf("error = %v, want ErrInsufficientBalance", err)
	}
	if p = f.get(t, p.ID); p.AmountRefundPending != 0 {
		t.Errorf("rejected refund left %d pending", p.AmountRefundPending)
	}
	f.checkBooks(t)
}

func TestIdempotentCreate(t *testing.T) {
	f := newFixture(t)
	request := f.request()

	var wg sync.WaitGroup
	var created atomic.Int64
	for range 20 {
		wg.Go(func() {
			_, err := f.service.Create(t.Context(), request, params("tok_ok", payment.CaptureAutomatic))
			switch _, duplicate := errors.AsType[*idempotency.Duplicate](err); {
			case err == nil:
				created.Add(1)
			case !duplicate && !errors.Is(err, idempotency.ErrInProgress):
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()
	if got := created.Load(); got != 1 {
		t.Errorf("%d requests created a payment, want 1", got)
	}

	other := idempotency.NewRequest(f.merchant, request.Key, "POST", "/other", nil)
	if _, err := f.service.Create(t.Context(), other, params("tok_ok", payment.CaptureAutomatic)); !errors.Is(err, idempotency.ErrMismatch) {
		t.Errorf("same key, different request: error = %v, want ErrMismatch", err)
	}
	if _, err := f.db.App.Exec(t.Context(), "UPDATE idempotency_keys SET locked_until = now()"); err != nil {
		t.Fatal(err)
	}
	_, err := f.service.Create(t.Context(), request, params("tok_ok", payment.CaptureAutomatic))
	if d, ok := errors.AsType[*idempotency.Duplicate](err); !ok || d.Body != nil {
		t.Errorf("after the lease: error = %v, want a duplicate without a body", err)
	}
	var charges int
	if err := f.simulator.QueryRow(t.Context(), "SELECT count(*) FROM charges").Scan(&charges); err != nil || charges != 1 {
		t.Errorf("provider has %d charges, %v, want 1", charges, err)
	}
	f.checkBooks(t)
}

// crashing panics before or after one provider call. The database is then in the
// state that a killed process would leave.
type crashing struct {
	provider.Provider
	calls  *atomic.Int64
	at     int64
	before bool
}

type crash struct{}

func (c crashing) Execute(ctx context.Context, r provider.Request) provider.Result {
	n := c.calls.Add(1)
	if n == c.at && c.before {
		panic(crash{})
	}
	result := c.Provider.Execute(ctx, r)
	if n == c.at {
		panic(crash{})
	}
	return result
}

func TestCrashRecovery(t *testing.T) {
	flows := map[string]struct {
		token string
		calls int64
		act   func(ctx context.Context, f *fixture, s *payment.Service, id uuid.UUID) error
	}{
		"capture":  {token: "tok_ok", calls: 2},
		"failover": {token: "tok_alpha_authorize_declined_soft", calls: 3},
		"refund": {token: "tok_ok", calls: 1, act: func(ctx context.Context, f *fixture, s *payment.Service, id uuid.UUID) error {
			_, err := s.Refund(ctx, f.request(), id, new(int64(500)))
			return err
		}},
	}
	for name, flow := range flows {
		for at := int64(1); at <= flow.calls; at++ {
			for _, before := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/call %d/before %v", name, at, before), func(t *testing.T) {
					t.Parallel()
					f := newFixture(t)
					var calls atomic.Int64
					var wrapped []provider.Provider
					for _, p := range f.providers {
						wrapped = append(wrapped, crashing{Provider: p, calls: &calls, at: at, before: before})
					}
					unreliable := f.newService(wrapped, "alpha", "bravo")
					var id uuid.UUID
					if flow.act != nil {
						id = f.create(t, flow.token, payment.CaptureAutomatic).ID
					}
					func() {
						defer func() {
							if r := recover(); r != (crash{}) {
								t.Errorf("recovered %v, want a crash", r)
							}
						}()
						var err error
						if flow.act != nil {
							err = flow.act(t.Context(), f, unreliable, id)
						} else {
							_, err = unreliable.Create(t.Context(), f.request(), params(flow.token, payment.CaptureAutomatic))
						}
						t.Errorf("service did not crash, error %v", err)
					}()
					f.settle(t)
					f.checkBooks(t)
				})
			}
		}
	}
}

// lostResponse reports every result as unknown. The provider's webhook arrives at the
// same moment.
type lostResponse struct {
	provider.Provider
	notify func(reference uuid.UUID)
}

func (l lostResponse) Execute(ctx context.Context, r provider.Request) provider.Result {
	l.Provider.Execute(ctx, r)
	l.notify(r.Reference)
	return provider.Result{Outcome: provider.Unknown}
}

func TestWebhookDuringLostResponse(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	config := testConfig()
	// Without the webhook, nothing would happen within the test.
	config.RetryBase, config.RetryMax = time.Hour, time.Hour
	var notified sync.WaitGroup
	alpha := lostResponse{Provider: f.providers[0], notify: func(reference uuid.UUID) {
		notified.Go(func() {
			time.Sleep(rand.N(4 * time.Millisecond))
			if err := f.service.Notify(t.Context(), "alpha", provider.Notification{EventID: reference.String(), Reference: reference}); err != nil {
				t.Error(err)
			}
		})
	}}
	service := payment.NewService(f.db.App, []provider.Provider{alpha}, fixedRoute{"alpha"}, alwaysHealthy{}, config, quiet)
	for range 40 {
		var created sync.WaitGroup
		for range 5 {
			created.Go(func() {
				if _, err := service.Create(t.Context(), f.request(), params("tok_ok", payment.CaptureManual)); err != nil {
					t.Error(err)
				}
			})
		}
		created.Wait()
	}
	notified.Wait()
	if late := f.count(t, "SELECT count(*) FROM provider_operations WHERE next_run_at > now()"); late != 0 {
		t.Errorf("%d of 200 lookups still wait for a retry although the webhook arrived", late)
	}
}

// webhookDuringLookup answers every lookup with the same result. The provider's webhook
// arrives before that answer does.
type webhookDuringLookup struct {
	provider.Provider
	notify func(reference uuid.UUID)
	result provider.Result
	err    error
}

func (w webhookDuringLookup) Lookup(_ context.Context, reference uuid.UUID) (provider.Result, error) {
	w.notify(reference)
	return w.result, w.err
}

func TestWebhookDuringLookupCausesAnother(t *testing.T) {
	for name, tt := range map[string]struct {
		state  string
		result provider.Result
		err    error
	}{
		"no answer":                 {state: "unknown", err: errors.New("unavailable")},
		"failed, still not found":   {state: "failed", err: provider.ErrNotFound},
		"declined, the same answer": {state: "declined", result: provider.Result{Outcome: provider.Declined}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			p := f.create(t, "tok_alpha_authorize_error_done", payment.CaptureManual)
			operation := f.authorization(t, p.ID)
			f.exec(t, "UPDATE provider_operations SET state = $1, follow_ups_left = 1, next_run_at = now()", tt.state)
			config := testConfig()
			config.RetryBase, config.RetryMax = time.Hour, time.Hour
			alpha := webhookDuringLookup{Provider: f.providers[0], result: tt.result, err: tt.err, notify: func(reference uuid.UUID) {
				if err := f.service.Notify(t.Context(), "alpha", provider.Notification{EventID: "event", Reference: reference}); err != nil {
					t.Error(err)
				}
			}}
			worker := payment.NewService(f.db.App, []provider.Provider{alpha}, fixedRoute{"alpha"}, alwaysHealthy{}, config, quiet)
			if n, err := testkit.RunJobs(worker.ClaimDue(t.Context(), 10)); n != 1 || err != nil {
				t.Fatalf("ran %d lookups, %v, want 1", n, err)
			}
			if n := f.count(t, "SELECT count(*) FROM provider_operations WHERE id = $1 AND next_run_at <= now()", operation); n != 1 {
				t.Error("the webhook causes no new lookup")
			}
		})
	}
}

func TestRepeatedWebhookCausesAnotherLookup(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	p := f.create(t, "tok_alpha_authorize_error_done", payment.CaptureManual)
	n := provider.Notification{EventID: "event", Reference: f.authorization(t, p.ID)}
	for i := range 2 {
		f.exec(t, "UPDATE provider_operations SET next_run_at = now() + interval '1 hour'")
		if err := f.service.Notify(t.Context(), "alpha", n); err != nil {
			t.Fatal(err)
		}
		if due := f.count(t, "SELECT count(*) FROM provider_operations WHERE next_run_at <= now()"); due != 1 {
			t.Errorf("webhook %d causes no lookup", i+1)
		}
	}
}

func TestFailoverSkipsUnhealthyProvider(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	service := payment.NewService(f.db.App, f.providers, fixedRoute{"alpha", "bravo"}, onlyHealthy{"alpha"}, testConfig(), quiet)
	p, err := service.Create(t.Context(), f.request(), params("tok_alpha_authorize_declined_soft", payment.CaptureManual))
	if err != nil {
		t.Fatal(err)
	}
	wantPayment(t, p, payment.StatusFailed, "", "issuer_unavailable")
}

func TestResultSeesWhatChangedWhileItWaited(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	p := f.create(t, "tok_alpha_authorize_error_lost", payment.CaptureManual)
	operation := f.authorization(t, p.ID)
	tx, err := f.db.App.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(t.Context(), "SELECT FROM payments WHERE id = $1 FOR UPDATE", p.ID); err != nil {
		t.Fatal(err)
	}
	settled := make(chan error, 1)
	go func() {
		settled <- f.service.Settle(t.Context(), operation, provider.Result{Outcome: provider.Declined, DeclineCode: "do_not_honor"})
	}()
	testkit.Eventually(t, "the result waits for the payment", func() bool {
		return f.count(t, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") == 1
	})
	if _, err := tx.Exec(t.Context(), "UPDATE provider_operations SET state = 'succeeded', provider_transaction_id = 'x', next_run_at = NULL WHERE id = $1", operation); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-settled; err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, "SELECT count(*) FROM provider_operations WHERE state = 'succeeded'"); n != 1 {
		t.Error("the late result replaced the recorded one")
	}
	if n := f.count(t, "SELECT count(*) FROM exceptions WHERE kind = $1", payment.ExceptionContradiction); n != 1 {
		t.Errorf("%d contradictions were raised, want 1", n)
	}
}

func TestRecordedPaymentIsReturnedWithoutWebhookCheck(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	alpha := lostResponse{Provider: f.providers[0], notify: func(uuid.UUID) {}}
	service := payment.NewService(f.db.App, []provider.Provider{alpha}, fixedRoute{"alpha"}, alwaysHealthy{}, testConfig(), quiet)
	checked := false
	f.db.Faults.EachStatement(t, func() func() error {
		r := f.request()
		return func() error {
			_, err := service.Create(t.Context(), r, params("tok_ok", payment.CaptureManual))
			return err
		}
	}, func(_ func() error, statement string, err error) {
		if !strings.Contains(statement, "RunOperationIfNotified") {
			return
		}
		checked = true
		if err != nil {
			t.Errorf("the payment is recorded, but Create failed: %v", err)
		}
	})
	if !checked {
		t.Error("no webhook check ran")
	}
}

func TestContradictionIsRaisedOnce(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	p := f.create(t, "tok_alpha_refund_timeout_done", payment.CaptureAutomatic)
	if _, err := f.service.Refund(t.Context(), f.request(), p.ID, nil); err != nil {
		t.Fatal(err)
	}
	var id uuid.UUID
	if err := f.db.App.QueryRow(t.Context(), "SELECT id FROM provider_operations WHERE kind = 'refund'").Scan(&id); err != nil {
		t.Fatal(err)
	}
	// An admin decides that the refund failed, but the provider made it.
	if err := f.service.Settle(t.Context(), id, provider.Result{Outcome: provider.Rejected}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []string{"e1", "e2"} {
		if err := f.service.Notify(t.Context(), "alpha", provider.Notification{EventID: event, Reference: id}); err != nil {
			t.Fatal(err)
		}
		f.settle(t)
	}
	var kind string
	var count int
	if err := f.db.App.QueryRow(t.Context(), "SELECT min(kind), count(*) FROM exceptions").Scan(&kind, &count); err != nil {
		t.Fatal(err)
	}
	if kind != payment.ExceptionContradiction || count != 1 {
		t.Errorf("%d exceptions of kind %s, want 1 contradiction", count, kind)
	}
}

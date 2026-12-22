package payment_test

import (
	"errors"
	"testing"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

// TestEveryStatementCanFail breaks each SQL statement of each action once. Whatever
// broke, a repeated request and the worker must reach the same result and equal books.
func TestEveryStatementCanFail(t *testing.T) {
	type action = func() error
	for _, tt := range []struct {
		name string
		// start prepares a payment and returns the action that will fail.
		start func(t *testing.T, f *fixture) action
		want  string
		// refunds is the state that every refund must reach.
		refunds string
	}{
		{name: "create", want: payment.StatusCaptured, start: createWith("tok_ok")},
		{name: "create with failover", want: payment.StatusCaptured, start: createWith("tok_alpha_authorize_declined_soft")},
		{name: "failover by the worker", want: payment.StatusCaptured, start: func(t *testing.T, f *fixture) action {
			config := testConfig()
			config.InlineBudget = 0
			service := payment.NewService(f.db.App, f.providers, fixedRoute{"alpha", "bravo"}, alwaysHealthy{}, config, quiet)
			if _, err := service.Create(t.Context(), f.request(), params("tok_alpha_authorize_declined_soft", payment.CaptureAutomatic)); err != nil {
				t.Fatal(err)
			}
			return func() error { _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); return err }
		}},
		{name: "create with declined capture", want: payment.StatusFailed, start: createWith("tok_any_capture_declined_final")},
		{name: "create with unknown result", want: payment.StatusCaptured, start: createWith("tok_alpha_capture_error_done")},
		{name: "capture", want: payment.StatusCaptured, start: func(t *testing.T, f *fixture) action {
			p, r := f.create(t, "tok_ok", payment.CaptureManual), f.request()
			return func() error { _, err := f.service.Capture(t.Context(), r, p.ID, nil); return err }
		}},
		{name: "cancel", want: payment.StatusCancelled, start: func(t *testing.T, f *fixture) action {
			p, r := f.create(t, "tok_ok", payment.CaptureManual), f.request()
			return func() error { _, err := f.service.Cancel(t.Context(), r, p.ID); return err }
		}},
		{name: "refund", want: payment.StatusCaptured, refunds: payment.RefundSucceeded, start: refundOf("tok_ok")},
		{name: "declined refund", want: payment.StatusCaptured, refunds: payment.RefundFailed, start: refundOf("tok_any_refund_declined_final")},
		{name: "resolve by lookup", want: payment.StatusCaptured, start: resolve("tok_alpha_authorize_error_done")},
		{name: "resolve by cancelling", want: payment.StatusCaptured, start: resolve("tok_alpha_authorize_error_lost")},
		{name: "resolve by resending", want: payment.StatusCaptured, start: resolve("tok_alpha_capture_error_lost")},
		{name: "provider webhook", want: payment.StatusCaptured, start: func(t *testing.T, f *fixture) action {
			p := f.create(t, "tok_alpha_authorize_error_done", payment.CaptureAutomatic)
			n := provider.Notification{EventID: p.ID.String(), Reference: f.authorization(t, p.ID)}
			return func() error { return f.service.Notify(t.Context(), "alpha", n) }
		}},
		{name: "expired authorization", want: payment.StatusCancelled, start: func(t *testing.T, f *fixture) action {
			p := f.create(t, "tok_ok", payment.CaptureManual)
			f.exec(t, "UPDATE payments SET authorization_expires_at = now() - interval '1 minute' WHERE id = $1", p.ID)
			return func() error { _, err := f.service.VoidExpiredAuthorizations(t.Context(), 100); return err }
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			payments := 0
			f.db.Faults.EachStatement(t, func() func() error {
				payments++
				return tt.start(t, f)
			}, func(act func() error, statement string, err error) {
				if statement == "" && err != nil {
					t.Fatalf("the action fails without a fault: %v", err)
				}
				f.exec(t, "UPDATE idempotency_keys SET locked_until = now() - interval '1 second' WHERE locked_until > now()")
				err = act()
				if _, replayed := errors.AsType[*idempotency.Duplicate](err); err != nil && !replayed {
					t.Fatalf("the repeated action fails: %v", err)
				}
				f.exec(t, "UPDATE provider_operations SET next_run_at = now() WHERE next_run_at IS NOT NULL")
				f.settle(t)
			})
			if got := f.count(t, "SELECT count(*) FROM payments WHERE status = $1", tt.want); got != payments {
				t.Errorf("%d payments are %s, want %d", got, tt.want, payments)
			}
			if got := f.count(t, "SELECT count(*) FROM payments"); got != payments {
				t.Errorf("%d payments exist, want %d", got, payments)
			}
			if tt.refunds != "" {
				if got := f.count(t, "SELECT count(*) FROM refunds WHERE status = $1", tt.refunds); got != payments {
					t.Errorf("%d refunds are %s, want %d", got, tt.refunds, payments)
				}
			}
			f.checkBooks(t)
		})
	}
}

func createWith(token string) func(*testing.T, *fixture) func() error {
	return func(t *testing.T, f *fixture) func() error {
		r := f.request()
		return func() error {
			_, err := f.service.Create(t.Context(), r, params(token, payment.CaptureAutomatic))
			return err
		}
	}
}

func refundOf(token string) func(*testing.T, *fixture) func() error {
	return func(t *testing.T, f *fixture) func() error {
		p, r := f.create(t, token, payment.CaptureAutomatic), f.request()
		return func() error { _, err := f.service.Refund(t.Context(), r, p.ID, new(int64(500))); return err }
	}
}

func resolve(token string) func(*testing.T, *fixture) func() error {
	return func(t *testing.T, f *fixture) func() error {
		f.create(t, token, payment.CaptureAutomatic)
		f.exec(t, "UPDATE provider_operations SET next_run_at = now() WHERE next_run_at IS NOT NULL")
		return func() error { _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); return err }
	}
}

func (f *fixture) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := f.db.App.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := f.db.App.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) authorization(t *testing.T, payment uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	if err := f.db.App.QueryRow(t.Context(), "SELECT id FROM provider_operations WHERE payment_id = $1 AND kind = 'authorize'", payment).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

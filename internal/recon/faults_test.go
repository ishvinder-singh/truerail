package recon_test

import (
	"testing"

	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/recon"
)

type step = func() error

// TestEveryStatementCanFail breaks each SQL statement of each step once. The books must
// be right at once, and the repeated step must finish the work.
func TestEveryStatementCanFail(t *testing.T) {
	process := func(t *testing.T, f *fixture) step {
		return func() error {
			for {
				if n, err := f.recon.ProcessPending(t.Context(), 20); n == 0 || err != nil {
					return err
				}
			}
		}
	}
	load := func(t *testing.T, f *fixture) {
		t.Helper()
		id, content := f.closeSettlement(t, "alpha")
		if _, err := f.recon.Import(t.Context(), f.admin, "alpha", id, []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	resolve := func(token, kind, action string) func(*testing.T, *fixture) step {
		return func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, token, 1_000)
			load(t, f)
			f.process(t)
			if kind == "missing_at_provider" {
				if _, err := f.recon.FlagMissing(t.Context(), 100); err != nil {
					t.Fatal(err)
				}
			}
			e := f.exceptions(t, "open")[0]
			return func() error {
				return f.recon.Resolve(t.Context(), e.ID, recon.Resolution{Action: action, Note: "x", ResolvedBy: f.admin})
			}
		}
	}
	for _, tt := range []struct {
		name  string
		start func(t *testing.T, f *fixture) step
		// open is how many exceptions each round leaves.
		open int
	}{
		{name: "import", start: func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, "tok_ok", 1_000)
			id, content := f.closeSettlement(t, "alpha")
			return func() error { _, err := f.recon.Import(t.Context(), f.admin, "alpha", id, []byte(content)); return err }
		}},
		{name: "match", start: func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, "tok_ok", 1_000)
			load(t, f)
			return process(t, f)
		}},
		{name: "short payment", open: 1, start: func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, "tok_any_settlement_short", 1_000)
			load(t, f)
			return process(t, f)
		}},
		{name: "settle an unknown capture", start: func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, "tok_alpha_capture_error_done", 1_000)
			load(t, f)
			return process(t, f)
		}},
		{name: "flag missing", open: 1, start: func(t *testing.T, f *fixture) step {
			f.pay(t, f.alpha, "tok_any_settlement_missing", 1_000)
			return func() error { _, err := f.recon.FlagMissing(t.Context(), 100); return err }
		}},
		{name: "write off a short payment", start: resolve("tok_any_settlement_short", "amount_mismatch", recon.ActionWriteOff)},
		{name: "claim a short payment", start: resolve("tok_any_settlement_short", "amount_mismatch", recon.ActionProviderReceivable)},
		{name: "write off a missing payment", start: resolve("tok_any_settlement_missing", "missing_at_provider", recon.ActionWriteOff)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			rounds := 0
			f.faults.EachStatement(t, func() func() error {
				rounds++
				return tt.start(t, f)
			}, func(again func() error, statement string, err error) {
				if (statement == "") != (err == nil) {
					t.Errorf("error = %v after %q failed", err, statement)
				}
				f.check(t)
				if err != nil {
					// A failed COMMIT leaves nothing behind, so the action must work now.
					if err := again(); err != nil {
						t.Errorf("the repeated action fails: %v", err)
					}
				}
				f.process(t)
				f.check(t)
			})
			if open := len(f.exceptions(t, "open")); open != tt.open*rounds {
				t.Errorf("%d exceptions are open after %d rounds, want %d", open, rounds, tt.open*rounds)
			}
			if got, want := f.sum(t, "SELECT count(*) FROM payments WHERE status = $1", payment.StatusCaptured), int64(rounds); got != want {
				t.Errorf("%d payments are captured, want %d", got, want)
			}
			if tt.name == "match" {
				if got := f.balance(t, ledger.ProviderReceivable("alpha", money.EUR)); got != 0 {
					t.Errorf("alpha owes %d, want 0", got)
				}
			}
		})
	}
}

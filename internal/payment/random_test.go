package payment_test

import (
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

// TestRandomActionsInParallel captures, cancels and refunds the same payments from
// several goroutines, while two workers run and providers fail.
func TestRandomActionsInParallel(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	tokens := []string{
		"tok_ok", "tok_ok", "tok_alpha_authorize_declined_soft", "tok_alpha_authorize_error_done", "tok_alpha_authorize_error_lost",
		"tok_alpha_capture_error_done", "tok_alpha_capture_error_lost", "tok_alpha_refund_error_done", "tok_any_refund_declined_final",
		"tok_alpha_void_error_lost", "tok_bravo_capture_error_done", "tok_bravo_void_error_done",
	}
	expected := []error{payment.ErrInvalidState, payment.ErrAmountTooLarge, ledger.ErrInsufficientBalance}
	var succeeded atomic.Int64
	do := func(action func() error) {
		err := action()
		if err == nil {
			succeeded.Add(1)
			return
		}
		for _, e := range expected {
			if errors.Is(err, e) {
				return
			}
		}
		t.Error(err)
	}

	stop := make(chan struct{})
	var workers sync.WaitGroup
	for range 2 {
		workers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 10)); err != nil {
					t.Error(err)
				}
			}
		})
	}
	var payments sync.WaitGroup
	for i := range 60 {
		payments.Go(func() {
			method := []string{payment.CaptureManual, payment.CaptureManual, payment.CaptureAutomatic}[i%3]
			p := f.create(t, tokens[i%len(tokens)], method)
			reference := f.authorization(t, p.ID)
			var actions sync.WaitGroup
			for range 8 {
				actions.Go(func() {
					amount := 1 + rand.Int64N(p.Amount)
					switch rand.IntN(6) {
					case 0:
						do(func() error { _, err := f.service.Capture(t.Context(), f.request(), p.ID, &amount); return err })
					case 1:
						do(func() error { _, err := f.service.Cancel(t.Context(), f.request(), p.ID); return err })
					case 2:
						do(func() error {
							return f.service.Notify(t.Context(), "alpha", provider.Notification{EventID: f.request().Key, Reference: reference})
						})
					default:
						do(func() error { _, err := f.service.Refund(t.Context(), f.request(), p.ID, &amount); return err })
					}
				})
			}
			actions.Wait()
		})
	}
	payments.Wait()
	close(stop)
	workers.Wait()
	f.settle(t)
	f.checkBooks(t)

	for rule, query := range map[string]string{
		"captured twice": `SELECT count(*) FROM (SELECT FROM provider_operations
			WHERE kind = 'capture' AND state = 'succeeded' GROUP BY payment_id HAVING count(*) > 1) x`,
		"captured and cancelled": `SELECT count(*) FROM payments WHERE status = 'cancelled' AND amount_captured > 0`,
		"refunded too much": `SELECT count(*) FROM payments p WHERE amount_captured <
			(SELECT coalesce(sum(amount), 0) FROM refunds r WHERE r.payment_id = p.id AND r.status <> 'failed')`,
	} {
		if n := f.count(t, query); n != 0 {
			t.Errorf("%d payments were %s", n, rule)
		}
	}
	for _, status := range []string{payment.StatusCaptured, payment.StatusCancelled} {
		if f.count(t, "SELECT count(*) FROM payments WHERE status = $1", status) == 0 {
			t.Errorf("no payment is %s, so the test proves too little", status)
		}
	}
	if n := f.count(t, "SELECT count(*) FROM refunds WHERE status = 'succeeded'"); n == 0 {
		t.Error("no refund succeeded, so the test proves too little")
	}
	t.Logf("%d actions succeeded", succeeded.Load())
}

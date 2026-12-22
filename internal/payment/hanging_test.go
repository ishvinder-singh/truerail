package payment_test

import (
	"context"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

type hangingLookup struct{ provider.Provider }

func (hangingLookup) Lookup(ctx context.Context, _ uuid.UUID) (provider.Result, error) {
	<-ctx.Done()
	return provider.Result{}, ctx.Err()
}

func TestHangingProviderDoesNotDelayOthers(t *testing.T) {
	t.Parallel()
	const places = 4
	f := newFixture(t)
	for range 2 * places {
		f.create(t, "tok_alpha_authorize_error_done", payment.CaptureManual)
	}
	f.service = f.newService(f.providers, "bravo")
	p := f.create(t, "tok_bravo_authorize_error_done", payment.CaptureManual)
	f.exec(t, "UPDATE provider_operations SET next_run_at = now() - CASE provider WHEN 'alpha' THEN interval '1 minute' ELSE '0' END")

	service := f.newService([]provider.Provider{hangingLookup{f.providers[0]}, f.providers[1]})
	ctx, stop := context.WithCancel(t.Context())
	var worker sync.WaitGroup
	defer func() {
		stop()
		worker.Wait()
	}()
	worker.Go(func() { app.RunOperations(ctx, quiet, service, places) })
	for deadline := time.Now().Add(10 * time.Second); f.get(t, p.ID).Status != payment.StatusAuthorized; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a payment at bravo is not resolved while alpha hangs")
		}
	}
}

// A job that called a second provider could hang there and keep a place of the first one.
func TestJobLeavesFailoverToTheOtherProvider(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	testkit.NewPayment(t, f.db.App, f.merchant)
	f.exec(t, `UPDATE payments SET payment_token = 'tok_alpha_authorize_declined_soft', route = '{alpha,bravo}',
		expires_at = now() + interval '1 hour'`)
	f.exec(t, `INSERT INTO provider_operations (id, payment_id, kind, provider, amount, currency, state, next_run_at)
		SELECT uuidv7(), id, 'authorize', 'alpha', amount, currency, 'pending', now() FROM payments`)
	if n, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), "alpha", 10)); n != 1 || err != nil {
		t.Fatalf("ran %d jobs, %v, want 1", n, err)
	}
	if n := f.count(t, "SELECT count(*) FROM provider_operations WHERE provider = 'bravo' AND started_at IS NULL"); n != 1 {
		t.Errorf("%d operations wait for bravo's places, want 1", n)
	}
}

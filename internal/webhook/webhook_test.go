package webhook_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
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
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/testkit"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

type received struct {
	header http.Header
	body   []byte
}

type receiver struct {
	*httptest.Server
	mu       sync.Mutex
	requests []received
	status   int
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	r := &receiver{status: http.StatusNoContent}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.requests = append(r.requests, received{header: request.Header, body: body})
		if r.status == http.StatusFound {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(r.status)
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) answer(status int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.status = status
}

func (r *receiver) all() []received {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.requests)
}

type fixture struct {
	pool     *pgxpool.Pool
	ownerURL string
	faults   *testkit.Faults
	service  *webhook.Service
	merchant uuid.UUID
}

func newFixture(t *testing.T, change func(*webhook.Config)) *fixture {
	t.Helper()
	t.Parallel()
	db := testkit.NewDatabase(t)
	pool := db.App
	config := webhook.DefaultConfig()
	config.AllowPrivate = true
	config.RetryDelays = []time.Duration{0, 0}
	if change != nil {
		change(&config)
	}
	cipher, err := webhook.NewCipher(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{
		pool: pool, ownerURL: db.OwnerURL, faults: db.Faults, merchant: testkit.NewMerchant(t, pool),
		service: webhook.NewService(pool, cipher, config, slog.New(slog.NewTextHandler(io.Discard, nil))),
	}
}

func (f *fixture) create(t *testing.T, url string) webhook.NewEndpoint {
	t.Helper()
	endpoint, err := f.service.Create(t.Context(), f.merchant, url)
	if err != nil {
		t.Fatal(err)
	}
	return endpoint
}

const payload = `{"type": "payment.captured", "amount": 1000}`

func (f *fixture) fanOut(t *testing.T, id uuid.UUID) {
	t.Helper()
	if err := pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
		return f.service.FanOut(t.Context(), tx, events.Event{ID: id, MerchantID: f.merchant, Type: "payment.captured", Payload: []byte(payload)})
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) send(t *testing.T, want int) {
	t.Helper()
	if n, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); err != nil || n != want {
		t.Fatalf("claimed %d deliveries, %v, want %d", n, err, want)
	}
}

func (f *fixture) deliveries(t *testing.T) []dbgen.WebhookDelivery {
	t.Helper()
	deliveries, err := f.service.Deliveries(t.Context(), f.merchant, nil, 1000)
	if err != nil {
		t.Fatal(err)
	}
	return deliveries
}

func verify(t *testing.T, secret string, r received) error {
	t.Helper()
	verifier, err := standardwebhooks.NewWebhook(secret)
	if err != nil {
		t.Fatal(err)
	}
	return verifier.Verify(r.body, r.header)
}

func TestDelivery(t *testing.T) {
	f := newFixture(t, nil)
	target, paused := newReceiver(t), newReceiver(t)
	endpoint := f.create(t, target.URL)
	if _, err := f.service.Update(t.Context(), f.merchant, f.create(t, paused.URL).ID, nil, new(false)); err != nil {
		t.Fatal(err)
	}
	event := uuid.NewV7()
	f.fanOut(t, event)
	f.fanOut(t, event)
	f.send(t, 1)
	f.send(t, 0)

	got := target.all()
	if len(got) != 1 || len(paused.all()) != 0 {
		t.Fatalf("the endpoint got %d requests and the disabled one %d, want 1 and 0", len(got), len(paused.all()))
	}
	if string(got[0].body) != payload || got[0].header.Get("Webhook-Id") != event.String() || got[0].header.Get("Content-Type") != "application/json" {
		t.Errorf("request = %s, %v", got[0].body, got[0].header)
	}
	if err := verify(t, endpoint.SigningSecret, got[0]); err != nil {
		t.Errorf("the reference library rejects the signature: %v", err)
	}
	d := f.deliveries(t)[0]
	if d.Status != "delivered" || d.DeliveredAt == nil || d.Attempts != 1 || *d.LastStatusCode != http.StatusNoContent || d.LastError != nil {
		t.Errorf("delivery = %+v", d)
	}
}

func TestRetriesThenReplay(t *testing.T) {
	f := newFixture(t, nil)
	target := newReceiver(t)
	target.answer(http.StatusInternalServerError)
	f.create(t, target.URL)
	f.fanOut(t, uuid.NewV7())
	for attempt := range 3 {
		if attempt == 1 {
			// Following this redirect could lead to a private address.
			target.answer(http.StatusFound)
		}
		f.send(t, 1)
	}
	f.send(t, 0)
	d := f.deliveries(t)[0]
	if d.Status != "exhausted" || d.Attempts != 3 || d.NextAttemptAt != nil || *d.LastStatusCode != http.StatusFound || d.LastError == nil {
		t.Errorf("delivery = %+v, want exhausted after 3 attempts", d)
	}
	if n := len(target.all()); n != 3 {
		t.Errorf("the endpoint got %d requests, want 3", n)
	}

	target.answer(http.StatusOK)
	if _, err := f.service.Replay(t.Context(), f.merchant, d.ID); err != nil {
		t.Fatal(err)
	}
	f.send(t, 1)
	if d := f.deliveries(t)[0]; d.Status != "delivered" || d.LastError != nil {
		t.Errorf("replayed delivery = %+v", d)
	}
}

func TestRetryWaits(t *testing.T) {
	f := newFixture(t, func(c *webhook.Config) { c.RetryDelays = []time.Duration{time.Hour} })
	target := newReceiver(t)
	target.answer(http.StatusTooManyRequests)
	f.create(t, target.URL)
	f.fanOut(t, uuid.NewV7())
	f.send(t, 1)
	f.send(t, 0)
	if wait := time.Until(*f.deliveries(t)[0].NextAttemptAt); wait < 59*time.Minute || wait > time.Hour {
		t.Errorf("next attempt in %v, want 1h", wait)
	}
}

func TestOneMerchantCannotTakeAllPlaces(t *testing.T) {
	const endpoints = 10
	if n := endpoints * webhook.DefaultConfig().EndpointLimit; n >= webhook.Workers {
		t.Errorf("the endpoints of one merchant can take %d of %d places", n, webhook.Workers)
	}
}

func TestDefaultScheduleHasEightAttempts(t *testing.T) {
	if n := len(webhook.DefaultConfig().RetryDelays); n != 7 {
		t.Errorf("%d delays, want 7", n)
	}
}

func TestSecretRotation(t *testing.T) {
	f := newFixture(t, nil)
	target := newReceiver(t)
	endpoint := f.create(t, target.URL)
	rotated, err := f.service.RotateSecret(t.Context(), f.merchant, endpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.fanOut(t, uuid.NewV7())
	f.send(t, 1)
	for name, secret := range map[string]string{"old": endpoint.SigningSecret, "new": rotated.SigningSecret} {
		if err := verify(t, secret, target.all()[0]); err != nil {
			t.Errorf("the %s secret does not verify during the overlap: %v", name, err)
		}
	}
	if _, err := f.pool.Exec(t.Context(), "UPDATE webhook_endpoints SET previous_secret_expires_at = now()"); err != nil {
		t.Fatal(err)
	}
	f.fanOut(t, uuid.NewV7())
	f.send(t, 1)
	last := target.all()[1]
	if err := verify(t, endpoint.SigningSecret, last); err == nil {
		t.Error("the old secret still verifies after the overlap")
	}
	if err := verify(t, rotated.SigningSecret, last); err != nil {
		t.Errorf("the new secret does not verify: %v", err)
	}
}

func TestPrivateAddressesAreBlocked(t *testing.T) {
	f := newFixture(t, func(c *webhook.Config) { c.AllowPrivate = false })
	target := newReceiver(t)
	secure := httptest.NewTLSServer(target.Config.Handler)
	t.Cleanup(secure.Close)
	if _, err := f.service.Create(t.Context(), f.merchant, secure.URL); !errors.Is(err, webhook.ErrInvalidURL) {
		t.Errorf("error = %v, want ErrInvalidURL", err)
	}
	// The name passes the check at creation, but resolves to a loopback address.
	endpoint := f.create(t, strings.Replace(secure.URL, "127.0.0.1", "localhost", 1))
	if _, err := f.service.Update(t.Context(), f.merchant, endpoint.ID, &secure.URL, nil); !errors.Is(err, webhook.ErrInvalidURL) {
		t.Errorf("error = %v, want ErrInvalidURL", err)
	}
	f.fanOut(t, uuid.NewV7())
	f.send(t, 1)
	if n := len(target.all()); n != 0 {
		t.Errorf("a private address got %d requests", n)
	}
	if d := f.deliveries(t)[0]; d.LastError == nil || *d.LastError != "webhook address is not public" {
		t.Errorf("last error = %v", d.LastError)
	}
}

func TestDeliveryIsClaimedOnce(t *testing.T) {
	f := newFixture(t, nil)
	f.create(t, "http://localhost/")
	const deliveries = 500
	for range deliveries {
		f.fanOut(t, uuid.NewV7())
	}
	var claimed atomic.Int64
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for claimed.Load() < deliveries {
				rows, err := dbgen.New(f.pool).ClaimWebhookDeliveries(t.Context(), dbgen.ClaimWebhookDeliveriesParams{
					BatchSize: 5, LeaseSeconds: 60, EndpointLimit: 5,
				})
				if err != nil {
					t.Error(err)
					return
				}
				claimed.Add(int64(len(rows)))
			}
		})
	}
	workers.Wait()
	for _, d := range f.deliveries(t) {
		if d.Attempts != 1 {
			t.Errorf("delivery %s was claimed %d times", d.ID, d.Attempts)
		}
	}
}

// One merchant has as many endpoints as it may have, and all of them hang.
func TestHangingEndpointsDoNotDelayOthers(t *testing.T) {
	const places = 50
	f := newFixture(t, func(c *webhook.Config) { c.EndpointLimit = 4 })
	var hanging []*httptest.Server
	for range 10 {
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			// The server notices that the client left only after it has read the body.
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
		}))
		t.Cleanup(server.Close)
		hanging = append(hanging, server)
		f.create(t, server.URL)
	}
	slow := f.merchant
	for range 10 {
		f.fanOut(t, uuid.New())
	}
	healthy := newReceiver(t)
	f.merchant = testkit.NewMerchant(t, f.pool)
	f.create(t, healthy.URL)
	for range 200 {
		f.fanOut(t, uuid.New())
	}

	ctx, stop := context.WithCancel(t.Context())
	var worker sync.WaitGroup
	defer func() {
		stop()
		for _, server := range hanging {
			server.CloseClientConnections()
		}
		worker.Wait()
	}()
	started := time.Now()
	worker.Go(func() {
		app.Work(ctx, slog.New(slog.DiscardHandler), "webhooks", places, time.Minute, f.service.ClaimDue)
	})
	for len(healthy.all()) < 200 && time.Since(started) < 10*time.Second {
		time.Sleep(10 * time.Millisecond)
	}
	// The hanging requests end after 5 seconds.
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("%d of 200 deliveries took %v while other endpoints hung", len(healthy.all()), took)
	}
	var attempted int
	if err := f.pool.QueryRow(t.Context(), "SELECT count(*) FROM webhook_deliveries WHERE merchant_id = $1 AND attempts > 0", slow).Scan(&attempted); err != nil {
		t.Fatal(err)
	}
	if attempted != 40 {
		t.Errorf("%d requests to hanging endpoints started, want 4 for each of the 10", attempted)
	}
}

func TestLeastBusyEndpointComesFirst(t *testing.T) {
	f := newFixture(t, nil)
	for range 2 {
		f.create(t, "http://localhost/")
	}
	// Both queues have three deliveries, and all of the first queue are older.
	if _, err := f.pool.Exec(t.Context(), `
		INSERT INTO webhook_deliveries (endpoint_id, merchant_id, event_id, event_type, payload, next_attempt_at)
		SELECT e.id, e.merchant_id, uuidv7(), e.queue || '-' || place, '', now() - make_interval(hours => 10 - 3 * e.queue::integer - place)
		FROM (SELECT *, row_number() OVER (ORDER BY id) AS queue FROM webhook_endpoints) e, generate_series(3, 1, -1) place`); err != nil {
		t.Fatal(err)
	}
	// The jobs never run, so each claimed delivery stays in progress.
	for _, step := range []struct {
		limit int32
		want  []string
	}{
		{1, []string{"1-1"}},
		{2, []string{"1-1", "1-2", "2-1"}},
		{1, []string{"1-1", "1-2", "2-1", "2-2"}},
	} {
		if _, err := f.service.ClaimDue(t.Context(), step.limit); err != nil {
			t.Fatal(err)
		}
		var claimed []string
		for _, d := range f.deliveries(t) {
			if d.Attempts > 0 {
				claimed = append(claimed, d.EventType)
			}
		}
		slices.Sort(claimed)
		if !slices.Equal(claimed, step.want) {
			t.Errorf("claimed %v, want %v", claimed, step.want)
		}
	}
}

// A merchant can replay a delivery while it is being sent.
func TestReplayCountsTowardsLimit(t *testing.T) {
	f := newFixture(t, nil)
	f.create(t, "http://localhost/")
	f.fanOut(t, uuid.NewV7())
	delivery := f.deliveries(t)[0].ID
	var jobs []func()
	for range 50 {
		claimed, err := f.service.ClaimDue(t.Context(), 100)
		if err != nil {
			t.Fatal(err)
		}
		jobs = append(jobs, claimed...)
		if _, err := f.service.Replay(t.Context(), f.merchant, delivery); err != nil {
			t.Fatal(err)
		}
	}
	if len(jobs) != 40 {
		t.Errorf("%d requests to one endpoint at once, want 40", len(jobs))
	}
	jobs[0]()
	f.send(t, 1)
}

// PostgreSQL learns that a queue has grown only at the next ANALYZE. Until then, a plan
// that reads the whole queue for one delivery looks cheap to it.
func TestLongQueueIsNotReadWhole(t *testing.T) {
	f := newFixture(t, nil)
	for range 10 {
		f.create(t, "http://localhost/")
	}
	owner, err := pgx.Connect(t.Context(), f.ownerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Close(context.WithoutCancel(t.Context())) }()
	insert := `INSERT INTO webhook_deliveries (endpoint_id, merchant_id, event_id, event_type, payload, status, next_attempt_at)
		SELECT id, merchant_id, uuidv7(), '', '', %s FROM webhook_endpoints, generate_series(1, 2000)`
	for _, sql := range []string{fmt.Sprintf(insert, "'cancelled', NULL"), "ANALYZE", fmt.Sprintf(insert, "'pending', now()")} {
		if _, err := owner.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	rowsRead := func(action func(*dbgen.Queries) error) int {
		t.Helper()
		var before, after int
		if err := pgx.BeginFunc(t.Context(), f.pool, func(tx pgx.Tx) error {
			const counter = "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relname = 'webhook_deliveries'"
			return errors.Join(
				tx.QueryRow(t.Context(), counter).Scan(&before),
				action(dbgen.New(tx)),
				tx.QueryRow(t.Context(), counter).Scan(&after),
			)
		}); err != nil {
			t.Fatal(err)
		}
		return after - before
	}
	var claimed []dbgen.ClaimWebhookDeliveriesRow
	if n := rowsRead(func(q *dbgen.Queries) (err error) {
		claimed, err = q.ClaimWebhookDeliveries(t.Context(), dbgen.ClaimWebhookDeliveriesParams{BatchSize: 400, LeaseSeconds: 60, EndpointLimit: 40})
		return err
	}); len(claimed) != 400 || n > 2000 {
		t.Errorf("claiming %d of 20,000 deliveries read %d rows", len(claimed), n)
	}
	if n := rowsRead(func(q *dbgen.Queries) error {
		return q.RecordWebhookAttempt(t.Context(), dbgen.RecordWebhookAttemptParams{ID: claimed[0].ID, Attempts: 1, Status: "delivered"})
	}); n > 10 {
		t.Errorf("recording one result read %d rows", n)
	}
}

func TestLostDeliveryIsSentAgain(t *testing.T) {
	f := newFixture(t, nil)
	target := newReceiver(t)
	f.create(t, target.URL)
	f.fanOut(t, uuid.NewV7())
	// A worker claims the delivery, then crashes.
	if _, err := dbgen.New(f.pool).ClaimWebhookDeliveries(t.Context(), dbgen.ClaimWebhookDeliveriesParams{BatchSize: 1, LeaseSeconds: 0.2, EndpointLimit: 1}); err != nil {
		t.Fatal(err)
	}
	f.send(t, 0)
	time.Sleep(250 * time.Millisecond)
	f.send(t, 1)
	if d := f.deliveries(t)[0]; d.Status != "delivered" || d.Attempts != 2 {
		t.Errorf("delivery = %+v", d)
	}
}

func TestDisableAndDelete(t *testing.T) {
	f := newFixture(t, nil)
	target := newReceiver(t)
	endpoint := f.create(t, target.URL)
	f.fanOut(t, uuid.NewV7())
	if _, err := f.service.Update(t.Context(), f.merchant, endpoint.ID, nil, new(false)); err != nil {
		t.Fatal(err)
	}
	f.send(t, 0)
	if _, err := f.service.Update(t.Context(), f.merchant, endpoint.ID, nil, new(true)); err != nil {
		t.Fatal(err)
	}
	f.send(t, 1)

	f.fanOut(t, uuid.NewV7())
	if err := f.service.Delete(t.Context(), f.merchant, endpoint.ID); err != nil {
		t.Fatal(err)
	}
	f.fanOut(t, uuid.NewV7())
	f.send(t, 0)
	deliveries := f.deliveries(t)
	if len(deliveries) != 2 || deliveries[0].Status != "cancelled" {
		t.Errorf("deliveries = %+v, want the waiting one cancelled and no new one", deliveries)
	}
	if _, err := f.service.Replay(t.Context(), f.merchant, deliveries[1].ID); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("replay to a deleted endpoint: error = %v, want ErrNotFound", err)
	}
	if err := f.service.Delete(t.Context(), f.merchant, endpoint.ID); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("second deletion: error = %v, want ErrNotFound", err)
	}
	if endpoints, err := f.service.List(t.Context(), f.merchant); err != nil || len(endpoints) != 0 {
		t.Errorf("endpoints = %v, %v, want none", endpoints, err)
	}
}

func TestEndpointLimitHoldsInParallel(t *testing.T) {
	f := newFixture(t, nil)
	var wg sync.WaitGroup
	for range 25 {
		wg.Go(func() {
			if _, err := f.service.Create(t.Context(), f.merchant, "http://localhost/"); err != nil && !errors.Is(err, webhook.ErrTooManyEndpoints) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if endpoints, err := f.service.List(t.Context(), f.merchant); err != nil || len(endpoints) != 10 {
		t.Errorf("%d endpoints, %v, want 10", len(endpoints), err)
	}
}

func TestOtherMerchantsAreIsolated(t *testing.T) {
	f := newFixture(t, nil)
	target := newReceiver(t)
	endpoint := f.create(t, target.URL)
	f.fanOut(t, uuid.NewV7())
	delivery := f.deliveries(t)[0].ID
	stranger := testkit.NewMerchant(t, f.pool)
	_, update := f.service.Update(t.Context(), stranger, endpoint.ID, nil, new(false))
	_, rotate := f.service.RotateSecret(t.Context(), stranger, endpoint.ID)
	_, replay := f.service.Replay(t.Context(), stranger, delivery)
	for name, err := range map[string]error{
		"update": update, "rotate": rotate, "replay": replay, "delete": f.service.Delete(t.Context(), stranger, endpoint.ID),
	} {
		if !errors.Is(err, webhook.ErrNotFound) {
			t.Errorf("%s: error = %v, want ErrNotFound", name, err)
		}
	}
	if deliveries, err := f.service.Deliveries(t.Context(), stranger, nil, 10); err != nil || len(deliveries) != 0 {
		t.Errorf("a stranger sees %d deliveries, %v", len(deliveries), err)
	}
}

func TestDeliverySurvivesEveryFailedStatement(t *testing.T) {
	f := newFixture(t, func(c *webhook.Config) { c.RetryDelays = slices.Repeat([]time.Duration{0}, 7) })
	hooks := newReceiver(t)
	f.create(t, hooks.URL)
	f.faults.EachStatement(t, func() func() error {
		f.fanOut(t, uuid.New())
		return func() error { _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); return err }
	}, func(func() error, string, error) {
		// The lease of a delivery whose result was lost runs out.
		if _, err := f.pool.Exec(t.Context(), "UPDATE webhook_deliveries SET next_attempt_at = now() WHERE status = 'pending'"); err != nil {
			t.Fatal(err)
		}
		if _, err := testkit.RunJobs(f.service.ClaimDue(t.Context(), 100)); err != nil {
			t.Fatal(err)
		}
		for _, d := range f.deliveries(t) {
			if d.Status != "delivered" {
				t.Errorf("delivery is %s after %d attempts, want delivered", d.Status, d.Attempts)
			}
		}
	})
}

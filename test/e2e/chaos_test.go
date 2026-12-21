//go:build e2e

package e2e_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/testkit"
)

const (
	chaosPayments = 10_000
	chaosClients  = 300
	chaosDuration = 60 * time.Second
	chaosProject  = "truerail-chaos"
)

func docker(ctx context.Context, args ...string) error {
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, out)
	}
	return nil
}

// killInTurn gives each service SIGKILL and starts it again, until ctx ends.
func killInTurn(ctx context.Context, t *testing.T) (kills int) {
	services := []string{"worker", "api", "redis", "kafka", "pspsim", "postgres"}
	background := context.WithoutCancel(ctx)
	for {
		container := chaosProject + "-" + services[kills%len(services)] + "-1"
		select {
		case <-ctx.Done():
			return kills
		case <-time.After(3 * time.Second):
		}
		if err := docker(background, "kill", container); err != nil {
			t.Error(err)
		}
		time.Sleep(time.Duration(500+rand.IntN(1500)) * time.Millisecond)
		if err := docker(background, "start", container); err != nil {
			t.Error(err)
		}
		kills++
	}
}

type shop struct {
	key      string
	requests atomic.Int64
}

// ask repeats a request with the same idempotency key until it gets a final answer, as
// a careful merchant would.
func (s *shop) ask(ctx context.Context, path, idempotencyKey, body string) (int, object, error) {
	for {
		s.requests.Add(1)
		status, content, err := send(ctx, "POST", apiURL+path, s.key, idempotencyKey, "application/json", body)
		if ctx.Err() != nil {
			return 0, nil, fmt.Errorf("%s got no final answer, last was %d %s %w", path, status, content, err)
		}
		if err == nil && status < 500 && status != http.StatusConflict && status != http.StatusTooManyRequests {
			var o object
			return status, o, json.Unmarshal(content, &o)
		}
		if err == nil && status == http.StatusConflict && !strings.Contains(string(content), "request_in_progress") {
			var o object
			return status, o, json.Unmarshal(content, &o)
		}
		time.Sleep(time.Duration(100+rand.IntN(400)) * time.Millisecond)
	}
}

// buy makes one payment and sometimes captures, cancels or refunds it. It repeats the
// first request once more to check that the answer names the same payment.
func (s *shop) buy(ctx context.Context) (id string, err error) {
	key, method := uuid.New().String(), "automatic"
	if rand.IntN(5) == 0 {
		method = "manual"
	}
	body := fmt.Sprintf(`{"amount":%d,"currency":"EUR","payment_token":"tok_ok","capture_method":%q}`, 100+rand.IntN(50_000), method)
	status, payment, err := s.ask(ctx, "/v1/payments", key, body)
	if err != nil {
		return "", err
	}
	if status != http.StatusCreated {
		return "", fmt.Errorf("create payment: %d %v", status, payment)
	}
	id = payment["id"].(string)
	path := "/v1/payments/" + id
	switch {
	case method == "manual" && rand.IntN(2) == 0:
		_, _, err = s.ask(ctx, path+"/cancel", uuid.New().String(), "")
	case method == "manual":
		_, _, err = s.ask(ctx, path+"/capture", uuid.New().String(), "")
	case rand.IntN(4) == 0:
		_, _, err = s.ask(ctx, path+"/refunds", uuid.New().String(), fmt.Sprintf(`{"amount":%d}`, 1+rand.IntN(100)))
	}
	if err != nil {
		return "", err
	}
	if rand.IntN(10) == 0 {
		_, again, err := s.ask(ctx, "/v1/payments", key, body)
		if err != nil {
			return "", err
		}
		if again["id"] != id {
			return "", fmt.Errorf("key %s created payments %s and %v", key, id, again["id"])
		}
	}
	return id, nil
}

// TestChaos needs the stack from `make chaos`.
func TestChaos(t *testing.T) {
	app, simulator := connect(t, appDB), connect(t, simulatorDB)
	if n := count(t, simulator, "SELECT count(*) FROM charges"); n != 0 {
		t.Fatalf("the simulator already has %d charges, start from an empty stack", n)
	}
	m := newMerchant(t, "Chaos")
	route(t, m, `["alpha","bravo"]`)
	bravoFirst := newMerchant(t, "Chaos, bravo first")
	route(t, bravoFirst, `["bravo","alpha"]`)
	hooks := newReceiver(t, m)

	setFaults := func(rate float64) {
		request, err := http.NewRequestWithContext(t.Context(), "PUT", simulatorURL+"/sim/fault-rate", strings.NewReader(fmt.Sprintf(`{"rate":%v}`, rate)))
		if err != nil {
			t.Fatal(err)
		}
		waitFor(t, 30*time.Second, fmt.Sprintf("the fault rate is %v", rate), func() bool {
			request.Body, _ = request.GetBody()
			response, err := web.Do(request)
			if err != nil {
				return false
			}
			_ = response.Body.Close()
			return response.StatusCode == http.StatusNoContent
		})
	}
	setFaults(0.15)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	killing, stopKilling := context.WithCancel(ctx)
	var killer sync.WaitGroup
	kills := 0
	killer.Go(func() { kills = killInTurn(killing, t) })

	shops := []*shop{{key: m.key}, {key: bravoFirst.key}}
	started := time.Now()
	jobs := make(chan int)
	var mu sync.Mutex
	ids := make(map[string]bool)
	var failures []error
	var clients sync.WaitGroup
	for range chaosClients {
		clients.Go(func() {
			for i := range jobs {
				id, err := shops[i%2].buy(ctx)
				mu.Lock()
				if err != nil {
					failures = append(failures, err)
				} else if ids[id] {
					failures = append(failures, fmt.Errorf("two orders share payment %s", id))
				}
				ids[id] = true
				mu.Unlock()
			}
		})
	}
	pace := time.NewTicker(chaosDuration / chaosPayments)
	for i := range chaosPayments {
		<-pace.C
		jobs <- i
	}
	close(jobs)
	clients.Wait()
	stopKilling()
	killer.Wait()
	t.Logf("%d payments in %s with %d kills and %d requests", len(ids), time.Since(started).Round(time.Second), kills,
		shops[0].requests.Load()+shops[1].requests.Load())
	for i, err := range failures {
		if i < 10 {
			t.Error(err)
		}
	}
	setFaults(0)

	operator := &operator{t: t, app: app, simulator: simulator}
	waitFor(t, 4*time.Minute, "every operation has a result", func() bool {
		operator.settleLostRefunds()
		return count(t, app, `SELECT count(*) FROM provider_operations WHERE state IN ('pending', 'unknown')`) == 0
	})
	t.Logf("an operator settled %d refunds that no lookup can prove", operator.settled)
	waitFor(t, 2*time.Minute, "both consumers handled every event", func() bool {
		return count(t, app, `SELECT count(*) FROM outbox_events o WHERE published_at IS NULL
			OR (SELECT count(*) FROM consumed_events c WHERE c.event_id = o.id) <> 2`) == 0
	})
	waitFor(t, 2*time.Minute, "every webhook arrived", func() bool {
		return count(t, app, `SELECT count(*) FROM webhook_deliveries WHERE status <> 'delivered'`) == 0
	})

	problems, err := testkit.CompareBooks(t.Context(), app, simulator)
	if err != nil {
		t.Fatal(err)
	}
	for i, p := range problems {
		if i < 20 {
			t.Error(p)
		}
	}
	if n := count(t, app, "SELECT count(*) FROM payments"); n != chaosPayments || len(ids) != chaosPayments {
		t.Errorf("the database has %d payments and the clients know %d, want %d", n, len(ids), chaosPayments)
	}
	events := count(t, app, "SELECT count(*) FROM outbox_events WHERE merchant_id = $1", m.id)
	if int64(len(hooks.events)) != events || hooks.invalid != 0 {
		t.Errorf("the merchant received %d of %d events, %d invalid", len(hooks.events), events, hooks.invalid)
	}
	t.Logf("the merchant received %d events, %d more than once", events, hooks.repeated)
	if n := count(t, app, `
		SELECT count(*) FROM
		    (SELECT merchant_id, sum(amount_captured)::bigint AS captured, sum(amount_refunded)::bigint AS refunded,
		            count(*) FILTER (WHERE status = 'failed') AS failed FROM payments GROUP BY 1) p
		    FULL JOIN (SELECT merchant_id, sum(captured_amount)::bigint AS captured, sum(refunded_amount)::bigint AS refunded,
		            sum(failed_count)::bigint AS failed FROM daily_stats GROUP BY 1) s USING (merchant_id)
		WHERE (p.captured, p.refunded, p.failed) IS DISTINCT FROM (s.captured, s.refunded, s.failed)`); n != 0 {
		t.Errorf("the daily report of %d merchants differs from their payments", n)
	}

	for _, provider := range []string{"alpha", "bravo"} {
		for _, id := range importSettlements(t, provider) {
			var file object
			waitFor(t, 3*time.Minute, provider+"'s settlement is processed", func() bool {
				file = call(t, adminKey, "GET", "/v1/admin/settlements/"+id, "")
				return file["pending"] == 0.0
			})
			if rows := count(t, app, "SELECT count(*) FROM settlement_rows WHERE file_id = $1", id); file["matched"] != float64(rows) {
				t.Errorf("%s: %v of %d rows match", provider, file["matched"], rows)
			}
		}
	}
	if n := count(t, app, `SELECT count(*) FROM provider_operations WHERE kind IN ('capture', 'refund')
		AND state = 'succeeded' AND settled_at IS NULL`); n != 0 {
		t.Errorf("%d successful operations are missing from the settlements", n)
	}
}

// operator does what a person would: ask the provider about refunds whose result
// Truerail cannot learn, then enter the answer.
type operator struct {
	t              *testing.T
	app, simulator *pgxpool.Pool
	settled        int
}

func (o *operator) settleLostRefunds() {
	o.t.Helper()
	page := call(o.t, adminKey, "GET", "/v1/admin/exceptions?status=open&limit=100", "")
	for _, item := range page["data"].([]any) {
		e := item.(object)
		if e["kind"] != "unresolved_operation" {
			o.t.Fatalf("unexpected exception: %v", e)
		}
		var transaction string
		err := o.simulator.QueryRow(o.t.Context(), "SELECT id::text FROM operations WHERE reference = $1 AND decline_code = ''", e["operation_id"]).Scan(&transaction)
		body := object{"action": "mark_processed", "note": "confirmed by the provider", "provider_transaction_id": transaction}
		if errors.Is(err, pgx.ErrNoRows) {
			body = object{"action": "mark_not_processed", "note": "unknown to the provider"}
		} else if err != nil {
			o.t.Fatal(err)
		}
		content, err := json.Marshal(body)
		if err != nil {
			o.t.Fatal(err)
		}
		// The worker may have closed the exception in the meantime.
		status, reply, err := send(o.t.Context(), "POST", apiURL+"/v1/admin/exceptions/"+e["id"].(string)+"/resolve", adminKey, "", "application/json", string(content))
		if err != nil || (status != http.StatusOK && status != http.StatusConflict) {
			o.t.Fatalf("resolve %v: %d %s %v", e, status, reply, err)
		}
		if status == http.StatusOK {
			o.settled++
		}
	}
}

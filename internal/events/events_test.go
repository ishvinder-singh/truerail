package events_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type fixture struct {
	pool     *pgxpool.Pool
	bus      *events.Bus
	topic    string
	merchant uuid.UUID
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Parallel()
	broker := testkit.KafkaBroker(t)
	pool := testkit.NewDatabase(t).App
	topic := "events-" + uuid.New().String()
	f := &fixture{pool: pool, topic: topic, bus: events.NewBus([]string{broker}, topic), merchant: testkit.NewMerchant(t, pool)}
	for range 2 {
		if err := f.bus.CreateTopics(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// background runs fn until the returned function is called or the test ends.
func background(t *testing.T, fn func(context.Context)) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	var wg sync.WaitGroup
	wg.Go(func() { fn(ctx) })
	stop = func() { cancel(); wg.Wait() }
	t.Cleanup(stop)
	return stop
}

func (f *fixture) relay(t *testing.T) (stop func()) {
	t.Helper()
	relay, err := f.bus.NewRelay(f.pool, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return background(t, relay.Run)
}

func (f *fixture) consume(t *testing.T, name string, handler events.Handler) (stop func()) {
	t.Helper()
	consumer, err := f.bus.NewConsumer(name, f.pool, handler, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return background(t, consumer.Run)
}

func (f *fixture) emit(t *testing.T, payment uuid.UUID, eventType string) uuid.UUID {
	t.Helper()
	id := uuid.NewV7()
	if err := dbgen.New(f.pool).InsertOutboxEvent(t.Context(), dbgen.InsertOutboxEventParams{
		ID: id, MerchantID: f.merchant, PaymentID: payment, Type: eventType, Payload: []byte(`{"n":1}`),
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	if err := f.pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *fixture) unpublished(t *testing.T) int {
	t.Helper()
	return f.count(t, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL")
}

type recorder struct {
	mu   sync.Mutex
	seen []events.Event
}

func (r *recorder) handle(_ context.Context, _ pgx.Tx, e events.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seen = append(r.seen, e)
	return nil
}

func (r *recorder) ids() []uuid.UUID {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]uuid.UUID, 0, len(r.seen))
	for _, e := range r.seen {
		ids = append(ids, e.ID)
	}
	return ids
}

func TestEventsReachEveryConsumerInOrder(t *testing.T) {
	f := newFixture(t)
	var want [3][]uuid.UUID
	for i := range want {
		payment := testkit.NewPayment(t, f.pool, f.merchant)
		for n := range 40 {
			want[i] = append(want[i], f.emit(t, payment, fmt.Sprintf("payment.%d", n)))
		}
	}
	var first, second recorder
	f.consume(t, "first", first.handle)
	f.consume(t, "second", second.handle)
	f.relay(t)

	for _, r := range []*recorder{&first, &second} {
		testkit.Eventually(t, "the consumer has every event", func() bool { return len(r.ids()) >= 120 })
		got := r.ids()
		if len(got) != 120 {
			t.Errorf("handled %d events, want 120", len(got))
		}
		for _, sequence := range want {
			mine := slices.DeleteFunc(slices.Clone(got), func(id uuid.UUID) bool { return !slices.Contains(sequence, id) })
			if !slices.Equal(mine, sequence) {
				t.Error("one payment's events arrived out of order")
			}
		}
	}
	e := first.seen[0]
	if e.MerchantID != f.merchant || e.Type == "" || string(e.Payload) != `{"n": 1}` {
		t.Errorf("event = %+v", e)
	}
	testkit.Eventually(t, "every event is marked as published", func() bool { return f.unpublished(t) == 0 })
}

func TestRepeatedEventTakesEffectOnce(t *testing.T) {
	f := newFixture(t)
	payment := testkit.NewPayment(t, f.pool, f.merchant)
	repeated := f.emit(t, payment, "payment.captured")
	var r recorder
	f.consume(t, "c", r.handle)
	f.relay(t)
	testkit.Eventually(t, "the event is handled", func() bool { return len(r.ids()) == 1 && f.unpublished(t) == 0 })

	// This is the state after a relay crashes between publishing and marking.
	if _, err := f.pool.Exec(t.Context(), "UPDATE outbox_events SET published_at = NULL"); err != nil {
		t.Fatal(err)
	}
	last := f.emit(t, payment, "payment.captured")
	testkit.Eventually(t, "the last event is handled", func() bool { return slices.Contains(r.ids(), last) })
	if got := r.ids(); !slices.Equal(got, []uuid.UUID{repeated, last}) {
		t.Errorf("handled %v, want each event once", got)
	}
}

func TestSecondRelayTakesOver(t *testing.T) {
	f := newFixture(t)
	payment := testkit.NewPayment(t, f.pool, f.merchant)
	leaders := func() int {
		return f.count(t, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
	}
	stopFirst := f.relay(t)
	testkit.Eventually(t, "the first relay leads", func() bool { return leaders() == 1 })
	f.relay(t)
	f.emit(t, payment, "a")
	testkit.Eventually(t, "the event is published", func() bool { return f.unpublished(t) == 0 })
	if n := leaders(); n != 1 {
		t.Errorf("%d relays lead, want 1", n)
	}
	stopFirst()
	f.emit(t, payment, "b")
	testkit.Eventually(t, "the second relay publishes", func() bool { return f.unpublished(t) == 0 })
}

func TestRelayRecoversItsConnection(t *testing.T) {
	f := newFixture(t)
	payment := testkit.NewPayment(t, f.pool, f.merchant)
	f.relay(t)
	f.emit(t, payment, "a")
	testkit.Eventually(t, "the event is published", func() bool { return f.unpublished(t) == 0 })
	if n := f.count(t, "SELECT count(pg_terminate_backend(pid)) FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"); n != 1 {
		t.Fatalf("terminated %d sessions, want 1", n)
	}
	f.emit(t, payment, "b")
	testkit.Eventually(t, "the relay publishes again", func() bool { return f.unpublished(t) == 0 })
}

func TestOutboxWaitsForKafka(t *testing.T) {
	f := newFixture(t)
	id := f.emit(t, testkit.NewPayment(t, f.pool, f.merchant), "a")
	unreachable, err := events.NewBus([]string{"127.0.0.1:1"}, f.topic).NewRelay(f.pool, quiet)
	if err != nil {
		t.Fatal(err)
	}
	stop := background(t, unreachable.Run)
	time.Sleep(500 * time.Millisecond)
	stop()
	if f.unpublished(t) != 1 {
		t.Fatal("the event was marked as published without Kafka")
	}
	var r recorder
	f.consume(t, "c", r.handle)
	f.relay(t)
	testkit.Eventually(t, "the event arrives", func() bool { return slices.Equal(r.ids(), []uuid.UUID{id}) })
}

func TestDeadLetters(t *testing.T) {
	f := newFixture(t)
	payment := testkit.NewPayment(t, f.pool, f.merchant)
	bad := f.emit(t, payment, "bad")
	good := f.emit(t, payment, "good")
	var r recorder
	stop := f.consume(t, "c", func(ctx context.Context, tx pgx.Tx, e events.Event) error {
		if e.Type == "bad" {
			return errors.New("cannot handle this")
		}
		return r.handle(ctx, tx, e)
	})
	stopRelay := f.relay(t)
	testkit.Eventually(t, "the event after the bad one is handled", func() bool { return slices.Equal(r.ids(), []uuid.UUID{good}) })
	if n := f.count(t, "SELECT count(*) FROM consumed_events WHERE event_id = $1", bad); n != 0 {
		t.Error("a failed event is marked as consumed")
	}
	stop()
	stopRelay()

	// After a fix, the replayed event is handled although a newer one already was.
	f.consume(t, "c", r.handle)
	if n, err := f.bus.ReplayDeadLetters(t.Context()); err != nil || n != 1 {
		t.Fatalf("replayed %d, %v, want 1", n, err)
	}
	testkit.Eventually(t, "the dead letter is handled", func() bool { return slices.Equal(r.ids(), []uuid.UUID{good, bad}) })
	if n, err := f.bus.ReplayDeadLetters(t.Context()); err != nil || n != 0 {
		t.Errorf("the second replay sent %d, %v, want 0", n, err)
	}
}

func TestDatabaseErrorsAreRetried(t *testing.T) {
	f := newFixture(t)
	id := f.emit(t, testkit.NewPayment(t, f.pool, f.merchant), "a")
	failures := []error{
		&pgconn.PgError{Code: "57P01"}, io.ErrUnexpectedEOF, &pgconn.PgError{Code: "53300"}, io.EOF, pgx.ErrTxClosed,
	}
	var r recorder
	f.consume(t, "c", func(ctx context.Context, tx pgx.Tx, e events.Event) error {
		if len(failures) > 0 {
			err := failures[0]
			failures = failures[1:]
			return fmt.Errorf("query: %w", err)
		}
		return r.handle(ctx, tx, e)
	})
	f.relay(t)
	testkit.Eventually(t, "the event is handled", func() bool { return slices.Equal(r.ids(), []uuid.UUID{id}) })
}

func TestUnreadableMessages(t *testing.T) {
	f := newFixture(t)
	// A new topic takes a moment to appear.
	client, err := kgo.NewClient(kgo.SeedBrokers(testkit.KafkaBroker(t)), kgo.UnknownTopicRetries(-1))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	id := []byte(uuid.New().String())
	for _, headers := range [][]kgo.RecordHeader{
		nil,
		{{Key: "event_id", Value: []byte("x")}},
		{{Key: "event_id", Value: id}, {Key: "merchant_id", Value: []byte("x")}},
	} {
		if err := client.ProduceSync(t.Context(), &kgo.Record{Topic: f.topic, Value: []byte("?"), Headers: headers}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	valid := f.emit(t, testkit.NewPayment(t, f.pool, f.merchant), "a")
	var r recorder
	f.consume(t, "c", r.handle)
	f.relay(t)
	testkit.Eventually(t, "the valid event is handled", func() bool { return slices.Equal(r.ids(), []uuid.UUID{valid}) })
	replayed := 0
	testkit.Eventually(t, "three messages are dead letters", func() bool {
		n, err := f.bus.ReplayDeadLetters(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		replayed += n
		return replayed >= 3
	})
}

func TestLagCountsUnreadEvents(t *testing.T) {
	f := newFixture(t)
	payment := testkit.NewPayment(t, f.pool, f.merchant)
	for range 3 {
		f.emit(t, payment, "payment.captured")
	}
	f.relay(t)
	stop := f.consume(t, "reader", func(context.Context, pgx.Tx, events.Event) error { return nil })
	lag := func() int64 {
		lags, err := f.bus.Lag(t.Context(), "reader")
		if err != nil {
			t.Fatal(err)
		}
		return lags["reader"]
	}
	testkit.Eventually(t, "the consumer read everything", func() bool {
		var n int
		if err := f.pool.QueryRow(t.Context(), "SELECT count(*) FROM consumed_events").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 3 && lag() == 0
	})
	stop()
	for range 4 {
		f.emit(t, payment, "payment.captured")
	}
	testkit.Eventually(t, "4 events wait", func() bool { return lag() == 4 })
}

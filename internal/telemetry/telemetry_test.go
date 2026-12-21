package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.opentelemetry.io/otel/trace"

	"github.com/ishvinder-singh/truerail/internal/telemetry"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestTracesReachTheCollector(t *testing.T) {
	var bodies atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if body, _ := io.ReadAll(r.Body); bytes.Contains(body, []byte("outer")) && !bytes.Contains(body, []byte("polling")) {
			bodies.Add(1)
		}
	}))
	defer collector.Close()
	var out bytes.Buffer
	log := telemetry.NewLogger(&out)
	shutdown, err := telemetry.SetupTracing(t.Context(), "test", collector.URL+"/v1/traces", log)
	if err != nil {
		t.Fatal(err)
	}

	log.InfoContext(t.Context(), "outside")
	ctx, outer := telemetry.Start(t.Context(), "outer")
	log.With("a", 1).WithGroup("g").InfoContext(ctx, "inside", "b", 2)
	// Another process continues the trace from the stored value.
	continued, inner := telemetry.Start(telemetry.Continue(context.Background(), telemetry.Traceparent(ctx)), "inner")
	want := trace.SpanContextFromContext(ctx).TraceID()
	if got := trace.SpanContextFromContext(continued).TraceID(); got != want || !want.IsValid() {
		t.Errorf("trace ID = %s, want %s", got, want)
	}
	telemetry.End(inner, errors.New("failed"))
	telemetry.End(outer, nil)
	if _, lone := trace.SpanFromContext(ctx).TracerProvider().Tracer("t").Start(t.Context(), "polling", trace.WithSpanKind(trace.SpanKindClient)); lone.IsRecording() {
		t.Error("a query outside any trace is recorded")
	}
	if err := shutdown(t.Context()); err != nil || bodies.Load() == 0 {
		t.Errorf("the collector got %d traces, %v", bodies.Load(), err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var outside, inside map[string]any
	if err := errors.Join(json.Unmarshal([]byte(lines[0]), &outside), json.Unmarshal([]byte(lines[1]), &inside)); err != nil {
		t.Fatal(err)
	}
	if _, ok := outside["trace_id"]; ok {
		t.Errorf("a line outside a trace has an ID: %s", lines[0])
	}
	if !strings.Contains(lines[1], want.String()) {
		t.Errorf("log line %s does not name trace %s", lines[1], want)
	}
	if telemetry.Traceparent(t.Context()) != "" {
		t.Error("a context without a span has a traceparent")
	}
}

func TestBacklog(t *testing.T) {
	t.Parallel()
	pool := testkit.NewDatabase(t).App
	merchant := testkit.NewMerchant(t, pool)
	payment := testkit.NewPayment(t, pool, merchant)
	for _, statement := range []string{
		`INSERT INTO outbox_events (id, merchant_id, payment_id, type, payload, traceparent, created_at)
		 SELECT gen_random_uuid(), $1, $2, 'payment.captured', '{}', '', now() - interval '90 seconds' FROM generate_series(1, 3)`,
		`INSERT INTO outbox_events (id, merchant_id, payment_id, type, payload, traceparent, created_at, published_at)
		 SELECT gen_random_uuid(), $1, $2, 'payment.captured', '{}', '', now() - interval '1 day', now()`,
	} {
		if _, err := pool.Exec(t.Context(), statement, merchant, payment); err != nil {
			t.Fatal(err)
		}
	}
	collect := func(pool *pgxpool.Pool, failure error) map[string]float64 {
		registry := prometheus.NewPedanticRegistry()
		registry.MustRegister(&telemetry.Backlog{
			Pool: pool, Log: slog.New(slog.DiscardHandler),
			ConsumerLag: func(context.Context) (map[string]int64, error) { return map[string]int64{"webhooks": 7}, failure },
			Providers:   func(context.Context) (map[string]float64, error) { return map[string]float64{"alpha": 0.5}, nil },
		})
		if problems, err := testutil.GatherAndLint(registry); err != nil || len(problems) != 0 {
			t.Errorf("metric names: %v, %v", problems, err)
		}
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		values := make(map[string]float64)
		for _, family := range families {
			values[family.GetName()] = family.GetMetric()[0].GetGauge().GetValue()
		}
		return values
	}

	got := collect(pool, nil)
	if age := got["truerail_outbox_oldest_seconds"]; age < 90 || age > 150 {
		t.Errorf("oldest event is %v seconds old, want about 90", age)
	}
	for name, want := range map[string]float64{
		"truerail_outbox_waiting": 3, "truerail_operations_unresolved": 0, "truerail_consumer_lag": 7,
		"truerail_provider_available": 0.5, "truerail_backlog_scrape_errors": 0,
	} {
		if value, ok := got[name]; !ok || value != want {
			t.Errorf("%s = %v, %v, want %v", name, value, ok, want)
		}
	}

	// A source that fails must not hide the others or look like an empty queue.
	got = collect(pool, errors.New("kafka is down"))
	if _, ok := got["truerail_consumer_lag"]; ok || got["truerail_backlog_scrape_errors"] != 1 || got["truerail_outbox_waiting"] != 3 {
		t.Errorf("metrics without Kafka = %v", got)
	}
}

func TestLedgerHealthIsAbsentUntilChecked(t *testing.T) {
	scrape := func() string {
		w := httptest.NewRecorder()
		telemetry.MetricsHandler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	if strings.Contains(scrape(), "truerail_ledger_healthy ") {
		t.Error("the ledger has a status before the first check")
	}
	for healthy, want := range map[bool]string{true: "truerail_ledger_healthy 1\n", false: "truerail_ledger_healthy 0\n"} {
		telemetry.SetLedgerHealthy(healthy)
		if !strings.Contains(scrape(), want) {
			t.Errorf("metrics lack %q", want)
		}
	}
}

package telemetry

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

const scrapeTimeout = 5 * time.Second

var (
	HTTPRequests = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "truerail_http_request_duration_seconds", Help: "API requests by route and status.",
		Buckets: []float64{.002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 20},
	}, []string{"route", "status"})
	ProviderRequests = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "truerail_provider_request_duration_seconds", Help: "Operations sent to providers by outcome.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"provider", "kind", "outcome"})
	EventsConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "truerail_events_consumed_total", Help: "Events by consumer. The result is handled, repeated or dead_letter.",
	}, []string{"consumer", "result"})
	WebhookAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "truerail_webhook_attempts_total", Help: "Webhook requests to merchants. The result is delivered, pending or exhausted.",
	}, []string{"result"})
	// A vector stays absent until the first check, so that processes without a check do
	// not report a broken ledger.
	ledgerHealthy = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "truerail_ledger_healthy", Help: "1 if the last integrity check found no mismatch.",
	}, nil)
)

func SetLedgerHealthy(healthy bool) {
	value := 0.0
	if healthy {
		value = 1
	}
	ledgerHealthy.WithLabelValues().Set(value)
}

func MetricsHandler() http.Handler { return promhttp.Handler() }

// RegisterPool reports how busy the connection pool is.
func RegisterPool(pool *pgxpool.Pool) {
	gauge := func(name, help string, value func(*pgxpool.Stat) int32) {
		promauto.NewGaugeFunc(prometheus.GaugeOpts{Name: "truerail_db_pool_" + name, Help: help},
			func() float64 { return float64(value(pool.Stat())) })
	}
	gauge("connections_in_use", "Connections that run a query or transaction.", (*pgxpool.Stat).AcquiredConns)
	gauge("connections_max", "The size limit of the pool.", (*pgxpool.Stat).MaxConns)
	promauto.NewCounterFunc(prometheus.CounterOpts{
		Name: "truerail_db_pool_wait_seconds_total", Help: "Time spent waiting for a free connection.",
	}, func() float64 { return pool.Stat().EmptyAcquireWaitTime().Seconds() })
}

var (
	outboxWaiting     = prometheus.NewDesc("truerail_outbox_waiting", "Events not yet sent to Kafka.", nil, nil)
	outboxAge         = prometheus.NewDesc("truerail_outbox_oldest_seconds", "Age of the oldest event not yet sent to Kafka.", nil, nil)
	unresolved        = prometheus.NewDesc("truerail_operations_unresolved", "Provider operations without a known result.", nil, nil)
	webhooksWaiting   = prometheus.NewDesc("truerail_webhooks_waiting", "Webhook deliveries not yet accepted.", nil, nil)
	settlementWaiting = prometheus.NewDesc("truerail_settlement_rows_waiting", "Settlement rows not yet matched.", nil, nil)
	exceptionsOpen    = prometheus.NewDesc("truerail_exceptions_open", "Exceptions that a person must resolve.", []string{"kind"}, nil)
	consumerLag       = prometheus.NewDesc("truerail_consumer_lag", "Events that a consumer has not read yet.", []string{"consumer"}, nil)
	providerAvailable = prometheus.NewDesc("truerail_provider_available", "1 if the circuit is closed, 0.5 during a trial, 0 if open.", []string{"provider"}, nil)
	scrapeErrors      = prometheus.NewDesc("truerail_backlog_scrape_errors", "Sources that this scrape could not read.", nil, nil)
)

// Backlog reports how much work is waiting. It reads the current state on each scrape.
type Backlog struct {
	Pool        *pgxpool.Pool
	Log         *slog.Logger
	ConsumerLag func(context.Context) (map[string]int64, error)
	Providers   func(context.Context) (map[string]float64, error)
}

func (b *Backlog) Describe(out chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		outboxWaiting, outboxAge, unresolved, webhooksWaiting, settlementWaiting, exceptionsOpen, consumerLag, providerAvailable, scrapeErrors,
	} {
		out <- d
	}
}

func (b *Backlog) Collect(out chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()
	gauge := func(d *prometheus.Desc, value float64, labels ...string) {
		out <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, value, labels...)
	}
	failed := 0
	check := func(source string, err error) bool {
		if err != nil {
			failed++
			b.Log.WarnContext(ctx, "backlog not readable", "source", source, "error", err)
		}
		return err == nil
	}

	q := dbgen.New(b.Pool)
	if backlog, err := q.GetBacklog(ctx); check("database", err) {
		gauge(outboxWaiting, float64(backlog.OutboxWaiting))
		gauge(outboxAge, backlog.OutboxOldestSeconds)
		gauge(unresolved, float64(backlog.OperationsUnresolved))
		gauge(webhooksWaiting, float64(backlog.WebhooksWaiting))
		gauge(settlementWaiting, float64(backlog.SettlementRowsWaiting))
	}
	if kinds, err := q.CountOpenExceptions(ctx); check("exceptions", err) {
		for _, k := range kinds {
			gauge(exceptionsOpen, float64(k.Count), k.Kind)
		}
	}
	if lags, err := b.ConsumerLag(ctx); check("kafka", err) {
		for consumer, lag := range lags {
			gauge(consumerLag, float64(lag), consumer)
		}
	}
	if providers, err := b.Providers(ctx); check("redis", err) {
		for provider, available := range providers {
			gauge(providerAvailable, available, provider)
		}
	}
	gauge(scrapeErrors, float64(failed))
}

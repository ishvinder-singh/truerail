// Command worker resolves unknown provider outcomes and runs scheduled work.
package main

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/stats"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

const (
	operationWorkers   = 50
	authorizationBatch = 100
	settlementBatch    = 20
	missingBatch       = 1000

	ledgerCheckEvery = 5 * time.Minute
)

func main() { app.Main("worker", run) }

func run(ctx context.Context, log *slog.Logger) (err error) {
	var env config.Reader
	brokers := strings.Split(env.Required("KAFKA_BROKERS"), ",")
	opsAddress := env.String("OPS_ADDRESS", ":9100")
	if err := env.Err(); err != nil {
		return err
	}
	// A failure of any part stops the others, so that the process restarts as a whole.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	core, err := app.NewCore(ctx, log)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := core.Close(); err == nil {
			err = closeErr
		}
	}()

	bus := events.NewBus(brokers, events.Topic)
	relay, err := bus.NewRelay(core.Pool, log)
	if err != nil {
		return err
	}
	fanOut, err := bus.NewConsumer(webhook.ConsumerName, core.Pool, core.Webhooks.FanOut, log)
	if err != nil {
		return err
	}
	totals, err := bus.NewConsumer(stats.ConsumerName, core.Pool, stats.Handle, log)
	if err != nil {
		return err
	}

	prometheus.MustRegister(&telemetry.Backlog{
		Pool: core.Pool, Log: log, Providers: core.Health.Levels,
		ConsumerLag: func(ctx context.Context) (map[string]int64, error) {
			return bus.Lag(ctx, webhook.ConsumerName, stats.ConsumerName)
		},
	})

	var wg sync.WaitGroup
	wg.Go(func() { relay.Run(ctx) })
	wg.Go(func() { fanOut.Run(ctx) })
	wg.Go(func() { totals.Run(ctx) })
	start := func(name string, interval time.Duration, task func(context.Context) (int, error)) {
		wg.Go(func() { app.Loop(ctx, log, name, interval, task) })
	}
	wg.Go(func() {
		app.Work(ctx, log, "operations", operationWorkers, 200*time.Millisecond, core.Payments.ClaimDue)
	})
	wg.Go(func() {
		app.Work(ctx, log, "webhooks", webhook.Workers, 200*time.Millisecond, core.Webhooks.ClaimDue)
	})
	start("expired authorizations", time.Minute, func(ctx context.Context) (int, error) {
		return core.Payments.VoidExpiredAuthorizations(ctx, authorizationBatch)
	})
	start("settlement rows", time.Second, func(ctx context.Context) (int, error) {
		return core.Recon.ProcessPending(ctx, settlementBatch)
	})
	start("missing settlements", time.Minute, func(ctx context.Context) (int, error) {
		return core.Recon.FlagMissing(ctx, missingBatch)
	})
	start("ledger check", ledgerCheckEvery, func(ctx context.Context) (int, error) {
		report, err := ledger.CheckIntegrity(ctx, core.Pool)
		if err != nil {
			return 0, err
		}
		if !report.OK() {
			log.ErrorContext(ctx, "ledger mismatch", "imbalances", report.Imbalances, "drift", report.Drift)
		}
		telemetry.SetLedgerHealthy(report.OK())
		return 0, nil
	})
	start("cleanup", time.Hour, func(ctx context.Context) (int, error) {
		return 0, app.Cleanup(ctx, core.Pool)
	})
	err = app.ServeOps(ctx, opsAddress, log)
	stop()
	wg.Wait()
	return err
}

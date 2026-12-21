// Command worker resolves unknown provider outcomes and runs scheduled work.
package main

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/stats"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

const (
	operationBatch     = 50
	authorizationBatch = 100
	deliveryBatch      = 50
	settlementBatch    = 20
	missingBatch       = 1000

	keyRetention = 7 * 24 * time.Hour
	// Longer than Kafka keeps an event, so a repeated one is always recognised.
	consumedRetention  = 30 * 24 * time.Hour
	publishedRetention = 7 * 24 * time.Hour
)

func main() { app.Main(run) }

func run(ctx context.Context, log *slog.Logger) (err error) {
	var env config.Reader
	brokers := strings.Split(env.Required("KAFKA_BROKERS"), ",")
	if err := env.Err(); err != nil {
		return err
	}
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

	var wg sync.WaitGroup
	wg.Go(func() { relay.Run(ctx) })
	wg.Go(func() { fanOut.Run(ctx) })
	wg.Go(func() { totals.Run(ctx) })
	start := func(name string, interval time.Duration, task func(context.Context) (int, error)) {
		wg.Go(func() { app.Loop(ctx, log, name, interval, task) })
	}
	start("operations", 200*time.Millisecond, func(ctx context.Context) (int, error) {
		return core.Payments.RunDue(ctx, operationBatch)
	})
	start("expired authorizations", time.Minute, func(ctx context.Context) (int, error) {
		return core.Payments.VoidExpiredAuthorizations(ctx, authorizationBatch)
	})
	start("webhooks", 200*time.Millisecond, func(ctx context.Context) (int, error) {
		return core.Webhooks.SendDue(ctx, deliveryBatch)
	})
	start("settlement rows", time.Second, func(ctx context.Context) (int, error) {
		return core.Recon.ProcessPending(ctx, settlementBatch)
	})
	start("missing settlements", time.Minute, func(ctx context.Context) (int, error) {
		return core.Recon.FlagMissing(ctx, missingBatch)
	})
	start("cleanup", time.Hour, func(ctx context.Context) (int, error) {
		q := dbgen.New(core.Pool)
		_, keys := q.DeleteOldIdempotencyKeys(ctx, keyRetention.Seconds())
		_, consumed := q.DeleteConsumedEvents(ctx, consumedRetention.Seconds())
		_, published := q.DeletePublishedEvents(ctx, publishedRetention.Seconds())
		return 0, errors.Join(keys, consumed, published)
	})
	log.InfoContext(ctx, "worker started")
	wg.Wait()
	return nil
}

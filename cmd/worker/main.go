// Command worker resolves unknown provider outcomes and runs scheduled work.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

const (
	operationBatch     = 50
	authorizationBatch = 100
	keyRetention       = 7 * 24 * time.Hour
)

func main() { app.Main(run) }

func run(ctx context.Context, log *slog.Logger) (err error) {
	core, err := app.NewCore(ctx, log)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := core.Close(); err == nil {
			err = closeErr
		}
	}()

	var wg sync.WaitGroup
	start := func(name string, interval time.Duration, task func(context.Context) (int, error)) {
		wg.Go(func() { app.Loop(ctx, log, name, interval, task) })
	}
	start("operations", 200*time.Millisecond, func(ctx context.Context) (int, error) {
		return core.Payments.RunDue(ctx, operationBatch)
	})
	start("expired authorizations", time.Minute, func(ctx context.Context) (int, error) {
		return core.Payments.VoidExpiredAuthorizations(ctx, authorizationBatch)
	})
	start("old idempotency keys", time.Hour, func(ctx context.Context) (int, error) {
		if _, err := dbgen.New(core.Pool).DeleteOldIdempotencyKeys(ctx, keyRetention.Seconds()); err != nil {
			return 0, fmt.Errorf("delete old idempotency keys: %w", err)
		}
		return 0, nil
	})
	log.InfoContext(ctx, "worker started")
	wg.Wait()
	return nil
}

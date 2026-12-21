package app

import (
	"context"
	"log/slog"
	"time"
)

// Loop runs task until ctx ends. It waits for interval only when task found no work
// or failed.
func Loop(ctx context.Context, log *slog.Logger, name string, interval time.Duration, task func(context.Context) (int, error)) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		n, err := task(ctx)
		if err != nil && ctx.Err() == nil {
			log.ErrorContext(ctx, "task failed", "task", name, "error", err)
		}
		if err != nil || n == 0 {
			timer.Reset(interval)
		} else {
			timer.Reset(0)
		}
	}
}

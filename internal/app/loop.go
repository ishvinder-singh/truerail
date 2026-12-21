package app

import (
	"context"
	"errors"
	"log/slog"
	"sync"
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

// RunAll runs every task until ctx ends. If one fails, it stops the others.
func RunAll(ctx context.Context, tasks ...func(context.Context) error) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	failures := make([]error, len(tasks))
	var wg sync.WaitGroup
	for i, task := range tasks {
		wg.Go(func() {
			failures[i] = task(ctx)
			stop()
		})
	}
	wg.Wait()
	return errors.Join(failures...)
}

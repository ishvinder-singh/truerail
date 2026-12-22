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
	loop(ctx, log, name, interval, nil, task)
}

// loop is Loop, except that a value from wake ends the wait.
func loop(ctx context.Context, log *slog.Logger, name string, interval time.Duration, wake <-chan struct{}, task func(context.Context) (int, error)) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		case <-wake:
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

// Work runs the jobs that claim returns, at most size at a time, until ctx ends. It
// claims only as many jobs as it can start at once. A slow job takes one place, so
// others wait only when slow jobs take all of them. It claims again when a job ends,
// because claim may have held back jobs that must not run at the same time.
func Work(ctx context.Context, log *slog.Logger, name string, size int, interval time.Duration, claim func(ctx context.Context, limit int32) ([]func(), error)) {
	var running sync.WaitGroup
	defer running.Wait()
	busy := make(chan struct{}, size)
	ended := make(chan struct{}, 1)
	loop(ctx, log, name, interval, ended, func(ctx context.Context) (int, error) {
		// Wait for a free place. It stays free, because only this function takes places.
		select {
		case <-ctx.Done():
			return 0, nil
		case busy <- struct{}{}:
			<-busy
		}
		jobs, err := claim(ctx, int32(size-len(busy))) //nolint:gosec // A small constant limits it.
		for _, job := range jobs {
			busy <- struct{}{}
			running.Go(func() {
				defer func() {
					<-busy
					select {
					case ended <- struct{}{}:
					default: // The next claim has not started yet, so it sees this end too.
					}
				}()
				job()
			})
		}
		return len(jobs), err
	})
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

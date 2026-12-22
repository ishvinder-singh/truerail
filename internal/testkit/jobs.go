package testkit

import (
	"context"
	"errors"
	"sync"
)

// RunJobs runs the claimed jobs in parallel and returns how many there were.
func RunJobs(jobs []func(), err error) (int, error) {
	var wg sync.WaitGroup
	for _, job := range jobs {
		wg.Go(job)
	}
	wg.Wait()
	return len(jobs), err
}

// RunOperations runs up to limit due operations of each provider and returns how many
// there were.
func RunOperations(ctx context.Context, payments interface {
	Providers() []string
	ClaimDue(ctx context.Context, provider string, limit int32) ([]func(), error)
}, limit int32,
) (int, error) {
	total := 0
	var failures []error
	for _, provider := range payments.Providers() {
		n, err := RunJobs(payments.ClaimDue(ctx, provider, limit))
		total += n
		failures = append(failures, err)
	}
	return total, errors.Join(failures...)
}

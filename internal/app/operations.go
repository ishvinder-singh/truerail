package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/ishvinder-singh/truerail/internal/payment"
)

// RunOperations runs due provider operations until ctx ends. Each provider has places of
// its own, so one that hangs does not hold up the others.
func RunOperations(ctx context.Context, log *slog.Logger, payments *payment.Service, placesPerProvider int) {
	var loops sync.WaitGroup
	for _, provider := range payments.Providers() {
		loops.Go(func() {
			Work(ctx, log, provider+" operations", placesPerProvider, 200*time.Millisecond, func(ctx context.Context, limit int32) ([]func(), error) {
				return payments.ClaimDue(ctx, provider, limit)
			})
		})
	}
	loops.Wait()
}

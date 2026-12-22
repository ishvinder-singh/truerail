package app

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

const (
	keyRetention = 7 * 24 * time.Hour
	// Longer than Kafka keeps an event, so a repeated one is always recognised.
	consumedRetention  = 30 * 24 * time.Hour
	publishedRetention = 7 * 24 * time.Hour
	webhookRetention   = 30 * 24 * time.Hour
)

// Cleanup deletes rows after their retention time. One failure does not stop the rest.
func Cleanup(ctx context.Context, pool *pgxpool.Pool) error {
	q := dbgen.New(pool)
	return errors.Join(
		q.DeleteOldIdempotencyKeys(ctx, keyRetention.Seconds()),
		q.DeleteConsumedEvents(ctx, consumedRetention.Seconds()),
		q.DeletePublishedEvents(ctx, publishedRetention.Seconds()),
		q.DeleteOldWebhookDeliveries(ctx, webhookRetention.Seconds()),
		q.DeleteOldProviderWebhookEvents(ctx, webhookRetention.Seconds()),
	)
}

-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (id, merchant_id, payment_id, type, payload, traceparent)
VALUES (@id, @merchant_id, @payment_id, @type, @payload, @traceparent);

-- name: ListUnpublishedEvents :many
SELECT id, merchant_id, payment_id, type, payload, traceparent
FROM outbox_events
WHERE published_at IS NULL
ORDER BY sequence
LIMIT @batch_size;

-- name: MarkEventsPublished :exec
UPDATE outbox_events SET published_at = now() WHERE id = ANY (@ids::uuid[]);

-- name: DeletePublishedEvents :execrows
DELETE FROM outbox_events WHERE published_at < now() - make_interval(secs => @retention_seconds);

-- name: InsertConsumedEvent :execrows
INSERT INTO consumed_events (consumer, event_id) VALUES (@consumer, @event_id) ON CONFLICT DO NOTHING;

-- name: DeleteConsumedEvents :execrows
DELETE FROM consumed_events WHERE consumed_at < now() - make_interval(secs => @retention_seconds);

-- name: AddDailyStats :exec
INSERT INTO daily_stats AS s (merchant_id, day, currency, captured_count, captured_amount, fee_amount,
                              refunded_count, refunded_amount, failed_count)
VALUES (@merchant_id, @day, @currency, @captured_count, @captured_amount, @fee_amount,
        @refunded_count, @refunded_amount, @failed_count)
ON CONFLICT (merchant_id, day, currency) DO UPDATE
SET captured_count  = s.captured_count + excluded.captured_count,
    captured_amount = s.captured_amount + excluded.captured_amount,
    fee_amount      = s.fee_amount + excluded.fee_amount,
    refunded_count  = s.refunded_count + excluded.refunded_count,
    refunded_amount = s.refunded_amount + excluded.refunded_amount,
    failed_count    = s.failed_count + excluded.failed_count;

-- name: ListDailyStats :many
SELECT * FROM daily_stats
WHERE merchant_id = @merchant_id AND day BETWEEN @from_day AND @to_day
ORDER BY day, currency;

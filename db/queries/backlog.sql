-- name: GetBacklog :one
SELECT (SELECT count(*) FROM outbox_events WHERE published_at IS NULL) AS outbox_waiting,
       (SELECT coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
        FROM outbox_events WHERE published_at IS NULL) AS outbox_oldest_seconds,
       (SELECT count(*) FROM provider_operations
        WHERE next_run_at IS NOT NULL AND state IN ('pending', 'unknown')) AS operations_unresolved,
       (SELECT count(*) FROM webhook_deliveries WHERE status = 'pending') AS webhooks_waiting,
       (SELECT count(*) FROM settlement_rows WHERE result = 'pending') AS settlement_rows_waiting;

-- name: CountOpenExceptions :many
SELECT kind, count(*) AS count FROM exceptions WHERE status = 'open' GROUP BY kind;

-- name: InsertOperation :one
INSERT INTO provider_operations (id, payment_id, kind, provider, amount, currency, target_operation_id, refund_id,
                                 started_at, next_run_at)
VALUES (@id, @payment_id, @kind, @provider, @amount, @currency, @target_operation_id, @refund_id,
        CASE WHEN @start_now::boolean THEN now() END,
        now() + make_interval(secs => @run_in_seconds))
RETURNING *;

-- name: GetOperation :one
SELECT * FROM provider_operations WHERE id = @id;

-- name: ListOperations :many
SELECT * FROM provider_operations WHERE payment_id = @payment_id ORDER BY created_at, id;

-- name: UpdateOperation :exec
-- While a call runs, its lease keeps next_run_at in the future. If it is due anyway, a
-- webhook asked for another lookup, and that must stay unless the result is final.
UPDATE provider_operations
SET state                   = @state,
    provider_transaction_id = @provider_transaction_id,
    decline_code            = @decline_code,
    decline_is_final        = @decline_is_final,
    error                   = @error,
    started_at              = @started_at,
    next_run_at             = CASE
        WHEN sqlc.narg(run_in_seconds)::float8 IS NOT NULL AND next_run_at <= clock_timestamp() THEN next_run_at
        ELSE now() + make_interval(secs => sqlc.narg(run_in_seconds)::float8)
    END,
    attempts                = @attempts,
    follow_ups_left         = @follow_ups_left,
    updated_at              = now()
WHERE id = @id;

-- name: ClaimOperations :many
WITH due AS (
    SELECT d.id, d.started_at, d.payment_id, d.target_operation_id
    FROM provider_operations d
    WHERE d.provider = @provider AND d.next_run_at <= now()
    ORDER BY d.next_run_at
    LIMIT @batch_size
    FOR UPDATE SKIP LOCKED
)
UPDATE provider_operations o
SET next_run_at = now() + make_interval(secs => @lease_seconds),
    started_at  = coalesce(o.started_at, now())
FROM due
JOIN payments p ON p.id = due.payment_id
LEFT JOIN provider_operations t ON t.id = due.target_operation_id
WHERE o.id = due.id
RETURNING sqlc.embed(o), p.payment_token, t.provider_transaction_id AS target_transaction_id,
          extract(epoch FROM now() - o.started_at)::float8 AS seconds_since_start,
          (due.started_at IS NULL)::boolean AS never_started;

-- name: ScheduleFollowUp :exec
UPDATE provider_operations
SET follow_ups_left = greatest(follow_ups_left - 1, 0),
    next_run_at     = now() + make_interval(secs => sqlc.narg(run_in_seconds)::float8)
-- See UpdateOperation for the last condition. Without coalesce, PostgreSQL may read the
-- whole index of waiting operations instead of using the primary key.
WHERE id = @id AND state NOT IN ('pending', 'unknown') AND coalesce(next_run_at > clock_timestamp(), false);

-- name: RunOperationNow :exec
UPDATE provider_operations
SET next_run_at = now()
WHERE id = @id AND provider = @provider AND state IN ('unknown', 'failed', 'declined');

-- name: RunOperationIfNotified :exec
UPDATE provider_operations o
SET next_run_at = now()
WHERE o.id = @id AND o.state = 'unknown'
  AND EXISTS (SELECT FROM provider_webhook_events e WHERE e.reference = o.id AND e.provider = o.provider);

-- name: ClearNextRun :exec
UPDATE provider_operations
SET next_run_at = NULL
-- See ScheduleFollowUp for the last condition.
WHERE id = @id AND state NOT IN ('pending', 'unknown') AND coalesce(next_run_at > clock_timestamp(), false);

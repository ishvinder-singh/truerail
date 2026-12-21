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

-- name: UpdateOperation :one
UPDATE provider_operations
SET state                   = @state,
    provider_transaction_id = @provider_transaction_id,
    decline_code            = @decline_code,
    decline_is_final        = @decline_is_final,
    error                   = @error,
    started_at              = @started_at,
    next_run_at             = now() + make_interval(secs => sqlc.narg(run_in_seconds)::float8),
    attempts                = @attempts,
    follow_ups_left         = @follow_ups_left,
    needs_review            = @needs_review OR needs_review,
    updated_at              = now()
WHERE id = @id
RETURNING *;

-- name: ClaimOperations :many
WITH due AS (
    SELECT id, started_at
    FROM provider_operations
    WHERE next_run_at <= now()
    ORDER BY next_run_at
    LIMIT @batch_size
    FOR UPDATE SKIP LOCKED
)
UPDATE provider_operations o
SET next_run_at = now() + make_interval(secs => @lease_seconds),
    started_at  = coalesce(o.started_at, now())
FROM due
WHERE o.id = due.id
RETURNING o.id, (due.started_at IS NULL)::boolean AS never_started;

-- name: GetOperationCall :one
SELECT sqlc.embed(o), p.payment_token, t.provider_transaction_id AS target_transaction_id,
       coalesce(extract(epoch FROM now() - o.started_at), 0)::float8 AS seconds_since_start,
       extract(epoch FROM now() - o.created_at)::float8 AS seconds_since_creation
FROM provider_operations o
JOIN payments p ON p.id = o.payment_id
LEFT JOIN provider_operations t ON t.id = o.target_operation_id
WHERE o.id = @id;

-- name: ScheduleFollowUp :exec
UPDATE provider_operations
SET follow_ups_left = greatest(follow_ups_left - 1, 0),
    next_run_at     = now() + make_interval(secs => sqlc.narg(run_in_seconds)::float8)
WHERE id = @id AND state NOT IN ('pending', 'unknown');

-- name: RunOperationNow :exec
UPDATE provider_operations
SET next_run_at = now()
WHERE id = @id AND provider = @provider AND state IN ('unknown', 'failed', 'declined');

-- name: ClearNextRun :exec
UPDATE provider_operations
SET next_run_at = NULL
WHERE id = @id AND state NOT IN ('pending', 'unknown');

-- name: FlagOperationForReview :exec
UPDATE provider_operations
SET needs_review = true, error = @error, updated_at = now()
WHERE id = @id;

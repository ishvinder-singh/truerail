-- name: InsertWebhookEndpoint :one
INSERT INTO webhook_endpoints (id, merchant_id, url, secret)
VALUES (@id, @merchant_id, @url, @secret)
RETURNING *;

-- name: ListWebhookEndpoints :many
SELECT * FROM webhook_endpoints WHERE merchant_id = @merchant_id AND deleted_at IS NULL ORDER BY id;

-- name: UpdateWebhookEndpoint :one
UPDATE webhook_endpoints
SET url = coalesce(sqlc.narg(url), url), enabled = coalesce(sqlc.narg(enabled), enabled)
WHERE id = @id AND merchant_id = @merchant_id AND deleted_at IS NULL
RETURNING *;

-- name: DeleteWebhookEndpoint :execrows
UPDATE webhook_endpoints SET deleted_at = now()
WHERE id = @id AND merchant_id = @merchant_id AND deleted_at IS NULL;

-- name: CancelWebhookDeliveries :exec
UPDATE webhook_deliveries SET status = 'cancelled', next_attempt_at = NULL
WHERE endpoint_id = @endpoint_id AND status = 'pending';

-- name: RotateWebhookSecret :one
UPDATE webhook_endpoints
SET previous_secret            = secret,
    previous_secret_expires_at = now() + make_interval(secs => @overlap_seconds),
    secret                     = @secret
WHERE id = @id AND merchant_id = @merchant_id AND deleted_at IS NULL
RETURNING *;

-- name: InsertWebhookDeliveries :exec
INSERT INTO webhook_deliveries (endpoint_id, merchant_id, event_id, event_type, payload)
SELECT e.id, e.merchant_id, @event_id, @event_type, @payload
FROM webhook_endpoints e
WHERE e.merchant_id = @merchant_id AND e.enabled AND e.deleted_at IS NULL
-- Without this lock, a delivery could appear after its endpoint's deletion.
FOR SHARE
ON CONFLICT (endpoint_id, event_id) DO NOTHING;

-- name: ClaimWebhookDeliveries :many
-- Each place goes to the endpoint with the fewest requests in progress, and no endpoint
-- gets more than endpoint_limit. in_progress has one endpoint ID per request.
WITH due AS (
    SELECT p.id
    FROM webhook_deliveries p
    WHERE p.id IN (
        SELECT next.id
        FROM webhook_endpoints pe
        LEFT JOIN (
            SELECT endpoint_id, count(*) AS requests
            FROM unnest(@in_progress::uuid[]) AS endpoint_id
            GROUP BY endpoint_id
        ) busy ON busy.endpoint_id = pe.id
        CROSS JOIN LATERAL (
            SELECT w.id, w.next_attempt_at,
                   coalesce(busy.requests, 0) + row_number() OVER (ORDER BY w.next_attempt_at) AS place
            FROM webhook_deliveries w
            WHERE w.endpoint_id = pe.id AND w.status = 'pending' AND w.next_attempt_at <= now()
            ORDER BY w.next_attempt_at
            LIMIT @endpoint_limit
        ) next
        WHERE pe.enabled AND pe.deleted_at IS NULL AND next.place <= @endpoint_limit
        ORDER BY next.place, next.next_attempt_at
        LIMIT @batch_size
    )
    -- Another worker may have claimed it in the meantime. Do not compare status here: with
    -- statistics from an empty queue, PostgreSQL would read the whole queue.
    AND p.next_attempt_at <= now()
    FOR UPDATE SKIP LOCKED
)
UPDATE webhook_deliveries d
SET next_attempt_at = now() + make_interval(secs => @lease_seconds), attempts = d.attempts + 1
FROM due, webhook_endpoints e
WHERE d.id = due.id AND e.id = d.endpoint_id
RETURNING d.id, d.endpoint_id, d.event_id, d.payload, d.attempts, e.url, e.secret,
          (CASE WHEN e.previous_secret_expires_at > now() THEN e.previous_secret END)::bytea AS previous_secret;

-- name: RecordWebhookAttempt :exec
-- Only a pending delivery has next_attempt_at. ClaimWebhookDeliveries explains why this
-- does not compare status.
UPDATE webhook_deliveries
SET status           = @status,
    next_attempt_at  = CASE WHEN @status = 'pending' THEN now() + make_interval(secs => @retry_in_seconds) END,
    delivered_at     = CASE WHEN @status = 'delivered' THEN now() END,
    last_status_code = @last_status_code,
    last_error       = @last_error
WHERE id = @id AND next_attempt_at IS NOT NULL AND attempts = @attempts;

-- name: ListWebhookDeliveries :many
SELECT * FROM webhook_deliveries
WHERE merchant_id = @merchant_id
  AND (sqlc.narg(before)::uuid IS NULL OR id < sqlc.narg(before))
ORDER BY id DESC
LIMIT @page_size;

-- name: ReplayWebhookDelivery :one
UPDATE webhook_deliveries d
SET status = 'pending', attempts = 0, next_attempt_at = now(), delivered_at = NULL
FROM webhook_endpoints e
WHERE d.id = @id AND d.merchant_id = @merchant_id AND e.id = d.endpoint_id AND e.deleted_at IS NULL
RETURNING d.*;

-- name: InsertProviderWebhookEvent :exec
INSERT INTO provider_webhook_events (provider, event_id, reference, matched)
VALUES (@provider, @event_id, @reference::uuid,
        EXISTS (SELECT FROM provider_operations o WHERE o.id = @reference::uuid AND o.provider = @provider))
ON CONFLICT DO NOTHING;

-- name: DeleteOldWebhookDeliveries :exec
-- A disabled endpoint keeps its pending deliveries until it is enabled again.
DELETE FROM webhook_deliveries
WHERE created_at < now() - make_interval(secs => @retention_seconds) AND status <> 'pending';

-- name: DeleteOldProviderWebhookEvents :exec
DELETE FROM provider_webhook_events WHERE received_at < now() - make_interval(secs => @retention_seconds);

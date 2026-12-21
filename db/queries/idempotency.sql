-- name: InsertIdempotencyKey :execrows
INSERT INTO idempotency_keys (merchant_id, key, request_hash, resource_id, locked_until)
VALUES (@merchant_id, @key, @request_hash, @resource_id, now() + make_interval(secs => @lease_seconds))
ON CONFLICT (merchant_id, key) DO NOTHING;

-- name: GetIdempotencyKey :one
SELECT sqlc.embed(idempotency_keys), (locked_until > now())::boolean AS locked
FROM idempotency_keys
WHERE merchant_id = @merchant_id AND key = @key;

-- name: CompleteIdempotencyKey :exec
UPDATE idempotency_keys
SET response_status = @response_status, response_body = @response_body
WHERE merchant_id = @merchant_id AND key = @key AND response_status IS NULL;

-- name: DeleteOldIdempotencyKeys :execrows
DELETE FROM idempotency_keys
WHERE created_at < now() - make_interval(secs => @retention_seconds);

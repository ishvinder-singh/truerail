-- name: InsertPayment :one
INSERT INTO payments (id, merchant_id, amount, currency, capture_method, payment_token, reference, metadata, route, expires_at)
VALUES (@id, @merchant_id, @amount, @currency, @capture_method, @payment_token, @reference, @metadata, @route,
        now() + make_interval(secs => @ttl_seconds))
RETURNING *;

-- name: GetPayment :one
SELECT * FROM payments WHERE id = @id AND merchant_id = @merchant_id;

-- name: LockPayment :one
SELECT sqlc.embed(payments), (expires_at <= now())::boolean AS expired
FROM payments
WHERE id = @id
FOR UPDATE;

-- name: LockPaymentOfOperation :one
SELECT sqlc.embed(payments), (expires_at <= now())::boolean AS expired
FROM payments
WHERE id = (SELECT payment_id FROM provider_operations o WHERE o.id = @operation_id)
FOR UPDATE;

-- name: LockMerchantPayment :one
SELECT sqlc.embed(payments), (expires_at <= now())::boolean AS expired
FROM payments
WHERE id = @id AND merchant_id = @merchant_id
FOR UPDATE;

-- name: UpdatePayment :one
UPDATE payments
SET status                   = @status,
    failure_code             = @failure_code,
    provider                 = @provider,
    capture_amount           = @capture_amount,
    amount_captured          = @amount_captured,
    amount_refund_pending    = @amount_refund_pending,
    amount_refunded          = @amount_refunded,
    fee                      = @fee,
    cancel_requested_at      = @cancel_requested_at,
    authorization_expires_at = @authorization_expires_at,
    version                  = version + 1,
    updated_at               = now()
WHERE id = @id
RETURNING *;

-- name: ListPayments :many
SELECT *
FROM payments
WHERE merchant_id = @merchant_id
  AND (sqlc.narg(before)::uuid IS NULL OR id < sqlc.narg(before))
  AND (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status))
ORDER BY id DESC
LIMIT @page_size;

-- name: ListExpiredAuthorizations :many
SELECT id
FROM payments
WHERE status = 'authorized' AND authorization_expires_at <= now()
ORDER BY authorization_expires_at
LIMIT @batch_size;

-- name: InsertTransition :exec
INSERT INTO payment_transitions (payment_id, from_status, to_status, reason)
VALUES (@payment_id, @from_status, @to_status, @reason);

-- name: ListTransitions :many
SELECT * FROM payment_transitions WHERE payment_id = @payment_id ORDER BY id;

-- name: GetMerchantCurrency :one
SELECT * FROM merchant_currencies WHERE merchant_id = @merchant_id AND currency = @currency;

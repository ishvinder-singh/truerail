-- name: InsertRefund :one
INSERT INTO refunds (id, payment_id, merchant_id, amount, currency)
VALUES (@id, @payment_id, @merchant_id, @amount, @currency)
RETURNING *;

-- name: GetRefund :one
SELECT * FROM refunds WHERE id = @id AND merchant_id = @merchant_id;

-- name: GetRefundByID :one
SELECT * FROM refunds WHERE id = @id;

-- name: ListRefunds :many
SELECT * FROM refunds WHERE payment_id = @payment_id ORDER BY id;

-- name: FinishRefund :one
UPDATE refunds
SET status = @status, failure_code = @failure_code, updated_at = now()
WHERE id = @id AND status = 'pending'
RETURNING *;

-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (id, merchant_id, payment_id, type, payload, traceparent)
VALUES (@id, @merchant_id, @payment_id, @type, @payload, @traceparent);

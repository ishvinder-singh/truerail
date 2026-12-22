-- +goose Up
-- No query looks for pending refunds. The worker finds them through provider_operations.
DROP INDEX refunds_pending_idx;

-- +goose Down
CREATE INDEX refunds_pending_idx ON refunds (updated_at) WHERE status = 'pending';

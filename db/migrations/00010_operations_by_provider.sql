-- +goose Up
-- The worker claims the due operations of each provider separately.
-- DROP INDEX comes first because it takes the strongest lock. After CREATE INDEX, it could
-- deadlock with a transaction that has read the table and then writes to it.
DROP INDEX provider_operations_due_idx;
CREATE INDEX provider_operations_provider_due_idx ON provider_operations (provider, next_run_at) WHERE next_run_at IS NOT NULL;

-- +goose Down
DROP INDEX provider_operations_provider_due_idx;
CREATE INDEX provider_operations_due_idx ON provider_operations (next_run_at) WHERE next_run_at IS NOT NULL;

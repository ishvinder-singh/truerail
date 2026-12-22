-- +goose Up
GRANT DELETE ON webhook_deliveries, provider_webhook_events TO truerail_app;
CREATE INDEX webhook_deliveries_age_idx ON webhook_deliveries (created_at);
CREATE INDEX provider_webhook_events_age_idx ON provider_webhook_events (received_at);

-- +goose Down
DROP INDEX provider_webhook_events_age_idx;
DROP INDEX webhook_deliveries_age_idx;
REVOKE DELETE ON webhook_deliveries, provider_webhook_events FROM truerail_app;

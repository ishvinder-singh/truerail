-- +goose Up
CREATE TABLE consumed_events (
    consumer    text        NOT NULL,
    event_id    uuid        NOT NULL,
    consumed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

CREATE INDEX consumed_events_age_idx ON consumed_events (consumed_at);

CREATE TABLE webhook_endpoints (
    id                         uuid PRIMARY KEY,
    merchant_id                uuid        NOT NULL REFERENCES merchants (id),
    url                        text        NOT NULL CHECK (length(url) BETWEEN 1 AND 2000),
    enabled                    boolean     NOT NULL DEFAULT true,
    -- Encrypted with AES-256-GCM.
    secret                     bytea       NOT NULL,
    previous_secret            bytea,
    previous_secret_expires_at timestamptz,
    created_at                 timestamptz NOT NULL DEFAULT now(),
    deleted_at                 timestamptz,
    CHECK ((previous_secret IS NULL) = (previous_secret_expires_at IS NULL))
);

CREATE INDEX webhook_endpoints_merchant_idx ON webhook_endpoints (merchant_id) WHERE deleted_at IS NULL;

CREATE TABLE webhook_deliveries (
    id               uuid PRIMARY KEY DEFAULT uuidv7(),
    endpoint_id      uuid        NOT NULL REFERENCES webhook_endpoints (id),
    merchant_id      uuid        NOT NULL REFERENCES merchants (id),
    event_id         uuid        NOT NULL,
    event_type       text        NOT NULL,
    -- The exact bytes that are signed and sent.
    payload          bytea       NOT NULL,
    status           text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'exhausted', 'cancelled')),
    attempts         integer     NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz DEFAULT now(),
    last_status_code integer,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    delivered_at     timestamptz,
    UNIQUE (endpoint_id, event_id),
    CHECK ((status = 'pending') = (next_attempt_at IS NOT NULL)),
    CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
);

CREATE INDEX webhook_deliveries_due_idx ON webhook_deliveries (next_attempt_at) WHERE status = 'pending';
CREATE INDEX webhook_deliveries_merchant_idx ON webhook_deliveries (merchant_id, id DESC);

CREATE TABLE provider_webhook_events (
    provider    text        NOT NULL,
    event_id    text        NOT NULL,
    reference   uuid        NOT NULL,
    -- False if no operation has this reference.
    matched     boolean     NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (provider, event_id)
);

CREATE INDEX provider_webhook_events_reference_idx ON provider_webhook_events (reference);

CREATE TABLE daily_stats (
    merchant_id     uuid   NOT NULL REFERENCES merchants (id),
    day             date   NOT NULL,
    currency        text   NOT NULL,
    captured_count  bigint NOT NULL DEFAULT 0,
    captured_amount bigint NOT NULL DEFAULT 0,
    fee_amount      bigint NOT NULL DEFAULT 0,
    refunded_count  bigint NOT NULL DEFAULT 0,
    refunded_amount bigint NOT NULL DEFAULT 0,
    failed_count    bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (merchant_id, day, currency)
);

GRANT SELECT, INSERT, DELETE ON consumed_events TO truerail_app;
GRANT SELECT, INSERT, UPDATE ON webhook_endpoints, webhook_deliveries, daily_stats TO truerail_app;
GRANT SELECT, INSERT ON provider_webhook_events TO truerail_app;
GRANT DELETE ON outbox_events TO truerail_app;

-- +goose Down
DROP TABLE daily_stats;
DROP TABLE provider_webhook_events;
DROP TABLE webhook_deliveries;
DROP TABLE webhook_endpoints;
DROP TABLE consumed_events;

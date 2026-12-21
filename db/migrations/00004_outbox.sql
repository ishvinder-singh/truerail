-- +goose Up
CREATE TABLE outbox_events (
    id           uuid PRIMARY KEY,
    -- Writers hold the payment's row lock, so a payment's events are numbered in commit order.
    sequence     bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    merchant_id  uuid        NOT NULL REFERENCES merchants (id),
    payment_id   uuid        NOT NULL REFERENCES payments (id),
    type         text        NOT NULL,
    payload      jsonb       NOT NULL,
    traceparent  text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_events_unpublished_idx ON outbox_events (sequence) WHERE published_at IS NULL;
CREATE INDEX outbox_events_payment_idx ON outbox_events (payment_id, sequence);

GRANT SELECT, INSERT, UPDATE ON outbox_events TO truerail_app;

-- +goose Down
DROP TABLE outbox_events;

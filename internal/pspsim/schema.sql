CREATE TABLE IF NOT EXISTS charges (
    id              uuid PRIMARY KEY,
    provider        text        NOT NULL,
    reference       uuid        NOT NULL,
    token           text        NOT NULL,
    amount          bigint      NOT NULL CHECK (amount > 0),
    currency        text        NOT NULL,
    captured_amount bigint      NOT NULL DEFAULT 0 CHECK (captured_amount BETWEEN 0 AND amount),
    refunded_amount bigint      NOT NULL DEFAULT 0 CHECK (refunded_amount BETWEEN 0 AND captured_amount),
    voided          boolean     NOT NULL DEFAULT false,
    created_at      timestamptz NOT NULL DEFAULT now(),
    CHECK (NOT (voided AND captured_amount > 0))
);
CREATE INDEX IF NOT EXISTS charges_reference_idx ON charges (reference);

CREATE TABLE IF NOT EXISTS operations (
    id           uuid PRIMARY KEY,
    provider     text        NOT NULL,
    kind         text        NOT NULL,
    reference    uuid        NOT NULL,
    charge_id    uuid REFERENCES charges (id),
    amount       bigint      NOT NULL,
    currency     text        NOT NULL,
    decline_code text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS operations_reference_idx ON operations (provider, reference, created_at);

CREATE TABLE IF NOT EXISTS cancelled_references (
    provider  text NOT NULL,
    reference uuid NOT NULL,
    PRIMARY KEY (provider, reference)
);

CREATE TABLE IF NOT EXISTS calls (
    provider  text    NOT NULL,
    reference uuid    NOT NULL,
    count     integer NOT NULL,
    PRIMARY KEY (provider, reference)
);

ALTER TABLE operations ADD COLUMN IF NOT EXISTS settlement_id text;
CREATE INDEX IF NOT EXISTS operations_settlement_idx ON operations (provider, settlement_id, created_at);

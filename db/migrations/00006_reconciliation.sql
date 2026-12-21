-- +goose Up
CREATE TABLE settlement_files (
    id            uuid PRIMARY KEY,
    provider      text        NOT NULL,
    -- The provider's own name for this settlement.
    settlement_id text        NOT NULL CHECK (length(settlement_id) BETWEEN 1 AND 100),
    content_hash  bytea       NOT NULL CHECK (octet_length(content_hash) = 32),
    imported_by   uuid        NOT NULL REFERENCES api_keys (id),
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (provider, settlement_id)
);

CREATE TABLE settlement_rows (
    id             uuid PRIMARY KEY DEFAULT uuidv7(),
    file_id        uuid        NOT NULL REFERENCES settlement_files (id),
    line           integer     NOT NULL CHECK (line > 0),
    -- Text, because a provider may report a reference that is not ours.
    reference      text        NOT NULL,
    type           text        NOT NULL CHECK (type IN ('capture', 'refund')),
    transaction_id text        NOT NULL,
    currency       text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    -- Refunds are negative.
    gross          bigint      NOT NULL CHECK (gross <> 0),
    fee            bigint      NOT NULL,
    net            bigint      NOT NULL,
    result         text        NOT NULL DEFAULT 'pending' CHECK (result IN (
        'pending', 'matched', 'missing_in_truerail', 'amount_mismatch', 'status_mismatch', 'duplicate')),
    operation_id   uuid REFERENCES provider_operations (id),
    processed_at   timestamptz,
    UNIQUE (file_id, line),
    CHECK (net = gross - fee),
    CHECK ((gross > 0) = (type = 'capture')),
    CHECK ((result = 'pending') = (processed_at IS NULL))
);

CREATE INDEX settlement_rows_pending_idx ON settlement_rows (id) WHERE result = 'pending';
CREATE UNIQUE INDEX operation_settled_once ON settlement_rows (operation_id)
    WHERE result IN ('matched', 'amount_mismatch');

-- Set once a settlement row or a write-off has cleared the money this operation moved.
ALTER TABLE provider_operations ADD COLUMN settled_at timestamptz;
CREATE INDEX provider_operations_unsettled_idx ON provider_operations (updated_at)
    WHERE settled_at IS NULL AND state = 'succeeded' AND kind IN ('capture', 'refund');

-- Everything that a person must decide.
CREATE TABLE exceptions (
    id                uuid PRIMARY KEY DEFAULT uuidv7(),
    kind              text        NOT NULL CHECK (kind IN (
        'missing_in_truerail', 'amount_mismatch', 'status_mismatch', 'duplicate',
        'missing_at_provider', 'unresolved_operation', 'provider_contradiction')),
    provider          text        NOT NULL,
    currency          text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    -- What the provider still owes. Negative if it paid too much.
    amount            bigint      NOT NULL,
    detail            text        NOT NULL,
    operation_id      uuid REFERENCES provider_operations (id),
    settlement_row_id uuid UNIQUE REFERENCES settlement_rows (id),
    status            text        NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'resolved')),
    action            text CHECK (action IN (
        'none', 'write_off', 'provider_receivable', 'mark_processed', 'mark_not_processed')),
    note              text,
    -- NULL if Truerail resolved it.
    resolved_by       uuid REFERENCES api_keys (id),
    created_at        timestamptz NOT NULL DEFAULT now(),
    resolved_at       timestamptz,
    CHECK (operation_id IS NOT NULL OR settlement_row_id IS NOT NULL),
    CHECK ((status = 'resolved') = (resolved_at IS NOT NULL)),
    CHECK ((status = 'resolved') = (action IS NOT NULL)),
    CHECK ((status = 'resolved') = (note IS NOT NULL))
);

CREATE INDEX exceptions_status_idx ON exceptions (status, id DESC);
CREATE UNIQUE INDEX one_open_exception_per_operation ON exceptions (operation_id, kind)
    WHERE status = 'open' AND settlement_row_id IS NULL;

GRANT SELECT, INSERT ON settlement_files TO truerail_app;
GRANT SELECT, INSERT, UPDATE ON settlement_rows, exceptions TO truerail_app;

-- +goose Down
DROP TABLE exceptions;
ALTER TABLE provider_operations DROP COLUMN settled_at;
DROP TABLE settlement_rows;
DROP TABLE settlement_files;

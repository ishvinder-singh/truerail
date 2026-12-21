-- +goose Up
CREATE TABLE api_keys (
    id          uuid PRIMARY KEY,
    role        text        NOT NULL CHECK (role IN ('merchant', 'admin')),
    merchant_id uuid REFERENCES merchants (id),
    secret_hash bytea       NOT NULL CHECK (octet_length(secret_hash) = 32),
    label       text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz,
    CHECK ((role = 'merchant') = (merchant_id IS NOT NULL))
);

CREATE INDEX api_keys_merchant_idx ON api_keys (merchant_id);

CREATE TABLE routing_rules (
    id          uuid PRIMARY KEY,
    merchant_id uuid        NOT NULL REFERENCES merchants (id),
    priority    integer     NOT NULL CHECK (priority >= 0),
    -- NULL matches every value.
    currency    text CHECK (currency IN ('EUR', 'USD', 'JPY')),
    min_amount  bigint CHECK (min_amount > 0),
    max_amount  bigint CHECK (max_amount > 0),
    providers   text[]      NOT NULL CHECK (cardinality(providers) > 0),
    created_at  timestamptz NOT NULL DEFAULT now(),
    CHECK (min_amount <= max_amount),
    UNIQUE (merchant_id, priority)
);

CREATE TABLE payments (
    id                       uuid PRIMARY KEY,
    merchant_id              uuid        NOT NULL REFERENCES merchants (id),
    amount                   bigint      NOT NULL CHECK (amount BETWEEN 1 AND 99999999),
    currency                 text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    capture_method           text        NOT NULL CHECK (capture_method IN ('automatic', 'manual')),
    payment_token            text        NOT NULL,
    reference                text,
    metadata                 jsonb       NOT NULL DEFAULT '{}',
    status                   text        NOT NULL DEFAULT 'processing' CHECK (status IN (
        'processing', 'authorized', 'capture_pending', 'captured', 'void_pending', 'cancelled', 'failed')),
    failure_code             text,
    -- Providers to try, in order, fixed when the payment is created.
    route                    text[]      NOT NULL,
    provider                 text,
    capture_amount           bigint CHECK (capture_amount BETWEEN 1 AND amount),
    amount_captured          bigint      NOT NULL DEFAULT 0 CHECK (amount_captured BETWEEN 0 AND amount),
    amount_refund_pending    bigint      NOT NULL DEFAULT 0 CHECK (amount_refund_pending >= 0),
    amount_refunded          bigint      NOT NULL DEFAULT 0 CHECK (amount_refunded >= 0),
    fee                      bigint      NOT NULL DEFAULT 0 CHECK (fee BETWEEN 0 AND amount_captured),
    cancel_requested_at      timestamptz,
    expires_at               timestamptz NOT NULL,
    authorization_expires_at timestamptz,
    version                  bigint      NOT NULL DEFAULT 1,
    created_at               timestamptz NOT NULL DEFAULT now(),
    updated_at               timestamptz NOT NULL DEFAULT now(),
    CHECK (amount_refund_pending + amount_refunded <= amount_captured),
    CHECK ((status = 'failed') = (failure_code IS NOT NULL)),
    CHECK ((status = 'captured') = (amount_captured > 0)),
    CHECK (status NOT IN ('authorized', 'capture_pending', 'captured', 'void_pending') OR provider IS NOT NULL)
);

CREATE INDEX payments_merchant_idx ON payments (merchant_id, id DESC);
CREATE INDEX payments_authorization_expiry_idx ON payments (authorization_expires_at)
    WHERE status = 'authorized';

CREATE TABLE payment_transitions (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id  uuid        NOT NULL REFERENCES payments (id),
    from_status text,
    to_status   text        NOT NULL,
    reason      text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX payment_transitions_payment_idx ON payment_transitions (payment_id, id);

CREATE TABLE refunds (
    id           uuid PRIMARY KEY,
    payment_id   uuid        NOT NULL REFERENCES payments (id),
    merchant_id  uuid        NOT NULL REFERENCES merchants (id),
    amount       bigint      NOT NULL CHECK (amount > 0),
    currency     text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    status       text        NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'succeeded', 'failed')),
    failure_code text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    CHECK ((status = 'failed') = (failure_code IS NOT NULL))
);

CREATE INDEX refunds_payment_idx ON refunds (payment_id);
CREATE INDEX refunds_pending_idx ON refunds (updated_at) WHERE status = 'pending';

CREATE TABLE provider_operations (
    -- Also the reference sent to the provider.
    id                      uuid PRIMARY KEY,
    payment_id              uuid        NOT NULL REFERENCES payments (id),
    kind                    text        NOT NULL CHECK (kind IN ('authorize', 'capture', 'void', 'refund')),
    provider                text        NOT NULL,
    amount                  bigint      NOT NULL CHECK (amount > 0),
    currency                text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    state                   text        NOT NULL DEFAULT 'pending' CHECK (state IN (
        'pending', 'succeeded', 'declined', 'failed', 'unknown', 'orphaned')),
    target_operation_id     uuid REFERENCES provider_operations (id),
    refund_id               uuid REFERENCES refunds (id),
    provider_transaction_id text,
    decline_code            text,
    decline_is_final        boolean     NOT NULL DEFAULT false,
    error                   text,
    -- When the latest request was sent. NULL proves that none was.
    started_at              timestamptz,
    -- When the worker must look at this row again. NULL when nothing is left to do.
    next_run_at             timestamptz,
    attempts                integer     NOT NULL DEFAULT 0,
    follow_ups_left         integer     NOT NULL DEFAULT 0,
    needs_review            boolean     NOT NULL DEFAULT false,
    created_at              timestamptz NOT NULL DEFAULT now(),
    updated_at              timestamptz NOT NULL DEFAULT now(),
    CHECK ((kind = 'authorize') = (target_operation_id IS NULL)),
    CHECK ((kind = 'refund') = (refund_id IS NOT NULL)),
    CHECK (state <> 'orphaned' OR kind = 'authorize'),
    CHECK (state NOT IN ('succeeded', 'orphaned') OR provider_transaction_id IS NOT NULL),
    CHECK (state NOT IN ('pending', 'unknown') OR next_run_at IS NOT NULL)
);

CREATE INDEX provider_operations_payment_idx ON provider_operations (payment_id, id);
CREATE INDEX provider_operations_due_idx ON provider_operations (next_run_at) WHERE next_run_at IS NOT NULL;
CREATE INDEX provider_operations_review_idx ON provider_operations (created_at) WHERE needs_review;

CREATE UNIQUE INDEX one_live_authorization_per_payment ON provider_operations (payment_id)
    WHERE kind = 'authorize' AND state IN ('pending', 'unknown', 'succeeded');
CREATE UNIQUE INDEX one_authorization_per_provider ON provider_operations (payment_id, provider)
    WHERE kind = 'authorize';
CREATE UNIQUE INDEX one_live_capture_per_payment ON provider_operations (payment_id)
    WHERE kind = 'capture' AND state NOT IN ('failed', 'declined');
CREATE UNIQUE INDEX one_live_void_per_authorization ON provider_operations (target_operation_id)
    WHERE kind = 'void' AND state NOT IN ('failed', 'declined');
CREATE UNIQUE INDEX one_live_operation_per_refund ON provider_operations (refund_id)
    WHERE kind = 'refund' AND state NOT IN ('failed', 'declined');

CREATE TABLE idempotency_keys (
    merchant_id     uuid        NOT NULL REFERENCES merchants (id),
    key             text        NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
    request_hash    bytea       NOT NULL CHECK (octet_length(request_hash) = 32),
    resource_id     uuid        NOT NULL,
    locked_until    timestamptz NOT NULL,
    response_status integer,
    response_body   bytea,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (merchant_id, key),
    CHECK ((response_status IS NULL) = (response_body IS NULL))
);

CREATE INDEX idempotency_keys_created_idx ON idempotency_keys (created_at);

GRANT SELECT, INSERT, UPDATE ON api_keys, payments, refunds, provider_operations, idempotency_keys TO truerail_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON routing_rules TO truerail_app;
GRANT SELECT, INSERT ON payment_transitions TO truerail_app;
GRANT DELETE ON idempotency_keys TO truerail_app;

-- +goose Down
DROP TABLE idempotency_keys;
DROP TABLE provider_operations;
DROP TABLE refunds;
DROP TABLE payment_transitions;
DROP TABLE payments;
DROP TABLE routing_rules;
DROP TABLE api_keys;

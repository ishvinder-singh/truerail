-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'truerail_app') THEN
        CREATE ROLE truerail_app NOLOGIN;
    END IF;
END
$$;
-- +goose StatementEnd

GRANT USAGE ON SCHEMA public TO truerail_app;

CREATE TABLE merchants (
    id         uuid PRIMARY KEY,
    name       text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    status     text        NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE merchant_currencies (
    merchant_id            uuid   NOT NULL REFERENCES merchants (id),
    currency               text   NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    fee_bps                bigint NOT NULL CHECK (fee_bps BETWEEN 0 AND 10000),
    fee_fixed              bigint NOT NULL CHECK (fee_fixed BETWEEN 0 AND 99999999),
    negative_balance_limit bigint NOT NULL CHECK (negative_balance_limit >= 0),
    PRIMARY KEY (merchant_id, currency)
);

GRANT SELECT, INSERT, UPDATE ON merchants, merchant_currencies TO truerail_app;

-- +goose Down
DROP TABLE merchant_currencies;
DROP TABLE merchants;

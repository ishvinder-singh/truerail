-- +goose Up
CREATE TABLE ledger_accounts (
    id          uuid PRIMARY KEY,
    kind        text        NOT NULL CHECK (kind IN (
        'provider_receivable', 'bank', 'provider_fee_expense', 'suspense',
        'merchant_payable', 'refund_reserve', 'fee_revenue')),
    -- Merchant ID or provider name. Empty for accounts Truerail owns.
    owner       text        NOT NULL,
    currency    text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    normal_side text        NOT NULL CHECK (normal_side IN ('debit', 'credit')),
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (kind, owner, currency),
    UNIQUE (id, currency)
);

CREATE INDEX ledger_accounts_owner_idx ON ledger_accounts (owner);

CREATE TABLE ledger_transactions (
    id           uuid PRIMARY KEY,
    source_type  text        NOT NULL,
    source_id    uuid        NOT NULL,
    kind         text        NOT NULL,
    -- Lets the trigger below reject entries added after this transaction committed.
    created_xact xid8        NOT NULL DEFAULT pg_current_xact_id(),
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (source_type, source_id, kind)
);

CREATE TABLE ledger_entries (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id uuid   NOT NULL REFERENCES ledger_transactions (id),
    account_id     uuid   NOT NULL,
    currency       text   NOT NULL,
    side           text   NOT NULL CHECK (side IN ('debit', 'credit')),
    amount         bigint NOT NULL CHECK (amount > 0),
    FOREIGN KEY (account_id, currency) REFERENCES ledger_accounts (id, currency)
);

CREATE INDEX ledger_entries_transaction_idx ON ledger_entries (transaction_id);
CREATE INDEX ledger_entries_account_idx ON ledger_entries (account_id, id) INCLUDE (side, amount);

-- Only merchant accounts have a row here. A shared account such as
-- provider_receivable would make every payment wait on one row lock.
CREATE TABLE ledger_balances (
    account_id uuid PRIMARY KEY REFERENCES ledger_accounts (id),
    balance    bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- +goose StatementBegin
CREATE FUNCTION ledger_check_open() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    IF NOT EXISTS (SELECT
                   FROM ledger_transactions
                   WHERE id = NEW.transaction_id
                     AND created_xact = pg_current_xact_id()) THEN
        RAISE EXCEPTION 'ledger transaction % is closed', NEW.transaction_id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION ledger_check_balanced() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    IF NOT EXISTS (SELECT FROM ledger_entries WHERE transaction_id = NEW.id) THEN
        RAISE EXCEPTION 'ledger transaction % has no entries', NEW.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    IF EXISTS (SELECT
               FROM ledger_entries
               WHERE transaction_id = NEW.id
               GROUP BY currency
               HAVING sum(CASE side WHEN 'debit' THEN amount ELSE -amount END) <> 0) THEN
        RAISE EXCEPTION 'ledger transaction % does not balance', NEW.id
            USING ERRCODE = 'integrity_constraint_violation';
    END IF;
    RETURN NULL;
END
$$;

CREATE FUNCTION ledger_reject_change() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    RAISE EXCEPTION '% is append-only', TG_TABLE_NAME
        USING ERRCODE = 'integrity_constraint_violation';
END
$$;
-- +goose StatementEnd

CREATE TRIGGER ledger_entries_open
    BEFORE INSERT ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_check_open();

-- Runs at commit. ledger_check_open guarantees no entry can arrive later.
CREATE CONSTRAINT TRIGGER ledger_transactions_balanced
    AFTER INSERT ON ledger_transactions
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_balanced();

CREATE TRIGGER ledger_entries_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON ledger_entries
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_change();

CREATE TRIGGER ledger_transactions_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON ledger_transactions
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_change();

GRANT SELECT, INSERT ON ledger_accounts, ledger_transactions, ledger_entries TO truerail_app;
GRANT SELECT, INSERT, UPDATE ON ledger_balances TO truerail_app;

-- +goose Down
DROP TABLE ledger_balances;
DROP TABLE ledger_entries;
DROP TABLE ledger_transactions;
DROP TABLE ledger_accounts;
DROP FUNCTION ledger_reject_change;
DROP FUNCTION ledger_check_balanced;
DROP FUNCTION ledger_check_open;

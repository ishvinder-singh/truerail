-- name: EnsureLedgerAccount :exec
INSERT INTO ledger_accounts (id, kind, owner, currency, normal_side)
VALUES (@id, @kind, @owner, @currency, @normal_side)
ON CONFLICT (kind, owner, currency) DO NOTHING;

-- name: GetLedgerAccountID :one
SELECT id
FROM ledger_accounts
WHERE kind = @kind AND owner = @owner AND currency = @currency;

-- name: InsertLedgerTransaction :execrows
INSERT INTO ledger_transactions (id, source_type, source_id, kind)
VALUES (@id, @source_type, @source_id, @kind)
ON CONFLICT (source_type, source_id, kind) DO NOTHING;

-- name: InsertLedgerEntry :exec
INSERT INTO ledger_entries (transaction_id, account_id, currency, side, amount)
VALUES (@transaction_id, @account_id, @currency, @side, @amount);

-- name: EnsureLedgerBalance :exec
INSERT INTO ledger_balances (account_id)
VALUES (@account_id)
ON CONFLICT (account_id) DO NOTHING;

-- name: LockLedgerBalance :one
SELECT balance
FROM ledger_balances
WHERE account_id = @account_id
FOR UPDATE;

-- name: SetLedgerBalance :exec
UPDATE ledger_balances
SET balance = @balance, updated_at = now()
WHERE account_id = @account_id;

-- name: SumLedgerAccount :one
SELECT coalesce(sum(CASE WHEN e.side = a.normal_side THEN e.amount ELSE -e.amount END), 0)::bigint AS balance
FROM ledger_accounts a
LEFT JOIN ledger_entries e ON e.account_id = a.id
WHERE a.kind = @kind AND a.owner = @owner AND a.currency = @currency;

-- name: ListLedgerImbalances :many
SELECT currency, sum(CASE side WHEN 'debit' THEN amount ELSE -amount END)::bigint AS difference
FROM ledger_entries
GROUP BY currency
HAVING sum(CASE side WHEN 'debit' THEN amount ELSE -amount END) <> 0;

-- name: ListLedgerBalanceDrift :many
SELECT a.kind, a.owner, a.currency, b.balance AS stored, coalesce(s.balance, 0)::bigint AS computed
FROM ledger_balances b
JOIN ledger_accounts a ON a.id = b.account_id
LEFT JOIN LATERAL (
    SELECT sum(CASE WHEN e.side = a.normal_side THEN e.amount ELSE -e.amount END) AS balance
    FROM ledger_entries e
    WHERE e.account_id = a.id
) s ON true
WHERE b.balance <> coalesce(s.balance, 0);

-- name: EnsureLedgerAccount :exec
INSERT INTO ledger_accounts (id, kind, owner, currency, normal_side)
VALUES (@id, @kind, @owner, @currency, @normal_side)
ON CONFLICT (kind, owner, currency) DO NOTHING;

-- name: FindLedgerAccounts :many
SELECT a.id, a.kind, a.owner, a.currency
FROM ledger_accounts a
JOIN (SELECT unnest(@kinds::text[]) AS kind, unnest(@owners::text[]) AS owner, unnest(@currencies::text[]) AS currency) wanted
    ON a.kind = wanted.kind AND a.owner = wanted.owner AND a.currency = wanted.currency;

-- name: InsertLedgerTransaction :execrows
INSERT INTO ledger_transactions (id, source_type, source_id, kind)
VALUES (@id, @source_type, @source_id, @kind)
ON CONFLICT (source_type, source_id, kind) DO NOTHING;

-- name: InsertLedgerEntries :exec
INSERT INTO ledger_entries (transaction_id, account_id, currency, side, amount)
SELECT @transaction_id, unnest(@account_ids::uuid[]), unnest(@currencies::text[]), unnest(@sides::text[]), unnest(@amounts::bigint[]);

-- name: AddToLedgerBalance :one
INSERT INTO ledger_balances AS b (account_id, balance)
VALUES (@account_id, @change)
ON CONFLICT (account_id) DO UPDATE
SET balance = b.balance + excluded.balance, updated_at = now()
RETURNING balance;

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

-- name: ListMerchantBalances :many
SELECT c.currency,
       coalesce(max(b.balance) FILTER (WHERE a.kind = 'merchant_payable'), 0)::bigint AS available,
       coalesce(max(b.balance) FILTER (WHERE a.kind = 'refund_reserve'), 0)::bigint AS refund_reserve
FROM merchant_currencies c
LEFT JOIN ledger_accounts a ON a.owner = c.merchant_id::text AND a.currency = c.currency
LEFT JOIN ledger_balances b ON b.account_id = a.id
WHERE c.merchant_id = @merchant_id
GROUP BY c.currency
ORDER BY c.currency;

-- name: ListMerchantLedgerEntries :many
SELECT e.id, e.transaction_id, a.kind AS account, e.side, e.amount, e.currency,
       t.source_type, t.source_id, t.kind, t.created_at
FROM ledger_accounts a
-- Reading a page per account keeps PostgreSQL from searching other merchants' entries.
CROSS JOIN LATERAL (
    SELECT *
    FROM ledger_entries
    WHERE account_id = a.id AND (sqlc.narg(before)::bigint IS NULL OR id < sqlc.narg(before))
    ORDER BY id DESC
    LIMIT @page_size
) e
JOIN ledger_transactions t ON t.id = e.transaction_id
WHERE a.owner = @owner
  AND a.kind IN ('merchant_payable', 'refund_reserve')
ORDER BY e.id DESC
LIMIT @page_size;

-- name: ListAccountTotals :many
SELECT a.kind, a.currency, CASE WHEN a.kind IN ('merchant_payable', 'refund_reserve') THEN '' ELSE a.owner END::text AS owner,
       a.normal_side,
       coalesce(sum(CASE WHEN e.side = a.normal_side THEN e.amount ELSE -e.amount END), 0)::bigint AS balance
FROM ledger_accounts a
LEFT JOIN ledger_entries e ON e.account_id = a.id
GROUP BY 1, 2, 3, 4
ORDER BY 2, 1, 3;

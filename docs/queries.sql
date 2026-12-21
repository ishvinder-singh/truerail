-- Shows what Truerail stored. Connect to postgres://truerail:truerail@localhost:5432/truerail
-- Queries 1 to 5 describe the newest payment. To see another one, replace the first line of
-- the query with: WITH p AS (SELECT 'the ID'::uuid AS id)

-- 1. The payment. Amounts are in cents.
WITH p AS (SELECT id FROM payments ORDER BY created_at DESC LIMIT 1)
SELECT id, status, provider, amount, amount_captured, amount_refunded, fee, failure_code, version
FROM payments JOIN p USING (id);

-- 2. Every state change, with its reason.
WITH p AS (SELECT id FROM payments ORDER BY created_at DESC LIMIT 1)
SELECT from_status, to_status, reason, t.created_at
FROM payment_transitions t JOIN p ON p.id = t.payment_id ORDER BY t.id;

-- 3. Every call to a provider. The ID is the reference that the provider received.
WITH p AS (SELECT id FROM payments ORDER BY created_at DESC LIMIT 1)
SELECT o.id, kind, provider, state, amount, attempts, error, next_run_at
FROM provider_operations o JOIN p ON p.id = o.payment_id ORDER BY o.created_at;

-- 4. The ledger entries. Debits equal credits in each transaction.
WITH p AS (SELECT id FROM payments ORDER BY created_at DESC LIMIT 1),
     sources AS (SELECT o.id FROM provider_operations o JOIN p ON p.id = o.payment_id
                 UNION SELECT r.id FROM refunds r JOIN p ON p.id = r.payment_id
                 UNION SELECT id FROM p)
SELECT t.kind AS event, a.kind AS account, e.side, e.amount, e.currency
FROM ledger_transactions t
JOIN sources s ON s.id = t.source_id
JOIN ledger_entries e ON e.transaction_id = t.id
JOIN ledger_accounts a ON a.id = e.account_id
ORDER BY t.created_at, e.id;

-- 5. Its events, and which consumers have handled them.
WITH p AS (SELECT id FROM payments ORDER BY created_at DESC LIMIT 1)
SELECT o.type, o.published_at IS NOT NULL AS in_kafka,
       (SELECT array_agg(consumer ORDER BY consumer) FROM consumed_events c WHERE c.event_id = o.id) AS handled_by
FROM outbox_events o JOIN p ON p.id = o.payment_id ORDER BY o.sequence;

-- 6. The total of every account. Within a currency, debit accounts equal credit accounts.
SELECT a.currency, a.kind, a.normal_side,
       sum(CASE WHEN e.side = a.normal_side THEN e.amount ELSE -e.amount END) AS balance
FROM ledger_accounts a JOIN ledger_entries e ON e.account_id = a.id
GROUP BY 1, 2, 3 ORDER BY 1, 3 DESC, 2;

-- 7. Transactions that do not balance. This must return no rows.
SELECT transaction_id, currency, sum(CASE side WHEN 'debit' THEN amount ELSE -amount END) AS difference
FROM ledger_entries GROUP BY 1, 2 HAVING sum(CASE side WHEN 'debit' THEN amount ELSE -amount END) <> 0;

-- 8. Work that waits. Everything returns to 0 when the workers keep up.
SELECT (SELECT count(*) FROM provider_operations WHERE state IN ('pending', 'unknown')) AS unresolved_calls,
       (SELECT count(*) FROM outbox_events WHERE published_at IS NULL) AS unsent_events,
       (SELECT count(*) FROM webhook_deliveries WHERE status = 'pending') AS webhooks,
       (SELECT count(*) FROM settlement_rows WHERE result = 'pending') AS settlement_rows,
       (SELECT count(*) FROM exceptions WHERE status = 'open') AS open_exceptions;

-- 9. What the providers believe. Run this in the other database:
--    postgres://truerail:truerail@localhost:5432/pspsim
-- SELECT provider, reference, amount, captured_amount, refunded_amount, voided
-- FROM charges ORDER BY created_at DESC LIMIT 10;

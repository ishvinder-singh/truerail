# 4. The database guards the ledger

Accepted 2026-12-21.

## Context

A bug in Go code, a manual `UPDATE` or a future service could write entries that do not balance.

## Decision

PostgreSQL enforces the rules:

- A deferred trigger compares debits and credits per transaction and currency at commit.
- Triggers reject changes to entries, and the application's role has no right to make them.
- A unique key on the source lets each business event post once.

Merchant accounts have a balance row that is locked during posting, because refunds must respect a limit. System accounts such as `provider_receivable` have none. Every payment would wait for that lock.

## Consequences

- Corrections are new, reversing transactions.
- The balance of a system account is a sum over its entries, which gets slower as they grow.
- The worker recomputes all balances every 5 minutes, and an alert fires if a stored balance differs.

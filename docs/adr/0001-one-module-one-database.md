# 1. One module and one database

Accepted 2026-12-21.

## Context

A captured payment changes four things: its state, the ledger, the idempotency key and the event for other systems. If one of them is missing, the books are wrong or the merchant is never told.

## Decision

Truerail is one Go module with one PostgreSQL database. The API and the worker are separate processes that share both. The four changes commit in one transaction. A lint rule stops `ledger` from importing the other domain packages.

The provider simulator is a separate service with its own database, because the tests need records that Truerail cannot change.

## Consequences

- No saga and no distributed transaction.
- The API and the worker scale separately, but all writes go to one PostgreSQL server.
- A schema change must work with the old and the new version of both processes while they restart.

Rejected: a service each for payments, ledger and webhooks. Every capture would then need compensation steps for a ledger that is down.

# 2. Commit the intent before each provider call

Accepted 2026-12-21.

## Context

A provider call can time out after the provider has done the work. The process can also die between the call and the database write. In both cases money may have moved without a record.

## Decision

Each call has three steps:

1. Commit a `provider_operations` row with our own reference.
2. Call the provider with no transaction open.
3. Commit the result, the ledger entries, the event and the next operation in one transaction.

A result is `failed` only if the provider cannot have processed the request. Everything else is `unknown`. An `unknown` authorization blocks failover until a lookup, a cancel by reference or a webhook settles it.

## Consequences

- A crash leaves a row that says what was in progress. The worker finds it through `next_run_at`, which is the only work queue.
- Merchants must handle the status `processing`.
- A timeout delays the payment by seconds at `alpha`, and by at least 60 seconds at `bravo`, which cannot cancel a reference.

Rejected: Temporal and River. They would replace the recovery code that this project exists to show.

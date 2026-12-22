# Truerail

A payment orchestrator in Go. Merchants call one API, and Truerail charges their customers through several payment providers.

The hard part is a timeout. If a provider does not answer, the customer may or may not have been charged. Charging again can take the money twice, and giving up can lose a paid order. Truerail finds out what happened before it does anything else, and it records every cent in a double-entry ledger.

The providers in this repository are simulated and keep their own database. The tests compare that database with Truerail's ledger after every failure they cause.

## What happens on a timeout

```mermaid
sequenceDiagram
    participant M as Merchant
    participant T as Truerail
    participant A as Provider alpha
    participant B as Provider bravo
    M->>T: POST /v1/payments
    T->>T: Commit the intent to call alpha
    T-xA: Authorize €100
    Note over T,A: No answer. Was the card charged?
    T-->>M: 201, status "processing"
    T->>A: Look up our reference
    alt alpha has it
        T->>A: Capture
    else alpha does not have it yet
        T->>A: Cancel the reference, so that it cannot arrive late
        T->>B: Authorize €100
        T->>B: Capture
    end
    T->>M: Signed webhook "payment.captured"
```

## Test results

| Test | Result |
|---|---|
| `make chaos`: 10,000 payments with 15% faults while each container in turn gets SIGKILL, PostgreSQL included | 20 kills in 91 s. The test, acting as an admin, settled 12 lost `bravo` refunds with the provider's answer. Then the ledger matched the providers' records to the cent, no payment existed twice, and the merchant had all 6,780 events |
| Every SQL statement fails once, in 14 payment actions, 30 endpoints and 8 reconciliation steps | A repeated request always finished the work with correct books |
| `make load`: 300 payments per second on a laptop (Apple M4), simulator and databases included | Three runs: p50 8.5 to 9.5 ms, p95 17 to 21 ms, p99 24 to 57 ms, no errors |
| The same load on one merchant | p95 21 ms in one run. In another, p95 rose to 1.6 s and the load generator skipped 241 of 13,549 payments. The cause is unknown |
| 1,000 payments per second offered | It levels off at 505 to 536 per second in three runs and at 364 in a fourth. Requests wait for seconds, but none fail. The laptop's CPU is 91 to 96% busy at that point, and turning off synchronous commits adds 9% |
| `make cover` | 91% of statements, 96% in `payment`, 98% in `ledger` |

## Run it

You need Docker. Tests also need Go 1.27.

```sh
make up
```

```sh
curl localhost:8080/v1/payments \
  -H 'Authorization: Bearer tr_00000000000000000000000000000002_demo-books' \
  -H 'Idempotency-Key: order-1' \
  -H 'Content-Type: application/json' \
  -d '{"amount": 10000, "currency": "EUR", "payment_token": "tok_alpha_authorize_timeout_done"}'
```

This token makes `alpha` charge the card and then hang. After 8 seconds you get `processing`, and a few seconds later the payment is `captured` at `alpha`. `tok_ok` succeeds at once.

| Address | What |
|---|---|
| [localhost:8080/docs](http://localhost:8080/docs/) | Swagger UI for the [OpenAPI specification](api/openapi.yaml) |
| [localhost:3000](http://localhost:3000) | Grafana dashboard |
| [localhost:16686](http://localhost:16686) | Jaeger. One trace covers the API, the provider, Kafka and the worker |
| `postgres://truerail:truerail@localhost:5432/truerail` | The database. [docs/queries.sql](docs/queries.sql) shows what a payment stored |

To send requests from Swagger UI, click **Authorize** and paste `tr_00000000000000000000000000000002_demo-books` for the merchant endpoints or `tr_00000000000000000000000000000001_demo-admin` for `/v1/admin`.

[docs/QA.md](docs/QA.md) breaks the system by hand, step by step. The [Postman collection](postman/truerail.postman_collection.json) has 49 requests with checks.

## Architecture

```mermaid
flowchart LR
    merchant([Merchant]) -->|HTTP| api
    api -->|HTTP| psp[Provider simulator]
    psp -->|signed webhooks| api
    api --> pg[(PostgreSQL<br>payments, ledger,<br>idempotency, outbox)]
    api -.->|rate limits,<br>provider health| redis[(Redis)]
    worker --> pg
    worker -->|resolve unknown results| psp
    worker -->|outbox relay| kafka[[Kafka]]
    kafka -->|webhook fan-out,<br>daily totals| worker
    worker -->|signed webhooks| merchant
```

The API and the worker are one Go module with one database. A payment's state, its ledger entries and its event commit in one transaction. Split into services, they would need a saga.

Go 1.27, PostgreSQL 18, Kafka 4.4, Redis 8, sqlc, OpenAPI 3.1, OpenTelemetry, Prometheus, Grafana.

| Package | Job |
|---|---|
| [`payment`](internal/payment) | State machine, failover, recovery. Start with `decide` in [machine.go](internal/payment/machine.go) |
| [`ledger`](internal/ledger) | Double-entry accounts and balances |
| [`provider`](internal/provider) | Clients for both providers, and what each failure proves |
| [`recon`](internal/recon) | Compares settlement files with the ledger |
| [`events`](internal/events) | Outbox relay, Kafka consumers, dead letters |
| [`webhook`](internal/webhook) | Signed delivery to merchants, with retries |
| [`httpapi`](internal/httpapi) | Handlers behind the code generated from [openapi.yaml](api/openapi.yaml) |

[docs/adr](docs/adr) explains the main decisions, and [docs/DEPLOY.md](docs/DEPLOY.md) puts it on a server.

## Guarantees and their tests

| Guarantee | Test |
|---|---|
| A payment is never captured twice | `TestRandomActionsInParallel`, `TestCrashRecovery` |
| At most one authorization survives at the providers | `TestCreate`, `TestApprovalInsideAcceptanceWindow` |
| A payment in progress always has exactly one open provider call | `TestEveryReachableState` |
| Every ledger transaction balances and never changes | `TestRandomPostingsStayBalanced`, `TestDatabaseRejectsTampering` |
| The ledger equals the providers' records | `TestChaos`, `TestBooksHoldForRandomSettlements` |
| Parallel requests with one key create one payment | `TestSameKeyInParallel` |
| Refunds never exceed the captured amount | `TestRefundLimits`, `TestConcurrentRefundsRespectFloor` |
| A crash at any commit needs no manual repair | `TestEveryStatementCanFail`, `TestChaos` |
| Every event takes effect once in each consumer | `TestRepeatedEventTakesEffectOnce`, `TestSecondRelayTakesOver` |
| No merchant sees another's data | `TestTenantIsolation` |

One case does need a person. `bravo` neither deduplicates refunds nor cancels them, so a lost refund cannot be proven either way. Truerail never guesses. After 24 hours it asks an admin.

## Commands

| Command | |
|---|---|
| `make test` | Unit and integration tests with the race detector, against real PostgreSQL, Kafka and Redis containers |
| `make cover` | Coverage, with minimums |
| `make e2e`, `make postman`, `make load` | Need `make up` |
| `make chaos` | Needs `make down` |
| `make tools`, then `make lint alerts vulnerabilities secrets` | Static checks, alert rule tests, known vulnerabilities, leaked secrets |

## Limits

No real money: only the simulator is connected, and card numbers are rejected. There are no payouts, disputes, currency conversion or 3-D Secure.

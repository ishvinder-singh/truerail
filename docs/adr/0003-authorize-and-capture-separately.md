# 3. Authorize and capture in separate calls

Accepted 2026-12-21.

## Context

Providers offer one call that authorizes and captures. If that call times out and the payment moves to another provider, a late success takes the customer's money twice.

## Decision

Truerail always authorizes first and captures in a second call, including for automatic capture.

## Consequences

- A late approval is a hold, not a charge. Truerail marks it `orphaned` and voids it.
- A capture can be repeated, because each authorization accepts one capture.
- Every payment needs one more provider call.

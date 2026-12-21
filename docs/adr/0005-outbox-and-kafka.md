# 5. An outbox in PostgreSQL, then Kafka

Accepted 2026-12-21.

## Context

Webhooks and daily reports need every payment event. Writing to PostgreSQL and Kafka in one step is not possible, so a crash between the two would lose an event or invent one.

## Decision

The event is a row in `outbox_events`, committed with the state change. One relay at a time, chosen by an advisory lock, sends the rows to Kafka in order. Each consumer stores the event ID in the transaction of its own write and skips IDs that it has seen.

## Consequences

- Kafka can be down while payments continue. The rows wait.
- Kafka delivers at least once, and each event takes effect once per consumer.
- Kafka is one more system to run. PostgreSQL alone could carry this load. Kafka is here because two consumers read the same stream independently, and because Go fintech roles ask for it.

Rejected: RabbitMQ, which has no log to replay for a new consumer.

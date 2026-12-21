// Package events carries payment events from the outbox table through Kafka to
// consumers inside Truerail.
package events

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

const (
	Topic = "payments.events.v1"

	deadLetterSuffix = ".dlq"
	partitions       = 12
	// brokerDefault leaves the replication factor to the broker.
	brokerDefault = -1

	headerEventID     = "event_id"
	headerEventType   = "event_type"
	headerMerchantID  = "merchant_id"
	headerTraceparent = "traceparent"

	// relayLock is an arbitrary key for the advisory lock that elects one relay.
	relayLock        = 4_206_901
	relayBatch       = 500
	relayIdleWait    = 100 * time.Millisecond
	relayStandbyWait = 2 * time.Second
	relayErrorWait   = time.Second
	deliveryTimeout  = 10 * time.Second
)

// Bus names the Kafka brokers and the topic that events go through.
type Bus struct {
	brokers []string
	topic   string
}

func NewBus(brokers []string, topic string) *Bus { return &Bus{brokers: brokers, topic: topic} }

func (b *Bus) deadLetterTopic() string { return b.topic + deadLetterSuffix }

func (b *Bus) client(options ...kgo.Opt) (*kgo.Client, error) {
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(b.brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	}, options...)...)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	return client, nil
}

// CreateTopics is safe to run again.
func (b *Bus) CreateTopics(ctx context.Context) error {
	client, err := b.client()
	if err != nil {
		return err
	}
	defer client.Close()
	responses, err := kadm.NewClient(client).CreateTopics(ctx, partitions, brokerDefault, nil, b.topic, b.deadLetterTopic())
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, r := range responses {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}

// Lag returns how many events each consumer has not read yet.
func (b *Bus) Lag(ctx context.Context, consumers ...string) (map[string]int64, error) {
	client, err := b.client()
	if err != nil {
		return nil, err
	}
	defer client.Close()
	groups := make([]string, 0, len(consumers))
	for _, name := range consumers {
		groups = append(groups, b.group(name))
	}
	described, err := kadm.NewClient(client).Lag(ctx, groups...)
	if err == nil {
		err = described.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("read consumer lag: %w", err)
	}
	lags := make(map[string]int64, len(consumers))
	for _, name := range consumers {
		lags[name] = described[b.group(name)].Lag.Total()
	}
	return lags, nil
}

func (b *Bus) group(consumer string) string { return b.topic + "." + consumer }

// Relay copies committed outbox rows to Kafka. Only one relay publishes at a time,
// which keeps each payment's events in order.
type Relay struct {
	pool   *pgxpool.Pool
	client *kgo.Client
	topic  string
	log    *slog.Logger
}

func (b *Bus) NewRelay(pool *pgxpool.Pool, log *slog.Logger) (*Relay, error) {
	client, err := b.client()
	if err != nil {
		return nil, err
	}
	return &Relay{pool: pool, client: client, topic: b.topic, log: log}, nil
}

func (r *Relay) Run(ctx context.Context) {
	defer r.client.Close()
	for ctx.Err() == nil {
		leading, err := r.lead(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			r.log.ErrorContext(ctx, "event relay failed", "error", err)
			sleep(ctx, relayErrorWait)
		case !leading:
			sleep(ctx, relayStandbyWait)
		}
	}
}

// lead publishes events for as long as it holds the lock. It returns false if
// another relay has it.
func (r *Relay) lead(ctx context.Context) (bool, error) {
	pooled, err := r.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire connection: %w", err)
	}
	// The lock lives as long as this connection, so it must not return to the pool.
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", relayLock).Scan(&locked); err != nil {
		return false, fmt.Errorf("take relay lock: %w", err)
	}
	if !locked {
		return false, nil
	}
	// If this process loses its network, Postgres ends the session and frees the lock.
	if _, err := conn.Exec(ctx, "SET idle_session_timeout = '30s'"); err != nil {
		return true, fmt.Errorf("limit relay session: %w", err)
	}
	for {
		n, err := r.publish(ctx, conn)
		if err != nil {
			return true, err
		}
		if n == 0 {
			sleep(ctx, relayIdleWait)
		}
	}
}

// publish sends one batch. If any record fails, the whole batch is sent again, so
// consumers may see duplicates.
func (r *Relay) publish(ctx context.Context, conn *pgx.Conn) (int, error) {
	q := dbgen.New(conn)
	rows, err := q.ListUnpublishedEvents(ctx, relayBatch)
	if err != nil {
		return 0, fmt.Errorf("list unpublished events: %w", err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	records := make([]*kgo.Record, 0, len(rows))
	ids := make([]uuid.UUID, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.ID)
		records = append(records, &kgo.Record{
			Topic: r.topic, Key: []byte(row.PaymentID.String()), Value: row.Payload,
			Headers: []kgo.RecordHeader{
				{Key: headerEventID, Value: []byte(row.ID.String())},
				{Key: headerEventType, Value: []byte(row.Type)},
				{Key: headerMerchantID, Value: []byte(row.MerchantID.String())},
				{Key: headerTraceparent, Value: []byte(row.Traceparent)},
			},
		})
	}
	if err := r.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return 0, fmt.Errorf("publish events: %w", err)
	}
	if err := q.MarkEventsPublished(ctx, ids); err != nil {
		return 0, fmt.Errorf("mark events published: %w", err)
	}
	return len(rows), nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

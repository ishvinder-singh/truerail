package events

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
)

const (
	consumerBatch    = 500
	maxHandlerErrors = 3
	retryBase        = 100 * time.Millisecond
	retryMax         = 10 * time.Second
)

type Event struct {
	ID         uuid.UUID
	MerchantID uuid.UUID
	Type       string
	Payload    []byte

	traceparent string
}

// Handler applies an event inside tx. The same transaction records that the event
// was consumed, so each event takes effect once per consumer.
type Handler func(ctx context.Context, tx pgx.Tx, e Event) error

type Consumer struct {
	name    string
	bus     *Bus
	pool    *pgxpool.Pool
	client  *kgo.Client
	handler Handler
	log     *slog.Logger
}

func (b *Bus) NewConsumer(name string, pool *pgxpool.Pool, handler Handler, log *slog.Logger) (*Consumer, error) {
	client, err := b.client(
		kgo.ConsumerGroup(b.group(name)),
		kgo.ConsumeTopics(b.topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, err
	}
	return &Consumer{name: name, bus: b, pool: pool, client: client, handler: handler, log: log.With("consumer", name)}, nil
}

func (c *Consumer) Run(ctx context.Context) {
	defer c.client.Close()
	for {
		fetches := c.client.PollRecords(ctx, consumerBatch)
		if ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.WarnContext(ctx, "fetch failed", "topic", topic, "partition", partition, "error", err)
		})
		for iterator := fetches.RecordIter(); !iterator.Done(); {
			c.consume(ctx, iterator.Next())
			if ctx.Err() != nil {
				return
			}
		}
		if err := c.client.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			c.log.WarnContext(ctx, "offset commit failed", "error", err)
		}
	}
}

// consume returns once the record is handled, was handled before, or is in the
// dead-letter topic.
func (c *Consumer) consume(ctx context.Context, record *kgo.Record) {
	event, err := decode(record)
	if err != nil {
		c.deadLetter(ctx, record, err)
		return
	}
	ctx, span := telemetry.Start(telemetry.Continue(ctx, event.traceparent), "consume "+event.Type,
		attribute.String("consumer", c.name), attribute.String("event.id", event.ID.String()))
	defer span.End()
	failures := 0
	for attempt := 0; ctx.Err() == nil; attempt++ {
		err := c.handle(ctx, event)
		if err == nil {
			return
		}
		if !isTransient(err) {
			failures++
		}
		if failures == maxHandlerErrors {
			c.deadLetter(ctx, record, err)
			return
		}
		c.log.WarnContext(ctx, "event failed", "event", event.ID, "error", err)
		sleep(ctx, min(retryBase<<min(attempt, 10), retryMax))
	}
}

func (c *Consumer) handle(ctx context.Context, e Event) error {
	result := "handled"
	err := postgres.InTx(ctx, c.pool, func(tx pgx.Tx) error {
		inserted, err := dbgen.New(tx).InsertConsumedEvent(ctx, dbgen.InsertConsumedEventParams{Consumer: c.name, EventID: e.ID})
		if err != nil {
			return fmt.Errorf("record consumed event: %w", err)
		}
		if inserted == 0 {
			result = "repeated"
			return nil
		}
		return c.handler(ctx, tx, e)
	})
	if err == nil {
		telemetry.EventsConsumed.WithLabelValues(c.name, result).Inc()
	}
	return err
}

func (c *Consumer) deadLetter(ctx context.Context, record *kgo.Record, cause error) {
	c.log.ErrorContext(ctx, "event moved to the dead-letter topic",
		"partition", record.Partition, "offset", record.Offset, "error", cause)
	telemetry.EventsConsumed.WithLabelValues(c.name, "dead_letter").Inc()
	dead := &kgo.Record{
		Topic: c.bus.deadLetterTopic(), Key: record.Key, Value: record.Value,
		Headers: append(slices.Clone(record.Headers),
			kgo.RecordHeader{Key: "dead_letter_consumer", Value: []byte(c.name)},
			kgo.RecordHeader{Key: "dead_letter_error", Value: []byte(cause.Error())},
			kgo.RecordHeader{Key: "dead_letter_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		),
	}
	for attempt := 0; ctx.Err() == nil; attempt++ {
		err := c.client.ProduceSync(ctx, dead).FirstErr()
		if err == nil {
			return
		}
		c.log.ErrorContext(ctx, "dead-letter write failed", "error", err)
		sleep(ctx, min(retryBase<<min(attempt, 10), retryMax))
	}
}

func decode(record *kgo.Record) (Event, error) {
	headers := make(map[string]string, len(record.Headers))
	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}
	id, err := uuid.Parse(headers[headerEventID])
	if err != nil {
		return Event{}, fmt.Errorf("event id: %w", err)
	}
	merchant, err := uuid.Parse(headers[headerMerchantID])
	if err != nil {
		return Event{}, fmt.Errorf("merchant id: %w", err)
	}
	return Event{
		ID: id, MerchantID: merchant, Type: headers[headerEventType], Payload: record.Value,
		traceparent: headers[headerTraceparent],
	}, nil
}

// isTransient reports whether the database is at fault rather than the event.
func isTransient(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	if !ok {
		_, connecting := errors.AsType[*pgconn.ConnectError](err)
		_, network := errors.AsType[net.Error](err)
		return connecting || network || pgconn.SafeToRetry(err) ||
			errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, pgx.ErrTxClosed)
	}
	switch pgErr.Code[:2] {
	// Connection, rollback, resources, operator intervention, system error.
	case "08", "40", "53", "57", "58":
		return true
	}
	return false
}

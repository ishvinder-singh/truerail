package events

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ReplayDeadLetters sends the current dead letters back to the main topic.
// Consumers that already handled an event skip it. An event that fails again
// becomes a new dead letter, which this call does not wait for.
func (b *Bus) ReplayDeadLetters(ctx context.Context) (int, error) {
	client, err := b.client()
	if err != nil {
		return 0, err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	group := b.deadLetterTopic() + ".replay"
	next, ends, err := b.pendingDeadLetters(ctx, admin, group)
	if err != nil || len(next) == 0 {
		return 0, err
	}

	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{b.deadLetterTopic(): next})
	total := 0
	for len(ends) > 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return total, fmt.Errorf("read dead letters: %w", err)
		}
		var replayed []*kgo.Record
		var done kadm.Offsets
		for _, r := range fetches.Records() {
			end, open := ends[r.Partition]
			if !open {
				continue
			}
			replayed = append(replayed, &kgo.Record{Topic: b.topic, Key: r.Key, Value: r.Value, Headers: r.Headers})
			done.AddOffset(r.Topic, r.Partition, r.Offset+1, r.LeaderEpoch)
			if r.Offset+1 >= end {
				delete(ends, r.Partition)
			}
		}
		if err := client.ProduceSync(ctx, replayed...).FirstErr(); err != nil {
			return total, fmt.Errorf("replay dead letters: %w", err)
		}
		if err := admin.CommitAllOffsets(ctx, group, done); err != nil {
			return total, fmt.Errorf("record replayed dead letters: %w", err)
		}
		total += len(replayed)
	}
	return total, nil
}

// pendingDeadLetters returns where to start and end in each partition that has dead
// letters which were not replayed yet.
func (b *Bus) pendingDeadLetters(ctx context.Context, admin *kadm.Client, group string) (map[int32]kgo.Offset, map[int32]int64, error) {
	topic := b.deadLetterTopic()
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read first dead letter: %w", err)
	}
	lasts, err := admin.ListEndOffsets(ctx, topic)
	if err == nil {
		err = lasts.Error()
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read last dead letter: %w", err)
	}
	committed, err := admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, nil, fmt.Errorf("read replayed dead letters: %w", err)
	}
	next, ends := make(map[int32]kgo.Offset), make(map[int32]int64)
	lasts.Each(func(end kadm.ListedOffset) {
		position := int64(0)
		if start, ok := starts.Lookup(topic, end.Partition); ok {
			position = start.Offset
		}
		if c, ok := committed.Lookup(topic, end.Partition); ok {
			position = max(position, c.At)
		}
		if position < end.Offset {
			next[end.Partition] = kgo.NewOffset().At(position)
			ends[end.Partition] = end.Offset
		}
	})
	return next, ends, nil
}

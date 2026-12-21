package ratelimit_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ishvinder-singh/truerail/internal/ratelimit"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestTake(t *testing.T) {
	limiter := ratelimit.NewLimiter(testkit.NewRedis(t), 5, 10)

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 40 {
		wg.Go(func() {
			wait, err := limiter.Take(t.Context(), "a")
			if err != nil {
				t.Error(err)
			}
			if wait == 0 {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	// The bucket refills by one token every 200ms while the burst runs.
	if got := allowed.Load(); got < 10 || got > 12 {
		t.Errorf("%d of 40 requests allowed, want about 10", got)
	}

	wait, err := limiter.Take(t.Context(), "a")
	if err != nil || wait <= 0 || wait > 200*time.Millisecond {
		t.Errorf("wait = %v, %v, want up to 200ms", wait, err)
	}
	if other, err := limiter.Take(t.Context(), "b"); err != nil || other != 0 {
		t.Errorf("another key waits %v, %v, want 0", other, err)
	}
	time.Sleep(wait + 20*time.Millisecond)
	if again, err := limiter.Take(t.Context(), "a"); err != nil || again != 0 {
		t.Errorf("after waiting: %v, %v, want 0", again, err)
	}
}

func TestTakeWithoutRedis(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer func() { _ = client.Close() }()
	if _, err := ratelimit.NewLimiter(client, 1, 1).Take(t.Context(), "a"); err == nil {
		t.Error("no error from an unreachable Redis")
	}
}

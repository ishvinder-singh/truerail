package testkit

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

const (
	redisImage     = "redis:8-alpine"
	redisDatabases = 16
)

var startRedis = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	container, err := tcredis.Run(ctx, redisImage)
	if err != nil {
		return "", fmt.Errorf("start redis: %w", err)
	}
	return container.Endpoint(ctx, "")
})

var nextRedis atomic.Int64

// NewRedis returns a client for an empty database. A package may have 16 at once.
func NewRedis(t testing.TB) *redis.Client {
	t.Helper()
	address, err := startRedis()
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(&redis.Options{Addr: address, DB: int(nextRedis.Add(1) % redisDatabases)})
	t.Cleanup(func() { _ = client.Close() })
	if err := client.FlushDB(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	return client
}

// Package ratelimit limits requests per API key with a token bucket in Redis.
package ratelimit

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/redis/go-redis/v9"
)

// The bucket refills continuously. Redis supplies the clock, so all API processes agree.
var take = redis.NewScript(`
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local time = redis.call('TIME')
local now = tonumber(time[1]) + tonumber(time[2]) / 1000000
local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(bucket[1]) or burst
local at = tonumber(bucket[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - at) * rate)
local allowed = tokens >= 1
if allowed then tokens = tokens - 1 end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'at', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
if allowed then return '0' end
return tostring((1 - tokens) / rate)
`)

type Limiter struct {
	redis redis.Scripter
	rate  float64
	burst int
}

func NewLimiter(client redis.Scripter, perSecond float64, burst int) *Limiter {
	return &Limiter{redis: client, rate: perSecond, burst: burst}
}

// Take returns how long to wait before the next request, or zero if this one is allowed.
func (l *Limiter) Take(ctx context.Context, key string) (time.Duration, error) {
	wait, err := take.Run(ctx, l.redis, []string{"truerail:rate:" + key}, l.rate, l.burst).Float64()
	if err != nil {
		return 0, fmt.Errorf("take rate limit token: %w", err)
	}
	return time.Duration(math.Ceil(wait * float64(time.Second))), nil
}

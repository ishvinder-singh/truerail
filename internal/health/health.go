// Package health stops sending new payments to a provider that keeps failing. Every
// API process shares the state through Redis.
package health

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/redis/go-redis/v9"
)

type Config struct {
	// Window is how far back failures are counted.
	Window time.Duration
	// MinCalls is how many calls the window needs before it can open the circuit.
	MinCalls int
	// Cooldown is how long an open circuit blocks a provider.
	Cooldown time.Duration
	// TrialShare is the share of payments that test a provider after the cooldown.
	TrialShare float64
	// TrialSuccesses closes the circuit again.
	TrialSuccesses int
}

func DefaultConfig() Config {
	return Config{Window: 30 * time.Second, MinCalls: 20, Cooldown: 15 * time.Second, TrialShare: 0.1, TrialSuccesses: 3}
}

const (
	closed = 0
	trial  = 1
	open   = 2
)

// The state hash holds successes and failures in the current window. The open key
// exists during the cooldown, and the trial key exists until the circuit closes.
var report = redis.NewScript(`
local counts, open, trial = KEYS[1], KEYS[2], KEYS[3]
local healthy = ARGV[1] == '1'
local window, min_calls, cooldown, trial_successes = tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])

local function trip()
    redis.call('SET', open, 1, 'PX', cooldown)
    redis.call('SET', trial, 0)
    redis.call('DEL', counts)
end

if redis.call('EXISTS', open) == 1 then
    return
end
if redis.call('EXISTS', trial) == 1 then
    if not healthy then
        trip()
    elseif redis.call('INCR', trial) >= trial_successes then
        redis.call('DEL', trial)
    end
    return
end
redis.call('HINCRBY', counts, healthy and 'ok' or 'failed', 1)
if redis.call('PTTL', counts) < 0 then
    redis.call('PEXPIRE', counts, window)
end
if healthy then
    return
end
local values = redis.call('HMGET', counts, 'ok', 'failed')
local ok, failed = tonumber(values[1] or 0), tonumber(values[2] or 0)
if ok + failed >= min_calls and failed >= ok then
    trip()
end
`)

type Tracker struct {
	redis     redis.Scripter
	client    *redis.Client
	providers []string
	config    Config
	log       *slog.Logger
}

func NewTracker(client *redis.Client, providers []string, config Config, log *slog.Logger) *Tracker {
	return &Tracker{redis: client, client: client, providers: providers, config: config, log: log}
}

func keys(provider string) []string {
	prefix := "truerail:health:{" + provider + "}:"
	return []string{prefix + "counts", prefix + "open", prefix + "trial"}
}

// Available treats every provider as healthy if Redis fails. Routing around a bad
// provider saves time, but payments stay correct without it.
func (t *Tracker) Available(ctx context.Context) func(string) bool {
	states, err := t.states(ctx)
	if err != nil {
		t.log.WarnContext(ctx, "provider health unavailable", "error", err)
		return func(string) bool { return true }
	}
	return func(provider string) bool {
		switch states[provider] {
		case open:
			return false
		case trial:
			return rand.Float64() < t.config.TrialShare //nolint:gosec // Sampling needs no secure source.
		}
		return true
	}
}

// Levels returns 1 for a provider in normal use, 0.5 for one in a trial and 0 for one
// that gets no new payments.
func (t *Tracker) Levels(ctx context.Context) (map[string]float64, error) {
	states, err := t.states(ctx)
	if err != nil {
		return nil, err
	}
	levels := make(map[string]float64, len(states))
	for provider, state := range states {
		levels[provider] = map[int]float64{closed: 1, trial: 0.5, open: 0}[state]
	}
	return levels, nil
}

func (t *Tracker) states(ctx context.Context) (map[string]int, error) {
	pipe := t.client.Pipeline()
	type pending struct{ open, trial *redis.IntCmd }
	commands := make(map[string]pending, len(t.providers))
	for _, p := range t.providers {
		k := keys(p)
		commands[p] = pending{open: pipe.Exists(ctx, k[1]), trial: pipe.Exists(ctx, k[2])}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("read provider health: %w", err)
	}
	states := make(map[string]int, len(commands))
	for p, c := range commands {
		switch {
		case c.open.Val() == 1:
			states[p] = open
		case c.trial.Val() == 1:
			states[p] = trial
		default:
			states[p] = closed
		}
	}
	return states, nil
}

func (t *Tracker) Report(ctx context.Context, provider string, healthy bool) {
	flag := 0
	if healthy {
		flag = 1
	}
	err := report.Run(ctx, t.redis, keys(provider), flag, t.config.Window.Milliseconds(), t.config.MinCalls,
		t.config.Cooldown.Milliseconds(), t.config.TrialSuccesses).Err()
	if err != nil && err != redis.Nil { //nolint:errorlint // go-redis returns Nil unwrapped.
		t.log.WarnContext(ctx, "provider health not recorded", "provider", provider, "error", err)
	}
}

package health_test

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ishvinder-singh/truerail/internal/health"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func testConfig() health.Config {
	return health.Config{Window: time.Second, MinCalls: 10, Cooldown: 150 * time.Millisecond, TrialShare: 1, TrialSuccesses: 2}
}

func TestCircuit(t *testing.T) {
	client := testkit.NewRedis(t)
	api := health.NewTracker(client, []string{"alpha", "bravo"}, testConfig(), quiet)
	worker := health.NewTracker(client, []string{"alpha", "bravo"}, testConfig(), quiet)
	blocked := testConfig()
	blocked.TrialShare = 0
	untrusting := health.NewTracker(client, []string{"alpha", "bravo"}, blocked, quiet)

	report := func(healthy bool, times int) {
		for range times {
			worker.Report(t.Context(), "alpha", healthy)
		}
	}
	want := func(when string, available bool) {
		t.Helper()
		snapshot := api.Available(t.Context())
		if snapshot("alpha") != available {
			t.Errorf("%s: alpha available = %v, want %v", when, !available, available)
		}
		if !snapshot("bravo") {
			t.Errorf("%s: bravo is unavailable", when)
		}
	}

	want("at the start", true)
	report(false, 9)
	want("below the minimum number of calls", true)
	report(false, 1)
	want("after 10 failures", false)

	time.Sleep(180 * time.Millisecond)
	want("in the trial", true)
	if untrusting.Available(t.Context())("alpha") {
		t.Error("a trial share of 0 still lets payments through")
	}
	report(false, 1)
	want("after a failed trial", false)

	time.Sleep(180 * time.Millisecond)
	report(true, 2)
	if !untrusting.Available(t.Context())("alpha") {
		t.Error("the circuit did not close after enough successes")
	}

	report(true, 11)
	report(false, 10)
	want("with fewer failures than successes", true)
	report(false, 1)
	want("with as many failures as successes", false)
}

func TestFailuresExpire(t *testing.T) {
	config := testConfig()
	config.Window = 100 * time.Millisecond
	tracker := health.NewTracker(testkit.NewRedis(t), []string{"alpha"}, config, quiet)
	for range 9 {
		tracker.Report(t.Context(), "alpha", false)
	}
	time.Sleep(130 * time.Millisecond)
	tracker.Report(t.Context(), "alpha", false)
	if !tracker.Available(t.Context())("alpha") {
		t.Error("failures from an earlier window opened the circuit")
	}
}

func TestRedisOutageKeepsProvidersAvailable(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	defer func() { _ = client.Close() }()
	tracker := health.NewTracker(client, []string{"alpha"}, testConfig(), quiet)
	tracker.Report(t.Context(), "alpha", false)
	if !tracker.Available(t.Context())("alpha") {
		t.Error("alpha is unavailable while Redis is down")
	}
}

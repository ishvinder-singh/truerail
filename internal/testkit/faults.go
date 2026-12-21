package testkit

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

// Faults makes a chosen SQL statement of a test database fail.
type Faults struct {
	mu        sync.Mutex
	countdown int
	failed    string
}

// Arm makes the nth statement from now on fail before PostgreSQL sees it. BEGIN and
// COMMIT count as statements.
func (f *Faults) Arm(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countdown, f.failed = n, ""
}

// Disarm returns the statement that failed, or "" if there were fewer than n.
func (f *Faults) Disarm() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.countdown = 0
	return f.failed
}

func (f *Faults) next(ctx context.Context, statement string) context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.countdown == 0 {
		return ctx
	}
	if f.countdown--; f.countdown > 0 {
		return ctx
	}
	f.failed = statement
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	return ctx
}

func (f *Faults) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	return f.next(ctx, data.SQL)
}

func (*Faults) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (f *Faults) TraceCopyFromStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceCopyFromStartData) context.Context {
	return f.next(ctx, "COPY "+data.TableName.Sanitize())
}

func (*Faults) TraceCopyFromEnd(context.Context, *pgx.Conn, pgx.TraceCopyFromEndData) {}

// EachStatement runs the action from prepare with its first statement failing, then a
// new action with its second statement failing, and so on until an action finishes
// without a fault. After each one, recovered must check that the work can still be
// completed.
func (f *Faults) EachStatement(t *testing.T, prepare func() (action func() error), recovered func(action func() error, statement string, err error)) {
	t.Helper()
	for n := 1; ; n++ {
		if n > 500 {
			t.Fatal("the work never finishes")
		}
		action := prepare()
		f.Arm(n)
		err := action()
		statement := f.Disarm()
		recovered(action, statement, err)
		if statement == "" {
			t.Logf("%d statements failed in turn", n-1)
			return
		}
		if t.Failed() {
			t.Fatalf("after statement %d failed: %s", n, statement)
		}
	}
}

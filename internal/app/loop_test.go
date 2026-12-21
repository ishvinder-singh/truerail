package app_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ishvinder-singh/truerail/internal/app"
)

func TestLoopWaitsOnlyWithoutWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		started := time.Now()
		var runs []time.Duration
		app.Loop(ctx, slog.New(slog.DiscardHandler), "test", time.Minute, func(context.Context) (int, error) {
			runs = append(runs, time.Since(started))
			switch len(runs) {
			case 1:
				return 5, nil
			case 3:
				return 5, errors.New("failed")
			case 4:
				stop()
			}
			return 0, nil
		})
		want := []time.Duration{0, 0, time.Minute, 2 * time.Minute}
		if len(runs) != len(want) {
			t.Fatalf("runs = %v, want %v", runs, want)
		}
		for i := range want {
			if runs[i] != want[i] {
				t.Errorf("run %d after %s, want %s", i, runs[i], want[i])
			}
		}
	})
}

func TestRunAllStopsTogether(t *testing.T) {
	failure := errors.New("failed")
	stopped := false
	err := app.RunAll(t.Context(),
		func(ctx context.Context) error { <-ctx.Done(); stopped = true; return nil },
		func(context.Context) error { return failure },
	)
	if !errors.Is(err, failure) || !stopped {
		t.Errorf("error = %v, other task stopped: %v", err, stopped)
	}
}

func TestServeFinishesOpenRequests(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	ctx, stop := context.WithCancel(t.Context())
	entered := make(chan struct{})
	server := &http.Server{Addr: address, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		time.Sleep(200 * time.Millisecond)
		_, _ = io.WriteString(w, "done")
	})}
	served := make(chan error, 1)
	go func() { served <- app.Serve(ctx, server, slog.New(slog.DiscardHandler)) }()
	reply := make(chan string, 1)
	go func() {
		for {
			response, err := http.Get("http://" + address)
			if err != nil {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			body, _ := io.ReadAll(response.Body)
			_ = response.Body.Close()
			reply <- string(body)
			return
		}
	}()
	<-entered
	stop()
	if got := <-reply; got != "done" {
		t.Errorf("reply = %q, want done", got)
	}
	if err := <-served; err != nil {
		t.Errorf("Serve returned %v", err)
	}
}

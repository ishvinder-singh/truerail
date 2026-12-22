package pspsim_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestWaitWhileRequestsArrive(t *testing.T) {
	pool := testkit.NewEmptyDatabase(t)
	config := pspsim.Config{APIKey: "x", HangFor: time.Millisecond, LateDelay: time.Millisecond}
	simulator, err := pspsim.New(t.Context(), pool, config, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(simulator.Handler())
	defer server.Close()

	const requests = 100
	var clients sync.WaitGroup
	clients.Go(func() {
		for range requests {
			body := fmt.Sprintf(`{"type":"AUTH","merchant_ref":"%s","value":1000,"currency":"EUR","card_token":"tok_bravo_authorize_late"}`, uuid.New())
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/bravo/transactions", strings.NewReader(body))
			if err != nil {
				t.Error(err)
				return
			}
			request.Header.Set("Authorization", "Bearer x")
			// The simulator drops the connection, so an error is expected.
			if response, err := http.DefaultClient.Do(request); err == nil {
				_ = response.Body.Close()
			}
		}
	})
	done := make(chan struct{})
	go func() { clients.Wait(); close(done) }()
	for waiting := true; waiting; {
		select {
		case <-done:
			waiting = false
		default:
			simulator.Wait()
		}
	}
	simulator.Wait()
	var charges int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM charges").Scan(&charges); err != nil || charges != requests {
		t.Errorf("%d charges after Wait, %v, want %d", charges, err, requests)
	}
}

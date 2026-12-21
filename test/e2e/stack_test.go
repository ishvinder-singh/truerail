//go:build e2e

// Package e2e_test runs against the containers of the Compose stack.
package e2e_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

const (
	apiURL       = "http://localhost:8080"
	simulatorURL = "http://localhost:9090"
	jaegerURL    = "http://localhost:16686"
	appDB        = "postgres://truerail_app:app@localhost:5432/truerail"
	simulatorDB  = "postgres://truerail:truerail@localhost:5432/pspsim"
	adminKey     = "tr_00000000000000000000000000000001_demo-admin"
)

var web = &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512}}

type object = map[string]any

func send(ctx context.Context, method, url, key, idempotencyKey, contentType, body string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", contentType)
	if idempotencyKey != "" {
		request.Header.Set("Idempotency-Key", idempotencyKey)
	}
	response, err := web.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(response.Body)
	return response.StatusCode, content, err
}

// call sends one request that must succeed.
func call(t *testing.T, key, method, path, body string) object {
	t.Helper()
	contentType := "application/json"
	if strings.HasPrefix(path, "/v1/admin/settlements?") {
		contentType = "text/csv"
	}
	status, content, err := send(t.Context(), method, apiURL+path, key, uuid.New().String(), contentType, body)
	if err != nil || status >= 300 {
		t.Fatalf("%s %s: %d %s %v", method, path, status, content, err)
	}
	if len(content) == 0 {
		return nil
	}
	return decode(t, content)
}

func decode(t *testing.T, content []byte) object {
	t.Helper()
	var o object
	if err := json.Unmarshal(content, &o); err != nil {
		t.Fatalf("decode %s: %v", content, err)
	}
	return o
}

func connect(t *testing.T, url string) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

func waitFor(t *testing.T, limit time.Duration, what string, done func() bool) {
	t.Helper()
	started := time.Now()
	for !done() {
		if time.Since(started) > limit {
			t.Fatalf("after %s: not true that %s", limit, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("%s after %s", what, time.Since(started).Round(100*time.Millisecond))
}

type merchant struct{ id, key string }

func newMerchant(t *testing.T, name string) merchant {
	t.Helper()
	m := merchant{id: call(t, adminKey, "POST", "/v1/admin/merchants", fmt.Sprintf(
		`{"name":%q,"currencies":[{"currency":"EUR","fee_bps":270,"fee_fixed":30,"negative_balance_limit":100000}]}`, name))["id"].(string)}
	m.key = call(t, adminKey, "POST", "/v1/admin/merchants/"+m.id+"/api-keys", `{"label":"e2e"}`)["secret"].(string)
	return m
}

func route(t *testing.T, m merchant, providers string) {
	t.Helper()
	call(t, adminKey, "PUT", "/v1/admin/merchants/"+m.id+"/routing-rules", `{"rules":[{"providers":`+providers+`}]}`)
}

// receiver is a merchant's webhook server on this computer.
type receiver struct {
	mu       sync.Mutex
	verifier *standardwebhooks.Webhook
	events   map[string]string
	repeated int
	invalid  int
}

func newReceiver(t *testing.T, m merchant) *receiver {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", cmp.Or(os.Getenv("E2E_LISTEN"), "127.0.0.1:0"))
	if err != nil {
		t.Fatal(err)
	}
	r := &receiver{events: make(map[string]string)}
	server := httptest.NewUnstartedServer(r)
	_ = server.Listener.Close()
	server.Listener = listener
	port := listener.Addr().(*net.TCPAddr).Port
	endpoint := call(t, m.key, "POST", "/v1/webhook-endpoints", fmt.Sprintf(`{"url":"http://host.docker.internal:%d/hook"}`, port))
	if r.verifier, err = standardwebhooks.NewWebhook(endpoint["secret"].(string)); err != nil {
		t.Fatal(err)
	}
	server.Start()
	t.Cleanup(server.Close)
	return r
}

func (r *receiver) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	body, err := io.ReadAll(request.Body)
	var event struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil || r.verifier.Verify(body, request.Header) != nil || json.Unmarshal(bytes.TrimSpace(body), &event) != nil {
		r.invalid++
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if _, ok := r.events[event.ID]; ok {
		r.repeated++
	}
	r.events[event.ID] = event.Type
}

func (r *receiver) types() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := make(map[string]int)
	for _, eventType := range r.events {
		counts[eventType]++
	}
	return counts
}

// importSettlements closes the provider's batches until one is empty and hands every
// file to Truerail.
func importSettlements(t *testing.T, provider string) (ids []string) {
	t.Helper()
	for {
		response, err := web.Post(simulatorURL+"/sim/settlements/"+provider, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK {
			t.Fatalf("close settlement: %d %v", response.StatusCode, err)
		}
		if bytes.Count(content, []byte("\n")) == 1 {
			return ids
		}
		path := "/v1/admin/settlements?provider=" + provider + "&settlement_id=" + response.Header.Get("Settlement-Id")
		ids = append(ids, call(t, adminKey, "POST", path, string(content))["id"].(string))
	}
}

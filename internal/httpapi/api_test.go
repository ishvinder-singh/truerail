package httpapi_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/gorillamux"
	"github.com/redis/go-redis/v9"

	openapi "github.com/ishvinder-singh/truerail/api"
	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/health"
	"github.com/ishvinder-singh/truerail/internal/httpapi"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/ratelimit"
	"github.com/ishvinder-singh/truerail/internal/recon"
	"github.com/ishvinder-singh/truerail/internal/routing"
	"github.com/ishvinder-singh/truerail/internal/testkit"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

type apiFixture struct {
	db        testkit.Database
	url       string
	contract  routers.Router
	admin     string
	merchants *merchant.Service
	payments  *payment.Service
	webhooks  *webhook.Service
	recon     *recon.Service
	simulator string
}

type fixtureOptions struct {
	redis *redis.Client
	burst int
	// silentProviders stops the simulator from sending webhooks.
	silentProviders bool
}

func newAPI(t *testing.T, o fixtureOptions) *apiFixture {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	db := testkit.NewDatabase(t)
	if o.redis == nil {
		o.redis = testkit.NewRedis(t)
	}
	if o.burst == 0 {
		o.burst = 10_000
	}
	httpServer := httptest.NewUnstartedServer(nil)
	webhookURL := "http://" + httpServer.Listener.Addr().String() + "/v1/provider-webhooks"
	if o.silentProviders {
		webhookURL = ""
	}
	sim, err := pspsim.New(t.Context(), testkit.NewEmptyDatabase(t), pspsim.Config{
		APIKey: "secret", HangFor: 20 * time.Second, LateDelay: 4 * time.Second,
		WebhookURL: webhookURL, WebhookSecret: "hook-secret",
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	simServer := httptest.NewServer(sim.Handler())
	t.Cleanup(simServer.Close)

	settings := payment.DefaultConfig()
	settings.SendTimeout = time.Second
	// Only a webhook can resolve an unknown outcome before a test ends.
	settings.RetryBase, settings.RetryMax = time.Hour, time.Hour
	config := provider.Config{BaseURL: simServer.URL, APIKey: "secret", Timeout: settings.SendTimeout}
	providers := []provider.Provider{provider.NewAlpha(config), provider.NewBravo(config, time.Second)}
	names := []string{"alpha", "bravo"}
	router := routing.NewRouter(db.App, names)
	merchants := merchant.NewService(db.App)
	cipher, err := webhook.NewCipher(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	payments := payment.NewService(db.App, providers, router, health.NewTracker(o.redis, names, health.DefaultConfig(), log), settings, log)
	server := &httpapi.Server{
		Pool: db.App, Merchants: merchants, Router: router, Log: log, Payments: payments,
		Recon:           recon.NewService(db.App, payments, names, time.Hour, log),
		Limiter:         ratelimit.NewLimiter(o.redis, 1, o.burst),
		Webhooks:        webhook.NewService(db.App, cipher, webhook.DefaultConfig(), log),
		ProviderSecrets: map[string]string{"alpha": "hook-secret", "bravo": "hook-secret"},
	}
	httpServer.Config.Handler = server.Handler()
	httpServer.Start()
	t.Cleanup(httpServer.Close)
	t.Cleanup(sim.Wait)

	document, err := openapi3.NewLoader().LoadFromData(openapi.Document)
	if err != nil {
		t.Fatal(err)
	}
	if err := document.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}
	contract, err := gorillamux.NewRouter(document)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := merchants.CreateKey(t.Context(), nil, "admin")
	if err != nil {
		t.Fatal(err)
	}
	return &apiFixture{
		db: db, url: httpServer.URL, contract: contract, admin: admin.Secret, merchants: merchants,
		payments: payments, webhooks: server.Webhooks, recon: server.Recon, simulator: simServer.URL,
	}
}

func (f *apiFixture) newMerchant(t *testing.T) (uuid.UUID, string) {
	t.Helper()
	id := uuid.NewV7()
	if _, err := f.merchants.Create(t.Context(), id, "test", []merchant.Currency{
		{Currency: money.EUR, Fees: money.FeeSchedule{BasisPoints: 270, Fixed: 30}, NegativeBalanceLimit: 1_000},
	}); err != nil {
		t.Fatal(err)
	}
	key, err := f.merchants.CreateKey(t.Context(), &id, "test")
	if err != nil {
		t.Fatal(err)
	}
	return id, key.Secret
}

type reply struct {
	status int
	header http.Header
	body   []byte
}

func (r reply) field(t *testing.T, name string) any {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal(r.body, &fields); err != nil {
		t.Fatalf("%v in %s", err, r.body)
	}
	return fields[name]
}

func (r reply) text(t *testing.T, name string) string {
	t.Helper()
	value, _ := r.field(t, name).(string)
	return value
}

func (r reply) want(t *testing.T, status int, code string) reply {
	t.Helper()
	if r.status != status {
		t.Fatalf("status = %d, want %d, body %s", r.status, status, r.body)
	}
	if code != "" && r.text(t, "code") != code {
		t.Errorf("code = %q, want %q", r.text(t, "code"), code)
	}
	return r
}

// call sends a request and checks the response against the OpenAPI document.
func (f *apiFixture) call(t *testing.T, key, method, path, body string, header ...string) reply {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, f.url+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if key != "" {
		request.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(header); i += 2 {
		request.Header.Set(header[i], header[i+1])
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if route, pathParams, err := f.contract.FindRoute(request); err == nil {
		if err := openapi3filter.ValidateResponse(t.Context(), &openapi3filter.ResponseValidationInput{
			RequestValidationInput: &openapi3filter.RequestValidationInput{Request: request, PathParams: pathParams, Route: route},
			Status:                 response.StatusCode, Header: response.Header, Body: io.NopCloser(bytes.NewReader(content)),
		}); err != nil {
			t.Errorf("%s %s breaks the contract: %v", method, path, err)
		}
	}
	return reply{status: response.StatusCode, header: response.Header, body: content}
}

func (f *apiFixture) post(t *testing.T, key, path, body string) reply {
	t.Helper()
	return f.call(t, key, "POST", path, body, "Idempotency-Key", uuid.New().String())
}

const okPayment = `{"amount":10000,"currency":"EUR","payment_token":"tok_ok"}`

func TestPaymentOverHTTP(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)

	created := f.post(t, key, "/v1/payments", `{"amount":10000,"currency":"EUR","payment_token":"tok_ok","reference":"order 1","metadata":{"a":"1"}}`).want(t, 201, "")
	if created.text(t, "status") != "captured" {
		t.Errorf("status = %s, want captured", created.text(t, "status"))
	}
	path := "/v1/payments/" + created.text(t, "id")
	if got := f.call(t, key, "GET", path, "").want(t, 200, ""); !bytes.Equal(got.body, created.body) {
		t.Errorf("GET returned %s, want %s", got.body, created.body)
	}
	refund := f.post(t, key, path+"/refunds", `{"amount":4000}`).want(t, 201, "")
	f.call(t, key, "GET", "/v1/refunds/"+refund.text(t, "id"), "").want(t, 200, "")
	f.post(t, key, path+"/refunds", "").want(t, 201, "")
	f.post(t, key, path+"/refunds", "").want(t, 422, "amount_too_large")
	f.post(t, key, path+"/capture", "").want(t, 409, "invalid_state")
	f.post(t, key, path+"/cancel", "").want(t, 409, "invalid_state")
	f.call(t, key, "GET", path+"/timeline", "").want(t, 200, "")
	f.call(t, key, "GET", "/v1/balances", "").want(t, 200, "")
	f.call(t, key, "GET", "/v1/ledger/entries?limit=3", "").want(t, 200, "")

	manual := f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_ok","capture_method":"manual"}`).want(t, 201, "")
	manualPath := "/v1/payments/" + manual.text(t, "id")
	f.post(t, key, manualPath+"/refunds", "").want(t, 409, "invalid_state")
	f.post(t, key, manualPath+"/capture", `{"amount":501}`).want(t, 422, "amount_too_large")
	if got := f.post(t, key, manualPath+"/capture", `{"amount":200}`).want(t, 200, ""); got.field(t, "amount_captured") != 200.0 {
		t.Errorf("captured %v, want 200", got.field(t, "amount_captured"))
	}
	cancelled := f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_ok","capture_method":"manual"}`).want(t, 201, "")
	if got := f.post(t, key, "/v1/payments/"+cancelled.text(t, "id")+"/cancel", "").want(t, 200, ""); got.text(t, "status") != "cancelled" {
		t.Errorf("status = %s, want cancelled", got.text(t, "status"))
	}
	if got := f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_alpha_authorize_timeout_done"}`).want(t, 201, ""); got.text(t, "status") != "processing" {
		t.Errorf("status = %s, want processing", got.text(t, "status"))
	}
	f.call(t, f.admin, "GET", "/v1/admin/ledger/integrity", "").want(t, 200, "")
}

func TestInvalidRequests(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	tests := map[string]struct {
		body   string
		status int
		code   string
	}{
		"empty":               {``, 400, "invalid_request"},
		"not json":            {`{`, 400, "invalid_request"},
		"array":               {`[]`, 400, "invalid_request"},
		"unknown field":       {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","x":1}`, 400, "invalid_request"},
		"duplicate field":     {`{"amount":1,"amount":2,"currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"zero":                {`{"amount":0,"currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"too large":           {`{"amount":100000000,"currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"overflow":            {`{"amount":99999999999999999999,"currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"fraction":            {`{"amount":1.5,"currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"text amount":         {`{"amount":"1","currency":"EUR","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"unknown currency":    {`{"amount":1,"currency":"GBP","payment_token":"tok_ok"}`, 400, "invalid_request"},
		"other currency":      {`{"amount":1,"currency":"USD","payment_token":"tok_ok"}`, 422, "currency_not_supported"},
		"no token":            {`{"amount":1,"currency":"EUR"}`, 400, "invalid_request"},
		"bad token":           {`{"amount":1,"currency":"EUR","payment_token":"card"}`, 400, "invalid_request"},
		"bad capture method":  {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","capture_method":"later"}`, 400, "invalid_request"},
		"empty reference":     {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","reference":""}`, 400, "invalid_request"},
		"null character":      {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","reference":"a\u0000b"}`, 400, "invalid_request"},
		"null in metadata":    {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","metadata":{"a\u0000":"b"}}`, 400, "invalid_request"},
		"card in reference":   {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","reference":"4242424242424242"}`, 400, "invalid_request"},
		"card in metadata":    {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","metadata":{"n":"4242 4242 4242 4242"}}`, 400, "invalid_request"},
		"long metadata":       {`{"amount":1,"currency":"EUR","payment_token":"tok_ok","metadata":{"n":"` + strings.Repeat("x", 501) + `"}}`, 400, "invalid_request"},
		"body too large":      {`{"reference":"` + strings.Repeat("x", 70_000) + `"}`, 413, "request_too_large"},
		"invalid UTF-8":       {"{\"amount\":1,\"currency\":\"EUR\",\"payment_token\":\"tok_ok\",\"reference\":\"\xff\"}", 400, "invalid_request"},
		"unknown fault token": {`{"amount":1,"currency":"EUR","payment_token":"tok_any_authorize_nonsense"}`, 201, ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got := f.post(t, key, "/v1/payments", tt.body).want(t, tt.status, tt.code)
			if strings.Contains(string(got.body), "Go ") || strings.Contains(string(got.body), "api.") {
				t.Errorf("response exposes Go types: %s", got.body)
			}
		})
	}
	f.call(t, key, "POST", "/v1/payments", okPayment).want(t, 400, "idempotency_key_missing")
	f.call(t, key, "POST", "/v1/payments", okPayment, "Idempotency-Key", `"open`).want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/payments/nope", "").want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/payments?limit=0", "").want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/payments?limit=101", "").want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/payments?status=lost", "").want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/payments?starting_after=x", "").want(t, 400, "invalid_request")
	f.call(t, key, "GET", "/v1/nothing", "").want(t, 404, "not_found")
	if got := f.call(t, key, "PATCH", "/v1/payments", "").want(t, 405, "method_not_allowed"); got.header.Get("Allow") == "" {
		t.Error("405 without an Allow header")
	}
}

func TestIdempotencyOverHTTP(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	_, otherKey := f.newMerchant(t)
	send := func(apiKey, idempotencyKey, path, body string) reply {
		return f.call(t, apiKey, "POST", path, body, "Idempotency-Key", idempotencyKey)
	}

	first := send(key, "k1", "/v1/payments", okPayment).want(t, 201, "")
	if first.header.Get("Idempotency-Replayed") != "" {
		t.Error("the first response is marked as replayed")
	}
	replay := send(key, `"k1"`, "/v1/payments", ` {"payment_token":"tok_ok", "currency":"EUR","amount":10000}`).want(t, 201, "")
	if replay.header.Get("Idempotency-Replayed") != "true" || !bytes.Equal(replay.body, first.body) {
		t.Errorf("replay = %s, want the first response %s", replay.body, first.body)
	}
	send(key, "k1", "/v1/payments", `{"amount":10001,"currency":"EUR","payment_token":"tok_ok"}`).want(t, 422, "idempotency_key_reused")
	path := "/v1/payments/" + first.text(t, "id")
	send(key, "k1", path+"/refunds", "").want(t, 422, "idempotency_key_reused")
	if other := send(otherKey, "k1", "/v1/payments", okPayment).want(t, 201, ""); other.text(t, "id") == first.text(t, "id") {
		t.Error("two merchants share an idempotency key")
	}

	refund := send(key, "r1", path+"/refunds", `{"amount":100}`).want(t, 201, "")
	if again := send(key, "r1", path+"/refunds", `{"amount":100}`).want(t, 201, ""); again.text(t, "id") != refund.text(t, "id") {
		t.Error("a repeated refund created a second one")
	}

	// A rejected request leaves the key unused, so a corrected one may reuse it.
	send(key, "k2", "/v1/payments", `{"amount":1,"currency":"USD","payment_token":"tok_ok"}`).want(t, 422, "currency_not_supported")
	send(key, "k2", "/v1/payments", okPayment).want(t, 201, "")

	// Without a stored response, a repeated request returns the current state.
	if _, err := f.db.App.Exec(t.Context(),
		"UPDATE idempotency_keys SET response_status = NULL, response_body = NULL WHERE key IN ('k1', 'r1')"); err != nil {
		t.Fatal(err)
	}
	send(key, "k1", "/v1/payments", okPayment).want(t, 409, "request_in_progress")
	if _, err := f.db.App.Exec(t.Context(), "UPDATE idempotency_keys SET locked_until = now()"); err != nil {
		t.Fatal(err)
	}
	if got := send(key, "k1", "/v1/payments", okPayment).want(t, 201, ""); got.field(t, "amount_refunded") != 100.0 {
		t.Errorf("amount_refunded = %v, want the current value 100", got.field(t, "amount_refunded"))
	}
	send(key, "r1", path+"/refunds", `{"amount":100}`).want(t, 201, "")
}

func TestSameKeyInParallel(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	var wg sync.WaitGroup
	ids := make(chan string, 30)
	for range cap(ids) {
		wg.Go(func() {
			got := f.call(t, key, "POST", "/v1/payments", okPayment, "Idempotency-Key", "same")
			switch got.status {
			case 201:
				ids <- got.text(t, "id")
			case 409:
				if got.header.Get("Retry-After") == "" {
					t.Error("409 without Retry-After")
				}
			default:
				t.Errorf("status %d, body %s", got.status, got.body)
			}
		})
	}
	wg.Wait()
	close(ids)
	seen := make(map[string]bool)
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Errorf("%d payments were created, want 1", len(seen))
	}
}

func TestTenantIsolation(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, owner := f.newMerchant(t)
	_, stranger := f.newMerchant(t)
	captured := f.post(t, owner, "/v1/payments", okPayment).want(t, 201, "").text(t, "id")
	authorized := f.post(t, owner, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_ok","capture_method":"manual"}`).want(t, 201, "").text(t, "id")
	refund := f.post(t, owner, "/v1/payments/"+captured+"/refunds", `{"amount":1}`).want(t, 201, "").text(t, "id")

	for _, path := range []string{"/v1/payments/" + captured, "/v1/payments/" + captured + "/timeline", "/v1/refunds/" + refund} {
		f.call(t, owner, "GET", path, "").want(t, 200, "")
		f.call(t, stranger, "GET", path, "").want(t, 404, "not_found")
	}
	f.post(t, stranger, "/v1/payments/"+authorized+"/capture", "").want(t, 404, "not_found")
	f.post(t, stranger, "/v1/payments/"+authorized+"/cancel", "").want(t, 404, "not_found")
	f.post(t, stranger, "/v1/payments/"+captured+"/refunds", "").want(t, 404, "not_found")
	for _, path := range []string{"/v1/payments", "/v1/ledger/entries"} {
		if got := f.call(t, stranger, "GET", path, "").want(t, 200, ""); len(got.field(t, "data").([]any)) != 0 {
			t.Errorf("%s shows another merchant's data: %s", path, got.body)
		}
	}
	if got := f.call(t, stranger, "GET", "/v1/balances", "").want(t, 200, ""); strings.Contains(string(got.body), "9699") {
		t.Errorf("balances show another merchant's money: %s", got.body)
	}
	if got := f.call(t, owner, "GET", "/v1/payments/"+authorized, ""); got.text(t, "status") != "authorized" {
		t.Errorf("a stranger changed the payment to %s", got.text(t, "status"))
	}
}

func TestAuthentication(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	id, key := f.newMerchant(t)
	for _, invalid := range []string{"", "x", "tr_", key + "x", key[:len(key)-1], strings.Replace(key, "tr_", "xx_", 1), "tr_" + strings.Repeat("0", 32) + "_x"} {
		if got := f.call(t, invalid, "GET", "/v1/payments", "").want(t, 401, "unauthorized"); got.header.Get("WWW-Authenticate") == "" {
			t.Error("401 without WWW-Authenticate")
		}
	}
	f.call(t, key, "GET", "/v1/admin/merchants", "").want(t, 403, "wrong_key_role")
	f.call(t, f.admin, "GET", "/v1/payments", "").want(t, 403, "wrong_key_role")

	created := f.call(t, f.admin, "POST", "/v1/admin/merchants/"+id.String()+"/api-keys", `{"label":"second"}`).want(t, 201, "")
	second := created.text(t, "secret")
	f.call(t, second, "GET", "/v1/payments", "").want(t, 200, "")
	f.call(t, f.admin, "DELETE", "/v1/admin/api-keys/"+created.text(t, "id"), "").want(t, 204, "")
	f.call(t, second, "GET", "/v1/payments", "").want(t, 401, "unauthorized")
	f.call(t, f.admin, "DELETE", "/v1/admin/api-keys/"+created.text(t, "id"), "").want(t, 404, "not_found")
	f.call(t, f.admin, "POST", "/v1/admin/merchants/"+uuid.New().String()+"/api-keys", `{"label":"x"}`).want(t, 404, "not_found")
	f.call(t, f.admin, "POST", "/v1/admin/merchants/"+id.String()+"/api-keys", `{"label":""}`).want(t, 400, "invalid_request")

	if _, err := f.db.App.Exec(t.Context(), "UPDATE merchants SET status = 'suspended' WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	f.call(t, key, "GET", "/v1/payments", "").want(t, 403, "merchant_suspended")
}

func TestAdminMerchantsAndRouting(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	eur := `{"currency":"EUR","fee_bps":100,"fee_fixed":0,"negative_balance_limit":0}`
	created := f.call(t, f.admin, "POST", "/v1/admin/merchants", `{"name":"Shop","currencies":[`+eur+`]}`).want(t, 201, "")
	f.call(t, f.admin, "GET", "/v1/admin/merchants", "").want(t, 200, "")
	for _, body := range []string{
		`{"name":"","currencies":[` + eur + `]}`, `{"name":"x","currencies":[]}`, `{"name":"x","currencies":[` + eur + `,` + eur + `]}`,
		`{"name":"x","currencies":[{"currency":"GBP","fee_bps":0,"fee_fixed":0,"negative_balance_limit":0}]}`,
		`{"name":"x","currencies":[{"currency":"EUR","fee_bps":10001,"fee_fixed":0,"negative_balance_limit":0}]}`,
		`{"name":"x","currencies":[{"currency":"EUR","fee_bps":0,"fee_fixed":-1,"negative_balance_limit":0}]}`,
	} {
		f.call(t, f.admin, "POST", "/v1/admin/merchants", body).want(t, 400, "invalid_request")
	}

	rules := "/v1/admin/merchants/" + created.text(t, "id") + "/routing-rules"
	key := f.call(t, f.admin, "POST", "/v1/admin/merchants/"+created.text(t, "id")+"/api-keys", `{"label":"x"}`).want(t, 201, "").text(t, "secret")
	f.call(t, f.admin, "PUT", rules, `{"rules":[{"min_amount":1000,"providers":["bravo"]},{"currency":"EUR","max_amount":10,"providers":["bravo","alpha"]}]}`).want(t, 200, "")
	for amount, want := range map[string]string{"1000": "bravo", "999": "alpha", "10": "bravo"} {
		got := f.post(t, key, "/v1/payments", `{"amount":`+amount+`,"currency":"EUR","payment_token":"tok_ok"}`).want(t, 201, "")
		if got.text(t, "provider") != want {
			t.Errorf("amount %s went to %s, want %s", amount, got.text(t, "provider"), want)
		}
	}
	for _, body := range []string{
		`{"rules":[{"providers":[]}]}`, `{"rules":[{"providers":["charlie"]}]}`, `{"rules":[{"providers":["alpha","alpha"]}]}`,
		`{"rules":[{"min_amount":5,"max_amount":4,"providers":["alpha"]}]}`,
	} {
		f.call(t, f.admin, "PUT", rules, body).want(t, 422, "invalid_routing_rule")
	}
	f.call(t, f.admin, "PUT", rules, `{"rules":[{"min_amount":0,"providers":["alpha"]}]}`).want(t, 400, "invalid_request")
	if got := f.call(t, f.admin, "GET", rules, "").want(t, 200, ""); len(got.field(t, "rules").([]any)) != 2 {
		t.Errorf("rejected rules replaced the old ones: %s", got.body)
	}
	f.call(t, f.admin, "PUT", rules, `{"rules":[]}`).want(t, 200, "")
	f.call(t, f.admin, "PUT", "/v1/admin/merchants/"+uuid.New().String()+"/routing-rules", `{"rules":[]}`).want(t, 404, "not_found")
}

func TestPagination(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	for i := range 5 {
		id := f.post(t, key, "/v1/payments", okPayment).want(t, 201, "").field(t, "id").(string)
		if i%2 == 0 {
			// Refunds add entries to the merchant's second account.
			f.post(t, key, "/v1/payments/"+id+"/refunds", `{"amount": 100}`).want(t, 201, "")
		}
	}
	for path, want := range map[string]int{"/v1/payments?limit=2": 5, "/v1/ledger/entries?limit=2": 14} {
		seen := make(map[any]bool)
		after := ""
		for range 10 {
			got := f.call(t, key, "GET", path+after, "").want(t, 200, "")
			for _, item := range got.field(t, "data").([]any) {
				id := item.(map[string]any)["id"]
				seen[id] = true
				encoded, err := json.Marshal(id)
				if err != nil {
					t.Fatal(err)
				}
				after = "&starting_after=" + strings.Trim(string(encoded), `"`)
			}
			if got.field(t, "has_more") == false {
				break
			}
		}
		if len(seen) != want {
			t.Errorf("%s returned %d items over all pages, want %d", path, len(seen), want)
		}
	}
	if got := f.call(t, key, "GET", "/v1/payments?status=failed", "").want(t, 200, ""); len(got.field(t, "data").([]any)) != 0 {
		t.Errorf("status filter returned %s", got.body)
	}
}

func TestRateLimit(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{burst: 3})
	_, key := f.newMerchant(t)
	_, other := f.newMerchant(t)
	for range 3 {
		f.call(t, key, "GET", "/v1/payments", "").want(t, 200, "")
	}
	if got := f.call(t, key, "GET", "/v1/payments", "").want(t, 429, "rate_limited"); got.header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q, want 1", got.header.Get("Retry-After"))
	}
	f.call(t, other, "GET", "/v1/payments", "").want(t, 200, "")
}

func TestPaymentsWorkWithoutRedis(t *testing.T) {
	t.Parallel()
	client := app.NewRedis("127.0.0.1:1")
	defer func() { _ = client.Close() }()
	f := newAPI(t, fixtureOptions{redis: client, burst: 1})
	_, key := f.newMerchant(t)
	started := time.Now()
	for range 3 {
		if got := f.post(t, key, "/v1/payments", okPayment).want(t, 201, ""); got.text(t, "status") != "captured" {
			t.Errorf("status = %s, want captured", got.text(t, "status"))
		}
	}
	if took := time.Since(started); took > 5*time.Second {
		t.Errorf("three payments took %v without Redis", took)
	}
}

func TestDatabaseOutage(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	end := f.db.StartOutage(t)
	for range 5 {
		got := f.call(t, key, "POST", "/v1/payments", okPayment, "Idempotency-Key", "outage").want(t, 503, "unavailable")
		if got.header.Get("Retry-After") != "1" {
			t.Errorf("Retry-After = %q, want 1", got.header.Get("Retry-After"))
		}
	}
	f.call(t, "", "GET", "/readyz", "").want(t, 503, "unavailable")
	f.call(t, "", "GET", "/healthz", "").want(t, 204, "")
	end()
	f.call(t, key, "POST", "/v1/payments", okPayment, "Idempotency-Key", "outage").want(t, 201, "")
}

func TestClientThatLeavesIsNoServerError(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	server := &httpapi.Server{Log: slog.New(slog.NewTextHandler(&out, nil)), Merchants: merchant.NewService(testkit.NewDatabase(t).App)}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	request := httptest.NewRequestWithContext(ctx, "GET", "/v1/payments", nil)
	request.Header.Set("Authorization", "Bearer tr_00000000000000000000000000000001_x")
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, request)
	if w.Code != 499 || strings.Contains(out.String(), "ERROR") {
		t.Errorf("status = %d, log = %s", w.Code, out.String())
	}
}

func TestSystemEndpoints(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	f.call(t, "", "GET", "/healthz", "").want(t, 204, "")
	f.call(t, "", "GET", "/readyz", "").want(t, 204, "")
	f.call(t, "", "GET", "/docs/", "").want(t, 200, "")
	f.call(t, "", "GET", "/openapi.yaml", "").want(t, 200, "")
	f.call(t, "", "GET", "/nothing", "").want(t, 404, "not_found")
	f.db.App.Close()
	f.call(t, "", "GET", "/readyz", "").want(t, 503, "unavailable")
}

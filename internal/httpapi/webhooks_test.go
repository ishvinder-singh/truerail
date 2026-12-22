package httpapi_test

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/jackc/pgx/v5"

	openapi "github.com/ishvinder-singh/truerail/api"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/stats"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestWebhookEndpointsOverHTTP(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	id, key := f.newMerchant(t)
	_, stranger := f.newMerchant(t)

	created := f.call(t, key, "POST", "/v1/webhook-endpoints", `{"url":"https://shop.example/hooks"}`).want(t, 201, "")
	secret := created.text(t, "secret")
	if !strings.HasPrefix(secret, "whsec_") {
		t.Errorf("secret = %q, want the whsec_ prefix", secret)
	}
	path := "/v1/webhook-endpoints/" + created.text(t, "id")
	if got := f.call(t, key, "GET", "/v1/webhook-endpoints", "").want(t, 200, ""); strings.Contains(string(got.body), "whsec_") {
		t.Error("the list shows a secret")
	}
	if got := f.call(t, key, "PATCH", path, `{"enabled":false}`).want(t, 200, ""); got.field(t, "enabled") != false || got.text(t, "url") != "https://shop.example/hooks" {
		t.Errorf("updated endpoint = %s", got.body)
	}
	f.call(t, key, "PATCH", path, `{"enabled":true,"url":"https://shop.example/v2"}`).want(t, 200, "")
	if got := f.call(t, key, "POST", path+"/rotate-secret", "").want(t, 200, ""); got.text(t, "secret") == secret {
		t.Error("rotation kept the secret")
	}
	for _, body := range []string{`{}`, `{"url":"http://shop.example"}`, `{"url":"https://127.0.0.1"}`, `{"url":"x"}`, `{"url":"https://shop.example","enabled":true}`} {
		f.call(t, key, "POST", "/v1/webhook-endpoints", body).want(t, 400, "invalid_request")
	}
	f.call(t, key, "PATCH", path, `{"url":"https://10.0.0.1"}`).want(t, 400, "invalid_request")

	event := events.Event{ID: uuid.NewV7(), MerchantID: id, Type: "payment.captured", Payload: []byte(`{}`)}
	if err := pgx.BeginFunc(t.Context(), f.db.App, func(tx pgx.Tx) error { return f.webhooks.FanOut(t.Context(), tx, event) }); err != nil {
		t.Fatal(err)
	}
	deliveries := f.call(t, key, "GET", "/v1/webhook-deliveries?limit=1", "").want(t, 200, "")
	delivery := deliveries.field(t, "data").([]any)[0].(map[string]any)["id"].(string)
	replay := "/v1/webhook-deliveries/" + delivery + "/replay"
	f.call(t, key, "POST", replay, "").want(t, 202, "")

	for _, r := range [][3]string{
		{"PATCH", path, `{"enabled":false}`},
		{"DELETE", path, ""},
		{"POST", path + "/rotate-secret", ""},
		{"POST", replay, ""},
	} {
		f.call(t, stranger, r[0], r[1], r[2]).want(t, 404, "not_found")
	}
	for _, list := range []string{"/v1/webhook-endpoints", "/v1/webhook-deliveries"} {
		if got := f.call(t, stranger, "GET", list, "").want(t, 200, ""); len(got.field(t, "data").([]any)) != 0 {
			t.Errorf("%s shows another merchant's data", list)
		}
	}

	f.call(t, key, "DELETE", path, "").want(t, 204, "")
	f.call(t, key, "DELETE", path, "").want(t, 404, "not_found")
	for range 10 {
		f.call(t, key, "POST", "/v1/webhook-endpoints", `{"url":"https://shop.example"}`).want(t, 201, "")
	}
	f.call(t, key, "POST", "/v1/webhook-endpoints", `{"url":"https://shop.example"}`).want(t, 409, "too_many_webhook_endpoints")
}

func TestProviderWebhookAuthentication(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	body := `{"event_id":"e1","reference":"` + uuid.New().String() + `"}`
	send := func(path, body, signature string) reply {
		return f.call(t, "", "POST", "/v1/provider-webhooks/"+path, body, "Provider-Signature", signature)
	}
	valid := pspsim.Sign("hook-secret", []byte(body), time.Now())
	send("alpha", body, valid).want(t, 204, "")
	send("alpha", body, valid).want(t, 204, "")
	send("bravo", body, valid).want(t, 204, "")
	send("charlie", body, valid).want(t, 404, "not_found")
	send("alpha", body+" ", valid).want(t, 401, "invalid_signature")
	send("alpha", body, "t=1").want(t, 401, "invalid_signature")
	send("alpha", body, "").want(t, 400, "invalid_request")
	send("alpha", body, pspsim.Sign("hook-secret", []byte(body), time.Now().Add(-time.Hour))).want(t, 401, "invalid_signature")
	send("alpha", strings.Repeat("x", 70_000), valid).want(t, 413, "request_too_large")
	f.call(t, "", "POST", "/v1/provider-webhooks/alpha", body).want(t, 400, "invalid_request")
	f.call(t, "", "GET", "/v1/provider-webhooks/alpha", "").want(t, 405, "method_not_allowed")

	var stored, matched int
	if err := f.db.App.QueryRow(t.Context(), "SELECT count(*), count(*) FILTER (WHERE matched) FROM provider_webhook_events").Scan(&stored, &matched); err != nil {
		t.Fatal(err)
	}
	if stored != 2 || matched != 0 {
		t.Errorf("%d notifications stored, %d matched, want 2 and 0", stored, matched)
	}
}

// The fixture retries unknown outcomes only after an hour, so the provider's
// webhook must trigger each lookup here.
func TestProviderWebhookResolvesPayment(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	for token, want := range map[string]string{
		"tok_alpha_authorize_timeout_done": "captured",
		"tok_alpha_capture_error_done":     "captured",
		"tok_alpha_authorize_late":         "captured",
	} {
		created := f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"`+token+`"}`).want(t, 201, "")
		path := "/v1/payments/" + created.text(t, "id")
		testkit.Eventually(t, token+" is resolved", func() bool {
			if _, err := testkit.RunJobs(f.payments.ClaimDue(t.Context(), 10)); err != nil {
				t.Fatal(err)
			}
			return f.call(t, key, "GET", path, "").text(t, "status") == want
		})
	}
}

func TestEventsMatchTheirSchema(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	captured := f.post(t, key, "/v1/payments", okPayment).want(t, 201, "").text(t, "id")
	f.post(t, key, "/v1/payments/"+captured+"/refunds", `{"amount":5}`).want(t, 201, "")
	manual := `{"amount":500,"currency":"EUR","payment_token":"tok_ok","capture_method":"manual"}`
	f.post(t, key, "/v1/payments/"+f.post(t, key, "/v1/payments", manual).text(t, "id")+"/cancel", "").want(t, 200, "")
	f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_any_authorize_declined_final"}`).want(t, 201, "")
	rejected := f.post(t, key, "/v1/payments", `{"amount":500,"currency":"EUR","payment_token":"tok_alpha_refund_declined_final"}`).want(t, 201, "").text(t, "id")
	f.post(t, key, "/v1/payments/"+rejected+"/refunds", "").want(t, 201, "")

	document, err := openapi3.NewLoader().LoadFromData(openapi.Document)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := dbgen.New(f.db.App).ListUnpublishedEvents(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	types := make(map[string]bool)
	for _, e := range stored {
		var value any
		if err := json.Unmarshal(e.Payload, &value); err != nil {
			t.Fatal(err)
		}
		if err := document.Components.Schemas["PaymentEvent"].Value.VisitJSON(value, openapi3.EnableJSONSchema2020()); err != nil {
			t.Errorf("%s breaks the contract: %v", e.Type, err)
		}
		types[e.Type] = true
	}
	for _, want := range []string{"payment.authorized", "payment.captured", "payment.cancelled", "payment.failed", "refund.succeeded", "refund.failed"} {
		if !types[want] {
			t.Errorf("no %s event was stored", want)
		}
	}
}

func TestDailyReport(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	_, stranger := f.newMerchant(t)
	f.post(t, key, "/v1/payments", okPayment).want(t, 201, "")
	stored, err := dbgen.New(f.db.App).ListUnpublishedEvents(t.Context(), 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range stored {
		if err := pgx.BeginFunc(t.Context(), f.db.App, func(tx pgx.Tx) error {
			return stats.Handle(t.Context(), tx, events.Event{ID: e.ID, MerchantID: e.MerchantID, Type: e.Type, Payload: e.Payload})
		}); err != nil {
			t.Fatal(err)
		}
	}
	rows := func(apiKey, query string) []any {
		return f.call(t, apiKey, "GET", "/v1/reports/daily"+query, "").want(t, http.StatusOK, "").field(t, "data").([]any)
	}
	got := rows(key, "")
	if len(got) != 1 || got[0].(map[string]any)["captured_amount"] != 10000.0 || got[0].(map[string]any)["fee_amount"] != 300.0 {
		t.Errorf("report = %v", got)
	}
	if len(rows(stranger, "")) != 0 || len(rows(key, "?from=2020-01-01&to=2020-12-31")) != 0 {
		t.Error("the report ignores the merchant or the range")
	}
	for _, query := range []string{"?from=2026-02-01&to=2026-01-01", "?from=2024-01-01&to=2026-01-01", "?from=yesterday", "?to=2026-13-01"} {
		f.call(t, key, "GET", "/v1/reports/daily"+query, "").want(t, 400, "invalid_request")
	}
}

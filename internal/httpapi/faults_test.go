package httpapi_test

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"uuid"
)

// TestEveryStatementCanFailOverHTTP breaks each SQL statement of each endpoint once.
// The client must get 503 and succeed when it sends the request again.
func TestEveryStatementCanFailOverHTTP(t *testing.T) {
	const eur = `{"amount":1000,"currency":"EUR","payment_token":"tok_ok"%s}`
	type request struct{ key, method, path, body string }
	for name, prepare := range map[string]func(t *testing.T, f *apiFixture, id uuid.UUID, key string) request{
		"create payment": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "POST", "/v1/payments", fmt.Sprintf(eur, "")}
		},
		"get payment": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/payments/" + f.post(t, key, "/v1/payments", okPayment).text(t, "id"), ""}
		},
		"list payments": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/payments", ""}
		},
		"timeline": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/payments/" + f.post(t, key, "/v1/payments", okPayment).text(t, "id") + "/timeline", ""}
		},
		"capture": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			id := f.post(t, key, "/v1/payments", fmt.Sprintf(eur, `,"capture_method":"manual"`)).text(t, "id")
			return request{key, "POST", "/v1/payments/" + id + "/capture", ""}
		},
		"cancel": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			id := f.post(t, key, "/v1/payments", fmt.Sprintf(eur, `,"capture_method":"manual"`)).text(t, "id")
			return request{key, "POST", "/v1/payments/" + id + "/cancel", ""}
		},
		"refund": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "POST", "/v1/payments/" + f.post(t, key, "/v1/payments", okPayment).text(t, "id") + "/refunds", `{"amount":10}`}
		},
		"get refund": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			id := f.post(t, key, "/v1/payments", okPayment).text(t, "id")
			return request{key, "GET", "/v1/refunds/" + f.post(t, key, "/v1/payments/"+id+"/refunds", `{"amount":10}`).text(t, "id"), ""}
		},
		"balances": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/balances", ""}
		},
		"ledger entries": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/ledger/entries", ""}
		},
		"daily report": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/reports/daily", ""}
		},
		"create webhook endpoint": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "POST", "/v1/webhook-endpoints", `{"url":"https://shop.example/hook"}`}
		},
		"list webhook endpoints": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/webhook-endpoints", ""}
		},
		"update webhook endpoint": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "PATCH", "/v1/webhook-endpoints/" + f.newEndpoint(t, key), `{"enabled":false}`}
		},
		"rotate webhook secret": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "POST", "/v1/webhook-endpoints/" + f.newEndpoint(t, key) + "/rotate-secret", ""}
		},
		"delete webhook endpoint": func(t *testing.T, f *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "DELETE", "/v1/webhook-endpoints/" + f.newEndpoint(t, key), ""}
		},
		"list deliveries": func(_ *testing.T, _ *apiFixture, _ uuid.UUID, key string) request {
			return request{key, "GET", "/v1/webhook-deliveries", ""}
		},
		"create merchant": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "POST", "/v1/admin/merchants",
				`{"name":"x","currencies":[{"currency":"EUR","fee_bps":1,"fee_fixed":1,"negative_balance_limit":0}]}`}
		},
		"list merchants": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/merchants", ""}
		},
		"create API key": func(_ *testing.T, f *apiFixture, id uuid.UUID, _ string) request {
			return request{f.admin, "POST", "/v1/admin/merchants/" + id.String() + "/api-keys", `{"label":"x"}`}
		},
		"revoke API key": func(t *testing.T, f *apiFixture, id uuid.UUID, _ string) request {
			created := f.call(t, f.admin, "POST", "/v1/admin/merchants/"+id.String()+"/api-keys", `{"label":"x"}`).want(t, 201, "")
			return request{f.admin, "DELETE", "/v1/admin/api-keys/" + created.text(t, "id"), ""}
		},
		"get routing rules": func(_ *testing.T, f *apiFixture, id uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/merchants/" + id.String() + "/routing-rules", ""}
		},
		"replace routing rules": func(_ *testing.T, f *apiFixture, id uuid.UUID, _ string) request {
			return request{f.admin, "PUT", "/v1/admin/merchants/" + id.String() + "/routing-rules", `{"rules":[{"providers":["bravo"]}]}`}
		},
		"ledger integrity": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/ledger/integrity", ""}
		},
		"ledger accounts": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/ledger/accounts", ""}
		},
		"import settlement": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "POST", "/v1/admin/settlements?provider=alpha&settlement_id=" + url.QueryEscape(uuid.New().String()),
				"reference,type,transaction_id,currency,gross,fee,net\nx,capture,t,EUR,5,0,5\n"}
		},
		"list settlements": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/settlements", ""}
		},
		"get settlement": func(t *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			created := f.importSettlement(t, "alpha", uuid.New().String(), "reference,type,transaction_id,currency,gross,fee,net\n")
			return request{f.admin, "GET", "/v1/admin/settlements/" + created.text(t, "id"), ""}
		},
		"list exceptions": func(_ *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			return request{f.admin, "GET", "/v1/admin/exceptions", ""}
		},
		"resolve exception": func(t *testing.T, f *apiFixture, _ uuid.UUID, _ string) request {
			f.importSettlement(t, "alpha", uuid.New().String(), "reference,type,transaction_id,currency,gross,fee,net\nx,capture,t,EUR,5,0,5\n").want(t, 202, "")
			if _, err := f.recon.ProcessPending(t.Context(), 100); err != nil {
				t.Fatal(err)
			}
			open := f.call(t, f.admin, "GET", "/v1/admin/exceptions?status=open", "").field(t, "data").([]any)
			return request{f.admin, "POST", "/v1/admin/exceptions/" + open[0].(map[string]any)["id"].(string) + "/resolve", `{"action":"write_off","note":"x"}`}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newAPI(t, fixtureOptions{silentProviders: true})
			var got reply
			f.db.Faults.EachStatement(t, func() func() error {
				id, key := f.newMerchant(t)
				r, idempotencyKey := prepare(t, f, id, key), uuid.New().String()
				return func() error {
					contentType := "application/json"
					if strings.HasPrefix(r.path, "/v1/admin/settlements?") {
						contentType = "text/csv"
					}
					got = f.call(t, r.key, r.method, r.path, r.body, "Idempotency-Key", idempotencyKey, "Content-Type", contentType)
					return nil
				}
			}, func(again func() error, statement string, _ error) {
				if statement == "" {
					if got.status >= 300 {
						t.Errorf("status = %d %s without a fault", got.status, got.body)
					}
					return
				}
				// The payment succeeded even if its answer could not be stored.
				if got.status != http.StatusServiceUnavailable && !strings.Contains(statement, "CompleteIdempotencyKey") {
					t.Errorf("status = %d %s, want 503", got.status, got.body)
				}
				if _, err := f.db.App.Exec(t.Context(), "UPDATE idempotency_keys SET locked_until = now() - interval '1 second' WHERE locked_until > now()"); err != nil {
					t.Fatal(err)
				}
				// Resolving has no idempotency key, so a repeated request learns that it worked.
				if _ = again(); got.status >= 300 && !strings.Contains(string(got.body), "already_resolved") {
					t.Errorf("status = %d %s for the repeated request", got.status, got.body)
				}
			})
		})
	}
}

func (f *apiFixture) newEndpoint(t *testing.T, key string) string {
	t.Helper()
	return f.post(t, key, "/v1/webhook-endpoints", `{"url":"https://shop.example/hook"}`).want(t, 201, "").text(t, "id")
}

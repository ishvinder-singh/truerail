//go:build e2e

package e2e_test

import (
	"maps"
	"strings"
	"testing"
	"time"
)

// TestJourney follows one merchant's money through every service.
func TestJourney(t *testing.T) {
	m := newMerchant(t, "Journey")
	route(t, m, `["alpha","bravo"]`)
	hooks := newReceiver(t, m)

	ok := call(t, m.key, "POST", "/v1/payments", `{"amount":10000,"currency":"EUR","payment_token":"tok_ok"}`)
	if ok["status"] != "captured" || ok["provider"] != "alpha" || ok["fee"] != 300.0 {
		t.Fatalf("payment = %v", ok)
	}
	path := "/v1/payments/" + ok["id"].(string)
	call(t, m.key, "POST", path+"/refunds", `{"amount":2500}`)
	failover := call(t, m.key, "POST", "/v1/payments", `{"amount":4000,"currency":"EUR","payment_token":"tok_alpha_authorize_declined_soft"}`)
	if failover["status"] != "captured" || failover["provider"] != "bravo" {
		t.Errorf("payment = %v, want bravo to capture it", failover)
	}
	manual := call(t, m.key, "POST", "/v1/payments", `{"amount":5000,"currency":"EUR","payment_token":"tok_ok","capture_method":"manual"}`)
	call(t, m.key, "POST", "/v1/payments/"+manual["id"].(string)+"/cancel", "")
	if declined := call(t, m.key, "POST", "/v1/payments", `{"amount":100,"currency":"EUR","payment_token":"tok_any_authorize_declined_final"}`); declined["status"] != "failed" {
		t.Errorf("payment = %v, want failed", declined)
	}

	want := map[string]int{"payment.captured": 2, "refund.succeeded": 1, "payment.authorized": 1, "payment.cancelled": 1, "payment.failed": 1}
	waitFor(t, 20*time.Second, "the merchant received every event", func() bool {
		return maps.Equal(hooks.types(), want)
	})
	if hooks.invalid != 0 {
		t.Errorf("%d webhooks had an invalid signature", hooks.invalid)
	}
	waitFor(t, 10*time.Second, "the daily report is complete", func() bool {
		days := call(t, m.key, "GET", "/v1/reports/daily", "")["data"].([]any)
		if len(days) == 0 {
			return false
		}
		d := days[0].(object)
		return d["captured_amount"] == 14_000.0 && d["fee_amount"] == 438.0 && d["refunded_amount"] == 2_500.0 && d["failed_count"] == 1.0
	})
	// 140.00 captured, 4.38 fees, 25.00 refunded.
	balance := call(t, m.key, "GET", "/v1/balances", "")["data"].([]any)[0].(object)
	if balance["available"] != 11_062.0 {
		t.Errorf("balance = %v, want 11062", balance)
	}

	for _, provider := range []string{"alpha", "bravo"} {
		for _, id := range importSettlements(t, provider) {
			waitFor(t, 60*time.Second, provider+"'s settlement is matched", func() bool {
				return call(t, adminKey, "GET", "/v1/admin/settlements/"+id, "")["pending"] == 0.0
			})
		}
	}
	db := connect(t, appDB)
	if n := count(t, db, `SELECT count(*) FROM provider_operations o JOIN payments p ON p.id = o.payment_id
		WHERE p.merchant_id = $1 AND o.kind IN ('capture', 'refund') AND o.settled_at IS NULL`, m.id); n != 0 {
		t.Errorf("%d operations are not settled", n)
	}
	if report := call(t, adminKey, "GET", "/v1/admin/ledger/integrity", ""); report["ok"] != true {
		t.Errorf("ledger integrity = %v", report)
	}

	var traceparent string
	if err := db.QueryRow(t.Context(), `SELECT traceparent FROM outbox_events
		WHERE payment_id = $1 AND type = 'payment.captured'`, ok["id"]).Scan(&traceparent); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 20*time.Second, "one trace covers the API, the provider and the worker", func() bool {
		_, content, err := send(t.Context(), "GET", jaegerURL+"/api/traces/"+strings.Split(traceparent, "-")[1], "", "", "application/json", "")
		if err != nil {
			t.Fatal(err)
		}
		body := string(content)
		return strings.Contains(body, `"serviceName":"api"`) && strings.Contains(body, `"serviceName":"pspsim"`) &&
			strings.Contains(body, `"serviceName":"worker"`)
	})
}

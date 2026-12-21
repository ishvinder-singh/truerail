package httpapi_test

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func (f *apiFixture) importSettlement(t *testing.T, provider, id, content string) reply {
	t.Helper()
	return f.call(t, f.admin, "POST", "/v1/admin/settlements?provider="+provider+"&settlement_id="+url.QueryEscape(id), content, "Content-Type", "text/csv")
}

func TestReconciliationOverHTTP(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	for _, token := range []string{"tok_ok", "tok_any_settlement_short"} {
		f.post(t, key, "/v1/payments", `{"amount":10000,"currency":"EUR","payment_token":"`+token+`"}`).want(t, 201, "")
	}
	response, err := http.Post(f.simulator+"/sim/settlements/alpha", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	name := response.Header.Get("Settlement-Id")

	imported := f.importSettlement(t, "alpha", name, string(content)).want(t, 202, "")
	if imported.field(t, "pending") != 2.0 {
		t.Errorf("settlement = %s, want 2 pending rows", imported.body)
	}
	if again := f.importSettlement(t, "alpha", name, string(content)).want(t, 202, ""); again.text(t, "id") != imported.text(t, "id") {
		t.Error("a repeated import created another settlement")
	}
	path := "/v1/admin/settlements/" + imported.text(t, "id")
	testkit.Eventually(t, "the rows are matched", func() bool {
		if _, err := f.recon.ProcessPending(t.Context(), 20); err != nil {
			t.Fatal(err)
		}
		return f.call(t, f.admin, "GET", path, "").want(t, 200, "").field(t, "pending") == 0.0
	})
	if got := f.call(t, f.admin, "GET", path, ""); got.field(t, "matched") != 1.0 || got.field(t, "amount_mismatch") != 1.0 {
		t.Errorf("settlement = %s", got.body)
	}
	f.importSettlement(t, "alpha", "empty", "reference,type,transaction_id,currency,gross,fee,net\n").want(t, 202, "")
	if got := f.call(t, f.admin, "GET", "/v1/admin/settlements?limit=1", "").want(t, 200, ""); got.field(t, "has_more") != true {
		t.Errorf("settlements = %s, want a second page", got.body)
	}

	open := f.call(t, f.admin, "GET", "/v1/admin/exceptions?status=open", "").want(t, 200, "").field(t, "data").([]any)
	if len(open) != 1 {
		t.Fatalf("open exceptions = %v, want 1", open)
	}
	e := open[0].(map[string]any)
	if e["kind"] != "amount_mismatch" || e["amount"] != 5000.0 || e["payment_id"] == nil {
		t.Errorf("exception = %v", e)
	}
	resolve := "/v1/admin/exceptions/" + e["id"].(string) + "/resolve"
	f.call(t, f.admin, "POST", resolve, `{"action":"write_off"}`).want(t, 400, "invalid_request")
	f.call(t, f.admin, "POST", resolve, `{"action":"write_off","note":""}`).want(t, 400, "invalid_request")
	f.call(t, f.admin, "POST", resolve, `{"action":"none","note":"x"}`).want(t, 422, "invalid_action")
	f.call(t, f.admin, "POST", resolve, `{"action":"nonsense","note":"x"}`).want(t, 422, "invalid_action")
	if got := f.call(t, f.admin, "POST", resolve, `{"action":"write_off","note":"agreed with alpha"}`).want(t, 200, ""); got.text(t, "status") != "resolved" || got.text(t, "note") != "agreed with alpha" {
		t.Errorf("resolved exception = %s", got.body)
	}
	f.call(t, f.admin, "POST", resolve, `{"action":"write_off","note":"x"}`).want(t, 409, "already_resolved")
	f.call(t, f.admin, "POST", "/v1/admin/exceptions/"+uuid.New().String()+"/resolve", `{"action":"none","note":"x"}`).want(t, 404, "not_found")
	f.call(t, f.admin, "GET", "/v1/admin/exceptions?status=lost", "").want(t, 400, "invalid_request")

	accounts := f.call(t, f.admin, "GET", "/v1/admin/ledger/accounts", "").want(t, 200, "")
	balances := make(map[string]float64)
	total := 0.0
	for _, item := range accounts.field(t, "data").([]any) {
		a := item.(map[string]any)
		balances[a["account"].(string)] += a["balance"].(float64)
		if a["normal_side"] == "debit" {
			total += a["balance"].(float64)
		} else {
			total -= a["balance"].(float64)
		}
	}
	if total != 0 || balances["suspense"] != 0 || balances["provider_receivable"] != 0 || balances["bank"] != 14_775 {
		t.Errorf("balances = %v, total %v", balances, total)
	}
}

func TestSettlementImportErrors(t *testing.T) {
	t.Parallel()
	f := newAPI(t, fixtureOptions{})
	_, key := f.newMerchant(t)
	header := "reference,type,transaction_id,currency,gross,fee,net\n"
	f.importSettlement(t, "alpha", "s", "x").want(t, 422, "invalid_settlement_file")
	f.importSettlement(t, "charlie", "s", header).want(t, 400, "invalid_request")
	f.importSettlement(t, "alpha", "", header).want(t, 400, "invalid_request")
	f.importSettlement(t, "alpha", strings.Repeat("s", 101), header).want(t, 400, "invalid_request")
	f.importSettlement(t, "alpha", "s", header).want(t, 202, "")
	f.importSettlement(t, "alpha", "s", header+"a,capture,t,EUR,1,0,1\n").want(t, 409, "settlement_changed")
	f.call(t, f.admin, "GET", "/v1/admin/settlements/"+uuid.New().String(), "").want(t, 404, "not_found")
	f.call(t, key, "GET", "/v1/admin/settlements", "").want(t, 403, "wrong_key_role")
	f.call(t, key, "GET", "/v1/admin/exceptions", "").want(t, 403, "wrong_key_role")

	// Settlements may be larger than other requests, but not unlimited.
	line := uuid.New().String() + ",capture,t,EUR,1,0,1\n"
	f.importSettlement(t, "alpha", "large", header+strings.Repeat(line, 5_000)).want(t, 202, "")
	f.importSettlement(t, "alpha", "huge", strings.Repeat("x", 11<<20)).want(t, 413, "request_too_large")
}

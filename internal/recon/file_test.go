package recon

import (
	"errors"
	"strings"
	"testing"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

const validHeader = "reference,type,transaction_id,currency,gross,fee,net\n"

func TestParse(t *testing.T) {
	rows, err := parse([]byte(validHeader + "a,capture,t1,EUR,1000,15,985\r\n\"b,c\",refund,t2,JPY,-400,0,-400\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := []row{
		{line: 2, reference: "a", kind: provider.Capture, transactionID: "t1", currency: "EUR", gross: 1000, fee: 15, net: 985},
		{line: 3, reference: "b,c", kind: provider.Refund, transactionID: "t2", currency: "JPY", gross: -400, net: -400},
	}
	if len(rows) != 2 || rows[0] != want[0] || rows[1] != want[1] {
		t.Errorf("rows = %+v, want %+v", rows, want)
	}
	if rows, err := parse([]byte(validHeader)); err != nil || len(rows) != 0 {
		t.Errorf("a settlement without rows: %v, %v", rows, err)
	}

	for name, content := range map[string]string{
		"empty":            "",
		"no header":        "a,capture,t,EUR,1000,15,985\n",
		"missing column":   validHeader + "a,capture,t,EUR,1000,15\n",
		"extra column":     validHeader + "a,capture,t,EUR,1000,15,985,x\n",
		"open quote":       validHeader + "\"a,capture,t,EUR,1000,15,985\n",
		"unknown type":     validHeader + "a,void,t,EUR,1000,15,985\n",
		"unknown currency": validHeader + "a,capture,t,GBP,1000,15,985\n",
		"fraction":         validHeader + "a,capture,t,EUR,10.00,0,10.00\n",
		"overflow":         validHeader + "a,capture,t,EUR,99999999999999999999,0,1\n",
		"out of range":     validHeader + "a,capture,t,EUR,100000000,0,100000000\n",
		"negative capture": validHeader + "a,capture,t,EUR,-5,0,-5\n",
		"positive refund":  validHeader + "a,refund,t,EUR,5,0,5\n",
		"zero":             validHeader + "a,capture,t,EUR,0,0,0\n",
		"wrong net":        validHeader + "a,capture,t,EUR,1000,15,1000\n",
		"null character":   validHeader + "a\x00,capture,t,EUR,1000,15,985\n",
		"invalid UTF-8":    validHeader + "\xff,capture,t,EUR,1000,15,985\n",
		"long reference":   validHeader + strings.Repeat("a", 101) + ",capture,t,EUR,1000,15,985\n",
		"bad second line":  validHeader + "a,capture,t,EUR,1000,15,985\nb,capture,t,EUR,x,0,0\n",
	} {
		if _, err := parse([]byte(content)); !errors.Is(err, ErrInvalidFile) {
			t.Errorf("%s: error = %v, want ErrInvalidFile", name, err)
		}
	}
	if _, err := parse([]byte(validHeader + "a,capture,t,EUR,1000,15,985\nb,capture,t,EUR,x,0,0\n")); !strings.Contains(err.Error(), "line 3") {
		t.Errorf("error %q does not name line 3", err)
	}
	if _, err := parse([]byte(validHeader + strings.Repeat("a,capture,t,EUR,1000,15,985\n", maxRows+1))); !errors.Is(err, ErrInvalidFile) {
		t.Errorf("too many rows: error = %v, want ErrInvalidFile", err)
	}
}

func FuzzParse(f *testing.F) {
	f.Add([]byte(validHeader + "a,capture,t1,EUR,1000,15,985\nb,refund,t2,JPY,-400,0,-400\n"))
	f.Add([]byte(validHeader + "\"a\nb\",capture,t1,EUR,1,0,1\n"))
	f.Fuzz(func(t *testing.T, content []byte) {
		rows, err := parse(content)
		if err != nil {
			return
		}
		previous := 1
		for _, r := range rows {
			if r.net != r.gross-r.fee || r.gross == 0 || (r.gross > 0) != (r.kind == provider.Capture) || r.line <= previous {
				t.Errorf("accepted %+v after line %d", r, previous)
			}
			previous = r.line
		}
	})
}

func TestCheckResolution(t *testing.T) {
	kinds := []string{
		resultMissingInTruerail, resultAmountMismatch, resultStatusMismatch, resultDuplicate,
		exceptionMissingAtProvider, payment.ExceptionUnresolved, payment.ExceptionContradiction,
	}
	actions := []string{ActionNone, ActionWriteOff, ActionProviderReceivable, ActionMarkProcessed, ActionMarkNotProcessed, "", "other"}
	allowed := map[string]bool{
		"missing_in_truerail write_off": true, "missing_in_truerail provider_receivable": true,
		"amount_mismatch write_off": true, "amount_mismatch provider_receivable": true,
		"status_mismatch write_off": true, "status_mismatch provider_receivable": true,
		"duplicate write_off": true, "duplicate provider_receivable": true,
		"missing_at_provider write_off":       true,
		"unresolved_operation mark_processed": true, "unresolved_operation mark_not_processed": true,
		"provider_contradiction none": true,
	}
	for _, kind := range kinds {
		for _, action := range actions {
			err := checkResolution(kind, "refund", Resolution{Action: action, TransactionID: "t"})
			if (err == nil) != allowed[kind+" "+action] {
				t.Errorf("%s with %q: error = %v", kind, action, err)
			}
		}
	}
	if err := checkResolution(payment.ExceptionUnresolved, "refund", Resolution{Action: ActionMarkProcessed}); !errors.Is(err, ErrInvalidAction) {
		t.Errorf("no transaction ID: error = %v, want ErrInvalidAction", err)
	}
	if err := checkResolution(payment.ExceptionUnresolved, "void", Resolution{Action: ActionMarkNotProcessed}); !errors.Is(err, ErrInvalidAction) {
		t.Errorf("unprocessed void: error = %v, want ErrInvalidAction", err)
	}
}

func TestDescribeNamesTheState(t *testing.T) {
	got := describe(resultStatusMismatch, dbgen.ListPendingSettlementRowsRow{Line: 4, Type: "refund", Gross: -5, Currency: "EUR"},
		&dbgen.ProviderOperation{ID: uuid.New(), State: "failed"})
	if want := "line 4 settles a refund of -5 EUR, but the operation is failed"; got != want {
		t.Errorf("detail = %q, want %q", got, want)
	}
}

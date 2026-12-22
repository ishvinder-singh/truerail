package recon_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/recon"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

const fileHeader = "reference,type,transaction_id,currency,gross,fee,net\n"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type route []string

func (r route) Route(context.Context, dbgen.DBTX, uuid.UUID, int64, money.Currency) ([]string, error) {
	return r, nil
}

type healthy struct{}

func (healthy) Available(context.Context) func(string) bool { return func(string) bool { return true } }
func (healthy) Report(context.Context, string, bool)        {}

type fixture struct {
	pool     *pgxpool.Pool
	faults   *testkit.Faults
	sim      string
	merchant uuid.UUID
	admin    uuid.UUID
	alpha    *payment.Service
	bravo    *payment.Service
	recon    *recon.Service
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	t.Parallel()
	db := testkit.NewDatabase(t)
	f := &fixture{pool: db.App, faults: db.Faults, merchant: uuid.NewV7()}
	sim, err := pspsim.New(t.Context(), testkit.NewEmptyDatabase(t), pspsim.Config{APIKey: "secret", HangFor: 20 * time.Second}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(sim.Handler())
	t.Cleanup(server.Close)
	f.sim = server.URL

	merchants := merchant.NewService(f.pool)
	if _, err := merchants.Create(t.Context(), f.merchant, "test", []merchant.Currency{
		{Currency: money.EUR, Fees: money.FeeSchedule{BasisPoints: 270, Fixed: 30}, NegativeBalanceLimit: 100_000},
	}); err != nil {
		t.Fatal(err)
	}
	key, err := merchants.CreateKey(t.Context(), nil, "admin")
	if err != nil {
		t.Fatal(err)
	}
	f.admin = key.ID

	settings := payment.DefaultConfig()
	settings.SendTimeout, settings.RetryBase, settings.RetryMax = time.Second, 10*time.Millisecond, 10*time.Millisecond
	settings.ReviewAfter = 0
	config := provider.Config{BaseURL: f.sim, APIKey: "secret", Timeout: settings.SendTimeout}
	providers := []provider.Provider{provider.NewAlpha(config), provider.NewBravo(config, time.Minute)}
	f.alpha = payment.NewService(f.pool, providers, route{"alpha"}, healthy{}, settings, quiet)
	f.bravo = payment.NewService(f.pool, providers, route{"bravo"}, healthy{}, settings, quiet)
	f.recon = recon.NewService(f.pool, f.alpha, []string{"alpha", "bravo"}, 0, quiet)
	return f
}

func (f *fixture) request() idempotency.Request {
	return idempotency.NewRequest(f.merchant, uuid.New().String(), "POST", "/", nil)
}

func (f *fixture) pay(t *testing.T, service *payment.Service, token string, amount int64) dbgen.Payment {
	t.Helper()
	p, err := service.Create(t.Context(), f.request(), payment.CreateParams{
		Amount: amount, Currency: money.EUR, CaptureMethod: payment.CaptureAutomatic, Token: token, Metadata: []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (f *fixture) refund(t *testing.T, p dbgen.Payment, amount int64) dbgen.Refund {
	t.Helper()
	refund, err := f.alpha.Refund(t.Context(), f.request(), p.ID, &amount)
	if err != nil {
		t.Fatal(err)
	}
	return refund
}

func (f *fixture) operation(t *testing.T, payment uuid.UUID, kind string) dbgen.ProviderOperation {
	t.Helper()
	operations, err := dbgen.New(f.pool).ListOperations(t.Context(), payment)
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range operations {
		if op.Kind == kind {
			return op
		}
	}
	t.Fatalf("payment %s has no %s", payment, kind)
	return dbgen.ProviderOperation{}
}

// closeSettlement returns the simulator's file for everything not settled yet.
func (f *fixture) closeSettlement(t *testing.T, name string) (id, content string) {
	t.Helper()
	response, err := http.Post(f.sim+"/sim/settlements/"+name, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("close settlement: %d, %v", response.StatusCode, err)
	}
	return response.Header.Get("Settlement-Id"), string(body)
}

// importRows imports a file, matches every row and checks the books.
func (f *fixture) importRows(t *testing.T, name, id, content string) recon.File {
	t.Helper()
	file, err := f.recon.Import(t.Context(), f.admin, name, id, []byte(content))
	if err != nil {
		t.Fatal(err)
	}
	f.process(t)
	if file, err = f.recon.File(t.Context(), file.ID); err != nil {
		t.Fatal(err)
	}
	f.check(t)
	return file
}

func (f *fixture) process(t *testing.T) {
	t.Helper()
	for {
		n, err := f.recon.ProcessPending(t.Context(), 20)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
}

func (f *fixture) settle(t *testing.T, name string) recon.File {
	t.Helper()
	id, content := f.closeSettlement(t, name)
	return f.importRows(t, name, id, content)
}

func (f *fixture) balance(t *testing.T, account ledger.Account) int64 {
	t.Helper()
	balance, err := ledger.Balance(t.Context(), f.pool, account)
	if err != nil {
		t.Fatal(err)
	}
	return balance
}

func (f *fixture) sum(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := f.pool.QueryRow(t.Context(), "SELECT coalesce(("+query+"), 0)::bigint", args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// check compares the ledger with sums over other tables. This must hold after any
// settlement, however wrong its rows are.
func (f *fixture) check(t *testing.T) {
	t.Helper()
	for _, currency := range []money.Currency{money.EUR, money.USD, money.JPY} {
		if got, want := f.balance(t, ledger.Bank(currency)),
			f.sum(t, "SELECT sum(net) FROM settlement_rows WHERE currency = $1 AND result <> 'pending'", string(currency)); got != want {
			t.Errorf("bank holds %d %s, the providers paid %d", got, currency, want)
		}
		for _, name := range []string{"alpha", "bravo"} {
			if got, want := f.balance(t, ledger.Suspense(name, currency)),
				f.sum(t, `SELECT sum(amount) FROM exceptions
				          WHERE status = 'open' AND settlement_row_id IS NOT NULL AND provider = $1 AND currency = $2`, name, string(currency)); got != want {
				t.Errorf("suspense at %s is %d %s, open exceptions explain %d", name, got, currency, want)
			}
			if got, want := f.balance(t, ledger.ProviderReceivable(name, currency)),
				f.sum(t, `SELECT sum(CASE kind WHEN 'refund' THEN -amount ELSE amount END) FROM provider_operations
				          WHERE kind IN ('capture', 'refund') AND state = 'succeeded' AND settled_at IS NULL
				            AND provider = $1 AND currency = $2`, name, string(currency))+
					f.sum(t, `SELECT sum(amount) FROM exceptions
				          WHERE action = 'provider_receivable' AND provider = $1 AND currency = $2`, name, string(currency)); got != want {
				t.Errorf("%s owes %d %s, unsettled operations explain %d", name, got, currency, want)
			}
		}
	}
	report, err := ledger.CheckIntegrity(t.Context(), f.pool)
	if err != nil || !report.OK() {
		t.Errorf("ledger integrity: %+v, %v", report, err)
	}
}

func (f *fixture) exceptions(t *testing.T, status string) []dbgen.ListExceptionsRow {
	t.Helper()
	rows, err := dbgen.New(f.pool).ListExceptions(t.Context(), dbgen.ListExceptionsParams{Status: &status, PageSize: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func (f *fixture) onlyException(t *testing.T, kind string, amount int64) dbgen.ListExceptionsRow {
	t.Helper()
	open := f.exceptions(t, "open")
	if len(open) != 1 || open[0].Kind != kind || open[0].Amount != amount {
		t.Fatalf("open exceptions = %+v, want one %s of %d", open, kind, amount)
	}
	return open[0]
}

func (f *fixture) resolve(t *testing.T, id uuid.UUID, action string) {
	t.Helper()
	if err := f.recon.Resolve(t.Context(), id, recon.Resolution{Action: action, Note: "checked", TransactionID: "manual", ResolvedBy: f.admin}); err != nil {
		t.Fatal(err)
	}
	f.check(t)
}

func TestMatchedSettlementClearsTheReceivable(t *testing.T) {
	f := newFixture(t)
	p := f.pay(t, f.alpha, "tok_ok", 10_000)
	f.pay(t, f.alpha, "tok_ok", 333)
	f.pay(t, f.bravo, "tok_ok", 5_000)
	f.refund(t, p, 4_000)

	file := f.settle(t, "alpha")
	if file.Matched != 3 || file.Pending != 0 || len(f.exceptions(t, "open")) != 0 {
		t.Errorf("file = %+v, want 3 matched rows", file)
	}
	if got := f.balance(t, ledger.ProviderReceivable("alpha", money.EUR)); got != 0 {
		t.Errorf("alpha owes %d after settling everything", got)
	}
	// 1.5% of 100.00 and of 3.33.
	if bank, fee := f.balance(t, ledger.Bank(money.EUR)), f.balance(t, ledger.ProviderFeeExpense("alpha", money.EUR)); bank != 6_333-155 || fee != 155 {
		t.Errorf("bank = %d, fees = %d, want 6178 and 155", bank, fee)
	}
	if got := f.balance(t, ledger.ProviderReceivable("bravo", money.EUR)); got != 5_000 {
		t.Errorf("bravo owes %d, want 5000", got)
	}
	if next := f.settle(t, "alpha"); next.Matched != 0 {
		t.Errorf("the next settlement repeats rows: %+v", next)
	}
}

func TestDifferencesBecomeExceptions(t *testing.T) {
	for _, tt := range []struct {
		token, kind string
		amount      int64
		action      string
		// The balances after resolving the exception.
		fees, receivable int64
	}{
		// Paid 5000 of 10000 with a fee of 75.
		{"tok_any_settlement_short", "amount_mismatch", 5_000, recon.ActionWriteOff, 5_075, 0},
		{"tok_any_settlement_short", "amount_mismatch", 5_000, recon.ActionProviderReceivable, 75, 5_000},
		{"tok_any_settlement_twice", "duplicate", -10_000, recon.ActionWriteOff, 300 - 10_000, 0},
		{"tok_any_settlement_twice", "duplicate", -10_000, recon.ActionProviderReceivable, 300, -10_000},
	} {
		t.Run(tt.token+" "+tt.action, func(t *testing.T) {
			f := newFixture(t)
			f.pay(t, f.alpha, tt.token, 10_000)
			f.settle(t, "alpha")
			e := f.onlyException(t, tt.kind, tt.amount)
			f.resolve(t, e.ID, tt.action)
			if got := f.balance(t, ledger.Suspense("alpha", money.EUR)); got != 0 {
				t.Errorf("suspense = %d after resolving, want 0", got)
			}
			if fees, receivable := f.balance(t, ledger.ProviderFeeExpense("alpha", money.EUR)), f.balance(t, ledger.ProviderReceivable("alpha", money.EUR)); fees != tt.fees || receivable != tt.receivable {
				t.Errorf("fees = %d, receivable = %d, want %d and %d", fees, receivable, tt.fees, tt.receivable)
			}
			if err := f.recon.Resolve(t.Context(), e.ID, recon.Resolution{Action: tt.action, Note: "again", ResolvedBy: f.admin}); !errors.Is(err, recon.ErrAlreadyResolved) {
				t.Errorf("second resolution: error = %v, want ErrAlreadyResolved", err)
			}
			f.check(t)
		})
	}
}

func TestRowsThatTruerailDoesNotKnow(t *testing.T) {
	f := newFixture(t)
	p := f.pay(t, f.alpha, "tok_ok", 1_000)
	capture := f.operation(t, p.ID, "capture").ID
	authorization := f.operation(t, p.ID, "authorize").ID
	content := fileHeader + strings.Join([]string{
		uuid.New().String() + ",capture,t,EUR,700,10,690",
		"not-a-uuid,capture,t,EUR,700,10,690",
		capture.String() + ",refund,t,EUR,-1000,0,-1000",
		capture.String() + ",capture,t,USD,1000,0,1000",
		authorization.String() + ",capture,t,EUR,1000,0,1000",
	}, "\n")
	if file := f.importRows(t, "alpha", "s1", content); file.MissingInTruerail != 5 {
		t.Errorf("file = %+v, want 5 rows missing in Truerail", file)
	}
	// The operation belongs to alpha.
	if file := f.importRows(t, "bravo", "s1", fileHeader+capture.String()+",capture,t,EUR,1000,0,1000"); file.MissingInTruerail != 1 {
		t.Errorf("file = %+v, want 1 row missing in Truerail", file)
	}
	if file := f.settle(t, "alpha"); file.Matched != 1 {
		t.Errorf("file = %+v, want the real row to match", file)
	}
}

func TestSettlementContradictsAFailure(t *testing.T) {
	f := newFixture(t)
	p := f.pay(t, f.alpha, "tok_alpha_refund_declined_final", 1_000)
	if refund := f.refund(t, p, 400); refund.Status != "failed" {
		t.Fatalf("refund is %s, want failed", refund.Status)
	}
	f.importRows(t, "alpha", "s1", fileHeader+f.operation(t, p.ID, "refund").ID.String()+",refund,t,EUR,-400,0,-400")
	f.resolve(t, f.onlyException(t, "status_mismatch", 400).ID, recon.ActionWriteOff)
}

func TestSettlementResolvesUnknownOperations(t *testing.T) {
	f := newFixture(t)
	// The worker does not run, so only the settlement can resolve these.
	captured := f.pay(t, f.bravo, "tok_bravo_capture_timeout_done", 1_000)
	if captured.Status != payment.StatusCapturePending {
		t.Fatalf("payment is %s, want capture_pending", captured.Status)
	}
	refunded := f.pay(t, f.bravo, "tok_bravo_refund_timeout_done", 2_000)
	refund := f.refund(t, refunded, 500)
	if refund.Status != "pending" {
		t.Fatalf("refund is %s, want pending", refund.Status)
	}
	if file := f.settle(t, "bravo"); file.Matched != 3 {
		t.Errorf("file = %+v, want 3 matched rows", file)
	}
	if p, err := f.alpha.Get(t.Context(), f.merchant, captured.ID); err != nil || p.Status != payment.StatusCaptured {
		t.Errorf("payment is %s, %v, want captured", p.Status, err)
	}
	if r, err := f.alpha.GetRefund(t.Context(), f.merchant, refund.ID); err != nil || r.Status != "succeeded" {
		t.Errorf("refund is %s, %v, want succeeded", r.Status, err)
	}
	if open := f.exceptions(t, "open"); len(open) != 0 {
		t.Errorf("open exceptions = %+v, want none", open)
	}
}

func TestSettlementWithAnotherAmountDoesNotResolve(t *testing.T) {
	f := newFixture(t)
	p := f.pay(t, f.bravo, "tok_bravo_refund_timeout_lost", 2_000)
	refund := f.refund(t, p, 500)
	f.importRows(t, "bravo", "s1", fileHeader+f.operation(t, p.ID, "refund").ID.String()+",refund,t,EUR,-499,0,-499")
	if r, err := f.alpha.GetRefund(t.Context(), f.merchant, refund.ID); err != nil || r.Status != "pending" {
		t.Errorf("refund is %s, %v, want pending", r.Status, err)
	}
}

func TestImportIsIdempotent(t *testing.T) {
	f := newFixture(t)
	f.pay(t, f.alpha, "tok_ok", 1_000)
	id, content := f.closeSettlement(t, "alpha")
	var mu sync.Mutex
	files := make(map[uuid.UUID]bool)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			file, err := f.recon.Import(t.Context(), f.admin, "alpha", id, []byte(content))
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			files[file.ID] = true
		})
	}
	wg.Wait()
	if len(files) != 1 {
		t.Errorf("%d files were stored, want 1", len(files))
	}
	f.process(t)
	if file := f.importRows(t, "alpha", id, content); file.Matched != 1 || file.Duplicate != 0 {
		t.Errorf("file = %+v after a repeated import", file)
	}
	if _, err := f.recon.Import(t.Context(), f.admin, "alpha", id, []byte(content+"x,capture,t,EUR,1,0,1\n")); !errors.Is(err, recon.ErrFileChanged) {
		t.Errorf("changed file: error = %v, want ErrFileChanged", err)
	}
	if _, err := f.recon.Import(t.Context(), f.admin, "charlie", id, []byte(content)); !errors.Is(err, recon.ErrUnknownProvider) {
		t.Errorf("unknown provider: error = %v, want ErrUnknownProvider", err)
	}
	// The same rows under another name are money paid twice.
	if file := f.importRows(t, "alpha", id+"-copy", content); file.Duplicate != 1 {
		t.Errorf("file = %+v, want 1 duplicate", file)
	}
	if _, err := f.recon.File(t.Context(), uuid.New()); !errors.Is(err, recon.ErrNotFound) {
		t.Errorf("unknown file: error = %v, want ErrNotFound", err)
	}
}

func (f *fixture) flagMissing(t *testing.T, want int) {
	t.Helper()
	if n, err := f.recon.FlagMissing(t.Context(), 100); err != nil || n != want {
		t.Fatalf("flagged %d operations, %v, want %d", n, err, want)
	}
	f.check(t)
}

func TestMissingAtProvider(t *testing.T) {
	f := newFixture(t)
	late := f.pay(t, f.alpha, "tok_ok", 1_000)
	f.refund(t, late, 300)
	f.flagMissing(t, 2)
	f.flagMissing(t, 0)
	if open := f.exceptions(t, "open"); open[0].Amount+open[1].Amount != 700 {
		t.Errorf("exceptions = %+v, want amounts of 1000 and -300", open)
	}
	if file := f.settle(t, "alpha"); file.Matched != 2 {
		t.Errorf("file = %+v, want 2 matched rows", file)
	}
	if open := f.exceptions(t, "open"); len(open) != 0 {
		t.Errorf("exceptions stay open after the settlement: %+v", open)
	}
	f.flagMissing(t, 0)

	f.pay(t, f.alpha, "tok_any_settlement_missing", 2_000)
	f.settle(t, "alpha")
	f.flagMissing(t, 1)
	f.resolve(t, f.onlyException(t, "missing_at_provider", 2_000).ID, recon.ActionWriteOff)
	if got := f.balance(t, ledger.ProviderReceivable("alpha", money.EUR)); got != 0 {
		t.Errorf("alpha owes %d after the write-off", got)
	}
	f.flagMissing(t, 0)

	// Money that arrives after its write-off is a surplus.
	written := f.sum(t, "SELECT count(*) FROM provider_operations WHERE amount = 2000 AND kind = 'capture' AND settled_at IS NOT NULL")
	if written != 1 {
		t.Fatalf("%d operations are written off, want 1", written)
	}
	var reference uuid.UUID
	if err := f.pool.QueryRow(t.Context(), "SELECT id FROM provider_operations WHERE amount = 2000 AND kind = 'capture'").Scan(&reference); err != nil {
		t.Fatal(err)
	}
	if file := f.importRows(t, "alpha", "s9", fileHeader+reference.String()+",capture,t,EUR,2000,0,2000"); file.Duplicate != 1 {
		t.Errorf("file = %+v, want 1 duplicate", file)
	}
}

func (f *fixture) lostRefund(t *testing.T) (dbgen.Refund, dbgen.ListExceptionsRow) {
	t.Helper()
	p := f.pay(t, f.bravo, "tok_bravo_refund_timeout_lost", 2_000)
	refund := f.refund(t, p, 500)
	for range 3 {
		time.Sleep(15 * time.Millisecond)
		if _, err := testkit.RunJobs(f.alpha.ClaimDue(t.Context(), 10)); err != nil {
			t.Fatal(err)
		}
	}
	return refund, f.onlyException(t, "unresolved_operation", 0)
}

func TestAdminSettlesALostRefund(t *testing.T) {
	for action, want := range map[string]string{recon.ActionMarkNotProcessed: "failed", recon.ActionMarkProcessed: "succeeded"} {
		t.Run(action, func(t *testing.T) {
			f := newFixture(t)
			refund, e := f.lostRefund(t)
			if err := f.recon.Resolve(t.Context(), e.ID, recon.Resolution{Action: recon.ActionNone, Note: "x", ResolvedBy: f.admin}); !errors.Is(err, recon.ErrInvalidAction) {
				t.Errorf("error = %v, want ErrInvalidAction", err)
			}
			f.resolve(t, e.ID, action)
			if r, err := f.alpha.GetRefund(t.Context(), f.merchant, refund.ID); err != nil || r.Status != want {
				t.Errorf("refund is %s, %v, want %s", r.Status, err, want)
			}
			if got := f.balance(t, ledger.RefundReserve(f.merchant, money.EUR)); got != 0 {
				t.Errorf("refund reserve = %d, want 0", got)
			}
			if closed := f.exceptions(t, "resolved"); len(closed) != 1 || *closed[0].Action != action || *closed[0].ResolvedBy != f.admin {
				t.Errorf("resolved exceptions = %+v", closed)
			}
		})
	}
}

func TestAdminSettlesAVoid(t *testing.T) {
	f := newFixture(t)
	p, err := f.alpha.Create(t.Context(), f.request(), payment.CreateParams{
		Amount: 1_000, Currency: money.EUR, CaptureMethod: payment.CaptureManual, Token: "tok_ok", Metadata: []byte("{}"),
	})
	if err != nil {
		t.Fatal(err)
	}
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer broken.Close()
	settings := payment.DefaultConfig()
	settings.RetryBase, settings.RetryMax, settings.ReviewAfter = 10*time.Millisecond, 10*time.Millisecond, 0
	unreachable := payment.NewService(f.pool, []provider.Provider{
		provider.NewAlpha(provider.Config{BaseURL: broken.URL, Timeout: settings.SendTimeout}),
	}, route{"alpha"}, healthy{}, settings, quiet)
	if _, err := unreachable.Cancel(t.Context(), f.request(), p.ID); err != nil {
		t.Fatal(err)
	}
	testkit.Eventually(t, "the void needs an admin", func() bool {
		if _, err := testkit.RunJobs(unreachable.ClaimDue(t.Context(), 10)); err != nil {
			t.Fatal(err)
		}
		return len(f.exceptions(t, "open")) == 1
	})
	e := f.onlyException(t, "unresolved_operation", 0)
	refused := recon.Resolution{Action: recon.ActionMarkNotProcessed, Note: "x", ResolvedBy: f.admin}
	if err := f.recon.Resolve(t.Context(), e.ID, refused); !errors.Is(err, recon.ErrInvalidAction) {
		t.Errorf("error = %v, want ErrInvalidAction", err)
	}
	f.resolve(t, e.ID, recon.ActionMarkProcessed)
	if p, err = f.alpha.Get(t.Context(), f.merchant, p.ID); err != nil || p.Status != payment.StatusCancelled {
		t.Errorf("payment is %s, %v, want cancelled", p.Status, err)
	}
	if n := f.sum(t, "SELECT count(*) FROM provider_operations WHERE next_run_at IS NOT NULL"); n != 0 {
		t.Errorf("%d operations are still scheduled", n)
	}
}

func TestExceptionClosesWhenTheProviderAnswers(t *testing.T) {
	f := newFixture(t)
	_, e := f.lostRefund(t)
	if err := f.alpha.Settle(t.Context(), *e.OperationID, provider.Result{Outcome: provider.Approved, TransactionID: "t"}); err != nil {
		t.Fatal(err)
	}
	if closed := f.exceptions(t, "resolved"); len(closed) != 1 || closed[0].ResolvedBy != nil {
		t.Errorf("resolved exceptions = %+v, want one that Truerail closed", closed)
	}
	// A contradiction is raised once and stops further lookups.
	for range 2 {
		if err := f.alpha.Settle(t.Context(), *e.OperationID, provider.Result{Outcome: provider.Rejected}); err != nil {
			t.Fatal(err)
		}
	}
	f.resolve(t, f.onlyException(t, "provider_contradiction", 0).ID, recon.ActionNone)
	if n := f.sum(t, "SELECT count(*) FROM provider_operations WHERE next_run_at IS NOT NULL"); n != 0 {
		t.Errorf("%d operations are still scheduled", n)
	}
	if err := f.recon.Resolve(t.Context(), uuid.New(), recon.Resolution{Action: recon.ActionNone}); !errors.Is(err, recon.ErrNotFound) {
		t.Errorf("unknown exception: error = %v, want ErrNotFound", err)
	}
}

// Two processors handle random, partly wrong rows for real operations, while a third
// goroutine resolves exceptions.
func TestBooksHoldForRandomSettlements(t *testing.T) {
	f := newFixture(t)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 4 {
				p := f.pay(t, []*payment.Service{f.alpha, f.bravo}[i%2], []string{"tok_ok", "tok_any_refund_timeout_lost"}[i/2], 1_000+rand.Int64N(9_000))
				f.refund(t, p, 1+rand.Int64N(500))
			}
		})
	}
	wg.Wait()
	rows, err := f.pool.Query(t.Context(), "SELECT * FROM provider_operations WHERE kind IN ('capture', 'refund')")
	if err != nil {
		t.Fatal(err)
	}
	operations, err := pgx.CollectRows(rows, pgx.RowToStructByPos[dbgen.ProviderOperation])
	if err != nil {
		t.Fatal(err)
	}

	for file := range 4 {
		name := []string{"alpha", "bravo"}[file%2]
		content := fileHeader
		for range 60 {
			op := operations[rand.IntN(len(operations))]
			reference, gross, currency := op.ID.String(), op.Amount, "EUR"
			switch rand.IntN(8) {
			case 0:
				gross = 1 + rand.Int64N(9_999)
			case 1:
				reference = uuid.New().String()
			case 2:
				currency = "JPY"
			}
			if op.Kind == "refund" {
				gross = -gross
			}
			fee := rand.Int64N(40) - 5
			content += fmt.Sprintf("%s,%s,t,%s,%d,%d,%d\n", reference, op.Kind, currency, gross, fee, gross-fee)
		}
		if _, err := f.recon.Import(t.Context(), f.admin, name, fmt.Sprint(file), []byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		wg.Go(func() { f.process(t) })
	}
	wg.Go(func() {
		for range 10 {
			for _, e := range f.exceptions(t, "open") {
				if e.SettlementRowID == nil {
					continue
				}
				action := []string{recon.ActionWriteOff, recon.ActionProviderReceivable}[rand.IntN(2)]
				if err := f.recon.Resolve(t.Context(), e.ID, recon.Resolution{Action: action, Note: "random", ResolvedBy: f.admin}); err != nil {
					t.Error(err)
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	wg.Wait()
	f.process(t)
	f.check(t)
	if n := f.sum(t, "SELECT count(*) FROM settlement_rows WHERE result = 'pending'"); n != 0 {
		t.Errorf("%d rows are still pending", n)
	}
	results := make([]string, 0, 5)
	rows, err = f.pool.Query(t.Context(), "SELECT DISTINCT result FROM settlement_rows ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	if results, err = pgx.AppendRows(results, rows, pgx.RowTo[string]); err != nil {
		t.Fatal(err)
	}
	if want := []string{"amount_mismatch", "duplicate", "matched", "missing_in_truerail"}; !slices.Equal(slices.DeleteFunc(results, func(r string) bool { return r == "status_mismatch" }), want) {
		t.Errorf("results = %v, want at least %v", results, want)
	}
}

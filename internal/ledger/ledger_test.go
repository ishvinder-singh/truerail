package ledger_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"pgregory.net/rapid"

	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func post(ctx context.Context, pool *pgxpool.Pool, p ledger.Posting) error {
	return postgres.InTx(ctx, pool, func(tx pgx.Tx) error { return ledger.Post(ctx, tx, p) })
}

func capture(merchant uuid.UUID, amount, fee int64) ledger.Posting {
	return ledger.Posting{
		SourceType: "capture", SourceID: uuid.New(), Kind: "captured",
		Entries: []ledger.Entry{
			{Account: ledger.ProviderReceivable("alpha", money.EUR), Side: ledger.Debit, Amount: amount},
			{Account: ledger.MerchantPayable(merchant, money.EUR), Side: ledger.Credit, Amount: amount - fee},
			{Account: ledger.FeeRevenue(money.EUR), Side: ledger.Credit, Amount: fee},
		},
	}
}

func refund(merchant uuid.UUID, amount, floor int64) ledger.Posting {
	return ledger.Posting{
		SourceType: "refund", SourceID: uuid.New(), Kind: "requested",
		Entries: []ledger.Entry{
			{Account: ledger.MerchantPayable(merchant, money.EUR), Side: ledger.Debit, Amount: amount, Floor: &floor},
			{Account: ledger.RefundReserve(merchant, money.EUR), Side: ledger.Credit, Amount: amount},
		},
	}
}

func wantBalance(t *testing.T, pool *pgxpool.Pool, a ledger.Account, want int64) {
	t.Helper()
	got, err := ledger.Balance(t.Context(), pool, a)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("%s balance = %d, want %d", a.Kind, got, want)
	}
}

func wantIntegrity(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	report, err := ledger.CheckIntegrity(t.Context(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if !report.OK() {
		t.Errorf("integrity check failed: %+v", report)
	}
}

func TestPostMovesBalances(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()

	if err := post(t.Context(), db.App, capture(merchant, 10_000, 300)); err != nil {
		t.Fatal(err)
	}
	wantBalance(t, db.App, ledger.ProviderReceivable("alpha", money.EUR), 10_000)
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), 9_700)
	wantBalance(t, db.App, ledger.FeeRevenue(money.EUR), 300)
	wantBalance(t, db.App, ledger.MerchantPayable(uuid.New(), money.EUR), 0)
	wantIntegrity(t, db.App)
}

func TestPostOmitsZeroEntries(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()

	if err := post(t.Context(), db.App, capture(merchant, 10, 10)); err != nil {
		t.Fatal(err)
	}
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), 0)
	wantBalance(t, db.App, ledger.FeeRevenue(money.EUR), 10)
}

func TestPostSameEventTwice(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()
	event := capture(merchant, 10_000, 300)

	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if err := post(t.Context(), db.App, event); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()

	var count int
	if err := db.App.QueryRow(t.Context(), "SELECT count(*) FROM ledger_transactions").Scan(&count); err != nil || count != 1 {
		t.Errorf("event posted %d times, %v, want 1", count, err)
	}
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), 9_700)
	wantIntegrity(t, db.App)
}

func TestPostRejectsInvalid(t *testing.T) {
	db := testkit.NewDatabase(t)
	bank, revenue := ledger.Bank(money.EUR), ledger.FeeRevenue(money.EUR)
	floor := int64(0)

	tests := map[string][]ledger.Entry{
		"empty":       nil,
		"all zero":    {{Account: bank, Side: ledger.Debit}, {Account: revenue, Side: ledger.Credit}},
		"one side":    {{Account: bank, Side: ledger.Debit, Amount: 5}},
		"off balance": {{Account: bank, Side: ledger.Debit, Amount: 5}, {Account: revenue, Side: ledger.Credit, Amount: 4}},
		"negative":    {{Account: bank, Side: ledger.Debit, Amount: -5}, {Account: revenue, Side: ledger.Credit, Amount: -5}},
		"no side":     {{Account: bank, Amount: 5}, {Account: revenue, Side: ledger.Credit, Amount: 5}},
		"mixed currencies": {
			{Account: bank, Side: ledger.Debit, Amount: 5},
			{Account: ledger.FeeRevenue(money.USD), Side: ledger.Credit, Amount: 5},
		},
		"floor on a shared account": {
			{Account: bank, Side: ledger.Debit, Amount: 5, Floor: &floor},
			{Account: revenue, Side: ledger.Credit, Amount: 5},
		},
	}
	for name, entries := range tests {
		t.Run(name, func(t *testing.T) {
			err := post(t.Context(), db.App, ledger.Posting{
				SourceType: "test", SourceID: uuid.New(), Kind: "test", Entries: entries,
			})
			if !errors.Is(err, ledger.ErrInvalidPosting) {
				t.Errorf("error = %v, want ErrInvalidPosting", err)
			}
		})
	}
	t.Run("no source", func(t *testing.T) {
		if err := post(t.Context(), db.App, ledger.Posting{}); !errors.Is(err, ledger.ErrInvalidPosting) {
			t.Errorf("error = %v, want ErrInvalidPosting", err)
		}
	})
}

func TestFullRefundAfterFee(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()
	if err := post(t.Context(), db.App, capture(merchant, 10_000, 300)); err != nil {
		t.Fatal(err)
	}

	if err := post(t.Context(), db.App, refund(merchant, 10_000, 0)); !errors.Is(err, ledger.ErrInsufficientBalance) {
		t.Fatalf("refund with no negative limit: error = %v, want ErrInsufficientBalance", err)
	}
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), 9_700)

	if err := post(t.Context(), db.App, refund(merchant, 10_000, -300)); err != nil {
		t.Fatal(err)
	}
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), -300)
	wantBalance(t, db.App, ledger.RefundReserve(merchant, money.EUR), 10_000)
	wantIntegrity(t, db.App)
}

func TestConcurrentRefundsRespectFloor(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()
	if err := post(t.Context(), db.App, capture(merchant, 1_000, 0)); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	outcomes := make(chan error, 25)
	for range cap(outcomes) {
		wg.Go(func() {
			outcomes <- post(t.Context(), db.App, refund(merchant, 100, 0))
		})
	}
	wg.Wait()
	close(outcomes)

	succeeded := 0
	for err := range outcomes {
		switch {
		case err == nil:
			succeeded++
		case !errors.Is(err, ledger.ErrInsufficientBalance):
			t.Errorf("unexpected error: %v", err)
		}
	}
	if succeeded != 10 {
		t.Errorf("%d refunds of 100 succeeded against a balance of 1000, want 10", succeeded)
	}
	wantBalance(t, db.App, ledger.MerchantPayable(merchant, money.EUR), 0)
	wantIntegrity(t, db.App)
}

func TestOppositePostingsDoNotDeadlock(t *testing.T) {
	db := testkit.NewDatabase(t)
	one, other := ledger.MerchantPayable(uuid.New(), money.EUR), ledger.MerchantPayable(uuid.New(), money.EUR)
	var wg sync.WaitGroup
	for _, accounts := range [][2]ledger.Account{{one, other}, {other, one}, {one, other}, {other, one}} {
		wg.Go(func() {
			for range 100 {
				// Without postgres.InTx, which would repeat the posting after a deadlock.
				if err := pgx.BeginFunc(t.Context(), db.App, func(tx pgx.Tx) error {
					return ledger.Post(t.Context(), tx, ledger.Posting{
						SourceType: "test", SourceID: uuid.New(), Kind: "test",
						Entries: []ledger.Entry{
							{Account: accounts[0], Side: ledger.Debit, Amount: 1},
							{Account: accounts[1], Side: ledger.Credit, Amount: 1},
						},
					})
				}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	wantBalance(t, db.App, one, 0)
	wantIntegrity(t, db.App)
}

func TestDatabaseRejectsTampering(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()
	if err := post(t.Context(), db.App, capture(merchant, 10_000, 300)); err != nil {
		t.Fatal(err)
	}
	owner, err := pgxpool.New(t.Context(), db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Close)

	const (
		newTransaction = `INSERT INTO ledger_transactions (id, source_type, source_id, kind)
			VALUES ('11111111-1111-1111-1111-111111111111', 'test', gen_random_uuid(), 'test');`
		debitBank = `INSERT INTO ledger_accounts (id, kind, owner, currency, normal_side)
			VALUES ('22222222-2222-2222-2222-222222222222', 'bank', '', 'EUR', 'debit');
			INSERT INTO ledger_entries (transaction_id, account_id, currency, side, amount)
			VALUES ('11111111-1111-1111-1111-111111111111', '22222222-2222-2222-2222-222222222222', 'EUR', 'debit', 5);`
	)
	tests := []struct {
		name, sql, want string
		pool            *pgxpool.Pool
	}{
		{"unbalanced transaction", newTransaction + debitBank, "does not balance", db.App},
		{"transaction without entries", newTransaction, "has no entries", db.App},
		{"entry added to a committed transaction", `INSERT INTO ledger_entries (transaction_id, account_id, currency, side, amount)
			SELECT transaction_id, account_id, currency, side, amount FROM ledger_entries`, "is closed", db.App},
		{"entry in another currency", newTransaction + strings.Replace(debitBank, "'EUR', 'debit', 5", "'USD', 'debit', 5", 1), "foreign key", db.App},
		{"service updates an entry", "UPDATE ledger_entries SET amount = 1", "permission denied", db.App},
		{"service deletes an entry", "DELETE FROM ledger_entries", "permission denied", db.App},
		{"owner updates an entry", "UPDATE ledger_entries SET amount = 1", "append-only", owner},
		{"owner deletes a transaction", "DELETE FROM ledger_transactions", "append-only", owner},
		{"owner truncates entries", "TRUNCATE ledger_entries", "append-only", owner},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := pgx.BeginFunc(t.Context(), tt.pool, func(tx pgx.Tx) error {
				_, err := tx.Conn().PgConn().Exec(t.Context(), tt.sql).ReadAll()
				return err
			})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %v, want it to contain %q", err, tt.want)
			}
		})
	}
	wantIntegrity(t, db.App)
}

func TestIntegrityReportsDrift(t *testing.T) {
	db := testkit.NewDatabase(t)
	merchant := uuid.New()
	if err := post(t.Context(), db.App, capture(merchant, 10_000, 300)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.App.Exec(t.Context(), "UPDATE ledger_balances SET balance = balance + 1"); err != nil {
		t.Fatal(err)
	}
	report, err := ledger.CheckIntegrity(t.Context(), db.App)
	if err != nil {
		t.Fatal(err)
	}
	if report.OK() || len(report.Drift) != 1 || report.Drift[0].Stored != 9_701 || report.Drift[0].Computed != 9_700 {
		t.Errorf("report = %+v, want one drift of 9701 against 9700", report)
	}
}

func TestRandomPostingsStayBalanced(t *testing.T) {
	db := testkit.NewDatabase(t)
	rapid.Check(t, func(rt *rapid.T) {
		merchant := uuid.New()
		var payable, reserved int64
		for range rapid.IntRange(1, 8).Draw(rt, "steps") {
			amount := rapid.Int64Range(money.MinAmount, 50_000).Draw(rt, "amount")
			if rapid.Bool().Draw(rt, "capture") {
				fee := rapid.Int64Range(0, amount).Draw(rt, "fee")
				if err := post(t.Context(), db.App, capture(merchant, amount, fee)); err != nil {
					rt.Fatal(err)
				}
				payable += amount - fee
				continue
			}
			err := post(t.Context(), db.App, refund(merchant, amount, 0))
			if wantErr := amount > payable; wantErr != errors.Is(err, ledger.ErrInsufficientBalance) {
				rt.Fatalf("refund %d from %d: error = %v", amount, payable, err)
			}
			if err == nil {
				payable -= amount
				reserved += amount
			}
		}
		for account, want := range map[ledger.Account]int64{
			ledger.MerchantPayable(merchant, money.EUR): payable,
			ledger.RefundReserve(merchant, money.EUR):   reserved,
		} {
			if got, err := ledger.Balance(t.Context(), db.App, account); err != nil || got != want {
				rt.Fatalf("%s balance = %d, %v, want %d", account.Kind, got, err, want)
			}
		}
	})
	wantIntegrity(t, db.App)
}

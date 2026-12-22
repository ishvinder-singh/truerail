// Package ledger records money movements as balanced, append-only double entries.
package ledger

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/money"
)

var (
	ErrInvalidPosting      = errors.New("invalid ledger posting")
	ErrInsufficientBalance = errors.New("insufficient balance")
)

type Side string

const (
	Debit  Side = "debit"
	Credit Side = "credit"
)

type AccountKind string

const (
	KindProviderReceivable AccountKind = "provider_receivable"
	KindBank               AccountKind = "bank"
	KindProviderFeeExpense AccountKind = "provider_fee_expense"
	KindSuspense           AccountKind = "suspense"
	KindMerchantPayable    AccountKind = "merchant_payable"
	KindRefundReserve      AccountKind = "refund_reserve"
	KindFeeRevenue         AccountKind = "fee_revenue"
)

func (k AccountKind) normalSide() Side {
	switch k {
	case KindMerchantPayable, KindRefundReserve, KindFeeRevenue:
		return Credit
	case KindProviderReceivable, KindBank, KindProviderFeeExpense, KindSuspense:
		return Debit
	}
	panic("ledger: unknown account kind " + string(k))
}

// hasStoredBalance is true for accounts that belong to one merchant.
func (k AccountKind) hasStoredBalance() bool {
	return k == KindMerchantPayable || k == KindRefundReserve
}

type Account struct {
	Kind     AccountKind
	Owner    string
	Currency money.Currency
}

func (a Account) compare(b Account) int {
	return cmp.Or(
		cmp.Compare(a.Kind, b.Kind),
		cmp.Compare(a.Owner, b.Owner),
		cmp.Compare(a.Currency, b.Currency),
	)
}

func ProviderReceivable(provider string, c money.Currency) Account {
	return Account{KindProviderReceivable, provider, c}
}

func ProviderFeeExpense(provider string, c money.Currency) Account {
	return Account{KindProviderFeeExpense, provider, c}
}

func Suspense(provider string, c money.Currency) Account {
	return Account{KindSuspense, provider, c}
}

func Bank(c money.Currency) Account { return Account{KindBank, "", c} }

func FeeRevenue(c money.Currency) Account { return Account{KindFeeRevenue, "", c} }

func MerchantPayable(merchant uuid.UUID, c money.Currency) Account {
	return Account{KindMerchantPayable, merchant.String(), c}
}

func RefundReserve(merchant uuid.UUID, c money.Currency) Account {
	return Account{KindRefundReserve, merchant.String(), c}
}

type Entry struct {
	Account Account
	Side    Side
	Amount  int64
	// Floor, if set, is the lowest balance this entry may leave on a merchant account.
	Floor *int64
}

// Posting is one business event. The source and kind identify it, so posting the
// same event again has no effect.
type Posting struct {
	SourceType string
	SourceID   uuid.UUID
	Kind       string
	Entries    []Entry
}

func (p Posting) validate() ([]Entry, error) {
	if p.SourceType == "" || p.Kind == "" || p.SourceID == uuid.Nil() {
		return nil, fmt.Errorf("%w: source and kind are required", ErrInvalidPosting)
	}
	entries := make([]Entry, 0, len(p.Entries))
	totals := make(map[money.Currency]int64)
	for _, e := range p.Entries {
		if e.Floor != nil && !e.Account.Kind.hasStoredBalance() {
			return nil, fmt.Errorf("%w: %s has no stored balance to limit", ErrInvalidPosting, e.Account.Kind)
		}
		switch {
		case e.Amount < 0:
			return nil, fmt.Errorf("%w: negative amount %d", ErrInvalidPosting, e.Amount)
		case e.Amount == 0:
			continue
		case e.Side == Debit:
			totals[e.Account.Currency] += e.Amount
		case e.Side == Credit:
			totals[e.Account.Currency] -= e.Amount
		default:
			return nil, fmt.Errorf("%w: unknown side %q", ErrInvalidPosting, e.Side)
		}
		entries = append(entries, e)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("%w: no entries", ErrInvalidPosting)
	}
	for currency, total := range totals {
		if total != 0 {
			return nil, fmt.Errorf("%w: %s is off by %d", ErrInvalidPosting, currency, total)
		}
	}
	return entries, nil
}

// Post writes p inside the caller's transaction, which must roll back on error.
func Post(ctx context.Context, tx pgx.Tx, p Posting) error {
	entries, err := p.validate()
	if err != nil {
		return err
	}
	q := dbgen.New(tx)

	ids, err := accountIDs(ctx, q, entries)
	if err != nil {
		return err
	}
	transactionID := uuid.NewV7()
	inserted, err := q.InsertLedgerTransaction(ctx, dbgen.InsertLedgerTransactionParams{
		ID:         transactionID,
		SourceType: p.SourceType,
		SourceID:   p.SourceID,
		Kind:       p.Kind,
	})
	if err != nil {
		return fmt.Errorf("insert ledger transaction: %w", err)
	}
	if inserted == 0 {
		return nil
	}
	rows := dbgen.InsertLedgerEntriesParams{TransactionID: transactionID}
	for _, e := range entries {
		rows.AccountIds = append(rows.AccountIds, ids[e.Account])
		rows.Currencies = append(rows.Currencies, string(e.Account.Currency))
		rows.Sides = append(rows.Sides, string(e.Side))
		rows.Amounts = append(rows.Amounts, e.Amount)
	}
	if err := q.InsertLedgerEntries(ctx, rows); err != nil {
		return fmt.Errorf("insert ledger entries: %w", err)
	}
	return applyBalances(ctx, q, entries, ids)
}

// accountIDs creates missing accounts in a fixed order, so concurrent postings
// cannot deadlock on the unique index.
func accountIDs(ctx context.Context, q *dbgen.Queries, entries []Entry) (map[Account]uuid.UUID, error) {
	accounts := make([]Account, 0, len(entries))
	for _, e := range entries {
		accounts = append(accounts, e.Account)
	}
	slices.SortFunc(accounts, Account.compare)
	accounts = slices.Compact(accounts)

	ids, err := findAccounts(ctx, q, accounts)
	if err != nil || len(ids) == len(accounts) {
		return ids, err
	}
	for _, a := range accounts {
		if _, found := ids[a]; found {
			continue
		}
		if err := q.EnsureLedgerAccount(ctx, dbgen.EnsureLedgerAccountParams{
			ID: uuid.NewV7(), Kind: string(a.Kind), Owner: a.Owner, Currency: string(a.Currency),
			NormalSide: string(a.Kind.normalSide()),
		}); err != nil {
			return nil, fmt.Errorf("create ledger account: %w", err)
		}
	}
	// Another transaction may have created some of them, with other IDs.
	return findAccounts(ctx, q, accounts)
}

func findAccounts(ctx context.Context, q *dbgen.Queries, accounts []Account) (map[Account]uuid.UUID, error) {
	var wanted dbgen.FindLedgerAccountsParams
	for _, a := range accounts {
		wanted.Kinds = append(wanted.Kinds, string(a.Kind))
		wanted.Owners = append(wanted.Owners, a.Owner)
		wanted.Currencies = append(wanted.Currencies, string(a.Currency))
	}
	rows, err := q.FindLedgerAccounts(ctx, wanted)
	if err != nil {
		return nil, fmt.Errorf("find ledger accounts: %w", err)
	}
	ids := make(map[Account]uuid.UUID, len(accounts))
	for _, r := range rows {
		ids[Account{Kind: AccountKind(r.Kind), Owner: r.Owner, Currency: money.Currency(r.Currency)}] = r.ID
	}
	return ids, nil
}

type balanceChange struct {
	id     uuid.UUID
	delta  int64
	floors []int64
}

func applyBalances(ctx context.Context, q *dbgen.Queries, entries []Entry, ids map[Account]uuid.UUID) error {
	byAccount := make(map[Account]*balanceChange)
	for _, e := range entries {
		if !e.Account.Kind.hasStoredBalance() {
			continue
		}
		change := byAccount[e.Account]
		if change == nil {
			change = &balanceChange{id: ids[e.Account]}
			byAccount[e.Account] = change
		}
		if e.Side == e.Account.Kind.normalSide() {
			change.delta += e.Amount
		} else {
			change.delta -= e.Amount
		}
		if e.Floor != nil {
			change.floors = append(change.floors, *e.Floor)
		}
	}
	// Every posting locks balances in ID order, which rules out deadlocks between them.
	inOrder := slices.SortedFunc(maps.Values(byAccount), func(a, b *balanceChange) int { return bytes.Compare(a.id[:], b.id[:]) })
	for _, change := range inOrder {
		balance, err := q.AddToLedgerBalance(ctx, dbgen.AddToLedgerBalanceParams{AccountID: change.id, Change: change.delta})
		if err != nil {
			return fmt.Errorf("update ledger balance: %w", err)
		}
		for _, floor := range change.floors {
			if balance < floor {
				return fmt.Errorf("%w: %d would fall below %d", ErrInsufficientBalance, balance, floor)
			}
		}
	}
	return nil
}

// Balance sums the account's entries. A positive result is on the account's normal side.
func Balance(ctx context.Context, conn dbgen.DBTX, a Account) (int64, error) {
	balance, err := dbgen.New(conn).SumLedgerAccount(ctx, dbgen.SumLedgerAccountParams{
		Kind: string(a.Kind), Owner: a.Owner, Currency: string(a.Currency),
	})
	if err != nil {
		return 0, fmt.Errorf("sum ledger account: %w", err)
	}
	return balance, nil
}

type IntegrityReport struct {
	Imbalances []dbgen.ListLedgerImbalancesRow
	Drift      []dbgen.ListLedgerBalanceDriftRow
}

func (r IntegrityReport) OK() bool { return len(r.Imbalances) == 0 && len(r.Drift) == 0 }

// CheckIntegrity recomputes every total from the entries and compares stored balances.
func CheckIntegrity(ctx context.Context, conn dbgen.DBTX) (IntegrityReport, error) {
	q := dbgen.New(conn)
	imbalances, err := q.ListLedgerImbalances(ctx)
	if err != nil {
		return IntegrityReport{}, fmt.Errorf("check ledger totals: %w", err)
	}
	drift, err := q.ListLedgerBalanceDrift(ctx)
	if err != nil {
		return IntegrityReport{}, fmt.Errorf("check stored balances: %w", err)
	}
	return IntegrityReport{Imbalances: imbalances, Drift: drift}, nil
}

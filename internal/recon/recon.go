package recon

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

const (
	resultMatched           = "matched"
	resultMissingInTruerail = "missing_in_truerail"
	resultAmountMismatch    = "amount_mismatch"
	resultStatusMismatch    = "status_mismatch"
	resultDuplicate         = "duplicate"

	exceptionMissingAtProvider = "missing_at_provider"
)

var (
	ErrNotFound        = errors.New("not found")
	ErrUnknownProvider = errors.New("unknown provider")
	ErrFileChanged     = errors.New("this settlement was already imported with different content")
)

type Service struct {
	pool      *pgxpool.Pool
	payments  *payment.Service
	providers []string
	// missingAfter is how long a provider may take to settle an operation.
	missingAfter time.Duration
	log          *slog.Logger
}

func NewService(pool *pgxpool.Pool, payments *payment.Service, providers []string, missingAfter time.Duration, log *slog.Logger) *Service {
	return &Service{pool: pool, payments: payments, providers: providers, missingAfter: missingAfter, log: log}
}

type File = dbgen.ListSettlementFilesRow

// Import stores a settlement file. ProcessPending then matches its rows. Importing
// the same file again returns the first import.
func (s *Service) Import(ctx context.Context, importedBy uuid.UUID, providerName, settlementID string, content []byte) (File, error) {
	if !slices.Contains(s.providers, providerName) {
		return File{}, fmt.Errorf("%w: %q", ErrUnknownProvider, providerName)
	}
	rows, err := parse(content)
	if err != nil {
		return File{}, err
	}
	id, hash := uuid.NewV7(), sha256.Sum256(content)
	err = postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		inserted, err := q.InsertSettlementFile(ctx, dbgen.InsertSettlementFileParams{
			ID: id, Provider: providerName, SettlementID: settlementID, ContentHash: hash[:], ImportedBy: importedBy,
		})
		if err != nil {
			return fmt.Errorf("insert settlement file: %w", err)
		}
		if inserted == 0 {
			existing, err := q.FindSettlementFile(ctx, dbgen.FindSettlementFileParams{Provider: providerName, SettlementID: settlementID})
			if err != nil {
				return fmt.Errorf("find settlement file: %w", err)
			}
			if subtle.ConstantTimeCompare(existing.ContentHash, hash[:]) != 1 {
				return ErrFileChanged
			}
			id = existing.ID
			return nil
		}
		params := make([]dbgen.InsertSettlementRowsParams, 0, len(rows))
		for _, r := range rows {
			params = append(params, dbgen.InsertSettlementRowsParams{
				FileID: id, Line: int32(r.line), Reference: r.reference, Type: string(r.kind), //nolint:gosec // Limited by maxRows.
				TransactionID: r.transactionID, Currency: string(r.currency), Gross: r.gross, Fee: r.fee, Net: r.net,
			})
		}
		if _, err := q.InsertSettlementRows(ctx, params); err != nil {
			return fmt.Errorf("insert settlement rows: %w", err)
		}
		return nil
	})
	if err != nil {
		return File{}, err
	}
	return s.File(ctx, id)
}

func (s *Service) File(ctx context.Context, id uuid.UUID) (File, error) {
	files, err := dbgen.New(s.pool).ListSettlementFiles(ctx, dbgen.ListSettlementFilesParams{ID: &id, PageSize: 1})
	if err != nil {
		return File{}, fmt.Errorf("read settlement file: %w", err)
	}
	if len(files) == 0 {
		return File{}, ErrNotFound
	}
	return files[0], nil
}

func (s *Service) Files(ctx context.Context, before *uuid.UUID, limit int32) ([]File, error) {
	files, err := dbgen.New(s.pool).ListSettlementFiles(ctx, dbgen.ListSettlementFilesParams{Before: before, PageSize: limit})
	if err != nil {
		return nil, fmt.Errorf("list settlement files: %w", err)
	}
	return files, nil
}

// ProcessPending matches up to batch rows and returns how many it finished.
func (s *Service) ProcessPending(ctx context.Context, batch int32) (int, error) {
	rows, err := dbgen.New(s.pool).ListPendingSettlementRows(ctx, batch)
	if err != nil {
		return 0, fmt.Errorf("list settlement rows: %w", err)
	}
	failures := make([]error, len(rows))
	var wg sync.WaitGroup
	for i, r := range rows {
		wg.Go(func() { failures[i] = s.process(ctx, r) })
	}
	wg.Wait()
	done := 0
	for _, err := range failures {
		if err == nil {
			done++
		}
	}
	return done, errors.Join(failures...)
}

func (s *Service) process(ctx context.Context, r dbgen.ListPendingSettlementRowsRow) error {
	op, err := findOperation(ctx, dbgen.New(s.pool), r)
	if err != nil {
		return err
	}
	if op != nil && isUnresolved(op.State) && signedAmount(*op) == r.Gross {
		// The provider paid for it, so it happened.
		if err := s.payments.Settle(ctx, op.ID, provider.Result{
			Outcome: provider.Approved, TransactionID: r.TransactionID, Detail: "confirmed by a settlement file",
		}); err != nil {
			return err
		}
	}
	return postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		if _, err := q.LockPendingSettlementRow(ctx, r.ID); errors.Is(err, pgx.ErrNoRows) {
			return nil
		} else if err != nil {
			return fmt.Errorf("lock settlement row: %w", err)
		}
		if op != nil {
			if _, err := q.LockPayment(ctx, op.PaymentID); err != nil {
				return fmt.Errorf("lock payment: %w", err)
			}
			if op, err = findOperation(ctx, q, r); err != nil {
				return err
			}
		}
		return finish(ctx, q, tx, r, op)
	})
}

// findOperation returns nil if Truerail never asked for what the row describes.
func findOperation(ctx context.Context, q *dbgen.Queries, r dbgen.ListPendingSettlementRowsRow) (*dbgen.ProviderOperation, error) {
	id, err := uuid.Parse(r.Reference)
	if err != nil {
		return nil, nil //nolint:nilerr // The provider sent a reference that is not ours.
	}
	op, err := q.GetOperation(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read operation: %w", err)
	}
	if op.Provider != r.Provider || op.Kind != r.Type || op.Currency != r.Currency {
		return nil, nil
	}
	return &op, nil
}

func isUnresolved(state string) bool { return state == "pending" || state == "unknown" }

// signedAmount is what the provider owes for op. It is negative for refunds.
func signedAmount(op dbgen.ProviderOperation) int64 {
	if op.Kind == string(provider.Refund) {
		return -op.Amount
	}
	return op.Amount
}

// classify compares a settlement row with the operation it refers to. expected is the
// amount by which the row clears the provider's debt.
func classify(gross int64, op *dbgen.ProviderOperation) (result string, expected int64) {
	switch {
	case op == nil:
		return resultMissingInTruerail, 0
	case op.State != "succeeded":
		return resultStatusMismatch, 0
	case op.SettledAt != nil:
		return resultDuplicate, 0
	case signedAmount(*op) != gross:
		return resultAmountMismatch, signedAmount(*op)
	}
	return resultMatched, gross
}

func finish(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, r dbgen.ListPendingSettlementRowsRow, op *dbgen.ProviderOperation) error {
	result, expected := classify(r.Gross, op)
	currency := money.Currency(r.Currency)
	// The bank account shows what the provider paid. Any difference stays on the
	// suspense account until a person explains it.
	short := expected - r.Gross
	if _, err := ledger.Post(ctx, tx, ledger.Posting{
		SourceType: "settlement_row", SourceID: r.ID, Kind: "settled",
		Entries: []ledger.Entry{
			entry(ledger.Bank(currency), r.Net),
			entry(ledger.ProviderFeeExpense(r.Provider, currency), r.Fee),
			entry(ledger.ProviderReceivable(r.Provider, currency), -expected),
			entry(ledger.Suspense(r.Provider, currency), short),
		},
	}); err != nil {
		return err
	}

	var operation *uuid.UUID
	if op != nil {
		operation = &op.ID
	}
	if err := q.FinishSettlementRow(ctx, dbgen.FinishSettlementRowParams{ID: r.ID, Result: result, OperationID: operation}); err != nil {
		return fmt.Errorf("finish settlement row: %w", err)
	}
	if result == resultMatched || result == resultAmountMismatch {
		if err := q.MarkOperationSettled(ctx, op.ID); err != nil {
			return fmt.Errorf("mark operation as settled: %w", err)
		}
		if err := q.CloseOperationExceptions(ctx, dbgen.CloseOperationExceptionsParams{
			OperationID: operation, Kind: exceptionMissingAtProvider, Note: new("a later settlement contains it"),
		}); err != nil {
			return fmt.Errorf("close exceptions: %w", err)
		}
	}
	if result == resultMatched {
		return nil
	}
	if err := q.InsertException(ctx, dbgen.InsertExceptionParams{
		Kind: result, Provider: r.Provider, Currency: r.Currency, Amount: short, OperationID: operation, SettlementRowID: &r.ID,
		Detail: describe(result, r, op),
	}); err != nil {
		return fmt.Errorf("raise exception: %w", err)
	}
	return nil
}

func describe(result string, r dbgen.ListPendingSettlementRowsRow, op *dbgen.ProviderOperation) string {
	row := fmt.Sprintf("line %d settles a %s of %d %s", r.Line, r.Type, r.Gross, r.Currency)
	switch result {
	case resultMissingInTruerail:
		return row + ", but Truerail has no such operation"
	case resultStatusMismatch:
		return row + ", but the operation is " + op.State
	case resultDuplicate:
		return row + " that was already settled"
	default:
		return fmt.Sprintf("%s, but Truerail expected %d", row, signedAmount(*op))
	}
}

// entry debits account by a positive amount and credits it by a negative one.
func entry(account ledger.Account, amount int64) ledger.Entry {
	if amount < 0 {
		return ledger.Entry{Account: account, Side: ledger.Credit, Amount: -amount}
	}
	return ledger.Entry{Account: account, Side: ledger.Debit, Amount: amount}
}

// FlagMissing raises an exception for each operation that no settlement has contained
// for too long. It returns how many it raised.
func (s *Service) FlagMissing(ctx context.Context, batch int32) (int, error) {
	n, err := dbgen.New(s.pool).InsertMissingAtProvider(ctx, dbgen.InsertMissingAtProviderParams{
		AfterSeconds: s.missingAfter.Seconds(), BatchSize: batch,
	})
	if err != nil {
		return 0, fmt.Errorf("flag missing settlements: %w", err)
	}
	return int(n), nil
}

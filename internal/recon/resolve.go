package recon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

// These are the ways to resolve an exception.
const (
	// ActionNone closes an exception that needs no correction.
	ActionNone = "none"
	// ActionWriteOff books the amount as a cost or a gain.
	ActionWriteOff = "write_off"
	// ActionProviderReceivable books the amount as a debt that the provider will pay.
	ActionProviderReceivable = "provider_receivable"
	// ActionMarkProcessed and ActionMarkNotProcessed record what the provider's support
	// said about an operation that its API cannot confirm.
	ActionMarkProcessed    = "mark_processed"
	ActionMarkNotProcessed = "mark_not_processed"
)

var (
	ErrAlreadyResolved = errors.New("the exception is already resolved")
	ErrInvalidAction   = errors.New("this action does not fit the exception")
)

type Resolution struct {
	Action string
	Note   string
	// TransactionID is the provider's ID, required by ActionMarkProcessed.
	TransactionID string
	ResolvedBy    uuid.UUID
}

func allowedActions(kind string) []string {
	switch kind {
	case resultMissingInTruerail, resultAmountMismatch, resultStatusMismatch, resultDuplicate:
		return []string{ActionWriteOff, ActionProviderReceivable}
	case exceptionMissingAtProvider:
		return []string{ActionWriteOff}
	case payment.ExceptionUnresolved:
		return []string{ActionMarkProcessed, ActionMarkNotProcessed}
	default:
		return []string{ActionNone}
	}
}

func checkResolution(kind, operationKind string, r Resolution) error {
	switch {
	case !slices.Contains(allowedActions(kind), r.Action):
		return fmt.Errorf("%w: %s allows %v", ErrInvalidAction, kind, allowedActions(kind))
	case r.Action == ActionMarkProcessed && r.TransactionID == "":
		return fmt.Errorf("%w: %s needs the provider's transaction ID", ErrInvalidAction, r.Action)
	case r.Action == ActionMarkNotProcessed && operationKind == string(provider.Void):
		return fmt.Errorf("%w: an unprocessed void is sent again until it succeeds", ErrInvalidAction)
	}
	return nil
}

// Resolve closes an exception and corrects the books.
func (s *Service) Resolve(ctx context.Context, id uuid.UUID, r Resolution) error {
	e, err := dbgen.New(s.pool).GetException(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("read exception: %w", err)
	}
	operationKind := ""
	if e.OperationKind != nil {
		operationKind = *e.OperationKind
	}
	if err := checkResolution(e.Kind, operationKind, r); err != nil {
		return err
	}
	if err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		// A settlement row takes these locks in the same order.
		if e.PaymentID != nil {
			if _, err := q.LockPayment(ctx, *e.PaymentID); err != nil {
				return fmt.Errorf("lock payment: %w", err)
			}
		}
		if _, err := q.LockOpenException(ctx, id); errors.Is(err, pgx.ErrNoRows) {
			return ErrAlreadyResolved
		} else if err != nil {
			return fmt.Errorf("lock exception: %w", err)
		}
		if err := correct(ctx, q, tx, e, r.Action); err != nil {
			return err
		}
		if err := q.ResolveException(ctx, dbgen.ResolveExceptionParams{
			ID: id, Action: &r.Action, Note: &r.Note, ResolvedBy: &r.ResolvedBy,
		}); err != nil {
			return fmt.Errorf("resolve exception: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}
	// If this step is lost, the operation stays unresolved and raises a new exception.
	switch r.Action {
	case ActionMarkProcessed:
		return s.payments.Settle(ctx, *e.OperationID, provider.Result{
			Outcome: provider.Approved, TransactionID: r.TransactionID, Detail: "confirmed by an admin",
		})
	case ActionMarkNotProcessed:
		return s.payments.Settle(ctx, *e.OperationID, provider.Result{
			Outcome: provider.Rejected, Detail: "an admin confirmed that it was not processed",
		})
	}
	return nil
}

func correct(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, e dbgen.GetExceptionRow, action string) error {
	currency := money.Currency(e.Currency)
	from := ledger.Suspense(e.Provider, currency)
	to := ledger.ProviderFeeExpense(e.Provider, currency)
	switch action {
	case ActionWriteOff:
		if e.Kind == exceptionMissingAtProvider {
			from = ledger.ProviderReceivable(e.Provider, currency)
			if err := q.MarkOperationSettled(ctx, *e.OperationID); err != nil {
				return fmt.Errorf("mark operation as settled: %w", err)
			}
		}
	case ActionProviderReceivable:
		to = ledger.ProviderReceivable(e.Provider, currency)
	default:
		return nil
	}
	_, err := ledger.Post(ctx, tx, ledger.Posting{
		SourceType: "exception", SourceID: e.ID, Kind: "resolved",
		Entries: []ledger.Entry{entry(to, e.Amount), entry(from, -e.Amount)},
	})
	return err
}

// Package pspsim simulates two payment providers with their own records.
// Tests compare those records with Truerail's ledger.
package pspsim

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	Alpha = "alpha"
	Bravo = "bravo"
)

type Kind string

const (
	Authorize Kind = "authorize"
	Capture   Kind = "capture"
	Void      Kind = "void"
	Refund    Kind = "refund"
	// Settlement is not an operation. Tokens use it to plant errors in settlement files.
	Settlement Kind = "settlement"
)

const (
	declineIssuerUnavailable = "issuer_unavailable"
	declineInsufficientFunds = "insufficient_funds"
)

var (
	errRejected = errors.New("rejected")
	errNotFound = errors.New("not found")
)

//go:embed schema.sql
var schema string

type request struct {
	Provider  string
	Kind      Kind
	Reference uuid.UUID
	ChargeID  uuid.UUID
	Amount    int64
	Currency  string
	Token     string
}

type operation struct {
	ID          uuid.UUID
	Kind        Kind
	Reference   uuid.UUID
	ChargeID    *uuid.UUID
	Amount      int64
	Currency    string
	DeclineCode string
}

// transactionID is what later operations refer to: the charge for an approved
// authorization, otherwise the operation itself.
func (o operation) transactionID() uuid.UUID {
	if o.Kind == Authorize && o.ChargeID != nil {
		return *o.ChargeID
	}
	return o.ID
}

type engine struct {
	pool *pgxpool.Pool
}

func newEngine(ctx context.Context, pool *pgxpool.Pool) (*engine, error) {
	if _, err := pool.Exec(ctx, schema); err != nil {
		return nil, fmt.Errorf("create simulator schema: %w", err)
	}
	return &engine{pool: pool}, nil
}

// execute applies r with the provider's own rules. Alpha deduplicates every
// operation by reference. Bravo repeats authorizations and refunds.
func (e *engine) execute(ctx context.Context, r request, declineCode string) (operation, error) {
	var result operation
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		if err := lockReference(ctx, tx, r.Provider, r.Reference); err != nil {
			return err
		}
		cancelled, err := isCancelled(ctx, tx, r.Provider, r.Reference)
		if err != nil {
			return err
		}
		if cancelled {
			return fmt.Errorf("%w: reference_cancelled", errRejected)
		}
		if r.Provider == Alpha || r.Kind == Capture || r.Kind == Void {
			previous, err := findOperation(ctx, tx, r.Provider, r.Reference)
			if err == nil {
				result = previous
				return nil
			}
			if !errors.Is(err, errNotFound) {
				return err
			}
		}
		if r.Kind == Authorize {
			result, err = authorize(ctx, tx, r, declineCode)
		} else {
			result, err = followUp(ctx, tx, r, declineCode)
		}
		return err
	})
	return result, err
}

func authorize(ctx context.Context, tx pgx.Tx, r request, declineCode string) (operation, error) {
	op := newOperation(r, declineCode)
	if declineCode == "" {
		op.ChargeID = new(uuid.NewV7())
		if _, err := tx.Exec(ctx,
			`INSERT INTO charges (id, provider, reference, token, amount, currency) VALUES ($1, $2, $3, $4, $5, $6)`,
			op.ChargeID, r.Provider, r.Reference, r.Token, r.Amount, r.Currency); err != nil {
			return operation{}, fmt.Errorf("insert charge: %w", err)
		}
	}
	return op, insertOperation(ctx, tx, r.Provider, op)
}

func followUp(ctx context.Context, tx pgx.Tx, r request, declineCode string) (operation, error) {
	var amount, captured, refunded int64
	var currency string
	var voided bool
	err := tx.QueryRow(ctx,
		`SELECT amount, currency, captured_amount, refunded_amount, voided
		 FROM charges WHERE id = $1 AND provider = $2 FOR UPDATE`,
		r.ChargeID, r.Provider).Scan(&amount, &currency, &captured, &refunded, &voided)
	if errors.Is(err, pgx.ErrNoRows) {
		return operation{}, fmt.Errorf("%w: unknown_charge", errRejected)
	}
	if err != nil {
		return operation{}, fmt.Errorf("lock charge: %w", err)
	}
	r.Currency = currency

	var update string
	switch r.Kind {
	case Capture:
		if voided || captured > 0 || r.Amount < 1 || r.Amount > amount {
			return operation{}, fmt.Errorf("%w: not_capturable", errRejected)
		}
		update = `UPDATE charges SET captured_amount = $2 WHERE id = $1`
	case Void:
		if captured > 0 {
			return operation{}, fmt.Errorf("%w: already_captured", errRejected)
		}
		r.Amount = amount
		update = `UPDATE charges SET voided = true WHERE id = $1 AND $2::bigint > 0`
	case Refund:
		if r.Amount < 1 || refunded+r.Amount > captured {
			return operation{}, fmt.Errorf("%w: not_refundable", errRejected)
		}
		update = `UPDATE charges SET refunded_amount = refunded_amount + $2 WHERE id = $1`
	default:
		return operation{}, fmt.Errorf("%w: unknown_operation", errRejected)
	}
	op := newOperation(r, declineCode)
	op.ChargeID = &r.ChargeID
	if declineCode == "" {
		if _, err := tx.Exec(ctx, update, r.ChargeID, r.Amount); err != nil {
			return operation{}, fmt.Errorf("update charge: %w", err)
		}
	}
	return op, insertOperation(ctx, tx, r.Provider, op)
}

func newOperation(r request, declineCode string) operation {
	return operation{
		ID: uuid.NewV7(), Kind: r.Kind, Reference: r.Reference,
		Amount: r.Amount, Currency: r.Currency, DeclineCode: declineCode,
	}
}

func insertOperation(ctx context.Context, tx pgx.Tx, provider string, op operation) error {
	if _, err := tx.Exec(ctx,
		`INSERT INTO operations (id, provider, kind, reference, charge_id, amount, currency, decline_code)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		op.ID, provider, op.Kind, op.Reference, op.ChargeID, op.Amount, op.Currency, op.DeclineCode); err != nil {
		return fmt.Errorf("insert operation: %w", err)
	}
	return nil
}

func (e *engine) lookup(ctx context.Context, provider string, reference uuid.UUID) (operation, error) {
	return findOperation(ctx, e.pool, provider, reference)
}

// cancelReference blocks a reference that has not arrived yet. If it has, the
// recorded operation is returned and nothing is cancelled.
func (e *engine) cancelReference(ctx context.Context, provider string, reference uuid.UUID) (operation, bool, error) {
	var existing operation
	cancelled := false
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		if err := lockReference(ctx, tx, provider, reference); err != nil {
			return err
		}
		op, err := findOperation(ctx, tx, provider, reference)
		if err == nil {
			existing = op
			return nil
		}
		if !errors.Is(err, errNotFound) {
			return err
		}
		cancelled = true
		if _, err := tx.Exec(ctx,
			`INSERT INTO cancelled_references (provider, reference) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
			provider, reference); err != nil {
			return fmt.Errorf("cancel reference: %w", err)
		}
		return nil
	})
	return existing, cancelled, err
}

func (e *engine) countCall(ctx context.Context, provider string, reference uuid.UUID) (int, error) {
	var count int
	err := e.pool.QueryRow(ctx,
		`INSERT INTO calls (provider, reference, count) VALUES ($1, $2, 1)
		 ON CONFLICT (provider, reference) DO UPDATE SET count = calls.count + 1
		 RETURNING count`, provider, reference).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count call: %w", err)
	}
	return count, nil
}

func (e *engine) chargeToken(ctx context.Context, chargeID uuid.UUID) (string, error) {
	var token string
	err := e.pool.QueryRow(ctx, `SELECT token FROM charges WHERE id = $1`, chargeID).Scan(&token)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("read charge token: %w", err)
	}
	return token, nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func findOperation(ctx context.Context, conn queryRower, provider string, reference uuid.UUID) (operation, error) {
	op := operation{Reference: reference}
	err := conn.QueryRow(ctx,
		`SELECT id, kind, charge_id, amount, currency, decline_code
		 FROM operations WHERE provider = $1 AND reference = $2 ORDER BY created_at LIMIT 1`,
		provider, reference).Scan(&op.ID, &op.Kind, &op.ChargeID, &op.Amount, &op.Currency, &op.DeclineCode)
	if errors.Is(err, pgx.ErrNoRows) {
		return operation{}, errNotFound
	}
	if err != nil {
		return operation{}, fmt.Errorf("find operation: %w", err)
	}
	return op, nil
}

func isCancelled(ctx context.Context, tx pgx.Tx, provider string, reference uuid.UUID) (bool, error) {
	var cancelled bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT FROM cancelled_references WHERE provider = $1 AND reference = $2)`,
		provider, reference).Scan(&cancelled); err != nil {
		return false, fmt.Errorf("check cancelled reference: %w", err)
	}
	return cancelled, nil
}

func lockReference(ctx context.Context, tx pgx.Tx, provider string, reference uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		provider+reference.String()); err != nil {
		return fmt.Errorf("lock reference: %w", err)
	}
	return nil
}

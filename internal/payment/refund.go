package payment

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

const (
	RefundPending   = "pending"
	RefundSucceeded = "succeeded"
	RefundFailed    = "failed"
)

// Refund reserves the merchant's money, then asks the provider to return it. A nil
// amount refunds everything that is left.
func (s *Service) Refund(ctx context.Context, r idempotency.Request, paymentID uuid.UUID, amount *int64) (dbgen.Refund, error) {
	started := time.Now()
	id := uuid.NewV7()
	var refund dbgen.Refund
	var call providerCall
	err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := idempotency.Begin(ctx, tx, r, id); err != nil {
			return err
		}
		q := dbgen.New(tx)
		p, err := lockMerchantPayment(ctx, q, r.MerchantID, paymentID)
		if err != nil {
			return err
		}
		if p.Status != StatusCaptured {
			return fmt.Errorf("%w: cannot refund a payment that is %s", ErrInvalidState, p.Status)
		}
		left := p.AmountCaptured - p.AmountRefunded - p.AmountRefundPending
		refundAmount := left
		if amount != nil {
			refundAmount = *amount
		}
		if left == 0 || refundAmount > left {
			return fmt.Errorf("%w: %d left to refund", ErrAmountTooLarge, left)
		}
		if refund, err = q.InsertRefund(ctx, dbgen.InsertRefundParams{
			ID: id, PaymentID: p.ID, MerchantID: p.MerchantID, Amount: refundAmount, Currency: p.Currency,
		}); err != nil {
			return fmt.Errorf("insert refund: %w", err)
		}
		p.AmountRefundPending += refundAmount
		if p.Payment, err = update(ctx, q, p.Payment); err != nil {
			return err
		}
		if err := reserveRefund(ctx, q, tx, refund); err != nil {
			return err
		}
		authorization := findAuthorization(p.operations)
		op, err := s.insertOperation(ctx, q, p.Payment, newOperation{
			kind: provider.Refund, provider: authorization.Provider, amount: refundAmount,
			target: &authorization.ID, refund: &id,
		}, true)
		call = providerCall{
			ProviderOperation: op, PaymentToken: p.PaymentToken, TargetTransactionID: authorization.ProviderTransactionID,
		}
		return err
	})
	if err != nil {
		return refund, err
	}
	ctx = context.WithoutCancel(ctx)
	if _, err := s.drive(ctx, call, started.Add(s.config.InlineBudget)); err != nil {
		return refund, err
	}
	return s.GetRefund(ctx, r.MerchantID, id)
}

func (s *Service) GetRefund(ctx context.Context, merchant, id uuid.UUID) (dbgen.Refund, error) {
	refund, err := dbgen.New(s.pool).GetRefund(ctx, dbgen.GetRefundParams{ID: id, MerchantID: merchant})
	if errors.Is(err, pgx.ErrNoRows) {
		return refund, ErrNotFound
	}
	if err != nil {
		return refund, fmt.Errorf("read refund: %w", err)
	}
	return refund, nil
}

func reserveRefund(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, r dbgen.Refund) error {
	limits, err := q.GetMerchantCurrency(ctx, dbgen.GetMerchantCurrencyParams{MerchantID: r.MerchantID, Currency: r.Currency})
	if err != nil {
		return fmt.Errorf("read merchant limits: %w", err)
	}
	currency := money.Currency(r.Currency)
	_, err = ledger.Post(ctx, tx, ledger.Posting{
		SourceType: "refund", SourceID: r.ID, Kind: "requested",
		Entries: []ledger.Entry{
			{Account: ledger.MerchantPayable(r.MerchantID, currency), Side: ledger.Debit, Amount: r.Amount, Floor: new(-limits.NegativeBalanceLimit)},
			{Account: ledger.RefundReserve(r.MerchantID, currency), Side: ledger.Credit, Amount: r.Amount},
		},
	})
	return err
}

// settleRefund finishes the refund that op belongs to. The payment row must be locked.
func (s *Service) settleRefund(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, p dbgen.Payment, op *dbgen.ProviderOperation) error {
	if isUnresolved(op.State) {
		return nil
	}
	finish := dbgen.FinishRefundParams{ID: *op.RefundID, Status: RefundSucceeded}
	eventType := EventRefundSucceeded
	if op.State != stateSucceeded {
		code := failureRefundRejected
		if op.State == stateDeclined {
			code = declineCode(op)
		}
		finish.Status, finish.FailureCode = RefundFailed, &code
		eventType = EventRefundFailed
	}
	refund, err := q.FinishRefund(ctx, finish)
	if err != nil {
		return fmt.Errorf("finish refund: %w", err)
	}

	currency := money.Currency(refund.Currency)
	target := ledger.ProviderReceivable(op.Provider, currency)
	p.AmountRefundPending -= refund.Amount
	if refund.Status == RefundSucceeded {
		p.AmountRefunded += refund.Amount
	} else {
		target = ledger.MerchantPayable(refund.MerchantID, currency)
	}
	if _, err := ledger.Post(ctx, tx, ledger.Posting{
		SourceType: "refund", SourceID: refund.ID, Kind: refund.Status,
		Entries: []ledger.Entry{
			{Account: ledger.RefundReserve(refund.MerchantID, currency), Side: ledger.Debit, Amount: refund.Amount},
			{Account: target, Side: ledger.Credit, Amount: refund.Amount},
		},
	}); err != nil {
		return err
	}
	if p, err = update(ctx, q, p); err != nil {
		return err
	}
	return emit(ctx, q, eventType, p, &refund)
}

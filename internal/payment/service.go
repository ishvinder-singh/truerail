package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/idempotency"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

var (
	ErrNotFound            = errors.New("not found")
	ErrInvalidState        = errors.New("payment is in the wrong state")
	ErrAmountTooLarge      = errors.New("amount is larger than allowed")
	ErrCurrencyUnsupported = errors.New("merchant does not accept this currency")
)

type Config struct {
	// PaymentTTL limits how long a payment may move on to another provider.
	PaymentTTL       time.Duration
	AuthorizationTTL time.Duration
	// InlineBudget is how long a request may keep starting provider calls.
	InlineBudget time.Duration
	// SendTimeout must match the provider client's timeout.
	SendTimeout time.Duration
	// StaleAfter is when a started call without a result counts as lost. It must exceed
	// three times SendTimeout, because the worker may look up, resend and cancel in turn.
	StaleAfter  time.Duration
	RetryBase   time.Duration
	RetryMax    time.Duration
	ReviewAfter time.Duration
	// FollowUps are later checks for an approval that a provider without reference
	// cancelling may still make.
	FollowUps []time.Duration
}

func DefaultConfig() Config {
	return Config{
		PaymentTTL:       15 * time.Minute,
		AuthorizationTTL: 6 * 24 * time.Hour,
		InlineBudget:     7 * time.Second,
		SendTimeout:      8 * time.Second,
		StaleAfter:       30 * time.Second,
		RetryBase:        time.Second,
		RetryMax:         5 * time.Minute,
		ReviewAfter:      24 * time.Hour,
		FollowUps:        []time.Duration{time.Hour, 24 * time.Hour},
	}
}

type Health interface {
	// Available returns a snapshot of which providers accept new payments.
	Available(ctx context.Context) func(provider string) bool
	Report(ctx context.Context, provider string, healthy bool)
}

type Router interface {
	Route(ctx context.Context, conn dbgen.DBTX, merchant uuid.UUID, amount int64, currency money.Currency) ([]string, error)
}

type Service struct {
	pool      *pgxpool.Pool
	providers map[string]provider.Provider
	router    Router
	health    Health
	config    Config
	log       *slog.Logger
}

func NewService(pool *pgxpool.Pool, providers []provider.Provider, router Router, health Health, config Config, log *slog.Logger) *Service {
	byName := make(map[string]provider.Provider, len(providers))
	for _, p := range providers {
		byName[p.Name()] = p
	}
	return &Service{pool: pool, providers: byName, router: router, health: health, config: config, log: log}
}

type CreateParams struct {
	Amount        int64
	Currency      money.Currency
	CaptureMethod string
	Token         string
	Reference     *string
	Metadata      []byte
}

func (s *Service) Create(ctx context.Context, r idempotency.Request, params CreateParams) (dbgen.Payment, error) {
	id := uuid.NewV7()
	return s.change(ctx, r, id, func(ctx context.Context, q *dbgen.Queries, tx pgx.Tx) (lockedPayment, error) {
		if _, err := q.GetMerchantCurrency(ctx, dbgen.GetMerchantCurrencyParams{
			MerchantID: r.MerchantID, Currency: string(params.Currency),
		}); errors.Is(err, pgx.ErrNoRows) {
			return lockedPayment{}, ErrCurrencyUnsupported
		} else if err != nil {
			return lockedPayment{}, fmt.Errorf("read merchant currency: %w", err)
		}
		route, err := s.router.Route(ctx, tx, r.MerchantID, params.Amount, params.Currency)
		if err != nil {
			return lockedPayment{}, err
		}
		p, err := q.InsertPayment(ctx, dbgen.InsertPaymentParams{
			ID: id, MerchantID: r.MerchantID, Amount: params.Amount, Currency: string(params.Currency),
			CaptureMethod: params.CaptureMethod, PaymentToken: params.Token, Reference: params.Reference,
			Metadata: params.Metadata, Route: route, TtlSeconds: s.config.PaymentTTL.Seconds(),
		})
		if err != nil {
			return lockedPayment{}, fmt.Errorf("insert payment: %w", err)
		}
		if err := q.InsertTransition(ctx, dbgen.InsertTransitionParams{
			PaymentID: id, ToStatus: StatusProcessing, Reason: "created",
		}); err != nil {
			return lockedPayment{}, fmt.Errorf("record transition: %w", err)
		}
		return lockedPayment{Payment: p}, nil
	})
}

// Capture takes amount, or the whole authorization if amount is nil.
func (s *Service) Capture(ctx context.Context, r idempotency.Request, id uuid.UUID, amount *int64) (dbgen.Payment, error) {
	return s.change(ctx, r, id, func(ctx context.Context, q *dbgen.Queries, _ pgx.Tx) (lockedPayment, error) {
		p, err := lockMerchantPayment(ctx, q, r.MerchantID, id)
		if err != nil {
			return p, err
		}
		if p.Status != StatusAuthorized {
			return p, fmt.Errorf("%w: cannot capture a payment that is %s", ErrInvalidState, p.Status)
		}
		captureAmount := p.Amount
		if amount != nil {
			captureAmount = *amount
		}
		if captureAmount > p.Amount {
			return p, fmt.Errorf("%w: %d of %d authorized", ErrAmountTooLarge, captureAmount, p.Amount)
		}
		p.CaptureAmount = &captureAmount
		p.Payment, err = s.setStatus(ctx, q, p.Payment, StatusCapturePending, "captured_by_merchant")
		return p, err
	})
}

// Cancel voids an authorized payment. While the outcome is still open it records
// the request, and the payment is cancelled or voided once the outcome is known.
func (s *Service) Cancel(ctx context.Context, r idempotency.Request, id uuid.UUID) (dbgen.Payment, error) {
	return s.change(ctx, r, id, func(ctx context.Context, q *dbgen.Queries, _ pgx.Tx) (lockedPayment, error) {
		p, err := lockMerchantPayment(ctx, q, r.MerchantID, id)
		if err != nil {
			return p, err
		}
		switch p.Status {
		case StatusAuthorized:
			p.Payment, err = s.setStatus(ctx, q, p.Payment, StatusVoidPending, "cancelled_by_merchant")
		case StatusProcessing:
			if p.CancelRequestedAt == nil {
				p.CancelRequestedAt = new(time.Now())
				p.Payment, err = update(ctx, q, p.Payment)
			}
		case StatusVoidPending, StatusCancelled:
		default:
			err = fmt.Errorf("%w: cannot cancel a payment that is %s", ErrInvalidState, p.Status)
		}
		return p, err
	})
}

// VoidExpiredAuthorizations releases holds that the merchant never captured. A payment
// that fails does not keep the others from being processed.
func (s *Service) VoidExpiredAuthorizations(ctx context.Context, batch int32) (int, error) {
	ids, err := dbgen.New(s.pool).ListExpiredAuthorizations(ctx, batch)
	if err != nil {
		return 0, fmt.Errorf("list expired authorizations: %w", err)
	}
	var failures []error
	for _, id := range ids {
		if err := s.voidExpired(ctx, id); err != nil {
			failures = append(failures, fmt.Errorf("payment %s: %w", id, err))
		}
	}
	return len(ids) - len(failures), errors.Join(failures...)
}

func (s *Service) voidExpired(ctx context.Context, id uuid.UUID) error {
	return postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		row, err := q.LockPayment(ctx, id)
		if err != nil {
			return fmt.Errorf("lock payment: %w", err)
		}
		if row.Payment.Status != StatusAuthorized {
			return nil
		}
		p, err := withOperations(ctx, q, row.Payment, row.Expired)
		if err != nil {
			return err
		}
		if p.Payment, err = s.setStatus(ctx, q, p.Payment, StatusVoidPending, "authorization_expired"); err != nil {
			return err
		}
		_, _, err = s.advance(ctx, q, tx, p, advanceOptions{available: allAvailable})
		return err
	})
}

// lockedPayment is a payment whose row stays locked until the transaction ends. Its
// operations were read under that lock, so they are current.
type lockedPayment struct {
	dbgen.Payment
	expired    bool
	operations []dbgen.ProviderOperation
}

func withOperations(ctx context.Context, q *dbgen.Queries, locked dbgen.Payment, expired bool) (lockedPayment, error) {
	operations, err := q.ListOperations(ctx, locked.ID)
	if err != nil {
		return lockedPayment{}, fmt.Errorf("list operations: %w", err)
	}
	return lockedPayment{Payment: locked, expired: expired, operations: operations}, nil
}

type changeFunc func(ctx context.Context, q *dbgen.Queries, tx pgx.Tx) (lockedPayment, error)

// change claims the idempotency key, applies fn and creates the next provider call in
// one transaction. It then makes that call and any that follow from it.
func (s *Service) change(ctx context.Context, r idempotency.Request, id uuid.UUID, fn changeFunc) (dbgen.Payment, error) {
	started := time.Now()
	available := s.health.Available(ctx)
	var p dbgen.Payment
	var next *providerCall
	err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := idempotency.Begin(ctx, tx, r, id); err != nil {
			return err
		}
		q := dbgen.New(tx)
		changed, err := fn(ctx, q, tx)
		if err != nil {
			return err
		}
		p, next, err = s.advance(ctx, q, tx, changed, advanceOptions{available: available, inline: true})
		return err
	})
	if err != nil || next == nil {
		return p, err
	}
	// The call must finish and be recorded even if the client disconnects.
	return s.drive(context.WithoutCancel(ctx), *next, started.Add(s.config.InlineBudget))
}

func (s *Service) Get(ctx context.Context, merchant, id uuid.UUID) (dbgen.Payment, error) {
	p, err := dbgen.New(s.pool).GetPayment(ctx, dbgen.GetPaymentParams{ID: id, MerchantID: merchant})
	if errors.Is(err, pgx.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, fmt.Errorf("read payment: %w", err)
	}
	return p, nil
}

func lockMerchantPayment(ctx context.Context, q *dbgen.Queries, merchant, id uuid.UUID) (lockedPayment, error) {
	row, err := q.LockMerchantPayment(ctx, dbgen.LockMerchantPaymentParams{ID: id, MerchantID: merchant})
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedPayment{}, ErrNotFound
	}
	if err != nil {
		return lockedPayment{}, fmt.Errorf("lock payment: %w", err)
	}
	return withOperations(ctx, q, row.Payment, row.Expired)
}

func (s *Service) setStatus(ctx context.Context, q *dbgen.Queries, p dbgen.Payment, status, reason string) (dbgen.Payment, error) {
	from := p.Status
	p.Status = status
	return s.save(ctx, q, p, []statusChange{{from: from, to: status, reason: reason}})
}

func (s *Service) save(ctx context.Context, q *dbgen.Queries, p dbgen.Payment, changes []statusChange) (dbgen.Payment, error) {
	if p.Status == StatusAuthorized && p.AuthorizationExpiresAt == nil {
		p.AuthorizationExpiresAt = new(time.Now().Add(s.config.AuthorizationTTL))
	}
	p, err := update(ctx, q, p)
	if err != nil {
		return p, err
	}
	for _, c := range changes {
		if err := q.InsertTransition(ctx, dbgen.InsertTransitionParams{
			PaymentID: p.ID, FromStatus: &c.from, ToStatus: c.to, Reason: c.reason,
		}); err != nil {
			return p, fmt.Errorf("record transition: %w", err)
		}
	}
	if eventType, ok := statusEvents[p.Status]; ok {
		return p, emit(ctx, q, eventType, p, nil)
	}
	return p, nil
}

func update(ctx context.Context, q *dbgen.Queries, p dbgen.Payment) (dbgen.Payment, error) {
	updated, err := q.UpdatePayment(ctx, dbgen.UpdatePaymentParams{
		ID: p.ID, Status: p.Status, FailureCode: p.FailureCode, Provider: p.Provider, CaptureAmount: p.CaptureAmount,
		AmountCaptured: p.AmountCaptured, AmountRefundPending: p.AmountRefundPending, AmountRefunded: p.AmountRefunded,
		Fee: p.Fee, CancelRequestedAt: p.CancelRequestedAt, AuthorizationExpiresAt: p.AuthorizationExpiresAt,
	})
	if err != nil {
		return p, fmt.Errorf("update payment: %w", err)
	}
	return updated, nil
}

type advanceOptions struct {
	available func(string) bool
	// inline is true when the caller will make the next provider call itself.
	inline bool
}

func allAvailable(string) bool { return true }

// advance applies everything the recorded operations allow and returns the provider
// call that the caller must make, if any.
func (s *Service) advance(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, p lockedPayment, o advanceOptions) (dbgen.Payment, *providerCall, error) {
	d := decide(p.Payment, p.operations, p.expired, o.available)
	if d.orphaned != nil {
		if err := saveOperation(ctx, q, *d.orphaned, nil); err != nil {
			return p.Payment, nil, err
		}
	}
	if len(d.changes) > 0 {
		if d.payment.Status == StatusCaptured {
			if err := postCapture(ctx, q, tx, &d.payment); err != nil {
				return p.Payment, nil, err
			}
		}
		var err error
		if d.payment, err = s.save(ctx, q, d.payment, d.changes); err != nil {
			return p.Payment, nil, err
		}
	}
	var next *providerCall
	for _, start := range d.starts {
		inline := o.inline && !start.deferred
		op, err := s.insertOperation(ctx, q, d.payment, start, inline)
		if err != nil {
			return p.Payment, nil, err
		}
		if inline {
			next = &providerCall{ProviderOperation: op, PaymentToken: d.payment.PaymentToken}
			if start.target != nil {
				next.TargetTransactionID = findOperation(p.operations, *start.target).ProviderTransactionID
			}
		}
	}
	return d.payment, next, nil
}

func saveOperation(ctx context.Context, q *dbgen.Queries, op dbgen.ProviderOperation, runIn *time.Duration) error {
	var seconds *float64
	if runIn != nil {
		seconds = new(runIn.Seconds())
	}
	if err := q.UpdateOperation(ctx, dbgen.UpdateOperationParams{
		ID: op.ID, State: op.State, ProviderTransactionID: op.ProviderTransactionID, DeclineCode: op.DeclineCode,
		DeclineIsFinal: op.DeclineIsFinal, Error: op.Error, StartedAt: op.StartedAt, RunInSeconds: seconds,
		Attempts: op.Attempts, FollowUpsLeft: op.FollowUpsLeft,
	}); err != nil {
		return fmt.Errorf("update operation: %w", err)
	}
	return nil
}

func (s *Service) insertOperation(ctx context.Context, q *dbgen.Queries, p dbgen.Payment, start newOperation, startNow bool) (dbgen.ProviderOperation, error) {
	runIn := time.Duration(0)
	if startNow {
		runIn = s.config.StaleAfter
	}
	op, err := q.InsertOperation(ctx, dbgen.InsertOperationParams{
		ID: uuid.NewV7(), PaymentID: p.ID, Kind: string(start.kind), Provider: start.provider,
		Amount: start.amount, Currency: p.Currency, TargetOperationID: start.target, RefundID: start.refund,
		StartNow: startNow, RunInSeconds: runIn.Seconds(),
	})
	if err != nil {
		return op, fmt.Errorf("insert operation: %w", err)
	}
	return op, nil
}

// postCapture sets the fee and records the captured money.
func postCapture(ctx context.Context, q *dbgen.Queries, tx pgx.Tx, p *dbgen.Payment) error {
	pricing, err := q.GetMerchantCurrency(ctx, dbgen.GetMerchantCurrencyParams{MerchantID: p.MerchantID, Currency: p.Currency})
	if err != nil {
		return fmt.Errorf("read merchant fees: %w", err)
	}
	p.Fee = money.FeeSchedule{BasisPoints: pricing.FeeBps, Fixed: pricing.FeeFixed}.Fee(p.AmountCaptured)
	currency := money.Currency(p.Currency)
	return ledger.Post(ctx, tx, ledger.Posting{
		SourceType: "payment", SourceID: p.ID, Kind: "captured",
		Entries: []ledger.Entry{
			{Account: ledger.ProviderReceivable(*p.Provider, currency), Side: ledger.Debit, Amount: p.AmountCaptured},
			{Account: ledger.MerchantPayable(p.MerchantID, currency), Side: ledger.Credit, Amount: p.AmountCaptured - p.Fee},
			{Account: ledger.FeeRevenue(currency), Side: ledger.Credit, Amount: p.Fee},
		},
	})
}

package payment

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
)

// cancelAfterLookups is how many times a reference may be missing before it is
// blocked. Blocking earlier would turn slow approvals into failures.
const cancelAfterLookups = 2

const (
	ExceptionUnresolved    = "unresolved_operation"
	ExceptionContradiction = "provider_contradiction"
)

// providerCall is an operation with everything that its request needs.
type providerCall = dbgen.ClaimOperationsRow

// drive makes the call and every call that follows from its result. After the deadline
// it leaves the next call to the worker. It returns the payment after the last call.
func (s *Service) drive(ctx context.Context, call providerCall, deadline time.Time) (dbgen.Payment, error) {
	for {
		result, err := s.execute(ctx, call)
		if err != nil {
			return dbgen.Payment{}, err
		}
		p, next, err := s.apply(ctx, call.ProviderOperation.ID, result, applyOptions{inline: time.Now().Before(deadline)})
		if err != nil || next == nil {
			return p, err
		}
		call = *next
	}
}

func (s *Service) execute(ctx context.Context, call providerCall) (provider.Result, error) {
	op := call.ProviderOperation
	p, ok := s.providers[op.Provider]
	if !ok {
		return provider.Result{}, fmt.Errorf("provider %q is not configured", op.Provider)
	}
	request := provider.Request{
		Reference: op.ID, Kind: provider.Kind(op.Kind), Amount: op.Amount,
		Currency: money.Currency(op.Currency), Token: call.PaymentToken,
	}
	if call.TargetTransactionID != nil {
		request.TargetTransactionID = *call.TargetTransactionID
	}
	started := time.Now()
	result := p.Execute(ctx, request)
	telemetry.ProviderRequests.WithLabelValues(op.Provider, op.Kind, string(result.Outcome)).Observe(time.Since(started).Seconds())
	s.health.Report(ctx, op.Provider, result.Outcome != provider.Unknown && result.Outcome != provider.NotSent)
	return result, nil
}

type applyOptions struct {
	inline bool
	// followUp is set when absence was inferred from lookups, which can be wrong.
	followUp bool
	// resent is set when the result came from sending the request again.
	resent bool
	// recovering is set when an earlier request may have reached the provider.
	recovering bool
}

// apply records a provider result and everything that follows from it in one
// transaction. It returns the payment, and the next call if the caller must make it.
func (s *Service) apply(ctx context.Context, id uuid.UUID, result provider.Result, o applyOptions) (dbgen.Payment, *providerCall, error) {
	available := allAvailable
	if result.Outcome != provider.Approved {
		// The payment may move on to another provider.
		available = s.health.Available(ctx)
	}
	var p lockedPayment
	var next *providerCall
	err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		next = nil
		q := dbgen.New(tx)
		row, err := q.LockPaymentOfOperation(ctx, id)
		if err != nil {
			return fmt.Errorf("lock payment: %w", err)
		}
		if p, err = withOperations(ctx, q, row.Payment, row.Expired); err != nil {
			return err
		}
		op := findOperation(p.operations, id)
		if o.recovering && op.State == statePending {
			op.State = stateUnknown
		}
		state, effect := transition(provider.Kind(op.Kind), op.State, result.Outcome)
		switch effect {
		case effectConflict:
			s.log.ErrorContext(ctx, "provider contradicts a recorded result",
				"operation", id, "state", op.State, "outcome", result.Outcome)
			detail := fmt.Sprintf("the operation is %s, but the provider later reported %s", op.State, result.Outcome)
			if err := raise(ctx, q, op, ExceptionContradiction, detail); err != nil {
				return err
			}
			fallthrough
		case effectNone:
			if err := q.ClearNextRun(ctx, id); err != nil {
				return fmt.Errorf("clear next run: %w", err)
			}
			return nil
		case effectRecord:
		}
		op.State = state
		if err := s.record(ctx, q, op, result, o); err != nil {
			return err
		}
		if op.Kind == string(provider.Refund) {
			return s.settleRefund(ctx, q, tx, p.Payment, op)
		}
		p.Payment, next, err = s.advance(ctx, q, tx, p, advanceOptions{available: available, inline: o.inline})
		return err
	})
	if err == nil && result.Outcome == provider.Unknown && !o.recovering {
		// The provider's webhook often arrives while its response is lost. Notify explains
		// why this must follow the commit. If it fails, the next retry does the lookup.
		if err := dbgen.New(s.pool).RunOperationIfNotified(ctx, id); err != nil {
			s.log.WarnContext(ctx, "provider webhooks not checked", "operation", id, "error", err)
		}
	}
	return p.Payment, next, err
}

// record stores result in op, whose state is already the new one.
func (s *Service) record(ctx context.Context, q *dbgen.Queries, op *dbgen.ProviderOperation, result provider.Result, o applyOptions) error {
	op.Attempts++
	op.Error = nil
	if result.Detail != "" {
		op.Error = &result.Detail
	}
	if result.TransactionID != "" {
		op.ProviderTransactionID = &result.TransactionID
	}
	if result.Outcome == provider.Declined {
		op.DeclineCode, op.DeclineIsFinal = &result.DeclineCode, result.DeclineIsFinal
	}

	var runIn *time.Duration
	switch {
	case op.State == statePending:
		op.StartedAt = nil
		runIn = new(s.backoff(op.Attempts))
	case op.State == stateUnknown:
		if o.resent {
			op.StartedAt = new(time.Now())
		}
		runIn = new(s.backoff(op.Attempts))
	case op.State == stateFailed && o.followUp && len(s.config.FollowUps) > 0:
		op.FollowUpsLeft = int32(len(s.config.FollowUps)) //nolint:gosec // A handful of configured delays.
		runIn = &s.config.FollowUps[0]
	}
	switch {
	case IsUnresolved(op.State):
		if time.Since(op.CreatedAt) > s.config.ReviewAfter {
			if err := raise(ctx, q, op, ExceptionUnresolved, "the provider has not confirmed a result"); err != nil {
				return err
			}
		}
	case op.Attempts > 1: // Only an earlier attempt can have raised an exception.
		if err := q.CloseOperationExceptions(ctx, dbgen.CloseOperationExceptionsParams{
			OperationID: &op.ID, Kind: ExceptionUnresolved, Note: new("the operation is now " + op.State),
		}); err != nil {
			return fmt.Errorf("close exceptions: %w", err)
		}
	}
	return saveOperation(ctx, q, *op, runIn)
}

// raise asks a person to look at op. It has no effect while the same exception is open.
func raise(ctx context.Context, q *dbgen.Queries, op *dbgen.ProviderOperation, kind, detail string) error {
	if err := q.InsertException(ctx, dbgen.InsertExceptionParams{
		Kind: kind, Provider: op.Provider, Currency: op.Currency, Detail: detail, OperationID: &op.ID,
	}); err != nil {
		return fmt.Errorf("raise exception: %w", err)
	}
	return nil
}

// Settle records a result that came from a settlement file or a person instead of the
// provider's API.
func (s *Service) Settle(ctx context.Context, operation uuid.UUID, result provider.Result) error {
	_, _, err := s.apply(ctx, operation, result, applyOptions{recovering: true})
	return err
}

func (s *Service) backoff(attempts int32) time.Duration {
	delay := s.config.RetryMax
	if shift := attempts - 1; shift < 20 {
		delay = min(s.config.RetryBase<<max(shift, 0), s.config.RetryMax)
	}
	return delay/2 + rand.N(delay/2+1) //nolint:gosec // Jitter needs no secure source.
}

// Providers returns the names of the configured providers.
func (s *Service) Providers() []string {
	return slices.Sorted(maps.Keys(s.providers))
}

// ClaimDue claims up to limit operations of a provider that need work. Each job handles
// one of them and must start at once, because the claim expires. It calls no other
// provider: if the payment moves on to one, that is a new operation.
func (s *Service) ClaimDue(ctx context.Context, providerName string, limit int32) ([]func(), error) {
	claimed, err := dbgen.New(s.pool).ClaimOperations(ctx, dbgen.ClaimOperationsParams{
		Provider: providerName, BatchSize: limit, LeaseSeconds: s.config.StaleAfter.Seconds(),
	})
	if err != nil {
		return nil, fmt.Errorf("claim operations: %w", err)
	}
	jobs := make([]func(), 0, len(claimed))
	for _, call := range claimed {
		jobs = append(jobs, func() {
			if err := s.runClaimed(ctx, call); err != nil && !errors.Is(err, context.Canceled) {
				s.log.ErrorContext(ctx, "operation failed", "operation", call.ProviderOperation.ID, "error", err)
			}
		})
	}
	return jobs, nil
}

func (s *Service) runClaimed(ctx context.Context, call providerCall) (err error) {
	op := call.ProviderOperation
	ctx, span := telemetry.Start(ctx, "run operation", attribute.String("operation.id", op.ID.String()))
	defer func() { telemetry.End(span, err) }()
	if call.NeverStarted {
		// Finish a call that was started, even during shutdown.
		_, err := s.drive(context.WithoutCancel(ctx), call, time.Now())
		return err
	}
	if !IsUnresolved(op.State) {
		return s.followUp(ctx, op)
	}
	result, options, err := s.resolve(ctx, call)
	if err != nil {
		return err
	}
	options.recovering = true
	_, _, err = s.apply(context.WithoutCancel(ctx), op.ID, result, options)
	return err
}

// resolve finds out what happened to a request whose outcome is unknown.
func (s *Service) resolve(ctx context.Context, call providerCall) (provider.Result, applyOptions, error) {
	op := call.ProviderOperation
	p, ok := s.providers[op.Provider]
	if !ok {
		return provider.Result{}, applyOptions{}, fmt.Errorf("provider %q is not configured", op.Provider)
	}
	found, err := p.Lookup(ctx, op.ID)
	if err == nil {
		return found, applyOptions{}, nil
	}
	if !errors.Is(err, provider.ErrNotFound) {
		return provider.Result{Outcome: provider.Unknown, Detail: err.Error()}, applyOptions{}, nil
	}

	kind := provider.Kind(op.Kind)
	if canResend(kind, p.Capabilities()) {
		result, err := s.execute(context.WithoutCancel(ctx), call)
		// A void is retried until it succeeds, so it never needs proof of absence.
		if err != nil || kind == provider.Void || result.Outcome != provider.Rejected {
			return result, applyOptions{resent: true}, err
		}
	} else if kind == provider.Refund {
		// Only a lookup or the settlement file can settle this one.
		return provider.Result{Outcome: provider.Unknown, Detail: err.Error()}, applyOptions{}, nil
	}
	result, options := s.proveAbsent(ctx, p, call)
	return result, options, nil
}

func canResend(kind provider.Kind, c provider.Capabilities) bool {
	switch kind {
	case provider.Capture, provider.Void:
		return true
	case provider.Refund:
		return c.Deduplicates
	case provider.Authorize:
	}
	return false
}

// proveAbsent returns Rejected only if the request can no longer take effect.
func (s *Service) proveAbsent(ctx context.Context, p provider.Provider, call providerCall) (provider.Result, applyOptions) {
	open := provider.Result{Outcome: provider.Unknown, Detail: provider.ErrNotFound.Error()}
	capabilities := p.Capabilities()
	if capabilities.CancelsReferences {
		if call.ProviderOperation.Attempts < cancelAfterLookups {
			return open, applyOptions{}
		}
		result, err := p.CancelReference(ctx, call.ProviderOperation.ID)
		if err != nil {
			open.Detail = err.Error()
			return open, applyOptions{}
		}
		return result, applyOptions{}
	}
	if call.SecondsSinceStart < (s.config.SendTimeout + capabilities.AcceptanceWindow).Seconds() {
		return open, applyOptions{}
	}
	return provider.Result{Outcome: provider.Rejected, Detail: "not found after the acceptance window"},
		applyOptions{followUp: true}
}

// Notify stores a provider webhook and schedules an immediate lookup. The lookup
// decides the result, so a repeated or reordered webhook does no harm.
//
// The webhook can arrive while the first result is being recorded as unknown. Notify
// commits the event before it looks at the operation, and apply commits the operation
// before it looks for an event. So at least one of them sees the other, without a lock.
// UpdateOperation handles a webhook that arrives during a later lookup.
func (s *Service) Notify(ctx context.Context, providerName string, n provider.Notification) error {
	q := dbgen.New(s.pool)
	if err := q.InsertProviderWebhookEvent(ctx, dbgen.InsertProviderWebhookEventParams{
		Provider: providerName, EventID: n.EventID, Reference: n.Reference,
	}); err != nil {
		return fmt.Errorf("store provider webhook: %w", err)
	}
	if err := q.RunOperationNow(ctx, dbgen.RunOperationNowParams{ID: n.Reference, Provider: providerName}); err != nil {
		return fmt.Errorf("schedule lookup: %w", err)
	}
	return nil
}

// followUp looks for a late approval of an operation that was recorded as not processed.
func (s *Service) followUp(ctx context.Context, op dbgen.ProviderOperation) error {
	p, ok := s.providers[op.Provider]
	if !ok {
		return fmt.Errorf("provider %q is not configured", op.Provider)
	}
	result, err := p.Lookup(ctx, op.ID)
	if err == nil {
		_, _, err = s.apply(context.WithoutCancel(ctx), op.ID, result, applyOptions{})
		return err
	}
	if !errors.Is(err, provider.ErrNotFound) {
		return err
	}
	var runIn *float64
	if left := int(op.FollowUpsLeft) - 1; left > 0 {
		runIn = new(s.config.FollowUps[len(s.config.FollowUps)-left].Seconds())
	}
	if err := dbgen.New(s.pool).ScheduleFollowUp(ctx, dbgen.ScheduleFollowUpParams{ID: op.ID, RunInSeconds: runIn}); err != nil {
		return fmt.Errorf("schedule follow-up: %w", err)
	}
	return nil
}

// Package payment moves payments and refunds through their states and decides what
// each provider answer allows.
package payment

import (
	"slices"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

const (
	StatusProcessing     = "processing"
	StatusAuthorized     = "authorized"
	StatusCapturePending = "capture_pending"
	StatusCaptured       = "captured"
	StatusVoidPending    = "void_pending"
	StatusCancelled      = "cancelled"
	StatusFailed         = "failed"
)

const (
	statePending   = "pending"
	StateSucceeded = "succeeded"
	stateDeclined  = "declined"
	stateFailed    = "failed"
	stateUnknown   = "unknown"
	stateOrphaned  = "orphaned"
)

const (
	CaptureAutomatic = "automatic"
	CaptureManual    = "manual"
)

const (
	failureExpired         = "expired"
	failureNoProvider      = "no_provider_available"
	failureProviderError   = "provider_error"
	failureCaptureRejected = "capture_rejected"
	failureRefundRejected  = "refund_rejected"
)

type effect int

const (
	effectNone effect = iota
	effectRecord
	// effectConflict means the provider contradicts a result it gave earlier.
	effectConflict
)

// IsUnresolved reports whether the result of an operation in this state is still open.
func IsUnresolved(state string) bool { return state == statePending || state == stateUnknown }

// transition returns the state an operation moves to when the provider reports outcome.
func transition(kind provider.Kind, state string, outcome provider.Outcome) (string, effect) {
	switch state {
	case statePending, stateUnknown:
		return resolveOpen(kind, state, outcome), effectRecord
	case StateSucceeded, stateOrphaned:
		if outcome == provider.Declined || outcome == provider.Rejected {
			return state, effectConflict
		}
	case stateFailed, stateDeclined:
		if outcome != provider.Approved {
			return state, effectNone
		}
		if kind == provider.Authorize {
			return stateOrphaned, effectRecord
		}
		return state, effectConflict
	}
	return state, effectNone
}

func resolveOpen(kind provider.Kind, state string, outcome provider.Outcome) string {
	switch outcome {
	case provider.Approved:
		return StateSucceeded
	case provider.Declined:
		if kind != provider.Void {
			return stateDeclined
		}
	case provider.Rejected:
		if kind != provider.Void {
			return stateFailed
		}
	case provider.NotSent:
		// An earlier request may have arrived, so only a first request proves anything.
		if state == statePending {
			if kind == provider.Authorize {
				return stateFailed
			}
			return statePending
		}
	case provider.Unknown:
	}
	return stateUnknown
}

type statusChange struct {
	from, to, reason string
}

type newOperation struct {
	kind     provider.Kind
	provider string
	amount   int64
	target   *uuid.UUID
	refund   *uuid.UUID
	// deferred leaves the call to the worker.
	deferred bool
}

type decision struct {
	payment dbgen.Payment
	changes []statusChange
	// orphaned is an authorization whose hold is no longer wanted.
	orphaned *dbgen.ProviderOperation
	starts   []newOperation
}

// decide derives every status change and provider call that the recorded operations
// allow. It has no side effects.
func decide(p dbgen.Payment, operations []dbgen.ProviderOperation, expired bool, available func(string) bool) decision {
	d := decision{payment: p}
	operations = slices.Clone(operations)
	for {
		before := d.payment.Status
		switch before {
		case StatusProcessing:
			d.decideAuthorization(operations, expired, available)
		case StatusCapturePending:
			d.decideCapture(operations)
		case StatusVoidPending:
			d.decideVoid(operations)
		}
		if d.payment.Status == before {
			break
		}
	}
	for _, op := range operations {
		if op.State == stateOrphaned && find(operations, provider.Void, &op.ID) == nil {
			d.starts = append(d.starts, voidOf(op, true))
		}
	}
	return d
}

func (d *decision) moveTo(status, reason string) {
	d.changes = append(d.changes, statusChange{from: d.payment.Status, to: status, reason: reason})
	d.payment.Status = status
}

func (d *decision) fail(code string) {
	d.payment.FailureCode = &code
	d.moveTo(StatusFailed, code)
}

func (d *decision) decideAuthorization(operations []dbgen.ProviderOperation, expired bool, available func(string) bool) {
	tried := make(map[string]bool)
	var last *dbgen.ProviderOperation
	for i, op := range operations {
		if op.Kind != string(provider.Authorize) {
			continue
		}
		if IsUnresolved(op.State) {
			return
		}
		if op.State == StateSucceeded {
			d.approve(op)
			return
		}
		tried[op.Provider] = true
		last = &operations[i]
	}
	switch {
	case d.payment.CancelRequestedAt != nil:
		d.moveTo(StatusCancelled, "cancelled_by_merchant")
		return
	case last != nil && last.State == stateDeclined && last.DeclineIsFinal:
		d.fail(declineCode(last))
		return
	case expired:
		d.fail(failureExpired)
		return
	}
	for _, name := range d.payment.Route {
		if !tried[name] && available(name) {
			d.starts = append(d.starts, newOperation{kind: provider.Authorize, provider: name, amount: d.payment.Amount})
			return
		}
	}
	switch {
	case last == nil:
		d.fail(failureNoProvider)
	case last.State == stateDeclined:
		d.fail(declineCode(last))
	default:
		d.fail(failureProviderError)
	}
}

func declineCode(op *dbgen.ProviderOperation) string {
	if op.DeclineCode == nil || *op.DeclineCode == "" {
		return failureProviderError
	}
	return *op.DeclineCode
}

func (d *decision) approve(op dbgen.ProviderOperation) {
	d.payment.Provider = &op.Provider
	switch {
	case d.payment.CancelRequestedAt != nil:
		d.moveTo(StatusVoidPending, "cancelled_by_merchant")
	case d.payment.CaptureMethod == CaptureAutomatic:
		d.payment.CaptureAmount = &d.payment.Amount
		d.moveTo(StatusCapturePending, "automatic_capture")
	default:
		d.moveTo(StatusAuthorized, "approved")
	}
}

func (d *decision) decideCapture(operations []dbgen.ProviderOperation) {
	authorization := findAuthorization(operations)
	capture := find(operations, provider.Capture, &authorization.ID)
	switch {
	case capture == nil:
		d.starts = append(d.starts, newOperation{
			kind: provider.Capture, provider: authorization.Provider,
			amount: *d.payment.CaptureAmount, target: &authorization.ID,
		})
	case capture.State == StateSucceeded:
		d.payment.AmountCaptured = capture.Amount
		d.moveTo(StatusCaptured, "captured")
	case !IsUnresolved(capture.State):
		// The hold is still on the customer's card, so it must be voided.
		authorization.State = stateOrphaned
		d.orphaned = authorization
		d.fail(failureCaptureRejected)
	}
}

func (d *decision) decideVoid(operations []dbgen.ProviderOperation) {
	authorization := findAuthorization(operations)
	void := find(operations, provider.Void, &authorization.ID)
	switch {
	case void == nil:
		d.starts = append(d.starts, voidOf(*authorization, false))
	case void.State == StateSucceeded:
		d.moveTo(StatusCancelled, "voided")
	}
}

func voidOf(authorization dbgen.ProviderOperation, deferred bool) newOperation {
	return newOperation{
		kind: provider.Void, provider: authorization.Provider, amount: authorization.Amount,
		target: &authorization.ID, deferred: deferred,
	}
}

// findAuthorization returns the approved authorization. The database guarantees
// that a payment past processing has exactly one.
func findAuthorization(operations []dbgen.ProviderOperation) *dbgen.ProviderOperation {
	i := slices.IndexFunc(operations, func(op dbgen.ProviderOperation) bool {
		return op.Kind == string(provider.Authorize) && op.State == StateSucceeded
	})
	return &operations[i]
}

func findOperation(operations []dbgen.ProviderOperation, id uuid.UUID) *dbgen.ProviderOperation {
	i := slices.IndexFunc(operations, func(op dbgen.ProviderOperation) bool { return op.ID == id })
	return &operations[i]
}

func find(operations []dbgen.ProviderOperation, kind provider.Kind, target *uuid.UUID) *dbgen.ProviderOperation {
	i := slices.IndexFunc(operations, func(op dbgen.ProviderOperation) bool {
		return op.Kind == string(kind) && op.TargetOperationID != nil && *op.TargetOperationID == *target
	})
	if i < 0 {
		return nil
	}
	return &operations[i]
}

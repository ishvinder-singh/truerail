// Package provider calls payment providers and classifies what their answers prove.
package provider

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/money"
)

// ErrNotFound means the provider has no record of the reference yet. The request
// may still be in flight, so it does not prove that nothing happened.
var ErrNotFound = errors.New("operation not found at provider")

var ErrCancelUnsupported = errors.New("provider cannot cancel a reference")

const (
	AlphaName = "alpha"
	BravoName = "bravo"
)

type Kind string

const (
	Authorize Kind = "authorize"
	Capture   Kind = "capture"
	Void      Kind = "void"
	Refund    Kind = "refund"
)

type Outcome string

const (
	Approved Outcome = "approved"
	Declined Outcome = "declined"
	// Rejected means the provider refused the request without processing it.
	Rejected Outcome = "rejected"
	// NotSent means the request never reached the provider, or it asked us to slow down.
	NotSent Outcome = "not_sent"
	// Unknown means the provider may or may not have processed the request.
	Unknown Outcome = "unknown"
)

type Request struct {
	Reference uuid.UUID
	Kind      Kind
	// TargetTransactionID is the authorization that a capture, void or refund acts on.
	TargetTransactionID string
	Amount              int64
	Currency            money.Currency
	Token               string
}

type Result struct {
	Outcome       Outcome
	TransactionID string
	DeclineCode   string
	// DeclineIsFinal is true when another provider would decline as well.
	DeclineIsFinal bool
	Detail         string
}

type Capabilities struct {
	// Deduplicates is true when resending a reference cannot repeat its effect.
	Deduplicates bool
	// CancelsReferences is true when a reference can be blocked before it arrives.
	CancelsReferences bool
	// AcceptanceWindow is how long a request may take to appear in lookups.
	AcceptanceWindow time.Duration
}

type Provider interface {
	Name() string
	Capabilities() Capabilities
	// Execute sends r once. Failures are reported as an Outcome because callers
	// must act on what the failure proves.
	Execute(ctx context.Context, r Request) Result
	// Lookup returns ErrNotFound if the provider has no record of the reference.
	Lookup(ctx context.Context, reference uuid.UUID) (Result, error)
	// CancelReference returns Rejected once the reference is blocked, or the
	// recorded result if the request had already been processed.
	CancelReference(ctx context.Context, reference uuid.UUID) (Result, error)
}

const (
	CodeInsufficientFunds = "insufficient_funds"
	CodeStolenCard        = "stolen_card"
	CodeIssuerUnavailable = "issuer_unavailable"
	CodeDoNotHonor        = "do_not_honor"
)

func declineIsFinal(code string) bool {
	return code == CodeInsufficientFunds || code == CodeStolenCard
}

func declined(transactionID, code string) Result {
	return Result{
		Outcome: Declined, TransactionID: transactionID,
		DeclineCode: code, DeclineIsFinal: declineIsFinal(code),
	}
}

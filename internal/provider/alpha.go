package provider

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"uuid"
)

// Alpha deduplicates by idempotency key and can block a reference.
type Alpha struct{ client client }

func NewAlpha(config Config) *Alpha { return &Alpha{client: newClient(config)} }

func (*Alpha) Name() string { return AlphaName }

func (*Alpha) Capabilities() Capabilities {
	return Capabilities{Deduplicates: true, CancelsReferences: true}
}

type alphaRequest struct {
	Reference uuid.UUID `json:"reference"`
	Amount    int64     `json:"amount"`
	Currency  string    `json:"currency,omitempty"`
	Source    string    `json:"source,omitempty"`
}

type alphaOperation struct {
	ID          string    `json:"id"`
	Reference   uuid.UUID `json:"reference"`
	Status      string    `json:"status"`
	DeclineCode string    `json:"decline_code"`
}

func (o alphaOperation) result(reference uuid.UUID) (Result, error) {
	if o.Reference != reference {
		return Result{}, fmt.Errorf("%w: reference %s", errUnreadableResponse, o.Reference)
	}
	switch o.Status {
	case "approved":
		if o.ID == "" {
			return Result{}, fmt.Errorf("%w: approval without an id", errUnreadableResponse)
		}
		return Result{Outcome: Approved, TransactionID: o.ID}, nil
	case "declined":
		return declined(o.ID, o.DeclineCode), nil
	case "cancelled":
		return Result{Outcome: Rejected, Detail: "reference cancelled"}, nil
	}
	return Result{}, fmt.Errorf("%w: status %q", errUnreadableResponse, o.Status)
}

func parseAlpha(reference uuid.UUID) func(response) (Result, error) {
	return func(r response) (Result, error) {
		var operation alphaOperation
		if err := r.decode(&operation); err != nil {
			return Result{}, err
		}
		return operation.result(reference)
	}
}

func (a *Alpha) Execute(ctx context.Context, r Request) Result {
	body := alphaRequest{Reference: r.Reference, Amount: r.Amount}
	target := "/alpha/v1/authorizations/" + url.PathEscape(r.TargetTransactionID)
	var path string
	switch r.Kind {
	case Authorize:
		path = "/alpha/v1/authorizations"
		body.Currency, body.Source = string(r.Currency), r.Token
	case Capture:
		path = target + "/capture"
	case Void:
		path = target + "/void"
	case Refund:
		path = target + "/refunds"
	}
	header := http.Header{"Idempotency-Key": {r.Reference.String()}}
	return a.client.execute(ctx, path, body, header, parseAlpha(r.Reference))
}

func (a *Alpha) Lookup(ctx context.Context, reference uuid.UUID) (Result, error) {
	reply, _, err := a.client.do(ctx, http.MethodGet, "/alpha/v1/operations/"+reference.String(), nil, nil)
	if err != nil {
		return Result{}, err
	}
	switch reply.status {
	case http.StatusOK:
		return parseAlpha(reference)(reply)
	case http.StatusNotFound:
		return Result{}, ErrNotFound
	}
	return Result{}, unexpectedStatus(reply.status)
}

func (a *Alpha) CancelReference(ctx context.Context, reference uuid.UUID) (Result, error) {
	reply, _, err := a.client.do(ctx, http.MethodPost, "/alpha/v1/operations/"+reference.String()+"/cancel", nil, nil)
	if err != nil {
		return Result{}, err
	}
	if reply.status != http.StatusOK {
		return Result{}, unexpectedStatus(reply.status)
	}
	return parseAlpha(reference)(reply)
}

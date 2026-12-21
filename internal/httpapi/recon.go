package httpapi

import (
	"fmt"
	"io"
	"net/http"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/recon"
)

const (
	maxSettlementIDLength = 100
	maxNoteLength         = 1000
	maxTransactionLength  = 100
)

type settlement struct {
	ID                uuid.UUID `json:"id"`
	Provider          string    `json:"provider"`
	SettlementID      string    `json:"settlement_id"`
	CreatedAt         time.Time `json:"created_at"`
	Pending           int64     `json:"pending"`
	Matched           int64     `json:"matched"`
	MissingInTruerail int64     `json:"missing_in_truerail"`
	AmountMismatch    int64     `json:"amount_mismatch"`
	StatusMismatch    int64     `json:"status_mismatch"`
	Duplicate         int64     `json:"duplicate"`
}

func newSettlement(f recon.File) settlement {
	out := settlement(f)
	out.CreatedAt = f.CreatedAt.UTC()
	return out
}

func (s *Server) ImportSettlement(w http.ResponseWriter, r *http.Request, params api.ImportSettlementParams) {
	if err := checkText("settlement_id", params.SettlementId, maxSettlementIDLength); err != nil {
		s.fail(w, r, err)
		return
	}
	content, err := io.ReadAll(r.Body)
	if err != nil {
		s.fail(w, r, fmt.Errorf("read settlement: %w", err))
		return
	}
	file, err := s.Recon.Import(r.Context(), identityOf(r.Context()).KeyID, params.Provider, params.SettlementId, content)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusAccepted, newSettlement(file))
}

func (s *Server) GetSettlement(w http.ResponseWriter, r *http.Request, id api.ID) {
	file, err := s.Recon.File(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, newSettlement(file))
}

func (s *Server) ListSettlements(w http.ResponseWriter, r *http.Request, params api.ListSettlementsParams) {
	limit, err := pageSize(params.Limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	files, err := s.Recon.Files(r.Context(), params.StartingAfter, limit+1)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var out list[settlement]
	files, out.HasMore = page(files, int(limit))
	for _, f := range files {
		out.Data = append(out.Data, newSettlement(f))
	}
	s.write(w, r, http.StatusOK, out)
}

type exception struct {
	ID          uuid.UUID  `json:"id"`
	Kind        string     `json:"kind"`
	Status      string     `json:"status"`
	Provider    string     `json:"provider"`
	Currency    string     `json:"currency"`
	Amount      int64      `json:"amount"`
	Detail      string     `json:"detail"`
	OperationID *uuid.UUID `json:"operation_id"`
	PaymentID   *uuid.UUID `json:"payment_id"`
	Action      *string    `json:"action"`
	Note        *string    `json:"note"`
	ResolvedBy  *uuid.UUID `json:"resolved_by"`
	CreatedAt   time.Time  `json:"created_at"`
	ResolvedAt  *time.Time `json:"resolved_at"`
}

func newException(e dbgen.ListExceptionsRow) exception {
	return exception{
		ID: e.ID, Kind: e.Kind, Status: e.Status, Provider: e.Provider, Currency: e.Currency, Amount: e.Amount, Detail: e.Detail,
		OperationID: e.OperationID, PaymentID: e.PaymentID, Action: e.Action, Note: e.Note, ResolvedBy: e.ResolvedBy,
		CreatedAt: e.CreatedAt.UTC(), ResolvedAt: inUTC(e.ResolvedAt),
	}
}

func (s *Server) ListExceptions(w http.ResponseWriter, r *http.Request, params api.ListExceptionsParams) {
	limit, err := pageSize(params.Limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	query := dbgen.ListExceptionsParams{Before: params.StartingAfter, PageSize: limit + 1}
	if params.Status != nil {
		if !params.Status.Valid() {
			s.fail(w, r, invalidf("unknown status %q", *params.Status))
			return
		}
		query.Status = new(string(*params.Status))
	}
	rows, err := dbgen.New(s.Pool).ListExceptions(r.Context(), query)
	if err != nil {
		s.fail(w, r, fmt.Errorf("list exceptions: %w", err))
		return
	}
	var out list[exception]
	rows, out.HasMore = page(rows, int(limit))
	for _, e := range rows {
		out.Data = append(out.Data, newException(e))
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) ResolveException(w http.ResponseWriter, r *http.Request, id api.ID) {
	var body api.ResolveException
	err := decode(r, &body, false)
	if err == nil {
		err = checkText("note", body.Note, maxNoteLength)
	}
	resolution := recon.Resolution{Action: string(body.Action), Note: body.Note, ResolvedBy: identityOf(r.Context()).KeyID}
	if err == nil && body.ProviderTransactionId != nil {
		resolution.TransactionID = *body.ProviderTransactionId
		err = checkText("provider_transaction_id", resolution.TransactionID, maxTransactionLength)
	}
	if err == nil {
		err = s.Recon.Resolve(r.Context(), id, resolution)
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resolved, err := dbgen.New(s.Pool).ListExceptions(r.Context(), dbgen.ListExceptionsParams{ID: &id, PageSize: 1})
	if err != nil || len(resolved) == 0 {
		s.fail(w, r, fmt.Errorf("read resolved exception: %w", err))
		return
	}
	s.write(w, r, http.StatusOK, newException(resolved[0]))
}

type accountTotal struct {
	Account    string `json:"account"`
	Owner      string `json:"owner"`
	Currency   string `json:"currency"`
	NormalSide string `json:"normal_side"`
	Balance    int64  `json:"balance"`
}

func (s *Server) ListLedgerAccounts(w http.ResponseWriter, r *http.Request) {
	rows, err := dbgen.New(s.Pool).ListAccountTotals(r.Context())
	if err != nil {
		s.fail(w, r, fmt.Errorf("list ledger accounts: %w", err))
		return
	}
	var out struct {
		Data []accountTotal `json:"data"`
	}
	for _, a := range rows {
		out.Data = append(out.Data, accountTotal{Account: a.Kind, Owner: a.Owner, Currency: a.Currency, NormalSide: a.NormalSide, Balance: a.Balance})
	}
	s.write(w, r, http.StatusOK, out)
}

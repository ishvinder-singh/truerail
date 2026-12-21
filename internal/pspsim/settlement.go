package pspsim

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
)

// feeBasisPoints is what the providers keep of each capture. Refunds are free.
const feeBasisPoints = 150

// settlementLimit keeps a file below the 10 MiB that Truerail accepts, even if a fault
// writes every row twice.
const settlementLimit = 40_000

// closeSettlement puts the oldest operations that are not settled yet into a new
// settlement and returns its file. Real providers do this once a day.
func (s *Server) closeSettlement(w http.ResponseWriter, r *http.Request) {
	provider := r.PathValue("provider")
	if provider != Alpha && provider != Bravo {
		s.fail(w, errNotFound)
		return
	}
	id := fmt.Sprintf("%s-%s-%s", provider, time.Now().UTC().Format("20060102"), uuid.New().String()[:8])
	if _, err := s.engine.pool.Exec(r.Context(),
		`UPDATE operations SET settlement_id = $1
		 WHERE id IN (
		     SELECT id FROM operations
		     WHERE provider = $2 AND settlement_id IS NULL AND decline_code = '' AND kind IN ('capture', 'refund')
		     ORDER BY created_at, id LIMIT $3 FOR UPDATE)`,
		id, provider, settlementLimit); err != nil {
		s.fail(w, fmt.Errorf("close settlement: %w", err))
		return
	}
	s.writeSettlement(w, r, provider, id)
}

func (s *Server) getSettlement(w http.ResponseWriter, r *http.Request) {
	s.writeSettlement(w, r, r.PathValue("provider"), r.PathValue("id"))
}

func (s *Server) writeSettlement(w http.ResponseWriter, r *http.Request, provider, id string) {
	rows, err := s.engine.settlementRows(r.Context(), provider, id)
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "text/csv")
	w.Header().Set("Settlement-Id", id)
	if err := writeCSV(w, rows); err != nil {
		s.log.Warn("write settlement", "error", err)
	}
}

func writeCSV(w io.Writer, rows [][]string) error {
	out := csv.NewWriter(w)
	if err := out.Write([]string{"reference", "type", "transaction_id", "currency", "gross", "fee", "net"}); err != nil {
		return fmt.Errorf("write header: %w", err)
	}
	if err := out.WriteAll(rows); err != nil {
		return fmt.Errorf("write rows: %w", err)
	}
	return nil
}

func (e *engine) settlementRows(ctx context.Context, provider, id string) ([][]string, error) {
	rows, err := e.pool.Query(ctx,
		`SELECT o.id, o.reference, o.kind, o.currency, o.amount, c.token
		 FROM operations o JOIN charges c ON c.id = o.charge_id
		 WHERE o.provider = $1 AND o.settlement_id = $2 ORDER BY o.created_at, o.id`, provider, id)
	if err != nil {
		return nil, fmt.Errorf("read settlement: %w", err)
	}
	var out [][]string
	var transaction, reference uuid.UUID
	var kind Kind
	var currency, token string
	var amount int64
	_, err = pgx.ForEachRow(rows, []any{&transaction, &reference, &kind, &currency, &amount, &token}, func() error {
		gross := amount
		repeat := 1
		if kind == Capture {
			switch tokenFault(token, provider, Settlement) {
			case faultMissing:
				repeat = 0
			case faultShort:
				gross = (amount + 1) / 2
			case faultTwice:
				repeat = 2
			default:
			}
		}
		fee := (gross*feeBasisPoints + 5000) / 10000
		if kind == Refund {
			gross, fee = -amount, 0
		}
		for range repeat {
			out = append(out, []string{
				reference.String(), string(kind), transaction.String(), currency,
				strconv.FormatInt(gross, 10), strconv.FormatInt(fee, 10), strconv.FormatInt(gross-fee, 10),
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read settlement: %w", err)
	}
	return out, nil
}

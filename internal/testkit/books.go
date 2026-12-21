package testkit

import (
	"context"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/ledger"
)

type providerCharge struct {
	Provider string
	Currency string
	Captured int64
	Refunded int64
	Voided   bool
}

// CompareBooks checks Truerail's payments and ledger against the simulator's own
// records and describes every difference. Call it once nothing is left to resolve.
func CompareBooks(ctx context.Context, app, simulator *pgxpool.Pool) ([]string, error) {
	charges, err := readCharges(ctx, simulator)
	if err != nil {
		return nil, err
	}
	var problems []string
	report := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	rows, err := app.Query(ctx, `
		SELECT p.id, p.status, p.amount_captured, p.amount_refunded, p.amount_refund_pending,
		       array_agg(o.id) FILTER (WHERE o.kind = 'authorize') AS references,
		       count(*) FILTER (WHERE o.state IN ('pending', 'unknown')) AS unresolved,
		       count(*) FILTER (WHERE EXISTS (
		           SELECT FROM exceptions e WHERE e.operation_id = o.id AND e.status = 'open')) AS exceptions
		FROM payments p LEFT JOIN provider_operations o ON o.payment_id = p.id
		GROUP BY p.id`)
	if err != nil {
		return nil, fmt.Errorf("read payments: %w", err)
	}
	var id uuid.UUID
	var status string
	var captured, refunded, refundPending, unresolved, exceptions int64
	var references []uuid.UUID
	known := make(map[uuid.UUID]bool)
	_, err = pgx.ForEachRow(rows, []any{&id, &status, &captured, &refunded, &refundPending, &references, &unresolved, &exceptions}, func() error {
		if unresolved > 0 || exceptions > 0 || refundPending > 0 {
			report("payment %s (%s): %d unresolved operations, %d with open exceptions, %d refund pending", id, status, unresolved, exceptions, refundPending)
		}
		var surviving []providerCharge
		for _, reference := range references {
			known[reference] = true
			for _, c := range charges[reference] {
				if !c.Voided {
					surviving = append(surviving, c)
				}
			}
		}
		switch status {
		case "captured", "authorized":
			if len(surviving) != 1 {
				report("payment %s (%s): %d surviving charges, want 1", id, status, len(surviving))
			} else if c := surviving[0]; c.Captured != captured || c.Refunded != refunded {
				report("payment %s: captured %d and refunded %d, provider has %d and %d", id, captured, refunded, c.Captured, c.Refunded)
			}
		case "failed", "cancelled":
			if len(surviving) != 0 {
				report("payment %s (%s): %d surviving charges, want 0", id, status, len(surviving))
			}
		default:
			report("payment %s is still %s", id, status)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read payments: %w", err)
	}

	type account struct{ provider, currency string }
	owed := make(map[account]int64)
	for reference, list := range charges {
		if !known[reference] {
			report("provider has a charge for unknown reference %s", reference)
		}
		for _, c := range list {
			owed[account{c.Provider, c.Currency}] += c.Captured - c.Refunded
		}
	}
	for a, want := range owed {
		var got int64
		if err := app.QueryRow(ctx, `
			SELECT coalesce(sum(CASE e.side WHEN 'debit' THEN e.amount ELSE -e.amount END), 0)::bigint
			FROM ledger_entries e JOIN ledger_accounts a ON a.id = e.account_id
			WHERE a.kind = 'provider_receivable' AND a.owner = $1 AND a.currency = $2`,
			a.provider, a.currency).Scan(&got); err != nil {
			return nil, fmt.Errorf("read receivable: %w", err)
		}
		if got != want {
			report("%s owes %d %s, ledger says %d", a.provider, want, a.currency, got)
		}
	}

	integrity, err := ledger.CheckIntegrity(ctx, app)
	if err != nil {
		return nil, err
	}
	if !integrity.OK() {
		report("ledger integrity: %+v", integrity)
	}
	return problems, nil
}

func readCharges(ctx context.Context, simulator *pgxpool.Pool) (map[uuid.UUID][]providerCharge, error) {
	rows, err := simulator.Query(ctx,
		`SELECT reference, provider, currency, captured_amount, refunded_amount, voided FROM charges`)
	if err != nil {
		return nil, fmt.Errorf("read provider charges: %w", err)
	}
	charges := make(map[uuid.UUID][]providerCharge)
	var reference uuid.UUID
	var c providerCharge
	_, err = pgx.ForEachRow(rows, []any{&reference, &c.Provider, &c.Currency, &c.Captured, &c.Refunded, &c.Voided}, func() error {
		charges[reference] = append(charges[reference], c)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read provider charges: %w", err)
	}
	return charges, nil
}

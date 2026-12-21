// Package routing chooses which providers a payment may use, and in what order.
package routing

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
)

var (
	ErrMerchantNotFound = errors.New("merchant not found")
	ErrInvalidRule      = errors.New("invalid routing rule")
)

// Rule matches a payment if every field that is set matches.
type Rule struct {
	Currency  *string
	MinAmount *int64
	MaxAmount *int64
	Providers []string
}

type Router struct {
	pool      *pgxpool.Pool
	providers []string
}

// NewRouter uses providers, in order, for payments that no rule matches.
func NewRouter(pool *pgxpool.Pool, providers []string) *Router {
	return &Router{pool: pool, providers: providers}
}

func (r *Router) Route(ctx context.Context, conn dbgen.DBTX, merchant uuid.UUID, amount int64, currency money.Currency) ([]string, error) {
	providers, err := dbgen.New(conn).MatchRoutingRule(ctx, dbgen.MatchRoutingRuleParams{
		MerchantID: merchant, Currency: string(currency), Amount: amount,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return r.providers, nil
	}
	if err != nil {
		return nil, fmt.Errorf("match routing rule: %w", err)
	}
	return providers, nil
}

func (r *Router) Rules(ctx context.Context, merchant uuid.UUID) ([]Rule, error) {
	rows, err := dbgen.New(r.pool).ListRoutingRules(ctx, merchant)
	if err != nil {
		return nil, fmt.Errorf("list routing rules: %w", err)
	}
	rules := make([]Rule, 0, len(rows))
	for _, row := range rows {
		rules = append(rules, Rule{Currency: row.Currency, MinAmount: row.MinAmount, MaxAmount: row.MaxAmount, Providers: row.Providers})
	}
	return rules, nil
}

// Replace swaps the merchant's rules in one transaction. The first rule has priority.
func (r *Router) Replace(ctx context.Context, merchant uuid.UUID, rules []Rule) error {
	for i, rule := range rules {
		if err := r.validate(rule); err != nil {
			return fmt.Errorf("rule %d: %w", i+1, err)
		}
	}
	return postgres.InTx(ctx, r.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		if _, err := q.LockMerchant(ctx, merchant); errors.Is(err, pgx.ErrNoRows) {
			return ErrMerchantNotFound
		} else if err != nil {
			return fmt.Errorf("lock merchant: %w", err)
		}
		if err := q.DeleteRoutingRules(ctx, merchant); err != nil {
			return fmt.Errorf("delete routing rules: %w", err)
		}
		for i, rule := range rules {
			if err := q.InsertRoutingRule(ctx, dbgen.InsertRoutingRuleParams{
				ID: uuid.NewV7(), MerchantID: merchant, Priority: int32(i), //nolint:gosec // The API allows 50 rules.
				Currency: rule.Currency, MinAmount: rule.MinAmount, MaxAmount: rule.MaxAmount, Providers: rule.Providers,
			}); err != nil {
				return fmt.Errorf("insert routing rule: %w", err)
			}
		}
		return nil
	})
}

func (r *Router) validate(rule Rule) error {
	if len(rule.Providers) == 0 {
		return fmt.Errorf("%w: no providers", ErrInvalidRule)
	}
	for i, name := range rule.Providers {
		if !slices.Contains(r.providers, name) {
			return fmt.Errorf("%w: unknown provider %q", ErrInvalidRule, name)
		}
		if slices.Contains(rule.Providers[:i], name) {
			return fmt.Errorf("%w: provider %q is listed twice", ErrInvalidRule, name)
		}
	}
	if rule.MinAmount != nil && rule.MaxAmount != nil && *rule.MinAmount > *rule.MaxAmount {
		return fmt.Errorf("%w: min_amount is larger than max_amount", ErrInvalidRule)
	}
	return nil
}

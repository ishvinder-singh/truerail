package testkit

import (
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

// NewMerchant inserts a merchant without currencies.
func NewMerchant(t testing.TB, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	id := uuid.NewV7()
	if _, err := pool.Exec(t.Context(), `INSERT INTO merchants (id, name) VALUES ($1, 'test')`, id); err != nil {
		t.Fatal(err)
	}
	return id
}

// NewPayment inserts a payment that no code will process.
func NewPayment(t testing.TB, pool *pgxpool.Pool, merchant uuid.UUID) uuid.UUID {
	t.Helper()
	id := uuid.NewV7()
	if _, err := pool.Exec(t.Context(), `
		INSERT INTO payments (id, merchant_id, amount, currency, capture_method, payment_token, route, expires_at)
		VALUES ($1, $2, 1000, 'EUR', 'automatic', 'tok_ok', '{alpha}', now())`, id, merchant); err != nil {
		t.Fatal(err)
	}
	return id
}

// Eventually fails the test unless done returns true within a minute.
func Eventually(t testing.TB, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// RowsRead returns how many rows of table PostgreSQL reads for action. Unlike the time,
// this does not depend on the machine.
func RowsRead(t testing.TB, pool *pgxpool.Pool, table string, action func(*dbgen.Queries) error) int {
	t.Helper()
	var before, after int
	if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		const counter = "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_xact_user_tables WHERE relname = $1"
		return errors.Join(
			tx.QueryRow(t.Context(), counter, table).Scan(&before),
			action(dbgen.New(tx)),
			tx.QueryRow(t.Context(), counter, table).Scan(&after),
		)
	}); err != nil {
		t.Fatal(err)
	}
	return after - before
}

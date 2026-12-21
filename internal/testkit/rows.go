package testkit

import (
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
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

// Eventually fails the test unless done returns true within ten seconds.
func Eventually(t testing.TB, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

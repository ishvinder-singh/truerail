package app_test

import (
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestCleanup(t *testing.T) {
	pool := testkit.NewDatabase(t).App
	merchant := testkit.NewMerchant(t, pool)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO webhook_endpoints (id, merchant_id, url, secret) VALUES (uuidv7(), $1, 'https://shop.example', '')", merchant)
	exec(`INSERT INTO webhook_deliveries (endpoint_id, merchant_id, event_id, event_type, payload, status, next_attempt_at, delivered_at, created_at)
		SELECT e.id, e.merchant_id, uuidv7(), age || ' ' || status, '', status,
		       CASE WHEN status = 'pending' THEN now() END, CASE WHEN status = 'delivered' THEN now() END, now() - age::interval
		FROM webhook_endpoints e, unnest(ARRAY['29 days', '31 days']) age, unnest(ARRAY['pending', 'delivered', 'exhausted', 'cancelled']) status`)
	exec(`INSERT INTO provider_webhook_events (provider, event_id, reference, matched, received_at)
		SELECT 'alpha', age, uuidv7(), true, now() - age::interval FROM unnest(ARRAY['29 days', '31 days']) age`)
	exec(`INSERT INTO consumed_events (consumer, event_id, consumed_at)
		SELECT age, uuidv7(), now() - age::interval FROM unnest(ARRAY['29 days', '31 days']) age`)
	exec(`INSERT INTO idempotency_keys (merchant_id, key, request_hash, resource_id, locked_until, created_at)
		SELECT $1, age, sha256(''), uuidv7(), now(), now() - age::interval FROM unnest(ARRAY['6 days', '8 days']) age`, merchant)
	exec(`WITH p AS (
			INSERT INTO payments (id, merchant_id, amount, currency, capture_method, payment_token, route, expires_at)
			VALUES (uuidv7(), $1, 1, 'EUR', 'automatic', '', '{alpha}', now()) RETURNING id)
		INSERT INTO outbox_events (id, merchant_id, payment_id, type, payload, published_at)
		SELECT uuidv7(), $1, p.id, coalesce(age, 'unpublished'), '{}', now() - age::interval FROM p, unnest(ARRAY['6 days', '8 days', NULL]) age`, merchant)

	if err := app.Cleanup(t.Context(), pool); err != nil {
		t.Error(err)
	}
	for sql, want := range map[string][]string{
		// A disabled endpoint gets its pending deliveries when it is enabled again.
		"SELECT event_type FROM webhook_deliveries ORDER BY 1": {"29 days cancelled", "29 days delivered", "29 days exhausted", "29 days pending", "31 days pending"},
		"SELECT event_id FROM provider_webhook_events":         {"29 days"},
		"SELECT consumer FROM consumed_events":                 {"29 days"},
		"SELECT key FROM idempotency_keys":                     {"6 days"},
		"SELECT type FROM outbox_events ORDER BY 1":            {"6 days", "unpublished"},
	} {
		rows, err := pool.Query(t.Context(), sql)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil || !slices.Equal(got, want) {
			t.Errorf("%s = %q, %v, want %q", sql, got, err, want)
		}
	}
}

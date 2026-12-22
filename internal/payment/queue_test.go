package payment_test

import (
	"context"
	"fmt"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

// PostgreSQL learns that a queue has grown only at the next ANALYZE. Until then, a plan
// that reads the whole queue for one operation looks cheap to it.
func TestLongQueueIsNotReadWhole(t *testing.T) {
	t.Parallel()
	db := testkit.NewDatabase(t)
	testkit.NewPayment(t, db.App, testkit.NewMerchant(t, db.App))
	owner, err := pgx.Connect(t.Context(), db.OwnerURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = owner.Close(context.WithoutCancel(t.Context())) }()
	insert := `INSERT INTO provider_operations (id, payment_id, kind, provider, amount, currency, state, target_operation_id, next_run_at)
		SELECT uuidv7(), payment_id, 'capture', provider, amount, currency, 'failed', id, %s
		FROM provider_operations, generate_series(1, 20000) WHERE kind = 'authorize'`
	for _, sql := range []string{
		`INSERT INTO provider_operations (id, payment_id, kind, provider, amount, currency, state, provider_transaction_id)
			SELECT uuidv7(), id, 'authorize', 'alpha', amount, currency, 'succeeded', 'x' FROM payments`,
		fmt.Sprintf(insert, "NULL"), "ANALYZE", fmt.Sprintf(insert, "now() + interval '1 hour'"),
	} {
		if _, err := owner.Exec(t.Context(), sql); err != nil {
			t.Fatal(err)
		}
	}
	var id uuid.UUID
	if err := db.App.QueryRow(t.Context(), "SELECT id FROM provider_operations ORDER BY id DESC LIMIT 1").Scan(&id); err != nil {
		t.Fatal(err)
	}
	for name, action := range map[string]func(*dbgen.Queries) error{
		"UpdateOperation": func(q *dbgen.Queries) error {
			return q.UpdateOperation(t.Context(), dbgen.UpdateOperationParams{ID: id, State: "failed", RunInSeconds: new(60.0)})
		},
		"ScheduleFollowUp": func(q *dbgen.Queries) error {
			return q.ScheduleFollowUp(t.Context(), dbgen.ScheduleFollowUpParams{ID: id, RunInSeconds: new(60.0)})
		},
		"RunOperationNow": func(q *dbgen.Queries) error {
			return q.RunOperationNow(t.Context(), dbgen.RunOperationNowParams{ID: id, Provider: "alpha"})
		},
		"RunOperationIfNotified": func(q *dbgen.Queries) error { return q.RunOperationIfNotified(t.Context(), id) },
		"ClearNextRun":           func(q *dbgen.Queries) error { return q.ClearNextRun(t.Context(), id) },
	} {
		if n := testkit.RowsRead(t, db.App, "provider_operations", action); n > 10 {
			t.Errorf("%s read %d rows", name, n)
		}
	}
	if _, err := owner.Exec(t.Context(), "UPDATE provider_operations SET next_run_at = now() WHERE next_run_at IS NOT NULL"); err != nil {
		t.Fatal(err)
	}
	for provider, claims := range map[string]struct{ operations, maxRead int }{"alpha": {50, 1000}, "bravo": {0, 10}} {
		if n := testkit.RowsRead(t, db.App, "provider_operations", func(q *dbgen.Queries) error {
			claimed, err := q.ClaimOperations(t.Context(), dbgen.ClaimOperationsParams{Provider: provider, BatchSize: 50, LeaseSeconds: 60})
			if len(claimed) != claims.operations {
				t.Errorf("claimed %d operations of %s, want %d", len(claimed), provider, claims.operations)
			}
			return err
		}); n > claims.maxRead {
			t.Errorf("the claim for %s read %d rows", provider, n)
		}
	}
}

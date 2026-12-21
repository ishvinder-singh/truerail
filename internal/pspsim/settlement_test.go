package pspsim_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ishvinder-singh/truerail/internal/pspsim"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func TestLargeSettlementsAreSplit(t *testing.T) {
	pool := testkit.NewEmptyDatabase(t)
	simulator, err := pspsim.New(t.Context(), pool, pspsim.Config{APIKey: "x"}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(simulator.Handler())
	defer server.Close()
	// Every row appears twice, which is the largest file that is possible.
	if _, err := pool.Exec(t.Context(), `
		WITH c AS (
		    INSERT INTO charges (id, provider, reference, token, amount, currency, captured_amount)
		    SELECT gen_random_uuid(), 'alpha', gen_random_uuid(), 'tok_any_settlement_twice', 99999999, 'EUR', 99999999
		    FROM generate_series(1, 40001) RETURNING id)
		INSERT INTO operations (id, provider, kind, reference, charge_id, amount, currency)
		SELECT gen_random_uuid(), 'alpha', 'capture', gen_random_uuid(), id, 99999999, 'EUR' FROM c`); err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, want := range []int{80_000, 2, 0} {
		response, err := http.Post(server.URL+"/sim/settlements/alpha", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if rows := bytes.Count(content, []byte("\n")) - 1; rows != want {
			t.Errorf("the file has %d rows, want %d", rows, want)
		}
		if len(content) > 10<<20 {
			t.Errorf("the file has %d bytes, more than Truerail accepts", len(content))
		}
		for line := range strings.Lines(string(content)) {
			seen[line] = true
		}
	}
	if len(seen) != 40_002 {
		t.Errorf("%d different lines, want 40001 and the header", len(seen))
	}
}

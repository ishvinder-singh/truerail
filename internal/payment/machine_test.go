package payment

import (
	"flag"
	"slices"
	"testing"
	"time"
	"uuid"

	"pgregory.net/rapid"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/provider"
)

func TestTransition(t *testing.T) {
	const (
		same     = effectNone
		record   = effectRecord
		conflict = effectConflict
	)
	type expectation struct {
		state  string
		effect effect
	}
	outcomes := []provider.Outcome{provider.Approved, provider.Declined, provider.Rejected, provider.NotSent, provider.Unknown}
	// Each row lists the result for outcomes in the order above.
	table := map[provider.Kind]map[string][5]expectation{
		provider.Authorize: {
			statePending:   {{stateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateFailed, record}, {stateUnknown, record}},
			stateUnknown:   {{stateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateUnknown, record}, {stateUnknown, record}},
			stateSucceeded: {{stateSucceeded, same}, {stateSucceeded, conflict}, {stateSucceeded, conflict}, {stateSucceeded, same}, {stateSucceeded, same}},
			stateDeclined:  {{stateOrphaned, record}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}},
			stateFailed:    {{stateOrphaned, record}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}},
			stateOrphaned:  {{stateOrphaned, same}, {stateOrphaned, conflict}, {stateOrphaned, conflict}, {stateOrphaned, same}, {stateOrphaned, same}},
		},
		provider.Capture: {
			statePending:   {{stateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {statePending, record}, {stateUnknown, record}},
			stateUnknown:   {{stateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateUnknown, record}, {stateUnknown, record}},
			stateSucceeded: {{stateSucceeded, same}, {stateSucceeded, conflict}, {stateSucceeded, conflict}, {stateSucceeded, same}, {stateSucceeded, same}},
			stateDeclined:  {{stateDeclined, conflict}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}},
			stateFailed:    {{stateFailed, conflict}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}},
		},
		provider.Void: {
			statePending:   {{stateSucceeded, record}, {stateUnknown, record}, {stateUnknown, record}, {statePending, record}, {stateUnknown, record}},
			stateUnknown:   {{stateSucceeded, record}, {stateUnknown, record}, {stateUnknown, record}, {stateUnknown, record}, {stateUnknown, record}},
			stateSucceeded: {{stateSucceeded, same}, {stateSucceeded, conflict}, {stateSucceeded, conflict}, {stateSucceeded, same}, {stateSucceeded, same}},
		},
	}
	table[provider.Refund] = table[provider.Capture]

	for kind, states := range table {
		for state, row := range states {
			for i, want := range row {
				gotState, gotEffect := transition(kind, state, outcomes[i])
				if gotState != want.state || gotEffect != want.effect {
					t.Errorf("transition(%s, %s, %s) = %s, %d, want %s, %d",
						kind, state, outcomes[i], gotState, gotEffect, want.state, want.effect)
				}
			}
		}
	}
}

func authorization(name, state string) dbgen.ProviderOperation {
	return dbgen.ProviderOperation{ID: uuid.New(), Kind: string(provider.Authorize), Provider: name, State: state, Amount: 100}
}

func followUpOf(target dbgen.ProviderOperation, kind provider.Kind, state string) dbgen.ProviderOperation {
	return dbgen.ProviderOperation{
		ID: uuid.New(), Kind: string(kind), Provider: target.Provider, State: state, Amount: 100, TargetOperationID: &target.ID,
	}
}

func TestDecide(t *testing.T) {
	finalDecline := authorization("alpha", stateDeclined)
	finalDecline.DeclineIsFinal, finalDecline.DeclineCode = true, new("stolen_card")
	softDecline := authorization("alpha", stateDeclined)
	softDecline.DeclineCode = new("issuer_unavailable")
	softDeclineBravo := authorization("bravo", stateDeclined)
	softDeclineBravo.DeclineCode = new("do_not_honor")
	approved := authorization("alpha", stateSucceeded)
	orphaned := authorization("bravo", stateOrphaned)

	none := func(string) bool { return false }
	only := func(name string) func(string) bool { return func(p string) bool { return p == name } }

	tests := []struct {
		name       string
		status     string
		manual     bool
		cancel     bool
		expired    bool
		available  func(string) bool
		operations []dbgen.ProviderOperation
		wantStatus string
		wantCode   string
		// wantStarts lists "kind provider" for each new call.
		wantStarts   []string
		wantOrphaned int
	}{
		{name: "first attempt", wantStatus: StatusProcessing, wantStarts: []string{"authorize alpha"}},
		{name: "first provider down", available: only("bravo"), wantStatus: StatusProcessing, wantStarts: []string{"authorize bravo"}},
		{name: "every provider down", available: none, wantStatus: StatusFailed, wantCode: failureNoProvider},
		{name: "waits for a pending call", operations: []dbgen.ProviderOperation{authorization("alpha", statePending)}, wantStatus: StatusProcessing},
		{name: "never fails over from unknown", operations: []dbgen.ProviderOperation{authorization("alpha", stateUnknown)}, wantStatus: StatusProcessing},
		{name: "expiry does not fail an unknown", expired: true, operations: []dbgen.ProviderOperation{authorization("alpha", stateUnknown)}, wantStatus: StatusProcessing},
		{name: "cancel waits for an unknown", cancel: true, operations: []dbgen.ProviderOperation{authorization("alpha", stateUnknown)}, wantStatus: StatusProcessing},
		{name: "final decline", operations: []dbgen.ProviderOperation{finalDecline}, wantStatus: StatusFailed, wantCode: "stolen_card"},
		{name: "soft decline fails over", operations: []dbgen.ProviderOperation{softDecline}, wantStatus: StatusProcessing, wantStarts: []string{"authorize bravo"}},
		{name: "failure fails over", operations: []dbgen.ProviderOperation{authorization("alpha", stateFailed)}, wantStatus: StatusProcessing, wantStarts: []string{"authorize bravo"}},
		{name: "no failover after expiry", expired: true, operations: []dbgen.ProviderOperation{softDecline}, wantStatus: StatusFailed, wantCode: failureExpired},
		{name: "no failover after cancel", cancel: true, operations: []dbgen.ProviderOperation{softDecline}, wantStatus: StatusCancelled},
		{name: "backup down", available: only("alpha"), operations: []dbgen.ProviderOperation{softDecline}, wantStatus: StatusFailed, wantCode: "issuer_unavailable"},
		{name: "every provider declined", operations: []dbgen.ProviderOperation{softDecline, softDeclineBravo}, wantStatus: StatusFailed, wantCode: "do_not_honor"},
		{name: "every provider failed", operations: []dbgen.ProviderOperation{authorization("alpha", stateFailed), authorization("bravo", stateFailed)}, wantStatus: StatusFailed, wantCode: failureProviderError},
		{name: "approved, automatic", operations: []dbgen.ProviderOperation{approved}, wantStatus: StatusCapturePending, wantStarts: []string{"capture alpha"}},
		{name: "approved, manual", manual: true, operations: []dbgen.ProviderOperation{approved}, wantStatus: StatusAuthorized},
		{name: "approved after cancel", cancel: true, operations: []dbgen.ProviderOperation{approved}, wantStatus: StatusVoidPending, wantStarts: []string{"void alpha"}},
		{name: "capture open", status: StatusCapturePending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Capture, stateUnknown)}, wantStatus: StatusCapturePending},
		{name: "capture done", status: StatusCapturePending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Capture, stateSucceeded)}, wantStatus: StatusCaptured},
		{name: "capture rejected releases the hold", status: StatusCapturePending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Capture, stateFailed)}, wantStatus: StatusFailed, wantCode: failureCaptureRejected, wantStarts: []string{"void alpha"}, wantOrphaned: 1},
		{name: "void open", status: StatusVoidPending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Void, stateUnknown)}, wantStatus: StatusVoidPending},
		{name: "void done", status: StatusVoidPending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Void, stateSucceeded)}, wantStatus: StatusCancelled},
		{name: "orphan beside a captured payment", status: StatusCaptured, operations: []dbgen.ProviderOperation{orphaned, approved}, wantStatus: StatusCaptured, wantStarts: []string{"void bravo"}},
		{name: "orphan already being voided", status: StatusCaptured, operations: []dbgen.ProviderOperation{orphaned, followUpOf(orphaned, provider.Void, stateUnknown), approved}, wantStatus: StatusCaptured},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := dbgen.Payment{Amount: 100, CaptureMethod: CaptureAutomatic, Status: tt.status, Route: []string{"alpha", "bravo"}, CaptureAmount: new(int64(100))}
			if tt.status == "" {
				p.Status = StatusProcessing
			}
			if tt.manual {
				p.CaptureMethod = CaptureManual
			}
			if tt.cancel {
				p.CancelRequestedAt = new(time.Now())
			}
			if tt.available == nil {
				tt.available = allAvailable
			}
			d := decide(p, tt.operations, tt.expired, tt.available)
			if d.payment.Status != tt.wantStatus {
				t.Errorf("status = %s, want %s", d.payment.Status, tt.wantStatus)
			}
			code := ""
			if d.payment.FailureCode != nil {
				code = *d.payment.FailureCode
			}
			if code != tt.wantCode {
				t.Errorf("failure code = %q, want %q", code, tt.wantCode)
			}
			var starts []string
			for _, s := range d.starts {
				starts = append(starts, string(s.kind)+" "+s.provider)
			}
			if !slices.Equal(starts, tt.wantStarts) {
				t.Errorf("starts = %q, want %q", starts, tt.wantStarts)
			}
			if len(d.orphaned) != tt.wantOrphaned {
				t.Errorf("%d authorizations orphaned, want %d", len(d.orphaned), tt.wantOrphaned)
			}
		})
	}
}

// Whatever a provider answers, in whatever order, an unfinished payment always has
// exactly one open call, and a second authorization never starts beside a live one.
func TestDecideNeverStrandsAPayment(t *testing.T) {
	// The default of 100 runs misses rejected captures too often.
	if err := flag.Set("rapid.checks", "5000"); err != nil {
		t.Fatal(err)
	}
	outcomes := []provider.Outcome{provider.Approved, provider.Declined, provider.Rejected, provider.NotSent, provider.Unknown}
	rapid.Check(t, func(t *rapid.T) {
		p := dbgen.Payment{ID: uuid.New(), Amount: 100, Status: StatusProcessing, Route: []string{"alpha", "bravo"}}
		p.CaptureMethod = rapid.SampledFrom([]string{CaptureAutomatic, CaptureManual}).Draw(t, "capture method")
		var operations []dbgen.ProviderOperation

		advance := func() {
			available := map[string]bool{"alpha": rapid.Bool().Draw(t, "alpha up"), "bravo": rapid.Bool().Draw(t, "bravo up")}
			d := decide(p, operations, rapid.Bool().Draw(t, "expired"), func(name string) bool { return available[name] })
			p = d.payment
			for i := range operations {
				if slices.Contains(d.orphaned, operations[i].ID) {
					operations[i].State = stateOrphaned
				}
			}
			for _, s := range d.starts {
				operations = append(operations, dbgen.ProviderOperation{
					ID: uuid.New(), Kind: string(s.kind), Provider: s.provider, Amount: s.amount, TargetOperationID: s.target, State: statePending,
				})
			}
		}
		check := func() {
			live, open := 0, 0
			for _, op := range operations {
				if op.Kind == string(provider.Authorize) && (isUnresolved(op.State) || op.State == stateSucceeded) {
					live++
				}
				orphanVoid := op.Kind == string(provider.Void) && slices.ContainsFunc(operations, func(target dbgen.ProviderOperation) bool {
					return target.ID == *op.TargetOperationID && target.State == stateOrphaned
				})
				if isUnresolved(op.State) && !orphanVoid {
					open++
				}
				if op.State == stateOrphaned && find(operations, provider.Void, &op.ID) == nil {
					t.Fatalf("orphaned authorization at %s is not being voided", op.Provider)
				}
			}
			if live > 1 {
				t.Fatalf("%d live authorizations", live)
			}
			want := 0
			if p.Status == StatusProcessing || p.Status == StatusCapturePending || p.Status == StatusVoidPending {
				want = 1
			}
			if open != want {
				t.Fatalf("%s payment has %d open calls, want %d", p.Status, open, want)
			}
		}

		advance()
		check()
		for range rapid.IntRange(1, 20).Draw(t, "steps") {
			if p.Status == StatusProcessing && rapid.IntRange(0, 9).Draw(t, "cancel") == 0 {
				p.CancelRequestedAt = new(time.Now())
			}
			if len(operations) > 0 {
				op := &operations[rapid.IntRange(0, len(operations)-1).Draw(t, "operation")]
				state, effect := transition(provider.Kind(op.Kind), op.State, rapid.SampledFrom(outcomes).Draw(t, "outcome"))
				if effect == effectRecord {
					op.State = state
				}
			}
			advance()
			check()
		}
	})
}

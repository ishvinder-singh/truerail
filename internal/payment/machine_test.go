package payment

import (
	"encoding/json/v2"
	"flag"
	"fmt"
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
	// Each row lists the results in the order of allOutcomes.
	table := map[provider.Kind]map[string][5]expectation{
		provider.Authorize: {
			statePending:   {{StateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateFailed, record}, {stateUnknown, record}},
			stateUnknown:   {{StateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateUnknown, record}, {stateUnknown, record}},
			StateSucceeded: {{StateSucceeded, same}, {StateSucceeded, conflict}, {StateSucceeded, conflict}, {StateSucceeded, same}, {StateSucceeded, same}},
			stateDeclined:  {{stateOrphaned, record}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}},
			stateFailed:    {{stateOrphaned, record}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}},
			stateOrphaned:  {{stateOrphaned, same}, {stateOrphaned, conflict}, {stateOrphaned, conflict}, {stateOrphaned, same}, {stateOrphaned, same}},
		},
		provider.Capture: {
			statePending:   {{StateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {statePending, record}, {stateUnknown, record}},
			stateUnknown:   {{StateSucceeded, record}, {stateDeclined, record}, {stateFailed, record}, {stateUnknown, record}, {stateUnknown, record}},
			StateSucceeded: {{StateSucceeded, same}, {StateSucceeded, conflict}, {StateSucceeded, conflict}, {StateSucceeded, same}, {StateSucceeded, same}},
			stateDeclined:  {{stateDeclined, conflict}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}, {stateDeclined, same}},
			stateFailed:    {{stateFailed, conflict}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}, {stateFailed, same}},
		},
		provider.Void: {
			statePending:   {{StateSucceeded, record}, {stateUnknown, record}, {stateUnknown, record}, {statePending, record}, {stateUnknown, record}},
			stateUnknown:   {{StateSucceeded, record}, {stateUnknown, record}, {stateUnknown, record}, {stateUnknown, record}, {stateUnknown, record}},
			StateSucceeded: {{StateSucceeded, same}, {StateSucceeded, conflict}, {StateSucceeded, conflict}, {StateSucceeded, same}, {StateSucceeded, same}},
		},
	}
	table[provider.Refund] = table[provider.Capture]

	for kind, states := range table {
		for state, row := range states {
			for i, want := range row {
				gotState, gotEffect := transition(kind, state, allOutcomes[i])
				if gotState != want.state || gotEffect != want.effect {
					t.Errorf("transition(%s, %s, %s) = %s, %d, want %s, %d",
						kind, state, allOutcomes[i], gotState, gotEffect, want.state, want.effect)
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
	approved := authorization("alpha", StateSucceeded)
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
		wantOrphaned bool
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
		{name: "capture done", status: StatusCapturePending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Capture, StateSucceeded)}, wantStatus: StatusCaptured},
		{name: "capture rejected releases the hold", status: StatusCapturePending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Capture, stateFailed)}, wantStatus: StatusFailed, wantCode: failureCaptureRejected, wantStarts: []string{"void alpha"}, wantOrphaned: true},
		{name: "void open", status: StatusVoidPending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Void, stateUnknown)}, wantStatus: StatusVoidPending},
		{name: "void done", status: StatusVoidPending, operations: []dbgen.ProviderOperation{approved, followUpOf(approved, provider.Void, StateSucceeded)}, wantStatus: StatusCancelled},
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
			if orphaned := d.orphaned != nil; orphaned != tt.wantOrphaned {
				t.Errorf("authorization orphaned: %v, want %v", orphaned, tt.wantOrphaned)
			}
		})
	}
}

// simulation is a payment with the provider calls that decide started for it.
type simulation struct {
	payment    dbgen.Payment
	operations []dbgen.ProviderOperation
	history    string
}

func newSimulation(captureMethod string) simulation {
	return simulation{payment: dbgen.Payment{
		Amount: 100, Status: StatusProcessing, CaptureMethod: captureMethod, Route: []string{"alpha", "bravo"},
	}}
}

func (s simulation) advance(expired bool, available []string) simulation {
	d := decide(s.payment, s.operations, expired, func(name string) bool { return slices.Contains(available, name) })
	s.payment, s.operations = d.payment, slices.Clone(s.operations)
	for i := range s.operations {
		if d.orphaned != nil && d.orphaned.ID == s.operations[i].ID {
			s.operations[i].State = stateOrphaned
		}
	}
	for _, start := range d.starts {
		s.operations = append(s.operations, dbgen.ProviderOperation{
			// Counted IDs make equal histories lead to equal states.
			ID: uuid.UUID{byte(len(s.operations) + 1)}, Kind: string(start.kind), Provider: start.provider,
			Amount: start.amount, TargetOperationID: start.target, State: statePending,
		})
	}
	s.history += fmt.Sprintf("advance, expired %t, available %q: %s\n", expired, available, s.payment.Status)
	return s
}

func (s simulation) cancel() simulation {
	s.payment.CancelRequestedAt = new(time.Unix(0, 0))
	s.history += "cancel requested\n"
	return s
}

// answer reports whether the provider's answer changes the state.
func (s simulation) answer(i int, outcome provider.Outcome, declineIsFinal bool) (simulation, bool) {
	op := s.operations[i]
	state, effect := transition(provider.Kind(op.Kind), op.State, outcome)
	if effect != effectRecord || state == op.State {
		return s, false
	}
	op.State, op.DeclineIsFinal = state, declineIsFinal
	s.operations = slices.Clone(s.operations)
	s.operations[i] = op
	s.history += fmt.Sprintf("%s at %s: %s, final %t\n", op.Kind, op.Provider, outcome, declineIsFinal)
	return s, true
}

// check fails unless an unfinished payment has exactly one open call, no second
// authorization is live, and every orphaned authorization is being voided.
func (s simulation) check(t rapid.TB) {
	t.Helper()
	live, open := 0, 0
	for _, op := range s.operations {
		if op.Kind == string(provider.Authorize) && (IsUnresolved(op.State) || op.State == StateSucceeded) {
			live++
		}
		orphanVoid := op.Kind == string(provider.Void) && slices.ContainsFunc(s.operations, func(target dbgen.ProviderOperation) bool {
			return target.ID == *op.TargetOperationID && target.State == stateOrphaned
		})
		if IsUnresolved(op.State) && !orphanVoid {
			open++
		}
		if op.State == stateOrphaned && find(s.operations, provider.Void, &op.ID) == nil {
			t.Fatalf("orphaned authorization at %s is not being voided after:\n%s", op.Provider, s.history)
		}
	}
	if live > 1 {
		t.Fatalf("%d live authorizations after:\n%s", live, s.history)
	}
	want := 0
	if s.payment.Status == StatusProcessing || s.payment.Status == StatusCapturePending || s.payment.Status == StatusVoidPending {
		want = 1
	}
	if open != want {
		t.Fatalf("%s payment has %d open calls, want %d, after:\n%s", s.payment.Status, open, want, s.history)
	}
}

var allOutcomes = []provider.Outcome{provider.Approved, provider.Declined, provider.Rejected, provider.NotSent, provider.Unknown}

func TestDecideNeverStrandsAPayment(t *testing.T) {
	// The default of 100 runs misses rejected captures too often.
	if err := flag.Set("rapid.checks", "5000"); err != nil {
		t.Fatal(err)
	}
	rapid.Check(t, func(t *rapid.T) {
		s := newSimulation(rapid.SampledFrom([]string{CaptureAutomatic, CaptureManual}).Draw(t, "capture method"))
		advance := func() {
			var available []string
			for _, name := range s.payment.Route {
				if rapid.Bool().Draw(t, name+" up") {
					available = append(available, name)
				}
			}
			s = s.advance(rapid.Bool().Draw(t, "expired"), available)
			s.check(t)
		}
		advance()
		for range rapid.IntRange(1, 20).Draw(t, "steps") {
			if s.payment.Status == StatusProcessing && rapid.IntRange(0, 9).Draw(t, "cancel") == 0 {
				s = s.cancel()
			}
			if len(s.operations) > 0 {
				i := rapid.IntRange(0, len(s.operations)-1).Draw(t, "operation")
				s, _ = s.answer(i, rapid.SampledFrom(allOutcomes).Draw(t, "outcome"), false)
			}
			advance()
		}
	})
}

// TestEveryReachableState tries every answer, cancellation, expiry and outage of two
// providers in every state that they lead to, until no new state appears.
func TestEveryReachableState(t *testing.T) {
	checked, changed := make(stateSet), make(stateSet)
	queue := []simulation{newSimulation(CaptureAutomatic), newSimulation(CaptureManual)}
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		for _, expired := range []bool{false, true} {
			for _, available := range [][]string{nil, {"alpha"}, {"bravo"}, {"alpha", "bravo"}} {
				next := s.advance(expired, available)
				next.check(t)
				if !checked.add(t, next) {
					continue
				}
				for _, change := range everyChange(next) {
					if changed.add(t, change) {
						queue = append(queue, change)
					}
				}
			}
		}
	}
	t.Logf("%d states", len(checked))
}

type stateSet map[string]bool

// add reports whether s is new. It compares every field except the history.
func (set stateSet) add(t *testing.T, s simulation) bool {
	t.Helper()
	key, err := json.Marshal([]any{s.payment, s.operations})
	if err != nil {
		t.Fatal(err)
	}
	if set[string(key)] {
		return false
	}
	set[string(key)] = true
	return true
}

// everyChange returns s itself and s after each possible cancellation and answer.
func everyChange(s simulation) []simulation {
	changes := []simulation{s}
	if s.payment.Status == StatusProcessing && s.payment.CancelRequestedAt == nil {
		changes = append(changes, s.cancel())
	}
	for _, before := range slices.Clone(changes) {
		for i := range before.operations {
			for _, outcome := range allOutcomes {
				for _, declineIsFinal := range []bool{false, true} {
					if declineIsFinal && outcome != provider.Declined {
						continue
					}
					if after, changed := before.answer(i, outcome, declineIsFinal); changed {
						changes = append(changes, after)
					}
				}
			}
		}
	}
	return changes
}

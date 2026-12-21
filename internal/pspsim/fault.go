package pspsim

import (
	"strings"
)

type fault string

const (
	faultNone          fault = ""
	faultTimeoutDone   fault = "timeout_done"
	faultTimeoutLost   fault = "timeout_lost"
	faultErrorDone     fault = "error_done"
	faultErrorLost     fault = "error_lost"
	faultGarbledDone   fault = "garbled_done"
	faultLate          fault = "late"
	faultRejected      fault = "rejected"
	faultDeclinedSoft  fault = "declined_soft"
	faultDeclinedFinal fault = "declined_final"
)

// These apply only to settlement files.
const (
	faultMissing fault = "missing"
	faultShort   fault = "short"
	faultTwice   fault = "twice"
)

var randomFaults = []fault{
	faultTimeoutDone, faultTimeoutLost, faultErrorDone, faultErrorLost,
	faultGarbledDone, faultLate, faultRejected,
}

const anyProvider = "any"

// tokenFault reads tokens of the form tok_<provider>_<operation>_<fault>, such as
// tok_alpha_authorize_timeout_done. Every other token always succeeds.
//
// A bravo token makes alpha decline the authorization softly, so that a payment
// routed to alpha first still reaches bravo.
func tokenFault(token, provider string, kind Kind) fault {
	rest, ok := strings.CutPrefix(token, "tok_")
	if !ok {
		return faultNone
	}
	target, rest, _ := strings.Cut(rest, "_")
	operation, name, _ := strings.Cut(rest, "_")
	if target == Bravo && provider == Alpha && kind == Authorize {
		return faultDeclinedSoft
	}
	if (target != provider && target != anyProvider) || operation != string(kind) {
		return faultNone
	}
	return fault(name)
}

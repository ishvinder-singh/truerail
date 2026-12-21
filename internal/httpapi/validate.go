package httpapi

import (
	"maps"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/payment"
)

const (
	maxKeyLength       = 255
	maxReferenceLength = 255
	maxMetadataEntries = 20
	maxMetadataLength  = 500
)

var (
	tokenPattern = regexp.MustCompile(`^tok_[a-z0-9_]{1,100}$`)
	digitRuns    = regexp.MustCompile(`\d(?:[ -]?\d){12,18}`)
)

// parseIdempotencyKey accepts the quoted form from the IETF draft and a bare value.
func parseIdempotencyKey(header string) (string, error) {
	key := strings.TrimSpace(header)
	if inner, ok := strings.CutPrefix(key, `"`); ok {
		inner, closed := strings.CutSuffix(inner, `"`)
		if !closed || strings.ContainsAny(inner, `"\`) {
			return "", invalidf("Idempotency-Key is not a valid quoted string")
		}
		key = inner
	}
	if key == "" || len(key) > maxKeyLength {
		return "", invalidf("Idempotency-Key must have 1 to %d characters", maxKeyLength)
	}
	for _, c := range []byte(key) {
		if c < 0x20 || c > 0x7e {
			return "", invalidf("Idempotency-Key must contain only printable ASCII characters")
		}
	}
	return key, nil
}

func checkAmount(amount *int64) error {
	if amount == nil {
		return nil
	}
	if err := money.CheckAmount(*amount); err != nil {
		return invalidf("%s", err)
	}
	return nil
}

func validateCreate(body api.CreatePayment) (payment.CreateParams, error) {
	params := payment.CreateParams{
		Amount: body.Amount, CaptureMethod: payment.CaptureAutomatic, Token: body.PaymentToken, Reference: body.Reference,
	}
	if err := checkAmount(&body.Amount); err != nil {
		return params, err
	}
	var err error
	if params.Currency, err = money.ParseCurrency(string(body.Currency)); err != nil {
		return params, invalidf("%s", err)
	}
	if !tokenPattern.MatchString(body.PaymentToken) {
		return params, invalidf("payment_token must match %s", tokenPattern)
	}
	if body.CaptureMethod != nil {
		params.CaptureMethod = string(*body.CaptureMethod)
		if params.CaptureMethod != payment.CaptureAutomatic && params.CaptureMethod != payment.CaptureManual {
			return params, invalidf("capture_method must be automatic or manual")
		}
	}
	texts := []string{body.PaymentToken}
	if body.Reference != nil {
		if n := utf8.RuneCountInString(*body.Reference); n < 1 || n > maxReferenceLength {
			return params, invalidf("reference must have 1 to %d characters", maxReferenceLength)
		}
		texts = append(texts, *body.Reference)
	}
	if body.Metadata != nil {
		if len(*body.Metadata) > maxMetadataEntries {
			return params, invalidf("metadata may have %d entries at most", maxMetadataEntries)
		}
		for _, value := range *body.Metadata {
			if utf8.RuneCountInString(value) > maxMetadataLength {
				return params, invalidf("metadata values may have %d characters at most", maxMetadataLength)
			}
		}
		texts = slices.AppendSeq(texts, maps.Keys(*body.Metadata))
		texts = slices.AppendSeq(texts, maps.Values(*body.Metadata))
	}
	for _, text := range texts {
		if strings.ContainsRune(text, 0) {
			return params, invalidf("text must not contain null characters")
		}
		if containsCardNumber(text) {
			return params, invalidf("the request contains what looks like a card number; send only tokens")
		}
	}
	return params, nil
}

// containsCardNumber finds 13 to 19 digits that pass the Luhn check.
func containsCardNumber(text string) bool {
	return slices.ContainsFunc(digitRuns.FindAllString(text, -1), passesLuhn)
}

func passesLuhn(number string) bool {
	sum, double := 0, false
	for _, c := range slices.Backward([]byte(number)) {
		if c < '0' || c > '9' {
			continue
		}
		digit := int(c - '0')
		if double {
			if digit *= 2; digit > 9 {
				digit -= 9
			}
		}
		sum += digit
		double = !double
	}
	return sum%10 == 0
}

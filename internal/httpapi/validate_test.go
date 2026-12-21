package httpapi

import (
	"strings"
	"testing"
)

func TestParseIdempotencyKey(t *testing.T) {
	valid := map[string]string{
		"abc": "abc", `"abc"`: "abc", " abc ": "abc", `"with space"`: "with space",
		strings.Repeat("k", 255): strings.Repeat("k", 255), "order:1": "order:1",
	}
	for header, want := range valid {
		if got, err := parseIdempotencyKey(header); err != nil || got != want {
			t.Errorf("parseIdempotencyKey(%q) = %q, %v, want %q", header, got, err, want)
		}
	}
	for _, header := range []string{"", " ", `"`, `""`, `"abc`, `"a"b"`, `"a\"b"`, "a\tb", "é", strings.Repeat("k", 256)} {
		if got, err := parseIdempotencyKey(header); err == nil {
			t.Errorf("parseIdempotencyKey(%q) = %q, want an error", header, got)
		}
	}
}

func FuzzParseIdempotencyKey(f *testing.F) {
	for _, seed := range []string{"abc", `"abc"`, `"`, `""`, "\x00"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, header string) {
		key, err := parseIdempotencyKey(header)
		if err != nil {
			return
		}
		if key == "" || len(key) > maxKeyLength {
			t.Errorf("accepted %q as a key of length %d", header, len(key))
		}
		if quoted, err := parseIdempotencyKey(`"` + key + `"`); !strings.ContainsAny(key, `"\`) && (err != nil || quoted != key) {
			t.Errorf("quoted form of %q gave %q, %v", key, quoted, err)
		}
	})
}

func TestContainsCardNumber(t *testing.T) {
	for _, text := range []string{"4242424242424242", "card 4242 4242 4242 4242 ok", "4242-4242-4242-4242", "378282246310005", "tok_4242424242424242"} {
		if !containsCardNumber(text) {
			t.Errorf("%q was not recognised", text)
		}
	}
	for _, text := range []string{"", "order-12345", "4242424242424241", "2026-12-22 10:15:30", "01a29aa7-fd17-7e84-b3d0-a19e77787b1c"} {
		if containsCardNumber(text) {
			t.Errorf("%q was taken for a card number", text)
		}
	}
}

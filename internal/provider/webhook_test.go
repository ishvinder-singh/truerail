package provider_test

import (
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
)

func TestParseWebhook(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	reference := uuid.New()
	body := []byte(`{"event_id":"e1","type":"capture","reference":"` + reference.String() + `"}`)
	n, err := provider.ParseWebhook("secret", pspsim.Sign("secret", body, now), body, now)
	if err != nil || n.EventID != "e1" || n.Reference != reference {
		t.Fatalf("got %+v, %v", n, err)
	}

	signature := pspsim.Sign("secret", body, now)
	for name, tt := range map[string]struct {
		signature string
		body      string
		at        time.Time
	}{
		"other secret":       {pspsim.Sign("other", body, now), string(body), now},
		"changed body":       {signature, strings.Replace(string(body), "e1", "e2", 1), now},
		"too old":            {signature, string(body), now.Add(5*time.Minute + time.Second)},
		"from the future":    {signature, string(body), now.Add(-5*time.Minute - time.Second)},
		"changed time":       {strings.Replace(signature, "t=18", "t=19", 1), string(body), now},
		"empty":              {"", string(body), now},
		"no digest":          {"t=1800000000", string(body), now},
		"no time":            {"v1=00", string(body), now},
		"digest is not hex":  {"t=1800000000,v1=zz", string(body), now},
		"signed but no JSON": {pspsim.Sign("secret", []byte("x"), now), "x", now},
		"no event ID":        {pspsim.Sign("secret", []byte(`{"reference":"`+reference.String()+`"}`), now), `{"reference":"` + reference.String() + `"}`, now},
		"no reference":       {pspsim.Sign("secret", []byte(`{"event_id":"e1"}`), now), `{"event_id":"e1"}`, now},
	} {
		if _, err := provider.ParseWebhook("secret", tt.signature, []byte(tt.body), tt.at); !errors.Is(err, provider.ErrInvalidWebhook) {
			t.Errorf("%s: error = %v, want ErrInvalidWebhook", name, err)
		}
	}
}

func FuzzParseWebhook(f *testing.F) {
	now := time.Unix(1_800_000_000, 0)
	body := []byte(`{"event_id":"e1","reference":"01990000-0000-7000-8000-000000000001"}`)
	f.Add(pspsim.Sign("secret", body, now), body)
	f.Add("t=,v1=", []byte("{"))
	f.Fuzz(func(t *testing.T, signature string, body []byte) {
		n, err := provider.ParseWebhook("secret", signature, body, now)
		if err == nil && (n.EventID == "" || n.Reference == uuid.Nil()) {
			t.Errorf("accepted an incomplete notification: %+v", n)
		}
	})
}

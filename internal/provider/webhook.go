package provider

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"
)

const webhookTolerance = 5 * time.Minute

var ErrInvalidWebhook = errors.New("invalid provider webhook")

// Notification says that something happened to an operation, but not what. Truerail
// asks the provider for the result.
type Notification struct {
	EventID   string    `json:"event_id"`
	Reference uuid.UUID `json:"reference"`
}

// ParseWebhook checks a signature of the form t=<unix time>,v1=<hex HMAC-SHA256 of
// "time.body"> and decodes the body.
func ParseWebhook(secret, signature string, body []byte, now time.Time) (Notification, error) {
	timestamp, digest, _ := strings.Cut(signature, ",")
	timestamp, hasTime := strings.CutPrefix(timestamp, "t=")
	digest, hasDigest := strings.CutPrefix(digest, "v1=")
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if !hasTime || !hasDigest || err != nil {
		return Notification{}, fmt.Errorf("%w: malformed signature", ErrInvalidWebhook)
	}
	got, err := hex.DecodeString(digest)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	if err != nil || !hmac.Equal(got, mac.Sum(nil)) {
		return Notification{}, fmt.Errorf("%w: wrong signature", ErrInvalidWebhook)
	}
	if now.Sub(time.Unix(seconds, 0)).Abs() > webhookTolerance {
		return Notification{}, fmt.Errorf("%w: timestamp is too old or in the future", ErrInvalidWebhook)
	}
	var n Notification
	if err := json.Unmarshal(body, &n); err != nil || n.EventID == "" || n.Reference == uuid.Nil() {
		return Notification{}, fmt.Errorf("%w: malformed body", ErrInvalidWebhook)
	}
	return n, nil
}

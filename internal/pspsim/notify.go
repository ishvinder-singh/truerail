package pspsim

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
	"uuid"
)

const (
	notifyAttempts = 5
	notifyTimeout  = 5 * time.Second
	notifyBackoff  = 500 * time.Millisecond
)

// notify tells the caller that an operation changed. Like real providers, it repeats
// a notification until it is accepted, then gives up.
func (s *Server) notify(ctx context.Context, r request) {
	if s.config.WebhookURL == "" {
		return
	}
	body, err := json.Marshal(map[string]any{
		"event_id": uuid.NewV7(), "type": string(r.Kind), "reference": r.Reference,
	}, json.Deterministic(true))
	if err != nil {
		s.log.Error("encode notification", "error", err)
		return
	}
	for attempt := range notifyAttempts {
		if attempt > 0 {
			time.Sleep(notifyBackoff << attempt)
		}
		if err = s.sendNotification(ctx, r.Provider, body); err == nil {
			return
		}
	}
	s.log.Warn("notification not accepted", "reference", r.Reference, "error", err)
}

func (s *Server) sendNotification(ctx context.Context, provider string, body []byte) error {
	ctx, cancel := context.WithTimeout(ctx, notifyTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, s.config.WebhookURL+"/"+provider, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build notification: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Provider-Signature", Sign(s.config.WebhookSecret, body, time.Now()))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return fmt.Errorf("send notification: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, response.Body)
	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("receiver returned HTTP %d", response.StatusCode)
	}
	return nil
}

// Sign returns the Provider-Signature header for body.
func Sign(secret string, body []byte, at time.Time) string {
	timestamp := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp + "."))
	mac.Write(body)
	return "t=" + timestamp + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

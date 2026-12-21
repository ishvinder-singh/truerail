package httpapi

import (
	"fmt"
	"io"
	"net/http"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/api"
	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

const (
	defaultReportDays = 30
	maxReportDays     = 366
)

type webhookEndpoint struct {
	ID        uuid.UUID `json:"id"`
	URL       string    `json:"url"`
	Enabled   bool      `json:"enabled"`
	CreatedAt time.Time `json:"created_at"`
	Secret    string    `json:"secret,omitempty"`
}

func newWebhookEndpoint(e dbgen.WebhookEndpoint, secret string) webhookEndpoint {
	return webhookEndpoint{ID: e.ID, URL: e.Url, Enabled: e.Enabled, CreatedAt: e.CreatedAt.UTC(), Secret: secret}
}

func (s *Server) CreateWebhookEndpoint(w http.ResponseWriter, r *http.Request) {
	var body api.CreateWebhookEndpoint
	if err := decode(r, &body, false); err != nil {
		s.fail(w, r, err)
		return
	}
	endpoint, err := s.Webhooks.Create(r.Context(), merchantID(r), body.Url)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusCreated, newWebhookEndpoint(endpoint.WebhookEndpoint, endpoint.SigningSecret))
}

func (s *Server) ListWebhookEndpoints(w http.ResponseWriter, r *http.Request) {
	endpoints, err := s.Webhooks.List(r.Context(), merchantID(r))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var out struct {
		Data []webhookEndpoint `json:"data"`
	}
	for _, e := range endpoints {
		out.Data = append(out.Data, newWebhookEndpoint(e, ""))
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) UpdateWebhookEndpoint(w http.ResponseWriter, r *http.Request, id api.ID) {
	var body api.UpdateWebhookEndpoint
	if err := decode(r, &body, false); err != nil {
		s.fail(w, r, err)
		return
	}
	endpoint, err := s.Webhooks.Update(r.Context(), merchantID(r), id, body.Url, body.Enabled)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, newWebhookEndpoint(endpoint, ""))
}

func (s *Server) DeleteWebhookEndpoint(w http.ResponseWriter, r *http.Request, id api.ID) {
	if err := s.Webhooks.Delete(r.Context(), merchantID(r), id); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) RotateWebhookSecret(w http.ResponseWriter, r *http.Request, id api.ID) {
	endpoint, err := s.Webhooks.RotateSecret(r.Context(), merchantID(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusOK, newWebhookEndpoint(endpoint.WebhookEndpoint, endpoint.SigningSecret))
}

type webhookDelivery struct {
	ID             uuid.UUID  `json:"id"`
	EndpointID     uuid.UUID  `json:"endpoint_id"`
	EventID        uuid.UUID  `json:"event_id"`
	EventType      string     `json:"event_type"`
	Status         string     `json:"status"`
	Attempts       int32      `json:"attempts"`
	NextAttemptAt  *time.Time `json:"next_attempt_at"`
	LastStatusCode *int32     `json:"last_status_code"`
	LastError      *string    `json:"last_error"`
	CreatedAt      time.Time  `json:"created_at"`
	DeliveredAt    *time.Time `json:"delivered_at"`
}

func newWebhookDelivery(d dbgen.WebhookDelivery) webhookDelivery {
	return webhookDelivery{
		ID: d.ID, EndpointID: d.EndpointID, EventID: d.EventID, EventType: d.EventType, Status: d.Status, Attempts: d.Attempts,
		NextAttemptAt: inUTC(d.NextAttemptAt), LastStatusCode: d.LastStatusCode, LastError: d.LastError,
		CreatedAt: d.CreatedAt.UTC(), DeliveredAt: inUTC(d.DeliveredAt),
	}
}

func inUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(t.UTC())
}

func (s *Server) ListWebhookDeliveries(w http.ResponseWriter, r *http.Request, params api.ListWebhookDeliveriesParams) {
	limit, err := pageSize(params.Limit)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	rows, err := s.Webhooks.Deliveries(r.Context(), merchantID(r), params.StartingAfter, limit+1)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var out list[webhookDelivery]
	rows, out.HasMore = page(rows, int(limit))
	for _, d := range rows {
		out.Data = append(out.Data, newWebhookDelivery(d))
	}
	s.write(w, r, http.StatusOK, out)
}

func (s *Server) ReplayWebhookDelivery(w http.ResponseWriter, r *http.Request, id api.ID) {
	delivery, err := s.Webhooks.Replay(r.Context(), merchantID(r), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.write(w, r, http.StatusAccepted, newWebhookDelivery(delivery))
}

func (s *Server) ReceiveProviderWebhook(w http.ResponseWriter, r *http.Request, name string, params api.ReceiveProviderWebhookParams) {
	secret, known := s.ProviderSecrets[name]
	if !known {
		s.fail(w, r, webhook.ErrNotFound)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		s.fail(w, r, fmt.Errorf("read request: %w", err))
		return
	}
	notification, err := provider.ParseWebhook(secret, params.ProviderSignature, body, time.Now())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if err := s.Payments.Notify(r.Context(), name, notification); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type dailyTotals struct {
	Day            string `json:"day"`
	Currency       string `json:"currency"`
	CapturedCount  int64  `json:"captured_count"`
	CapturedAmount int64  `json:"captured_amount"`
	FeeAmount      int64  `json:"fee_amount"`
	RefundedCount  int64  `json:"refunded_count"`
	RefundedAmount int64  `json:"refunded_amount"`
	FailedCount    int64  `json:"failed_count"`
}

func (s *Server) GetDailyReport(w http.ResponseWriter, r *http.Request, params api.GetDailyReportParams) {
	to := time.Now().UTC().Truncate(24 * time.Hour)
	if params.To != nil {
		to = params.To.Time
	}
	from := to.AddDate(0, 0, -defaultReportDays)
	if params.From != nil {
		from = params.From.Time
	}
	if from.After(to) || !from.AddDate(0, 0, maxReportDays).After(to) {
		s.fail(w, r, invalidf("from must not be after to, and the range may have %d days at most", maxReportDays))
		return
	}
	rows, err := dbgen.New(s.Pool).ListDailyStats(r.Context(), dbgen.ListDailyStatsParams{
		MerchantID: merchantID(r), FromDay: from, ToDay: to,
	})
	if err != nil {
		s.fail(w, r, fmt.Errorf("list daily stats: %w", err))
		return
	}
	var out struct {
		Data []dailyTotals `json:"data"`
	}
	for _, d := range rows {
		out.Data = append(out.Data, dailyTotals{
			Day: d.Day.Format(time.DateOnly), Currency: d.Currency,
			CapturedCount: d.CapturedCount, CapturedAmount: d.CapturedAmount, FeeAmount: d.FeeAmount,
			RefundedCount: d.RefundedCount, RefundedAmount: d.RefundedAmount, FailedCount: d.FailedCount,
		})
	}
	s.write(w, r, http.StatusOK, out)
}

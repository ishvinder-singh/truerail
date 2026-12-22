package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/telemetry"
)

const (
	ConsumerName = "webhooks"

	statusPending   = "pending"
	statusDelivered = "delivered"
	statusExhausted = "exhausted"

	// Workers is how many deliveries to send at once.
	Workers      = 500
	maxEndpoints = 10
	// claimLease must exceed requestTimeout. After it, a lost delivery is tried again.
	claimLease       = 30 * time.Second
	maxResponseBytes = 64 << 10
)

var (
	ErrNotFound         = errors.New("not found")
	ErrTooManyEndpoints = fmt.Errorf("a merchant may have %d webhook endpoints at most", maxEndpoints)
)

type Config struct {
	// AllowPrivate permits http and private addresses, for local development.
	AllowPrivate bool
	// EndpointLimit is how many deliveries one endpoint gets at once. All maxEndpoints of
	// a merchant together must stay below Workers, so that they cannot block others.
	EndpointLimit int32
	// RetryDelays are the waits between attempts. There is one more attempt than delays.
	RetryDelays []time.Duration
	// SecretOverlap is how long the old secret still signs after a rotation.
	SecretOverlap time.Duration
}

func DefaultConfig() Config {
	return Config{
		EndpointLimit: 40,
		RetryDelays: []time.Duration{
			5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute,
			time.Hour, 3 * time.Hour, 8 * time.Hour,
		},
		SecretOverlap: 24 * time.Hour,
	}
}

type Service struct {
	pool   *pgxpool.Pool
	cipher *Cipher
	client *http.Client
	config Config
	log    *slog.Logger

	mu sync.Mutex
	// inProgress counts the requests per endpoint. A replayed delivery can have several.
	inProgress map[uuid.UUID]int
}

func NewService(pool *pgxpool.Pool, cipher *Cipher, config Config, log *slog.Logger) *Service {
	return &Service{
		pool: pool, cipher: cipher, client: newHTTPClient(config.AllowPrivate), config: config, log: log,
		inProgress: map[uuid.UUID]int{},
	}
}

// NewEndpoint is an endpoint together with its secret, which is shown only once.
type NewEndpoint struct {
	dbgen.WebhookEndpoint
	SigningSecret string
}

func (s *Service) Create(ctx context.Context, merchant uuid.UUID, url string) (NewEndpoint, error) {
	if err := checkURL(url, s.config.AllowPrivate); err != nil {
		return NewEndpoint{}, err
	}
	id, secret := uuid.NewV7(), newSecret()
	var endpoint dbgen.WebhookEndpoint
	err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		// Parallel requests must not both count the same free place.
		if _, err := q.LockMerchant(ctx, merchant); err != nil {
			return fmt.Errorf("lock merchant: %w", err)
		}
		existing, err := q.ListWebhookEndpoints(ctx, merchant)
		if err != nil {
			return fmt.Errorf("list webhook endpoints: %w", err)
		}
		if len(existing) >= maxEndpoints {
			return ErrTooManyEndpoints
		}
		if endpoint, err = q.InsertWebhookEndpoint(ctx, dbgen.InsertWebhookEndpointParams{
			ID: id, MerchantID: merchant, Url: url, Secret: s.cipher.seal(id, secret),
		}); err != nil {
			return fmt.Errorf("insert webhook endpoint: %w", err)
		}
		return nil
	})
	return NewEndpoint{WebhookEndpoint: endpoint, SigningSecret: formatSecret(secret)}, err
}

func (s *Service) List(ctx context.Context, merchant uuid.UUID) ([]dbgen.WebhookEndpoint, error) {
	endpoints, err := dbgen.New(s.pool).ListWebhookEndpoints(ctx, merchant)
	if err != nil {
		return nil, fmt.Errorf("list webhook endpoints: %w", err)
	}
	return endpoints, nil
}

func (s *Service) Update(ctx context.Context, merchant, id uuid.UUID, url *string, enabled *bool) (dbgen.WebhookEndpoint, error) {
	if url != nil {
		if err := checkURL(*url, s.config.AllowPrivate); err != nil {
			return dbgen.WebhookEndpoint{}, err
		}
	}
	endpoint, err := dbgen.New(s.pool).UpdateWebhookEndpoint(ctx, dbgen.UpdateWebhookEndpointParams{
		ID: id, MerchantID: merchant, Url: url, Enabled: enabled,
	})
	return endpoint, notFound(err, "update webhook endpoint")
}

func (s *Service) Delete(ctx context.Context, merchant, id uuid.UUID) error {
	return postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		deleted, err := q.DeleteWebhookEndpoint(ctx, dbgen.DeleteWebhookEndpointParams{ID: id, MerchantID: merchant})
		if err != nil {
			return fmt.Errorf("delete webhook endpoint: %w", err)
		}
		if deleted == 0 {
			return ErrNotFound
		}
		if err := q.CancelWebhookDeliveries(ctx, id); err != nil {
			return fmt.Errorf("cancel webhook deliveries: %w", err)
		}
		return nil
	})
}

func (s *Service) RotateSecret(ctx context.Context, merchant, id uuid.UUID) (NewEndpoint, error) {
	secret := newSecret()
	endpoint, err := dbgen.New(s.pool).RotateWebhookSecret(ctx, dbgen.RotateWebhookSecretParams{
		ID: id, MerchantID: merchant, Secret: s.cipher.seal(id, secret), OverlapSeconds: s.config.SecretOverlap.Seconds(),
	})
	return NewEndpoint{WebhookEndpoint: endpoint, SigningSecret: formatSecret(secret)}, notFound(err, "rotate webhook secret")
}

func (s *Service) Deliveries(ctx context.Context, merchant uuid.UUID, before *uuid.UUID, limit int32) ([]dbgen.WebhookDelivery, error) {
	deliveries, err := dbgen.New(s.pool).ListWebhookDeliveries(ctx, dbgen.ListWebhookDeliveriesParams{
		MerchantID: merchant, Before: before, PageSize: limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}
	return deliveries, nil
}

// Replay sends a delivery again, whatever its status.
func (s *Service) Replay(ctx context.Context, merchant, id uuid.UUID) (dbgen.WebhookDelivery, error) {
	delivery, err := dbgen.New(s.pool).ReplayWebhookDelivery(ctx, dbgen.ReplayWebhookDeliveryParams{ID: id, MerchantID: merchant})
	return delivery, notFound(err, "replay webhook delivery")
}

func notFound(err error, action string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	return nil
}

// FanOut creates one delivery for each of the merchant's enabled endpoints.
func (s *Service) FanOut(ctx context.Context, tx pgx.Tx, e events.Event) error {
	if err := dbgen.New(tx).InsertWebhookDeliveries(ctx, dbgen.InsertWebhookDeliveriesParams{
		MerchantID: e.MerchantID, EventID: e.ID, EventType: e.Type, Payload: e.Payload,
	}); err != nil {
		return fmt.Errorf("insert webhook deliveries: %w", err)
	}
	return nil
}

// ClaimDue claims up to limit deliveries that are due. Each job sends one of them and
// must start at once, because the claim expires.
func (s *Service) ClaimDue(ctx context.Context, limit int32) ([]func(), error) {
	claimed, err := dbgen.New(s.pool).ClaimWebhookDeliveries(ctx, dbgen.ClaimWebhookDeliveriesParams{
		BatchSize: limit, LeaseSeconds: claimLease.Seconds(), EndpointLimit: s.config.EndpointLimit, InProgress: s.busyEndpoints(),
	})
	if err != nil {
		return nil, fmt.Errorf("claim webhook deliveries: %w", err)
	}
	jobs := make([]func(), 0, len(claimed))
	for _, delivery := range claimed {
		s.countRequest(delivery.EndpointID, 1)
		jobs = append(jobs, func() {
			defer s.countRequest(delivery.EndpointID, -1)
			// Finish and record a request that has started, even during shutdown.
			if err := s.deliver(context.WithoutCancel(ctx), delivery); err != nil {
				s.log.ErrorContext(ctx, "webhook delivery failed", "delivery", delivery.ID, "error", err)
			}
		})
	}
	return jobs, nil
}

// busyEndpoints returns one endpoint ID per request in progress.
func (s *Service) busyEndpoints() []uuid.UUID {
	s.mu.Lock()
	defer s.mu.Unlock()
	var busy []uuid.UUID
	for endpoint, requests := range s.inProgress {
		busy = append(busy, slices.Repeat([]uuid.UUID{endpoint}, requests)...)
	}
	return busy
}

func (s *Service) countRequest(endpoint uuid.UUID, change int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inProgress[endpoint] += change
	if s.inProgress[endpoint] == 0 {
		delete(s.inProgress, endpoint)
	}
}

func (s *Service) deliver(ctx context.Context, d dbgen.ClaimWebhookDeliveriesRow) error {
	record := dbgen.RecordWebhookAttemptParams{ID: d.ID, Attempts: d.Attempts, Status: statusDelivered}
	status, sendErr := s.send(ctx, d)
	if status != 0 {
		record.LastStatusCode = new(int32(status)) //nolint:gosec // HTTP status codes fit in int32.
	}
	if sendErr != nil {
		record.LastError = new(sendErr.Error())
		record.Status = statusExhausted
		if retry := int(d.Attempts) - 1; retry < len(s.config.RetryDelays) {
			record.Status = statusPending
			record.RetryInSeconds = s.config.RetryDelays[retry].Seconds()
		}
	}
	telemetry.WebhookAttempts.WithLabelValues(record.Status).Inc()
	if err := dbgen.New(s.pool).RecordWebhookAttempt(ctx, record); err != nil {
		return fmt.Errorf("record webhook attempt: %w", err)
	}
	return nil
}

func (s *Service) send(ctx context.Context, d dbgen.ClaimWebhookDeliveriesRow) (int, error) {
	secret, err := s.cipher.open(d.EndpointID, d.Secret)
	if err != nil {
		return 0, err
	}
	secrets := [][]byte{secret}
	if d.PreviousSecret != nil {
		previous, err := s.cipher.open(d.EndpointID, d.PreviousSecret)
		if err != nil {
			return 0, err
		}
		secrets = append(secrets, previous)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.Url, bytes.NewReader(d.Payload))
	if err != nil {
		return 0, fmt.Errorf("build webhook request: %w", err)
	}
	id, now := d.EventID.String(), time.Now()
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("User-Agent", "Truerail-Webhooks/1.0")
	request.Header.Set("Webhook-Id", id)
	request.Header.Set("Webhook-Timestamp", strconv.FormatInt(now.Unix(), 10))
	request.Header.Set("Webhook-Signature", sign(id, now, d.Payload, secrets...))
	response, err := s.client.Do(request)
	if errors.Is(err, errPrivateAddress) {
		return 0, errPrivateAddress
	}
	if err != nil {
		return 0, fmt.Errorf("call webhook endpoint: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes))
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return response.StatusCode, fmt.Errorf("endpoint returned HTTP %d", response.StatusCode)
	}
	return response.StatusCode, nil
}

// Package app holds the setup that the binaries share.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/health"
	"github.com/ishvinder-singh/truerail/internal/payment"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/recon"
	"github.com/ishvinder-singh/truerail/internal/routing"
	"github.com/ishvinder-singh/truerail/internal/webhook"
)

const (
	redisTimeout    = 100 * time.Millisecond
	shutdownTimeout = 25 * time.Second
)

// Main runs a service until it fails or the process receives a stop signal.
func Main(run func(ctx context.Context, log *slog.Logger) error) {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, log)
	stop()
	if err != nil {
		log.Error("stopped", "error", err)
		os.Exit(1)
	}
}

// Serve handles requests until ctx ends, then lets running requests finish.
func Serve(ctx context.Context, server *http.Server, log *slog.Logger) error {
	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()
	log.InfoContext(ctx, "listening", "address", server.Addr)
	select {
	case err := <-failed:
		return fmt.Errorf("listen on %s: %w", server.Addr, err)
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		return fmt.Errorf("shut down: %w", err)
	}
	return nil
}

// Core is what both the API and the worker need to move payments forward.
type Core struct {
	Pool     *pgxpool.Pool
	Redis    *redis.Client
	Router   *routing.Router
	Payments *payment.Service
	Webhooks *webhook.Service
	Recon    *recon.Service
}

func (c *Core) Close() error {
	c.Pool.Close()
	return c.Redis.Close()
}

// NewRedis returns a client that fails fast, since every use of Redis has a fallback.
func NewRedis(address string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr: address, DialTimeout: redisTimeout, ReadTimeout: redisTimeout, WriteTimeout: redisTimeout,
		MaxRetries: -1, DialerRetries: 1,
	})
}

func NewCore(ctx context.Context, log *slog.Logger) (*Core, error) {
	var env config.Reader
	settings := payment.DefaultConfig()
	databaseURL := env.Required("DATABASE_URL")
	redisAddress := env.Required("REDIS_ADDRESS")
	alpha := provider.Config{BaseURL: env.Required("ALPHA_URL"), APIKey: env.Required("ALPHA_API_KEY")}
	bravo := provider.Config{BaseURL: env.Required("BRAVO_URL"), APIKey: env.Required("BRAVO_API_KEY")}
	settings.SendTimeout = env.Duration("PROVIDER_TIMEOUT", settings.SendTimeout)
	settings.StaleAfter = env.Duration("STALE_AFTER", settings.StaleAfter)
	settings.InlineBudget = env.Duration("INLINE_BUDGET", settings.InlineBudget)
	settings.PaymentTTL = env.Duration("PAYMENT_TTL", settings.PaymentTTL)
	settings.AuthorizationTTL = env.Duration("AUTHORIZATION_TTL", settings.AuthorizationTTL)
	window := env.Duration("BRAVO_ACCEPTANCE_WINDOW", time.Minute)
	encryptionKey := env.Required("WEBHOOK_ENCRYPTION_KEY")
	webhooks := webhook.DefaultConfig()
	webhooks.AllowPrivate = env.Bool("WEBHOOK_ALLOW_PRIVATE")
	if settings.StaleAfter <= settings.SendTimeout {
		return nil, errors.New("STALE_AFTER must be longer than PROVIDER_TIMEOUT")
	}
	missingAfter := env.Duration("SETTLEMENT_MISSING_AFTER", 48*time.Hour)
	if err := env.Err(); err != nil {
		return nil, err
	}
	cipher, err := webhook.NewCipher(encryptionKey)
	if err != nil {
		return nil, fmt.Errorf("WEBHOOK_ENCRYPTION_KEY: %w", err)
	}

	pool, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	client := NewRedis(redisAddress)
	alpha.Timeout, bravo.Timeout = settings.SendTimeout, settings.SendTimeout
	providers := []provider.Provider{provider.NewAlpha(alpha), provider.NewBravo(bravo, window)}
	names := make([]string, 0, len(providers))
	for _, p := range providers {
		names = append(names, p.Name())
	}
	router := routing.NewRouter(pool, names)
	tracker := health.NewTracker(client, names, health.DefaultConfig(), log)
	payments := payment.NewService(pool, providers, router, tracker, settings, log)
	return &Core{
		Pool: pool, Redis: client, Router: router, Payments: payments,
		Recon:    recon.NewService(pool, payments, names, missingAfter, log),
		Webhooks: webhook.NewService(pool, cipher, webhooks, log),
	}, nil
}

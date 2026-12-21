// Command api serves the Truerail HTTP API.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/httpapi"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/provider"
	"github.com/ishvinder-singh/truerail/internal/ratelimit"
)

func main() { app.Main("api", run) }

func run(ctx context.Context, log *slog.Logger) (err error) {
	var env config.Reader
	address := env.String("LISTEN_ADDRESS", ":8080")
	opsAddress := env.String("OPS_ADDRESS", ":9100")
	rate := env.Int("RATE_LIMIT_PER_SECOND", 100)
	burst := env.Int("RATE_LIMIT_BURST", 200)
	secrets := map[string]string{
		provider.AlphaName: env.Required("ALPHA_WEBHOOK_SECRET"),
		provider.BravoName: env.Required("BRAVO_WEBHOOK_SECRET"),
	}
	if err := env.Err(); err != nil {
		return err
	}
	core, err := app.NewCore(ctx, log)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := core.Close(); err == nil {
			err = closeErr
		}
	}()
	api := &httpapi.Server{
		Pool: core.Pool, Payments: core.Payments, Merchants: merchant.NewService(core.Pool), Router: core.Router,
		Limiter: ratelimit.NewLimiter(core.Redis, float64(rate), burst), Webhooks: core.Webhooks, Recon: core.Recon,
		ProviderSecrets: secrets, Log: log,
	}
	server := &http.Server{
		Addr:              address,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		// Longer than a payment's inline budget plus two provider timeouts, and
		// shorter than the idempotency lease.
		WriteTimeout: 28 * time.Second,
		IdleTimeout:  2 * time.Minute,
	}
	return app.RunAll(ctx,
		func(ctx context.Context) error { return app.Serve(ctx, server, log) },
		func(ctx context.Context) error { return app.ServeOps(ctx, opsAddress, log) },
	)
}

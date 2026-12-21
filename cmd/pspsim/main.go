// Command pspsim serves the simulated payment providers.
package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/postgres"
	"github.com/ishvinder-singh/truerail/internal/pspsim"
)

func main() { app.Main("pspsim", run) }

func run(ctx context.Context, log *slog.Logger) error {
	var env config.Reader
	address := env.String("LISTEN_ADDRESS", ":9090")
	databaseURL := env.Required("DATABASE_URL")
	settings := pspsim.Config{
		APIKey:    env.Required("API_KEY"),
		HangFor:   env.Duration("HANG_FOR", 20*time.Second),
		LateDelay: env.Duration("LATE_DELAY", 90*time.Second),

		WebhookURL:    env.String("WEBHOOK_URL", ""),
		WebhookSecret: env.String("WEBHOOK_SECRET", ""),
	}
	if err := env.Err(); err != nil {
		return err
	}
	pool, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	simulator, err := pspsim.New(ctx, pool, settings, log)
	if err != nil {
		return err
	}
	return app.Serve(ctx, &http.Server{
		Addr: address, Handler: otelhttp.NewHandler(simulator.Handler(), "provider"), ReadHeaderTimeout: 5 * time.Second,
	}, log)
}

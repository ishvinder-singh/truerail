// Command truerailctl runs database migrations and creates keys.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
)

const usage = `usage: truerailctl <command>

  migrate               apply migrations and set the service role's password
  topics                create the Kafka topics
  replay-dead-letters   send failed events back to every consumer
  admin-key             create an admin API key and print it
  health <url>          fail unless the URL answers with a 2xx status
  seed                  create demo merchants with fixed keys, for development only`

func main() { app.Main("truerailctl", run) }

func run(ctx context.Context, log *slog.Logger) error {
	if len(os.Args) == 3 && os.Args[1] == "health" {
		return checkHealth(ctx, os.Args[2])
	}
	if len(os.Args) != 2 {
		return errors.New(usage)
	}
	var env config.Reader
	switch os.Args[1] {
	case "topics", "replay-dead-letters":
		brokers := env.Required("KAFKA_BROKERS")
		if err := env.Err(); err != nil {
			return err
		}
		return runKafka(ctx, events.NewBus(strings.Split(brokers, ","), events.Topic), log)
	}
	databaseURL := env.Required("DATABASE_URL")
	switch os.Args[1] {
	case "migrate":
		password := env.Required("APP_DB_PASSWORD")
		if err := env.Err(); err != nil {
			return err
		}
		if err := postgres.Migrate(ctx, databaseURL); err != nil {
			return err
		}
		return postgres.EnableAppRole(ctx, databaseURL, password)
	case "admin-key", "seed":
	default:
		return errors.New(usage)
	}
	if err := env.Err(); err != nil {
		return err
	}
	pool, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	merchants := merchant.NewService(pool)
	if os.Args[1] == "admin-key" {
		key, err := merchants.CreateKey(ctx, nil, "created by truerailctl")
		if err != nil {
			return err
		}
		_, err = fmt.Println(key.Secret)
		return err
	}
	return seed(ctx, merchants, log)
}

// checkHealth is for container health checks, since the image has no shell.
func checkHealth(ctx context.Context, url string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) //nolint:gosec // The operator chooses the URL.
	if err != nil {
		return fmt.Errorf("build health request: %w", err)
	}
	response, err := http.DefaultClient.Do(request) //nolint:gosec // The operator chooses the URL.
	if err != nil {
		return fmt.Errorf("check health: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("check health: HTTP %d", response.StatusCode)
	}
	return nil
}

func runKafka(ctx context.Context, bus *events.Bus, log *slog.Logger) error {
	if os.Args[1] == "topics" {
		return bus.CreateTopics(ctx)
	}
	n, err := bus.ReplayDeadLetters(ctx)
	log.InfoContext(ctx, "replayed dead letters", "count", n)
	return err
}

// These keys are public. Never seed a database that others can reach.
var demo = []struct {
	name     string
	merchant uuid.UUID
	key      string
}{
	{"admin", uuid.Nil(), "tr_00000000000000000000000000000001_demo-admin"},
	{"Blue Bottle Books", uuid.MustParse("01990000-0000-7000-8000-000000000001"), "tr_00000000000000000000000000000002_demo-books"},
	{"Kyoto Ceramics", uuid.MustParse("01990000-0000-7000-8000-000000000002"), "tr_00000000000000000000000000000003_demo-ceramics"},
}

func seed(ctx context.Context, merchants *merchant.Service, log *slog.Logger) error {
	if _, err := merchants.Authenticate(ctx, demo[0].key); err == nil {
		log.InfoContext(ctx, "already seeded")
		return nil
	}
	for _, d := range demo {
		var id *uuid.UUID
		if d.merchant != uuid.Nil() {
			id = &d.merchant
			if _, err := merchants.Create(ctx, d.merchant, d.name, []merchant.Currency{
				{Currency: money.EUR, Fees: money.FeeSchedule{BasisPoints: 270, Fixed: 30}, NegativeBalanceLimit: 100_000},
				{Currency: money.USD, Fees: money.FeeSchedule{BasisPoints: 290, Fixed: 30}, NegativeBalanceLimit: 100_000},
				{Currency: money.JPY, Fees: money.FeeSchedule{BasisPoints: 360, Fixed: 0}, NegativeBalanceLimit: 100_000},
			}); err != nil {
				return err
			}
		}
		if _, err := merchants.ImportKey(ctx, d.key, id, "demo"); err != nil {
			return err
		}
		log.InfoContext(ctx, "seeded", "name", d.name, "key", d.key)
	}
	return nil
}

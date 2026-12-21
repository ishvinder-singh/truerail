// Command truerailctl runs migrations, creates keys and checks the ledger.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/config"
	"github.com/ishvinder-singh/truerail/internal/events"
	"github.com/ishvinder-singh/truerail/internal/ledger"
	"github.com/ishvinder-singh/truerail/internal/merchant"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
)

const usage = `usage: truerailctl <command>

  migrate                   apply migrations and set the service role's password
  topics                    create the Kafka topics
  replay-dead-letters       send failed events back to every consumer
  admin-key                 create an admin API key and print it
  check-ledger [database]   fail if the ledger does not balance
  health <url>              fail unless the URL answers with a 2xx status
  seed                      create demo merchants with fixed keys, for development only`

func main() { app.Main("truerailctl", run) }

func run(ctx context.Context, log *slog.Logger) error {
	command, argument := "", ""
	switch len(os.Args) {
	case 2:
		command = os.Args[1]
	case 3:
		command, argument = os.Args[1], os.Args[2]
	}
	if (command == "health") != (argument != "") && command != "check-ledger" {
		return errors.New(usage)
	}
	switch command {
	case "health":
		return checkHealth(ctx, argument)
	case "topics", "replay-dead-letters":
		return runKafka(ctx, command, log)
	case "migrate":
		return migrate(ctx)
	case "admin-key":
		return withPool(ctx, "", func(pool *pgxpool.Pool) error {
			key, err := merchant.NewService(pool).CreateKey(ctx, nil, "created by truerailctl")
			if err != nil {
				return err
			}
			_, err = fmt.Println(key.Secret)
			return err
		})
	case "check-ledger":
		return withPool(ctx, argument, func(pool *pgxpool.Pool) error { return checkLedger(ctx, pool, log) })
	case "seed":
		return withPool(ctx, "", func(pool *pgxpool.Pool) error { return seed(ctx, merchant.NewService(pool), log) })
	}
	return errors.New(usage)
}

func migrate(ctx context.Context) error {
	var env config.Reader
	databaseURL, password := env.Required("DATABASE_URL"), env.Required("APP_DB_PASSWORD")
	if err := env.Err(); err != nil {
		return err
	}
	if err := postgres.Migrate(ctx, databaseURL); err != nil {
		return err
	}
	return postgres.EnableAppRole(ctx, databaseURL, password)
}

// withPool connects to the configured server. A database name replaces the one in
// DATABASE_URL.
func withPool(ctx context.Context, database string, fn func(*pgxpool.Pool) error) error {
	var env config.Reader
	databaseURL := env.Required("DATABASE_URL")
	if err := env.Err(); err != nil {
		return err
	}
	if database != "" {
		u, err := url.Parse(databaseURL)
		if err != nil {
			return errors.New("DATABASE_URL is not a URL")
		}
		u.Path = "/" + database
		databaseURL = u.String()
	}
	pool, err := postgres.Open(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	return fn(pool)
}

func checkLedger(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	report, err := ledger.CheckIntegrity(ctx, pool)
	if err != nil {
		return err
	}
	if !report.OK() {
		return fmt.Errorf("the ledger does not balance: %+v", report)
	}
	var transactions int64
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM ledger_transactions").Scan(&transactions); err != nil {
		return fmt.Errorf("count ledger transactions: %w", err)
	}
	log.InfoContext(ctx, "the ledger balances", "database", pool.Config().ConnConfig.Database, "transactions", transactions)
	return nil
}

// checkHealth is for container health checks, since the image has no shell.
func checkHealth(ctx context.Context, address string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil) //nolint:gosec // The operator chooses the URL.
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

func runKafka(ctx context.Context, command string, log *slog.Logger) error {
	var env config.Reader
	brokers := env.Required("KAFKA_BROKERS")
	if err := env.Err(); err != nil {
		return err
	}
	bus := events.NewBus(strings.Split(brokers, ","), events.Topic)
	if command == "topics" {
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

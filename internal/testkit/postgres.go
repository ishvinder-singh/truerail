// Package testkit starts the real dependencies that integration tests use.
package testkit

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/ishvinder-singh/truerail/internal/postgres"
)

const (
	postgresImage = "postgres:18-alpine"
	templateDB    = "truerail_template"
	appPassword   = "app"
)

// The container is shared by the tests of one package. Testcontainers removes it
// after the test process exits.
var startPostgres = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := tcpostgres.Run(ctx, postgresImage,
		tcpostgres.WithDatabase(templateDB),
		tcpostgres.WithUsername("owner"),
		tcpostgres.WithPassword("owner"),
		tcpostgres.BasicWaitStrategies(),
		testcontainers.WithCmdArgs("-c", "fsync=off", "-c", "full_page_writes=off", "-c", "max_connections=300"),
	)
	if err != nil {
		return "", fmt.Errorf("start postgres: %w", err)
	}
	ownerURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return "", fmt.Errorf("read postgres address: %w", err)
	}
	if err := postgres.Migrate(ctx, ownerURL); err != nil {
		return "", err
	}
	return ownerURL, postgres.EnableAppRole(ctx, ownerURL, appPassword)
})

type Database struct {
	// App connects with the restricted role that the services use.
	App      *pgxpool.Pool
	AppURL   string
	OwnerURL string
	// Faults applies to App.
	Faults *Faults
}

// NewDatabase gives the test its own migrated database.
func NewDatabase(t testing.TB) Database {
	t.Helper()
	templateURL, err := startPostgres()
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	adminURL := withDatabase(t, templateURL, "postgres", nil)
	if err := execOnce(t.Context(), adminURL, "CREATE DATABASE "+name+" TEMPLATE "+templateDB); err != nil {
		t.Fatal(err)
	}
	appURL := withDatabase(t, templateURL, name, url.UserPassword("truerail_app", appPassword))
	config, err := pgxpool.ParseConfig(appURL)
	if err != nil {
		t.Fatal(err)
	}
	faults := &Faults{}
	config.ConnConfig.Tracer = faults
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return Database{App: pool, AppURL: appURL, OwnerURL: withDatabase(t, templateURL, name, nil), Faults: faults}
}

// StartOutage closes every connection and refuses new ones until end is called.
func (d Database) StartOutage(t testing.TB) (end func()) {
	t.Helper()
	name := d.App.Config().ConnConfig.Database
	adminURL := withDatabase(t, d.OwnerURL, "postgres", nil)
	allow := func(allowed bool) {
		if err := execOnce(context.WithoutCancel(t.Context()), adminURL, fmt.Sprintf("ALTER DATABASE %s ALLOW_CONNECTIONS %t", name, allowed)); err != nil {
			t.Fatal(err)
		}
	}
	allow(false)
	if err := execOnce(t.Context(), adminURL, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '"+name+"'"); err != nil {
		t.Fatal(err)
	}
	return func() { allow(true) }
}

// NewEmptyDatabase returns an owner connection to a database without tables.
func NewEmptyDatabase(t testing.TB) *pgxpool.Pool {
	t.Helper()
	templateURL, err := startPostgres()
	if err != nil {
		t.Fatal(err)
	}
	name := "empty_" + strings.ReplaceAll(uuid.New().String(), "-", "")
	if err := execOnce(t.Context(), withDatabase(t, templateURL, "postgres", nil), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	pool, err := postgres.Open(t.Context(), withDatabase(t, templateURL, name, nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func withDatabase(t testing.TB, rawURL, name string, user *url.Userinfo) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	if user != nil {
		u.User = user
	}
	return u.String()
}

func execOnce(ctx context.Context, url, sql string) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	if _, err := conn.Exec(ctx, sql); err != nil {
		return fmt.Errorf("exec %q: %w", sql, err)
	}
	return nil
}

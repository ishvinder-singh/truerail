package app_test

import (
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/app"
	"github.com/ishvinder-singh/truerail/internal/testkit"
)

func setCoreEnv(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"DATABASE_URL":           testkit.NewDatabase(t).AppURL,
		"REDIS_ADDRESS":          testkit.NewRedis(t).Options().Addr,
		"ALPHA_URL":              "http://127.0.0.1:1",
		"ALPHA_API_KEY":          "x",
		"BRAVO_URL":              "http://127.0.0.1:1",
		"BRAVO_API_KEY":          "x",
		"WEBHOOK_ENCRYPTION_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)),
	} {
		t.Setenv(name, value)
	}
}

func TestNewCore(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	setCoreEnv(t)
	core, err := app.NewCore(t.Context(), log)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.Payments.Get(t.Context(), uuid.New(), uuid.New()); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("error = %v, want not found", err)
	}
	if levels, err := core.Health.Levels(t.Context()); err != nil || levels["alpha"] != 1 || levels["bravo"] != 1 {
		t.Errorf("providers = %v, %v, want both available", levels, err)
	}
	if err := core.Close(); err != nil {
		t.Error(err)
	}

	for name, value := range map[string]string{
		"DATABASE_URL": "", "PROVIDER_TIMEOUT": "soon", "WEBHOOK_ENCRYPTION_KEY": "short", "WEBHOOK_ALLOW_PRIVATE": "maybe",
		"STALE_AFTER": "24s", // Three times the default PROVIDER_TIMEOUT.
	} {
		t.Run("invalid "+name, func(t *testing.T) {
			t.Setenv(name, value)
			if core, err := app.NewCore(t.Context(), log); err == nil {
				_ = core.Close()
				t.Errorf("%s=%q was accepted", name, value)
			}
		})
	}
	t.Run("unreachable database", func(t *testing.T) {
		t.Setenv("DATABASE_URL", "postgres://x:x@127.0.0.1:1/x")
		if _, err := app.NewCore(t.Context(), log); err == nil {
			t.Error("the service starts without a database")
		}
	})
}

func TestServeOps(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	log := slog.New(slog.DiscardHandler)
	if err := app.ServeOps(t.Context(), address, log); err == nil {
		t.Error("a used port was accepted")
	}
	_ = listener.Close()

	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	served := make(chan error, 1)
	go func() { served <- app.ServeOps(ctx, address, log) }()
	var body string
	testkit.Eventually(t, "the metrics are served", func() bool {
		response, err := http.Get("http://" + address + "/metrics")
		if err != nil {
			return false
		}
		defer func() { _ = response.Body.Close() }()
		content, err := io.ReadAll(response.Body)
		body = string(content)
		return err == nil && response.StatusCode == http.StatusOK
	})
	if !strings.Contains(body, "go_goroutines") {
		t.Errorf("metrics = %.200s", body)
	}
	stop()
	if err := <-served; err != nil {
		t.Error(err)
	}
}

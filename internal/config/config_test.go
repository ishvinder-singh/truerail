package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/ishvinder-singh/truerail/internal/config"
)

func TestReader(t *testing.T) {
	for name, value := range map[string]string{
		"T_TEXT": "x", "T_DURATION": "1500ms", "T_INT": "42", "T_BOOL": "true",
	} {
		t.Setenv(name, value)
	}
	var env config.Reader
	if got := env.Required("T_TEXT") + env.String("T_TEXT", "y") + env.String("T_ABSENT", "y"); got != "xxy" {
		t.Errorf("text = %q, want xxy", got)
	}
	if a, b := env.Duration("T_DURATION", 0), env.Duration("T_ABSENT", time.Second); a != 1500*time.Millisecond || b != time.Second {
		t.Errorf("durations = %s and %s", a, b)
	}
	if a, b := env.Int("T_INT", 0), env.Int("T_ABSENT", 7); a != 42 || b != 7 {
		t.Errorf("integers = %d and %d", a, b)
	}
	if !env.Bool("T_BOOL") || env.Bool("T_ABSENT") {
		t.Error("booleans are wrong")
	}
	if err := env.Err(); err != nil {
		t.Errorf("error = %v for valid values", err)
	}
}

func TestReaderReportsEveryProblem(t *testing.T) {
	for _, name := range []string{"T_DURATION", "T_INT", "T_BOOL"} {
		t.Setenv(name, "wrong")
	}
	var env config.Reader
	env.Required("T_ABSENT")
	env.Duration("T_DURATION", 0)
	env.Int("T_INT", 0)
	env.Bool("T_BOOL")
	err := env.Err()
	if err == nil {
		t.Fatal("invalid values were accepted")
	}
	for _, name := range []string{"T_ABSENT", "T_DURATION", "T_INT", "T_BOOL"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error %q does not name %s", err, name)
		}
	}
}

// Package config reads settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

// Reader collects every problem, so that one start shows all of them.
type Reader struct{ errs []error }

func (r *Reader) Err() error { return errors.Join(r.errs...) }

func (r *Reader) Required(name string) string {
	value := os.Getenv(name)
	if value == "" {
		r.errs = append(r.errs, fmt.Errorf("%s is not set", name))
	}
	return value
}

func (r *Reader) String(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func (r *Reader) Duration(name string, fallback time.Duration) time.Duration {
	return parse(r, name, fallback, func(value string) (time.Duration, error) {
		d, err := time.ParseDuration(value)
		if err == nil && d <= 0 {
			err = errors.New("must be positive")
		}
		return d, err
	})
}

func (r *Reader) Int(name string, fallback int) int {
	return parse(r, name, fallback, func(value string) (int, error) {
		n, err := strconv.Atoi(value)
		if err == nil && n <= 0 {
			err = errors.New("must be positive")
		}
		return n, err
	})
}

func (r *Reader) Bool(name string) bool { return parse(r, name, false, strconv.ParseBool) }

func parse[T any](r *Reader, name string, fallback T, fn func(string) (T, error)) T {
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	parsed, err := fn(value)
	if err != nil {
		r.errs = append(r.errs, fmt.Errorf("%s: %w", name, err))
		return fallback
	}
	return parsed
}

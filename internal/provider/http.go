package provider

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const maxResponseBytes = 64 << 10

var errUnreadableResponse = errors.New("unreadable provider response")

type Config struct {
	BaseURL string
	APIKey  string
	Timeout time.Duration
}

type client struct {
	config Config
	http   *http.Client
}

func newClient(config Config) client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = 64
	return client{config: config, http: &http.Client{
		Transport:     otelhttp.NewTransport(transport),
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

type response struct {
	status int
	body   []byte
}

func (r response) decode(target any) error {
	if err := json.Unmarshal(r.body, target); err != nil {
		return fmt.Errorf("%w: %w", errUnreadableResponse, err)
	}
	return nil
}

// do reports connected=false only if no connection was made, which proves that the
// provider never saw the request.
func (c client) do(ctx context.Context, method, path string, body any, header http.Header) (_ response, connected bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.config.Timeout)
	defer cancel()

	var gotConn atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) },
	})
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return response{}, false, fmt.Errorf("encode provider request: %w", err)
		}
		payload = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.config.BaseURL+path, payload)
	if err != nil {
		return response{}, false, fmt.Errorf("build provider request: %w", err)
	}
	if header != nil {
		request.Header = header
	}
	request.Header.Set("Authorization", "Bearer "+c.config.APIKey)
	request.Header.Set("Content-Type", "application/json")

	reply, err := c.http.Do(request)
	if err != nil {
		return response{}, gotConn.Load(), fmt.Errorf("call provider: %w", err)
	}
	defer func() { _ = reply.Body.Close() }()
	content, err := io.ReadAll(io.LimitReader(reply.Body, maxResponseBytes))
	if err != nil {
		return response{}, true, fmt.Errorf("read provider response: %w", err)
	}
	return response{status: reply.StatusCode, body: content}, true, nil
}

// execute sends an operation and lets parse read a 200 response.
func (c client) execute(ctx context.Context, path string, body any, header http.Header, parse func(response) (Result, error)) Result {
	reply, connected, err := c.do(ctx, http.MethodPost, path, body, header)
	switch {
	case err != nil && !connected:
		return Result{Outcome: NotSent, Detail: err.Error()}
	case err != nil:
		return Result{Outcome: Unknown, Detail: err.Error()}
	case reply.status == http.StatusOK:
		result, err := parse(reply)
		if err != nil {
			return Result{Outcome: Unknown, Detail: err.Error()}
		}
		return result
	}
	return Result{Outcome: classifyStatus(reply.status), Detail: fmt.Sprintf("provider returned HTTP %d", reply.status)}
}

func classifyStatus(status int) Outcome {
	switch {
	case status == http.StatusTooManyRequests:
		return NotSent
	case status == http.StatusRequestTimeout, status == http.StatusConflict, status == http.StatusTooEarly:
		return Unknown
	case status >= 400 && status < 500:
		return Rejected
	}
	return Unknown
}

func unexpectedStatus(status int) error {
	return fmt.Errorf("provider returned HTTP %d", status)
}

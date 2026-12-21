// Package idempotency makes repeated requests with one key act once.
package idempotency

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
)

// Lease must exceed the longest time a request handler can run.
const Lease = 30 * time.Second

var (
	ErrInProgress = errors.New("a request with this idempotency key is still running")
	ErrMismatch   = errors.New("idempotency key was used for a different request")
)

type Request struct {
	MerchantID uuid.UUID
	Key        string
	Hash       [sha256.Size]byte
}

// NewRequest hashes the parts that identify a request. Each part is prefixed with
// its length, so that moving a byte between parts changes the hash.
func NewRequest(merchant uuid.UUID, key, method, path string, body []byte) Request {
	h := sha256.New()
	for _, part := range [][]byte{[]byte(method), []byte(path), body} {
		h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(part))))
		h.Write(part)
	}
	return Request{MerchantID: merchant, Key: key, Hash: [sha256.Size]byte(h.Sum(nil))}
}

// Duplicate reports that the key's first request already took effect. Body is nil
// if that request ended without storing a response.
type Duplicate struct {
	ResourceID uuid.UUID
	Status     int
	Body       []byte
}

func (*Duplicate) Error() string { return "duplicate request" }

// Begin claims the key inside the transaction that creates the resource. A
// concurrent request with the same key waits here until that transaction ends.
func Begin(ctx context.Context, conn dbgen.DBTX, r Request, resourceID uuid.UUID) error {
	q := dbgen.New(conn)
	inserted, err := q.InsertIdempotencyKey(ctx, dbgen.InsertIdempotencyKeyParams{
		MerchantID:   r.MerchantID,
		Key:          r.Key,
		RequestHash:  r.Hash[:],
		ResourceID:   resourceID,
		LeaseSeconds: Lease.Seconds(),
	})
	if err != nil {
		return fmt.Errorf("claim idempotency key: %w", err)
	}
	if inserted == 1 {
		return nil
	}
	row, err := q.GetIdempotencyKey(ctx, dbgen.GetIdempotencyKeyParams{MerchantID: r.MerchantID, Key: r.Key})
	if err != nil {
		return fmt.Errorf("read idempotency key: %w", err)
	}
	stored := row.IdempotencyKey
	switch {
	case subtle.ConstantTimeCompare(stored.RequestHash, r.Hash[:]) != 1:
		return ErrMismatch
	case stored.ResponseStatus != nil:
		return &Duplicate{ResourceID: stored.ResourceID, Status: int(*stored.ResponseStatus), Body: stored.ResponseBody}
	case row.Locked:
		return ErrInProgress
	}
	return &Duplicate{ResourceID: stored.ResourceID}
}

// Complete stores the response that later requests with the key receive.
func Complete(ctx context.Context, conn dbgen.DBTX, r Request, status int, body []byte) error {
	err := dbgen.New(conn).CompleteIdempotencyKey(ctx, dbgen.CompleteIdempotencyKeyParams{
		MerchantID:     r.MerchantID,
		Key:            r.Key,
		ResponseStatus: new(int32(status)), //nolint:gosec // HTTP status codes fit in int32.
		ResponseBody:   body,
	})
	if err != nil {
		return fmt.Errorf("store idempotent response: %w", err)
	}
	return nil
}

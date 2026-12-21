// Package merchant manages merchants and the API keys that identify them.
package merchant

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ishvinder-singh/truerail/internal/dbgen"
	"github.com/ishvinder-singh/truerail/internal/money"
	"github.com/ishvinder-singh/truerail/internal/postgres"
)

const (
	RoleMerchant = "merchant"
	RoleAdmin    = "admin"

	keyPrefix   = "tr"
	secretBytes = 32
)

var (
	ErrNotFound     = errors.New("not found")
	ErrUnauthorized = errors.New("invalid API key")
	ErrSuspended    = errors.New("merchant is suspended")
)

type Identity struct {
	KeyID      uuid.UUID
	Role       string
	MerchantID uuid.UUID
}

type Service struct{ pool *pgxpool.Pool }

func NewService(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

// Authenticate reads the key from the database on every call, so that revoking a
// key takes effect at once.
func (s *Service) Authenticate(ctx context.Context, key string) (Identity, error) {
	id, secret, err := parseKey(key)
	if err != nil {
		return Identity{}, err
	}
	row, err := dbgen.New(s.pool).GetActiveAPIKey(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Identity{}, ErrUnauthorized
	}
	if err != nil {
		return Identity{}, fmt.Errorf("read api key: %w", err)
	}
	if subtle.ConstantTimeCompare(row.SecretHash, hashSecret(secret)) != 1 {
		return Identity{}, ErrUnauthorized
	}
	if row.Suspended {
		return Identity{}, ErrSuspended
	}
	identity := Identity{KeyID: row.ID, Role: row.Role}
	if row.MerchantID != nil {
		identity.MerchantID = *row.MerchantID
	}
	return identity, nil
}

// A key is tr_<id>_<secret>. The secret has 256 random bits, so one round of
// SHA-256 is enough to store it safely.
func formatKey(id uuid.UUID, secret string) string {
	return keyPrefix + "_" + hex.EncodeToString(id[:]) + "_" + secret
}

func parseKey(key string) (uuid.UUID, string, error) {
	prefix, rest, _ := strings.Cut(key, "_")
	id, secret, ok := strings.Cut(rest, "_")
	raw, err := hex.DecodeString(id)
	if prefix != keyPrefix || !ok || err != nil || len(raw) != len(uuid.UUID{}) {
		return uuid.UUID{}, "", ErrUnauthorized
	}
	return uuid.UUID(raw), secret, nil
}

func hashSecret(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

type NewKey struct {
	dbgen.ApiKey
	Secret string
}

// CreateKey creates an admin key if merchant is nil.
func (s *Service) CreateKey(ctx context.Context, merchant *uuid.UUID, label string) (NewKey, error) {
	random := make([]byte, secretBytes)
	_, _ = rand.Read(random) // Never fails, per its documentation.
	return s.createKey(ctx, uuid.New(), base64.RawURLEncoding.EncodeToString(random), merchant, label)
}

// ImportKey stores a key whose text is already known, such as a development key.
func (s *Service) ImportKey(ctx context.Context, key string, merchant *uuid.UUID, label string) (NewKey, error) {
	id, secret, err := parseKey(key)
	if err != nil {
		return NewKey{}, err
	}
	return s.createKey(ctx, id, secret, merchant, label)
}

func (s *Service) createKey(ctx context.Context, id uuid.UUID, secret string, merchant *uuid.UUID, label string) (NewKey, error) {
	role := RoleAdmin
	if merchant != nil {
		role = RoleMerchant
	}
	row, err := dbgen.New(s.pool).InsertAPIKey(ctx, dbgen.InsertAPIKeyParams{
		ID: id, Role: role, MerchantID: merchant, SecretHash: hashSecret(secret), Label: label,
	})
	if postgres.IsForeignKeyViolation(err) {
		return NewKey{}, ErrNotFound
	}
	if err != nil {
		return NewKey{}, fmt.Errorf("insert api key: %w", err)
	}
	return NewKey{ApiKey: row, Secret: formatKey(id, secret)}, nil
}

func (s *Service) RevokeKey(ctx context.Context, id uuid.UUID) error {
	revoked, err := dbgen.New(s.pool).RevokeAPIKey(ctx, id)
	if err != nil {
		return fmt.Errorf("revoke api key: %w", err)
	}
	if revoked == 0 {
		return ErrNotFound
	}
	return nil
}

type Currency struct {
	Currency             money.Currency
	Fees                 money.FeeSchedule
	NegativeBalanceLimit int64
}

type Merchant struct {
	dbgen.Merchant
	Currencies []Currency
}

func (s *Service) Create(ctx context.Context, id uuid.UUID, name string, currencies []Currency) (Merchant, error) {
	m := Merchant{Currencies: currencies}
	err := postgres.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := dbgen.New(tx)
		var err error
		if m.Merchant, err = q.InsertMerchant(ctx, dbgen.InsertMerchantParams{ID: id, Name: name}); err != nil {
			return fmt.Errorf("insert merchant: %w", err)
		}
		for _, c := range currencies {
			if err := q.InsertMerchantCurrency(ctx, dbgen.InsertMerchantCurrencyParams{
				MerchantID: id, Currency: string(c.Currency), FeeBps: c.Fees.BasisPoints,
				FeeFixed: c.Fees.Fixed, NegativeBalanceLimit: c.NegativeBalanceLimit,
			}); err != nil {
				return fmt.Errorf("insert merchant currency: %w", err)
			}
		}
		return nil
	})
	return m, err
}

func (s *Service) List(ctx context.Context) ([]Merchant, error) {
	q := dbgen.New(s.pool)
	rows, err := q.ListMerchants(ctx)
	if err != nil {
		return nil, fmt.Errorf("list merchants: %w", err)
	}
	currencies, err := q.ListMerchantCurrencies(ctx)
	if err != nil {
		return nil, fmt.Errorf("list merchant currencies: %w", err)
	}
	byMerchant := make(map[uuid.UUID][]Currency)
	for _, c := range currencies {
		byMerchant[c.MerchantID] = append(byMerchant[c.MerchantID], Currency{
			Currency:             money.Currency(c.Currency),
			Fees:                 money.FeeSchedule{BasisPoints: c.FeeBps, Fixed: c.FeeFixed},
			NegativeBalanceLimit: c.NegativeBalanceLimit,
		})
	}
	merchants := make([]Merchant, 0, len(rows))
	for _, row := range rows {
		merchants = append(merchants, Merchant{Merchant: row, Currencies: byMerchant[row.ID]})
	}
	return merchants, nil
}

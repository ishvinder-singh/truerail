// Package webhook tells merchants about events by calling their URLs.
package webhook

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"
)

const (
	secretPrefix = "whsec_"
	secretBytes  = 32
)

// Cipher encrypts signing secrets for storage. Each ciphertext is bound to its
// endpoint, so copying one to another row makes it unreadable.
type Cipher struct{ aead cipher.AEAD }

// NewCipher needs a base64-encoded key of 32 bytes.
func NewCipher(encodedKey string) (*Cipher, error) {
	key, err := base64.StdEncoding.DecodeString(encodedKey)
	if err != nil {
		return nil, fmt.Errorf("decode encryption key: %w", err)
	}
	if len(key) != 32 {
		return nil, errors.New("the encryption key must have 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("create cipher: %w", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("create cipher: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

func (c *Cipher) seal(endpoint uuid.UUID, secret []byte) []byte {
	return c.aead.Seal(nil, nil, secret, endpoint[:]) //nolint:gosec // This AEAD generates the nonce itself.
}

func (c *Cipher) open(endpoint uuid.UUID, sealed []byte) ([]byte, error) {
	secret, err := c.aead.Open(nil, nil, sealed, endpoint[:])
	if err != nil {
		return nil, fmt.Errorf("decrypt webhook secret: %w", err)
	}
	return secret, nil
}

func newSecret() []byte {
	secret := make([]byte, secretBytes)
	_, _ = rand.Read(secret) // Never fails, per its documentation.
	return secret
}

func formatSecret(secret []byte) string {
	return secretPrefix + base64.StdEncoding.EncodeToString(secret)
}

// sign returns the webhook-signature header from the Standard Webhooks
// specification, with one signature per secret.
func sign(id string, at time.Time, body []byte, secrets ...[]byte) string {
	signatures := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		mac := hmac.New(sha256.New, secret)
		mac.Write([]byte(id + "." + strconv.FormatInt(at.Unix(), 10) + "."))
		mac.Write(body)
		signatures = append(signatures, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return strings.Join(signatures, " ")
}

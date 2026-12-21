package webhook

import (
	"bytes"
	"encoding/base64"
	"errors"
	"net/netip"
	"strings"
	"testing"
	"time"
	"uuid"
)

// The values come from the Standard Webhooks reference libraries.
func TestSignMatchesStandardWebhooks(t *testing.T) {
	secret, err := base64.StdEncoding.DecodeString("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	if err != nil {
		t.Fatal(err)
	}
	got := sign("msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`), secret)
	if want := "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="; got != want {
		t.Errorf("signature = %s, want %s", got, want)
	}
}

func testCipher(t *testing.T, fill byte) *Cipher {
	t.Helper()
	c, err := NewCipher(base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{fill}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCipher(t *testing.T) {
	c := testCipher(t, 1)
	endpoint, secret := uuid.New(), newSecret()
	sealed := c.seal(endpoint, secret)
	if bytes.Contains(sealed, secret) || bytes.Equal(sealed, c.seal(endpoint, secret)) {
		t.Error("the ciphertext shows the secret or repeats")
	}
	if got, err := c.open(endpoint, sealed); err != nil || !bytes.Equal(got, secret) {
		t.Errorf("open = %x, %v, want %x", got, err, secret)
	}
	if _, err := c.open(uuid.New(), sealed); err == nil {
		t.Error("the ciphertext opens for another endpoint")
	}
	if _, err := testCipher(t, 2).open(endpoint, sealed); err == nil {
		t.Error("the ciphertext opens with another key")
	}
	sealed[len(sealed)-1] ^= 1
	if _, err := c.open(endpoint, sealed); err == nil {
		t.Error("a changed ciphertext opens")
	}
	for _, key := range []string{"", "not base64!", base64.StdEncoding.EncodeToString(make([]byte, 16))} {
		if _, err := NewCipher(key); err == nil {
			t.Errorf("key %q was accepted", key)
		}
	}
}

func TestIsPublic(t *testing.T) {
	for _, address := range []string{"8.8.8.8", "1.1.1.1", "2606:4700:4700::1111", "::ffff:8.8.8.8"} {
		if !isPublic(netip.MustParseAddr(address)) {
			t.Errorf("%s is blocked", address)
		}
	}
	for _, address := range []string{
		"127.0.0.1", "127.9.9.9", "10.0.0.1", "172.16.0.1", "192.168.1.1", "169.254.169.254", "100.64.0.1", "0.0.0.0", "0.1.2.3",
		"192.0.0.1", "198.18.0.1", "224.0.0.1", "240.0.0.1", "255.255.255.255",
		"::", "::1", "fe80::1", "fe80::1%eth0", "fc00::1", "fd12::1", "ff02::1", "::ffff:127.0.0.1", "::ffff:10.0.0.1",
		"64:ff9b::7f00:1", "2002:7f00:1::", "2001::1",
	} {
		if isPublic(netip.MustParseAddr(address)) {
			t.Errorf("%s is allowed", address)
		}
	}
}

func TestCheckURL(t *testing.T) {
	for _, url := range []string{"https://shop.example/hooks", "https://shop.example:8443/a?b=c", "https://8.8.8.8/"} {
		if err := checkURL(url, false); err != nil {
			t.Errorf("%s: %v", url, err)
		}
	}
	for _, url := range []string{
		"", "shop.example", "/hooks", "http://shop.example", "ftp://shop.example", "https://", "https://user:pass@shop.example",
		"https://127.0.0.1", "https://[::1]/", "https://169.254.169.254/latest/meta-data", "https://a\x00b", "javascript:alert(1)",
		"https://shop.example/" + strings.Repeat("x", maxURLLength),
	} {
		if err := checkURL(url, false); !errors.Is(err, ErrInvalidURL) {
			t.Errorf("%q: error = %v, want ErrInvalidURL", url, err)
		}
	}
	if err := checkURL("http://127.0.0.1:9000/hooks", true); err != nil {
		t.Errorf("development URL: %v", err)
	}
	if err := checkURL("ftp://127.0.0.1", true); err == nil {
		t.Error("ftp is accepted in development")
	}
}

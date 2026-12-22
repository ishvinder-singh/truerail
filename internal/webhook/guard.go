package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"syscall"
	"time"
)

const (
	requestTimeout = 5 * time.Second
	maxURLLength   = 2000
)

var (
	ErrInvalidURL     = errors.New("invalid webhook URL")
	errPrivateAddress = errors.New("webhook address is not public")
)

// blockedPrefixes are special ranges that the netip methods do not cover.
var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	// These IPv6 ranges can carry a private IPv4 address.
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2002::/16"),
}

func isPublic(address netip.Addr) bool {
	address = address.Unmap()
	return address.IsGlobalUnicast() && !address.IsPrivate() &&
		!slices.ContainsFunc(blockedPrefixes, func(p netip.Prefix) bool { return p.Contains(address) })
}

// newHTTPClient checks each address after DNS resolution, when the connection is
// made. A host name that changes its address between two lookups gains nothing.
func newHTTPClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{Timeout: requestTimeout}
	if !allowPrivate {
		dialer.ControlContext = func(_ context.Context, _, address string, _ syscall.RawConn) error {
			parsed, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("parse webhook address: %w", err)
			}
			if !isPublic(parsed.Addr()) {
				return errPrivateAddress
			}
			return nil
		}
	}
	return &http.Client{
		Timeout:       requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		// Without Proxy, environment settings cannot route around the address check.
		Transport: &http.Transport{
			DialContext: dialer.DialContext, TLSHandshakeTimeout: requestTimeout,
			// The worker sends this many requests at once, possibly all to one merchant.
			MaxIdleConnsPerHost: 50, IdleConnTimeout: 30 * time.Second, ForceAttemptHTTP2: true,
		},
	}
}

func checkURL(raw string, allowPrivate bool) error {
	u, err := url.Parse(raw)
	switch {
	case err != nil || len(raw) > maxURLLength || u.Hostname() == "":
		return fmt.Errorf("%w: it must be absolute and have %d characters at most", ErrInvalidURL, maxURLLength)
	case u.User != nil:
		return fmt.Errorf("%w: it must not contain a user name or password", ErrInvalidURL)
	case u.Scheme != "https" && (u.Scheme != "http" || !allowPrivate):
		return fmt.Errorf("%w: it must use https", ErrInvalidURL)
	}
	if address, err := netip.ParseAddr(u.Hostname()); err == nil && !allowPrivate && !isPublic(address) {
		return fmt.Errorf("%w: the address is not public", ErrInvalidURL)
	}
	return nil
}

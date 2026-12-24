package sink

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"
)

func allowLoopbackFromEnv() bool {
	v := strings.TrimSpace(os.Getenv("IOT_ALLOW_LOOPBACK_SINKS"))
	return strings.EqualFold(v, "true") || v == "1" || strings.EqualFold(v, "yes")
}

// NewSafeDialer builds a *net.Dialer with SSRF dial-time IP protections via safeDialControl.
func NewSafeDialer(timeout time.Duration, allowLoopback bool) *net.Dialer {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
		Control:   safeDialControl(allowLoopback),
	}
}

func safeDialContext(timeout time.Duration) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return NewSafeDialer(timeout, allowLoopbackFromEnv()).DialContext(ctx, network, addr)
	}
}

// NewSafeHTTPClient builds an *http.Client with SSRF protections:
// - Blocks link-local/cloud metadata (169.254.0.0/16, fe80::/10), multicast, and unspecified IPs.
// - Blocks loopback (127.0.0.0/8, ::1) unless allowLoopback is true.
// - Allows RFC1918 LAN and Docker bridge networks (10/8, 172.16/12, 192.168/16).
// - Disables blind HTTP redirects (returns 3xx response directly) and bypasses env proxy vars.
func NewSafeHTTPClient(timeout time.Duration, allowLoopback bool) *http.Client {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	dialTimeout := timeout
	if dialTimeout > 10*time.Second {
		dialTimeout = 10 * time.Second
	}
	dialer := NewSafeDialer(dialTimeout, allowLoopback)
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// ValidateTargetHost validates a raw host, host:port, or URL against SSRF IP policies.
// RFC1918 private LAN / Docker bridge addresses are permitted; link-local metadata,
// multicast, unspecified, and (unless allowLoopback is true) loopback addresses are rejected.
func ValidateTargetHost(ctx context.Context, rawHost string, allowLoopback bool) error {
	host, err := extractHostFromTarget(rawHost)
	if err != nil {
		return err
	}
	if !allowLoopback && isLoopbackHostname(host) {
		return fmt.Errorf("target host %q resolves to blocked loopback address", host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return validateNetIP(addr, allowLoopback)
	}

	if ctx == nil {
		ctx = context.Background()
	}
	rctx, cancel := withDefaultTimeout(ctx, 4*time.Second)
	defer cancel()

	ips, err := net.DefaultResolver.LookupNetIP(rctx, "ip", host)
	if err != nil {
		return fmt.Errorf("resolve target host %q: %w", host, err)
	}
	if len(ips) == 0 {
		return fmt.Errorf("no IP addresses resolved for target host %q", host)
	}
	for _, ip := range ips {
		if err := validateNetIP(ip, allowLoopback); err != nil {
			return err
		}
	}
	return nil
}

func extractHostFromTarget(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", fmt.Errorf("target host is required")
	}
	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err != nil || strings.TrimSpace(u.Hostname()) == "" {
			return "", fmt.Errorf("invalid target URL %q", raw)
		}
		return strings.TrimSpace(u.Hostname()), nil
	}
	if h, _, err := net.SplitHostPort(s); err == nil {
		h = strings.TrimSpace(h)
		if h == "" {
			return "", fmt.Errorf("invalid target host %q", raw)
		}
		return h, nil
	}
	h := strings.Trim(s, "[]")
	if h == "" {
		return "", fmt.Errorf("invalid target host %q", raw)
	}
	return h, nil
}

func isLoopbackHostname(host string) bool {
	lower := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	return lower == "localhost" || strings.HasSuffix(lower, ".localhost")
}

var blockedSSRFPrefixes = []struct {
	prefix netip.Prefix
	reason string
}{
	{netip.MustParsePrefix("100.100.100.200/32"), "cloud metadata"},
	{netip.MustParsePrefix("fd00:ec2::254/128"), "cloud metadata"},
	{netip.MustParsePrefix("0.0.0.0/8"), "this-network"},
	{netip.MustParsePrefix("64:ff9b::/96"), "nat64"},
	{netip.MustParsePrefix("64:ff9b:1::/48"), "nat64"},
}

func validateNetIP(addr netip.Addr, allowLoopback bool) error {
	ip := addr.Unmap()
	if !ip.IsValid() {
		return fmt.Errorf("invalid target IP address")
	}
	if ip.IsUnspecified() {
		return fmt.Errorf("target IP %s is unspecified (blocked)", ip)
	}
	if ip.IsMulticast() {
		return fmt.Errorf("target IP %s is multicast (blocked)", ip)
	}
	if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
		return fmt.Errorf("target IP %s is link-local/metadata (blocked)", ip)
	}
	for _, entry := range blockedSSRFPrefixes {
		if entry.prefix.Contains(ip) {
			return fmt.Errorf("target IP %s is %s (blocked)", ip, entry.reason)
		}
	}
	if !allowLoopback && ip.IsLoopback() {
		return fmt.Errorf("target IP %s is loopback (blocked)", ip)
	}
	return nil
}

func safeDialControl(allowLoopback bool) func(network, address string, c syscall.RawConn) error {
	return func(_ string, address string, _ syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			host = address
		}
		host = strings.Trim(host, "[]")
		if idx := strings.Index(host, "%"); idx >= 0 {
			host = host[:idx]
		}
		addr, err := netip.ParseAddr(host)
		if err != nil {
			return fmt.Errorf("invalid dialed IP %q: %w", host, err)
		}
		return validateNetIP(addr, allowLoopback)
	}
}

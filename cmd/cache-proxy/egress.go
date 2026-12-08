package main

import (
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/posthog/duckgres/internal/egress"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Every origin connection, plain-HTTP fetch and CONNECT tunnel alike, is
// checked on the address it actually dials by internal/egress's Control hook;
// see that package for why. This file wires the policy into the proxy and
// answers refusals.

var originAddressRefusalsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "cache_proxy_origin_address_refusals_total",
	Help: "Origin connections refused because the resolved address is not public, by request path (forward, connect)",
}, []string{"path"})

// newOriginClient returns the HTTP client for origin fetches (cached GETs and
// the uncached forward path). Peer traffic uses PeerManager's own clients,
// which talk to sibling pods on private addresses and must not go through
// this policy.
func newOriginClient(pol *egress.Policy, timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	// The proxy is the egress point. Never chain through an environment proxy:
	// the Control hook would then check the next proxy's address instead of
	// the origin's.
	t.Proxy = nil
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: pol.Control}
	t.DialContext = dialer.DialContext
	return &http.Client{Timeout: timeout, Transport: t}
}

// newConnectDialer returns the dial function for CONNECT tunnel targets.
func newConnectDialer(pol *egress.Policy) func(network, addr string, timeout time.Duration) (net.Conn, error) {
	return func(network, addr string, timeout time.Duration) (net.Conn, error) {
		d := net.Dialer{Timeout: timeout, Control: pol.Control}
		return d.Dial(network, addr)
	}
}

// setOriginAddressPolicy installs pol on the origin client and the CONNECT
// dialer. Allowed exceptions come from ORIGIN_ALLOWED_PRIVATE_CIDRS (empty in
// production).
func (p *CacheProxy) setOriginAddressPolicy(pol *egress.Policy) {
	p.originPolicy = pol
	p.client = newOriginClient(pol, defaultOriginTimeout)
	p.connectDial = newConnectDialer(pol)
}

// parseAllowedPrivateCIDRs parses ORIGIN_ALLOWED_PRIVATE_CIDRS.
func parseAllowedPrivateCIDRs(raw string) ([]netip.Prefix, error) {
	return egress.ParseCIDRs("ORIGIN_ALLOWED_PRIVATE_CIDRS", raw)
}

// writeOriginAddressRefusal answers a request whose origin dial was refused by
// the address policy with 403, and reports whether it did. Any other error is
// left to the caller.
func writeOriginAddressRefusal(w http.ResponseWriter, r *http.Request, path string, err error) bool {
	var oae *egress.AddressError
	if !errors.As(err, &oae) {
		return false
	}
	originAddressRefusalsTotal.WithLabelValues(path).Inc()
	slog.Warn("Forward-proxy origin address refused.",
		"path", path, "method", r.Method, "url", r.URL.String(), "target", r.Host,
		"address", oae.Address, "reason", oae.Reason, "client", r.RemoteAddr)
	http.Error(w, "origin address not allowed", http.StatusForbidden)
	return true
}

// hostMatchesSuffix reports whether host (optionally with a port) is suffix
// or a subdomain of it, case-insensitively. It replaces a substring match,
// under which "amazonaws.com" also admitted "amazonaws.com.example.net".
// Leading and trailing dots in suffix are ignored, so "amazonaws.com",
// ".amazonaws.com" and "amazonaws.com." mean the same thing. A suffix that carries a port ("minio:9000") is compared
// against the host with its port; one without a port ignores the request's.
func hostMatchesSuffix(host, suffix string) bool {
	host = strings.ToLower(host)
	suffix = strings.TrimSuffix(strings.TrimPrefix(strings.ToLower(strings.TrimSpace(suffix)), "."), ".")
	if _, _, err := net.SplitHostPort(suffix); err != nil {
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	}
	host = strings.TrimSuffix(host, ".")
	if suffix == "" || host == "" {
		return false
	}
	return host == suffix || strings.HasSuffix(host, "."+suffix)
}

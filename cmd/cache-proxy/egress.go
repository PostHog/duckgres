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

// Wires the internal/egress address policy into origin fetches and CONNECT
// tunnels.

var originAddressRefusalsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "cache_proxy_origin_address_refusals_total",
	Help: "Origin connections refused because the resolved address is not public, by request path (forward, connect)",
}, []string{"path"})

// newOriginClient is the client for origin fetches. Peer traffic (private
// sibling pods) uses PeerManager's own clients and must not use this one.
func newOriginClient(pol *egress.Policy, timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	// Never chain through an environment proxy: the hook would check the
	// proxy's address instead of the origin's.
	t.Proxy = nil
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: pol.Control}
	t.DialContext = dialer.DialContext
	return &http.Client{Timeout: timeout, Transport: t, CheckRedirect: checkOriginRedirect}
}

// checkOriginRedirect keeps the default redirect limit, drops Referer (it can
// hold the previous hop's presigned URL), and strips S3 credentials when a
// redirect leaves the origin. Go's default copies X-Amz-Security-Token and
// SSE-C keys to any host, and Authorization to other ports of the same host.
// Go rebuilds every hop from the first request's headers, so each hop is
// compared with the first request's origin, not the previous hop's.
func checkOriginRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	req.Header.Del("Referer")
	first := via[0].URL
	if strings.EqualFold(req.URL.Scheme, first.Scheme) && strings.EqualFold(req.URL.Host, first.Host) {
		return nil
	}
	for name := range req.Header {
		if c := http.CanonicalHeaderKey(name); c == "Authorization" || c == "X-Amz-Security-Token" ||
			strings.HasPrefix(c, "X-Amz-Server-Side-Encryption-Customer-") {
			delete(req.Header, name)
		}
	}
	return nil
}

// newConnectDialer returns the dial function for CONNECT tunnel targets.
func newConnectDialer(pol *egress.Policy) func(network, addr string, timeout time.Duration) (net.Conn, error) {
	return func(network, addr string, timeout time.Duration) (net.Conn, error) {
		d := net.Dialer{Timeout: timeout, Control: pol.Control}
		return d.Dial(network, addr)
	}
}

// setOriginAddressPolicy installs pol on the origin client and CONNECT dialer.
func (p *CacheProxy) setOriginAddressPolicy(pol *egress.Policy) {
	p.originPolicy = pol
	p.client = newOriginClient(pol, defaultOriginTimeout)
	p.connectDial = newConnectDialer(pol)
}

// parseAllowedPrivateCIDRs parses ORIGIN_ALLOWED_PRIVATE_CIDRS.
func parseAllowedPrivateCIDRs(raw string) ([]netip.Prefix, error) {
	return egress.ParseCIDRs("ORIGIN_ALLOWED_PRIVATE_CIDRS", raw)
}

// writeOriginAddressRefusal answers a policy refusal with 403 and reports
// whether err was one.
func writeOriginAddressRefusal(w http.ResponseWriter, r *http.Request, path string, err error) bool {
	var oae *egress.AddressError
	if !errors.As(err, &oae) {
		return false
	}
	originAddressRefusalsTotal.WithLabelValues(path).Inc()
	slog.Warn("Forward-proxy origin address refused.",
		"path", path, "method", r.Method, "url", logURL(r.URL), "target", r.Host,
		"address", oae.Address, "reason", oae.Reason, "client", r.RemoteAddr)
	http.Error(w, "origin address not allowed", http.StatusForbidden)
	return true
}

// hostMatchesSuffix reports whether host equals suffix or is a subdomain of it,
// case-insensitively, ignoring leading/trailing dots. A suffix with a port
// ("minio:9000") must match the host's port too; one without ignores it.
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

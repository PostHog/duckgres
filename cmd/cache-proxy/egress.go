package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// The proxy is the only way a worker's httpfs traffic leaves the cluster, and
// tenants choose the URLs. Without an address check, a tenant's SQL can reach
// anything the proxy's own network can: the VPC (internal load balancers, RDS,
// peered networks), the cluster's service and pod ranges, and the node. The
// hostname rules (CACHE_HOST_SUFFIXES, CONNECT_ALLOWED_SUFFIXES) cannot close
// that gap on their own, because a hostname is only a name: an internal ELB
// lives under elb.amazonaws.com, and any public DNS name can point at a
// private address.
//
// So every origin connection, plain-HTTP fetch and CONNECT tunnel alike, is
// checked on the address it actually dials. The check runs in the dialer's
// Control hook, which sees the resolved IP of each connection attempt. That is
// also what makes it hold against DNS rebinding: there is no window between a
// lookup that was checked and a connect that uses a different answer.

// nonPublicPrefixes are address ranges an origin may never resolve to, on top
// of what netip.Addr's own predicates cover (loopback, private, link-local,
// multicast, unspecified). Mirrors the except list the duckgres chart applies
// to worker egress (workerNetworkPolicy.tenantPostgres.exceptCIDRs).
var nonPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // carrier-grade NAT (also used inside some VPCs)
	netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments
	netip.MustParsePrefix("192.0.2.0/24"),    // TEST-NET-1
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking
	netip.MustParsePrefix("198.51.100.0/24"), // TEST-NET-2
	netip.MustParsePrefix("203.0.113.0/24"),  // TEST-NET-3
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, incl. broadcast
	netip.MustParsePrefix("64:ff9b::/96"),    // NAT64: embeds an arbitrary IPv4 address
	netip.MustParsePrefix("64:ff9b:1::/48"),  // local-use NAT64
	netip.MustParsePrefix("2001:db8::/32"),   // documentation
}

var originAddressRefusalsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "cache_proxy_origin_address_refusals_total",
	Help: "Origin connections refused because the resolved address is not public, by request path (forward, connect)",
}, []string{"path"})

// originAddressPolicy decides which resolved addresses the proxy may dial.
// allowedPrefixes are explicit exceptions to the non-public deny, for an
// origin that legitimately lives at a private address (an S3 interface VPC
// endpoint, a MinIO in a dev cluster). Configured with
// ORIGIN_ALLOWED_PRIVATE_CIDRS; empty in production.
type originAddressPolicy struct {
	allowedPrefixes []netip.Prefix
}

// originAddressError is the error a refused dial returns. Its message avoids
// the substrings isRetriableOriginFetchError treats as transient, and the
// retry check also matches the type explicitly: a refusal is final.
type originAddressError struct {
	address string
	reason  string
}

func (e *originAddressError) Error() string {
	return fmt.Sprintf("origin address %s is not allowed: %s", e.address, e.reason)
}

// refusalReason returns "" when addr may be dialed, else why not.
func (pol *originAddressPolicy) refusalReason(addr netip.Addr) string {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return "invalid address"
	}
	for _, p := range pol.allowedPrefixes {
		if p.Contains(addr) {
			return ""
		}
	}
	switch {
	case addr.IsLoopback():
		return "loopback address"
	case addr.IsUnspecified():
		return "unspecified address"
	case addr.IsLinkLocalUnicast(), addr.IsLinkLocalMulticast():
		return "link-local address"
	case addr.IsPrivate():
		return "private address"
	case addr.IsMulticast(), addr.IsInterfaceLocalMulticast():
		return "multicast address"
	}
	for _, p := range nonPublicPrefixes {
		if p.Contains(addr) {
			return "non-public address"
		}
	}
	return ""
}

// control is a net.Dialer Control hook. address is the resolved "ip:port" of
// one connection attempt.
func (pol *originAddressPolicy) control(_ string, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return &originAddressError{address: address, reason: "unparseable address"}
	}
	if reason := pol.refusalReason(ap.Addr()); reason != "" {
		return &originAddressError{address: address, reason: reason}
	}
	return nil
}

// newOriginClient returns the HTTP client for origin fetches (cached GETs and
// the uncached forward path). Peer traffic uses PeerManager's own clients,
// which talk to sibling pods on private addresses and must not go through
// this policy.
func newOriginClient(pol *originAddressPolicy, timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	// The proxy is the egress point. Never chain through an environment proxy:
	// the Control hook would then check the next proxy's address instead of
	// the origin's.
	t.Proxy = nil
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: pol.control}
	t.DialContext = dialer.DialContext
	return &http.Client{Timeout: timeout, Transport: t}
}

// newConnectDialer returns the dial function for CONNECT tunnel targets.
func newConnectDialer(pol *originAddressPolicy) func(network, addr string, timeout time.Duration) (net.Conn, error) {
	return func(network, addr string, timeout time.Duration) (net.Conn, error) {
		d := net.Dialer{Timeout: timeout, Control: pol.control}
		return d.Dial(network, addr)
	}
}

// setOriginAddressPolicy installs pol on the origin client and the CONNECT
// dialer.
func (p *CacheProxy) setOriginAddressPolicy(pol *originAddressPolicy) {
	p.originPolicy = pol
	p.client = newOriginClient(pol, defaultOriginTimeout)
	p.connectDial = newConnectDialer(pol)
}

// parseAllowedPrivateCIDRs parses ORIGIN_ALLOWED_PRIVATE_CIDRS.
func parseAllowedPrivateCIDRs(raw string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, s := range strings.Split(raw, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("ORIGIN_ALLOWED_PRIVATE_CIDRS: %q: %w", s, err)
		}
		out = append(out, p.Masked())
	}
	return out, nil
}

// writeOriginAddressRefusal answers a request whose origin dial was refused by
// the address policy with 403, and reports whether it did. Any other error is
// left to the caller.
func writeOriginAddressRefusal(w http.ResponseWriter, r *http.Request, path string, err error) bool {
	var oae *originAddressError
	if !errors.As(err, &oae) {
		return false
	}
	originAddressRefusalsTotal.WithLabelValues(path).Inc()
	slog.Warn("Forward-proxy origin address refused.",
		"path", path, "method", r.Method, "url", r.URL.String(), "target", r.Host,
		"address", oae.address, "reason", oae.reason, "client", r.RemoteAddr)
	http.Error(w, "origin address not allowed", http.StatusForbidden)
	return true
}

// hostMatchesSuffix reports whether host (optionally with a port) is suffix
// or a subdomain of it, case-insensitively. It replaces a substring match,
// under which "amazonaws.com" also admitted "amazonaws.com.example.net".
// A leading dot in suffix is ignored, so "amazonaws.com" and ".amazonaws.com"
// mean the same thing. A suffix that carries a port ("minio:9000") is compared
// against the host with its port; one without a port ignores the request's.
func hostMatchesSuffix(host, suffix string) bool {
	host = strings.ToLower(host)
	suffix = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(suffix)), ".")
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

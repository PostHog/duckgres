// Package egress decides which addresses duckgres may dial on a tenant's
// behalf (the cache proxy and the worker's cache-proxy router). Any public DNS
// name can point at a private address, so the check is a net.Dialer Control
// hook on the resolved address of every connection attempt.
package egress

import (
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strings"
	"syscall"
)

// nonPublicPrefixes adds to netip.Addr's predicates (loopback, private,
// link-local, multicast, unspecified).
var nonPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // "this network"
	netip.MustParsePrefix("100.64.0.0/10"),   // carrier-grade NAT (also used inside some VPCs)
	netip.MustParsePrefix("192.0.0.0/24"),    // IETF protocol assignments
	netip.MustParsePrefix("192.0.2.0/24"),    // TEST-NET-1
	netip.MustParsePrefix("198.18.0.0/15"),   // benchmarking
	netip.MustParsePrefix("198.51.100.0/24"), // TEST-NET-2
	netip.MustParsePrefix("203.0.113.0/24"),  // TEST-NET-3
	netip.MustParsePrefix("240.0.0.0/4"),     // reserved, incl. broadcast
	// IPv6 forms that embed an arbitrary IPv4 address: NAT64, 6to4, Teredo.
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("2001::/32"),
	netip.MustParsePrefix("2001:db8::/32"), // documentation
}

// Policy allows public addresses only; a nil *Policy is the same.
// AllowedPrefixes are explicit exceptions (an S3 interface endpoint, a dev
// MinIO).
type Policy struct {
	AllowedPrefixes []netip.Prefix
}

// AddressError is a refused dial: callers answer 403 and never retry it.
type AddressError struct {
	Address string
	Reason  string
}

func (e *AddressError) Error() string {
	return fmt.Sprintf("destination address %s is not allowed: %s", e.Address, e.Reason)
}

// RefusalReason returns "" when addr may be dialed, else why not.
func (p *Policy) RefusalReason(addr netip.Addr) string {
	addr = addr.Unmap()
	if !addr.IsValid() {
		return "invalid address"
	}
	if p != nil {
		for _, allowed := range p.AllowedPrefixes {
			if allowed.Contains(addr) {
				return ""
			}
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
	for _, prefix := range nonPublicPrefixes {
		if prefix.Contains(addr) {
			return "non-public address"
		}
	}
	return ""
}

// Control is a net.Dialer Control hook. address is the resolved "ip:port" of
// one connection attempt.
func (p *Policy) Control(_ string, address string, _ syscall.RawConn) error {
	ap, err := netip.ParseAddrPort(address)
	if err != nil {
		return &AddressError{Address: address, Reason: "unparseable address"}
	}
	if reason := p.RefusalReason(ap.Addr()); reason != "" {
		return &AddressError{Address: address, Reason: reason}
	}
	return nil
}

// ParseCIDRs parses a comma-separated CIDR list; an invalid entry is an error
// so a typo fails startup.
func ParseCIDRs(name, raw string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for _, s := range strings.Split(raw, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(s)
		if err != nil {
			return nil, fmt.Errorf("%s: %q: %w", name, s, err)
		}
		out = append(out, prefix.Masked())
	}
	return out, nil
}

// CheckRedirect is the http.Client redirect policy for tenant-signed S3
// requests. It keeps the default redirect limit, drops Referer (it can
// hold the previous hop's presigned URL), and strips S3 credentials when a
// redirect leaves the origin. Go's default copies X-Amz-Security-Token and
// SSE-C keys to any host, and Authorization to other ports of the same host.
// Go rebuilds every hop from the first request's headers, so each hop is
// compared with the first request's origin, not the previous hop's.
func CheckRedirect(req *http.Request, via []*http.Request) error {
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

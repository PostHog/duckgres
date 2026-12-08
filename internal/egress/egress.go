// Package egress decides which network addresses duckgres may open outbound
// connections to on a tenant's behalf.
//
// Tenant SQL chooses the URLs httpfs fetches, and both the node-local cache
// proxy and the worker's own cache-proxy router can end up dialing them. A
// hostname check cannot keep those dials out of the VPC: any public DNS name
// can point at a private address. So the check runs in a net.Dialer Control
// hook, on the resolved address of every connection attempt, which also
// leaves no window between a checked DNS answer and a connect that uses a
// different one.
package egress

import (
	"fmt"
	"net/netip"
	"strings"
	"syscall"
)

// nonPublicPrefixes are ranges a tenant-directed connection may never reach,
// on top of what netip.Addr's own predicates cover (loopback, private,
// link-local, multicast, unspecified). The IPv4 list mirrors the non-public
// CIDRs the duckgres charts subtract from worker and cache-proxy egress.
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

// Policy decides which resolved addresses may be dialed. The zero value (and
// a nil *Policy) allows public addresses only. AllowedPrefixes are explicit
// exceptions for a destination that legitimately lives at a private address,
// such as an S3 interface VPC endpoint or a MinIO in a dev cluster.
type Policy struct {
	AllowedPrefixes []netip.Prefix
}

// AddressError is the error a refused dial returns. Callers match it with
// errors.As to answer 403 and to skip retries: a refusal is final.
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

// ParseCIDRs parses a comma-separated CIDR list such as an exceptions
// environment variable. Empty entries are skipped; any invalid entry is an
// error, so a typo fails startup instead of silently changing the policy.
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

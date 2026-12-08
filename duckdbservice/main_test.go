package duckdbservice

import (
	"net/netip"
	"os"
	"testing"
)

// Allow loopback httptest origins; cache_proxy_router_egress_test.go installs
// the strict policy.
func TestMain(m *testing.M) {
	defaultDirectAllowedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	os.Exit(m.Run())
}

package duckdbservice

import (
	"net/netip"
	"os"
	"testing"
)

// The router tests run their origins as httptest servers on loopback, which
// the production direct-path policy refuses. Let routers built in tests reach
// them; cache_proxy_router_egress_test.go installs the strict policy wherever
// it tests the refusal itself.
func TestMain(m *testing.M) {
	defaultDirectAllowedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	os.Exit(m.Run())
}

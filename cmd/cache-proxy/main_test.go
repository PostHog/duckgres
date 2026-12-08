package main

import (
	"net/netip"
	"os"
	"testing"
)

// The package tests run their origins as httptest servers on loopback, which
// the production origin address policy refuses. Let proxies built by
// NewCacheProxy in tests reach them; egress_test.go installs a strict policy
// wherever it tests the refusal itself.
func TestMain(m *testing.M) {
	defaultOriginAllowedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	os.Exit(m.Run())
}

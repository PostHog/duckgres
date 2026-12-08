package main

import (
	"net/netip"
	"os"
	"testing"
)

// Allow loopback httptest origins; egress_test.go installs the strict policy.
func TestMain(m *testing.M) {
	defaultOriginAllowedPrefixes = []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}
	os.Exit(m.Run())
}

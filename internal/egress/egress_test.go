package egress

import (
	"errors"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestPolicyRefusesNonPublicAddresses(t *testing.T) {
	var pol *Policy // nil is the strict policy
	for _, a := range []string{
		"127.0.0.1", "::1", // loopback
		"0.0.0.0", "::", // unspecified
		"169.254.169.254", "fe80::1", // link-local (IMDS)
		"10.1.2.3", "172.16.5.4", "192.168.1.1", "fd00::1", // RFC 1918 and ULA
		"100.64.0.1",           // CGNAT
		"0.1.2.3",              // this-network
		"198.18.0.1",           // benchmarking
		"224.0.0.1", "ff02::1", // multicast
		"255.255.255.255",    // broadcast
		"::ffff:10.0.0.1",    // IPv4-mapped private
		"64:ff9b::a00:1",     // NAT64 wrapping 10.0.0.1
		"64:ff9b::a9fe:a9fe", // NAT64 wrapping 169.254.169.254
		"2002:a00:1::1",      // 6to4 wrapping 10.0.0.1
		"2001:0:a00:1::1",    // Teredo
	} {
		if pol.RefusalReason(netip.MustParseAddr(a)) == "" {
			t.Errorf("%s must be refused", a)
		}
	}
}

func TestPolicyAllowsPublicAddresses(t *testing.T) {
	pol := &Policy{}
	for _, a := range []string{"52.216.0.1", "142.250.80.27", "2600:1f18::1", "::ffff:52.216.0.1"} {
		if reason := pol.RefusalReason(netip.MustParseAddr(a)); reason != "" {
			t.Errorf("%s must be allowed, got %q", a, reason)
		}
	}
}

func TestPolicyHonorsExplicitExceptions(t *testing.T) {
	prefixes, err := ParseCIDRs("TEST_CIDRS", " 10.200.0.0/16, ,192.168.5.10/32")
	if err != nil {
		t.Fatal(err)
	}
	pol := &Policy{AllowedPrefixes: prefixes}
	if reason := pol.RefusalReason(netip.MustParseAddr("10.200.3.4")); reason != "" {
		t.Errorf("an allowed private CIDR must be dialable, got %q", reason)
	}
	if reason := pol.RefusalReason(netip.MustParseAddr("10.100.3.4")); reason == "" {
		t.Error("a private address outside the exceptions must stay refused")
	}
	if _, err := ParseCIDRs("TEST_CIDRS", "10.0.0.0/33"); err == nil || !strings.Contains(err.Error(), "TEST_CIDRS") {
		t.Errorf("an invalid CIDR must be an error naming the setting, got %v", err)
	}
}

// The hook must refuse through a real dial, before any packet is sent.
func TestControlRefusesARealDial(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	d := net.Dialer{Timeout: 2 * time.Second, Control: (&Policy{}).Control}
	_, err = d.Dial("tcp", ln.Addr().String())
	var ae *AddressError
	if !errors.As(err, &ae) || ae.Reason != "loopback address" {
		t.Fatalf("dial to loopback = %v, want an AddressError for loopback", err)
	}
	allowLoopback := &Policy{AllowedPrefixes: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}
	d.Control = allowLoopback.Control
	conn, err := d.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("an allowed prefix must dial: %v", err)
	}
	_ = conn.Close()
}

func TestAddressErrorAvoidsRetriableWording(t *testing.T) {
	msg := strings.ToLower((&AddressError{Address: "10.0.0.1:80", Reason: "private address"}).Error())
	for _, s := range []string{"connection refused", "connection reset", "timeout", "unexpected eof"} {
		if strings.Contains(msg, s) {
			t.Fatalf("refusal message %q contains retriable wording %q", msg, s)
		}
	}
}

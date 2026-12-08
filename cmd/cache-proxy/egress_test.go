package main

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"
)

func TestOriginAddressPolicyRefusesNonPublicAddresses(t *testing.T) {
	pol := &originAddressPolicy{}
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
	} {
		if pol.refusalReason(netip.MustParseAddr(a)) == "" {
			t.Errorf("%s must be refused", a)
		}
	}
}

func TestOriginAddressPolicyAllowsPublicAddresses(t *testing.T) {
	pol := &originAddressPolicy{}
	for _, a := range []string{
		"52.216.0.1",        // S3 us-east-1
		"142.250.80.27",     // storage.googleapis.com
		"2600:1f18::1",      // AWS IPv6
		"::ffff:52.216.0.1", // IPv4-mapped public
	} {
		if reason := pol.refusalReason(netip.MustParseAddr(a)); reason != "" {
			t.Errorf("%s must be allowed, got %q", a, reason)
		}
	}
}

func TestOriginAddressPolicyHonorsExplicitPrivateExceptions(t *testing.T) {
	prefixes, err := parseAllowedPrivateCIDRs(" 10.200.0.0/16, ,192.168.5.10/32")
	if err != nil {
		t.Fatal(err)
	}
	pol := &originAddressPolicy{allowedPrefixes: prefixes}
	if reason := pol.refusalReason(netip.MustParseAddr("10.200.3.4")); reason != "" {
		t.Errorf("an allowed private CIDR must be dialable, got %q", reason)
	}
	if reason := pol.refusalReason(netip.MustParseAddr("10.100.3.4")); reason == "" {
		t.Error("a private address outside the exceptions must stay refused")
	}
	if _, err := parseAllowedPrivateCIDRs("10.0.0.0/33"); err == nil {
		t.Error("an invalid CIDR must fail startup, not silently widen or narrow the policy")
	}
}

func TestOriginRefusalIsNotRetried(t *testing.T) {
	err := &net.OpError{Op: "dial", Net: "tcp", Err: &originAddressError{address: "10.0.0.1:80", reason: "private address"}}
	if isRetriableOriginFetchError(err) {
		t.Fatal("a refused origin address must fail on the first attempt")
	}
}

func TestHostMatchesSuffix(t *testing.T) {
	cases := []struct {
		host, suffix string
		want         bool
	}{
		{"bucket.s3.us-east-1.amazonaws.com", "amazonaws.com", true},
		{"bucket.s3.us-east-1.amazonaws.com:80", "amazonaws.com", true},
		{"BUCKET.S3.AMAZONAWS.COM", "amazonaws.com", true},
		{"amazonaws.com", "amazonaws.com", true},
		{"s3.amazonaws.com", ".amazonaws.com", true},
		{"s3.amazonaws.com.", "amazonaws.com", true},
		// The substring match this replaces admitted all of these.
		{"amazonaws.com.example.net", "amazonaws.com", false},
		{"notamazonaws.com", "amazonaws.com", false},
		{"amazonaws.com-evil.example:80", "amazonaws.com", false},
		{"", "amazonaws.com", false},
		{"amazonaws.com", "", false},
		// A suffix with a port matches that host:port only.
		{"127.0.0.1:9000", "127.0.0.1:9000", true},
		{"127.0.0.1:9001", "127.0.0.1:9000", false},
		{"[::1]:80", "::1", true},
	}
	for _, c := range cases {
		if got := hostMatchesSuffix(c.host, c.suffix); got != c.want {
			t.Errorf("hostMatchesSuffix(%q, %q) = %v, want %v", c.host, c.suffix, got, c.want)
		}
	}
}

func TestForwardRefusesSuffixLookalikeHost(t *testing.T) {
	p := NewCacheProxy(nil, nil, []string{"amazonaws.com"})
	req := httptest.NewRequest(http.MethodHead, "http://amazonaws.com.example.net/x", nil)
	rec := httptest.NewRecorder()
	p.HandleProxy(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a host that only contains the suffix", rec.Code)
	}
}

// The forward path must check the address it actually dials: a hostname that
// passes the suffix rule but resolves to a private address is refused, not
// fetched. "localhost" stands in for an internal name under an allowed suffix.
func TestForwardRefusesHostnameResolvingToPrivateAddress(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("origin on a loopback address must never be reached")
	}))
	defer origin.Close()
	_, port, _ := net.SplitHostPort(origin.Listener.Addr().String())

	p := NewCacheProxy(nil, nil, []string{"localhost"})
	p.setOriginAddressPolicy(&originAddressPolicy{}) // production policy: no loopback exception
	p.originRetryMaxAttempts = 1
	req := httptest.NewRequest(http.MethodHead, "http://localhost:"+port+"/latest/meta-data/", nil)
	rec := httptest.NewRecorder()
	p.HandleProxy(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body %q", rec.Code, rec.Body.String())
	}
}

func TestConnectRefusesPrivateIPLiteralWithoutDialing(t *testing.T) {
	p := NewCacheProxy(nil, nil, nil)
	p.setOriginAddressPolicy(&originAddressPolicy{}) // production policy: no loopback exception
	p.connectDial = func(string, string, time.Duration) (net.Conn, error) {
		t.Fatal("a private IP literal must be refused before any dial")
		return nil, nil
	}
	for _, target := range []string{"172.16.5.4:443", "10.0.0.10:443", "[fd00::1]:443", "169.254.169.254:443"} {
		if reason := p.connectRefusalReason(target); reason == "" {
			t.Errorf("CONNECT %s must be refused", target)
		}
	}
}

// A CONNECT to a hostname is checked on the address it resolves to, through
// the production dialer.
func TestConnectRefusesHostnameResolvingToPrivateAddress(t *testing.T) {
	p := NewCacheProxy(nil, nil, nil)
	p.setOriginAddressPolicy(&originAddressPolicy{}) // production policy: no loopback exception
	srv := httptest.NewServer(http.HandlerFunc(p.HandleProxy))
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, _ = conn.Write([]byte("CONNECT localhost:443 HTTP/1.1\r\nHost: localhost:443\r\n\r\n"))
	_ = conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("CONNECT localhost:443 status = %d, want 403", resp.StatusCode)
	}
}

func TestOriginAddressErrorAvoidsRetriableWording(t *testing.T) {
	msg := strings.ToLower((&originAddressError{address: "10.0.0.1:80", reason: "private address"}).Error())
	for _, s := range []string{"connection refused", "connection reset", "timeout", "unexpected eof"} {
		if strings.Contains(msg, s) {
			t.Fatalf("refusal message %q contains retriable wording %q", msg, s)
		}
	}
	if !errors.As(error(&originAddressError{}), new(*originAddressError)) {
		t.Fatal("errors.As must match originAddressError")
	}
}

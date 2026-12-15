package main

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/posthog/duckgres/internal/egress"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The address table itself is tested in internal/egress; these tests cover
// how the proxy wires the policy into its forward and CONNECT paths.

func TestOriginRefusalIsNotRetried(t *testing.T) {
	err := &net.OpError{Op: "dial", Net: "tcp", Err: &egress.AddressError{Address: "10.0.0.1:80", Reason: "private address"}}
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
		{"s3.amazonaws.com", "amazonaws.com.", true},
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
	p.setOriginAddressPolicy(&egress.Policy{}) // production policy: no loopback exception
	p.originRetryMaxAttempts = 1
	req := httptest.NewRequest(http.MethodHead, "http://localhost:"+port+"/internal/status", nil)
	rec := httptest.NewRecorder()
	p.HandleProxy(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body %q", rec.Code, rec.Body.String())
	}
}

func TestConnectRefusesPrivateIPLiteralWithoutDialing(t *testing.T) {
	p := NewCacheProxy(nil, nil, nil)
	p.setOriginAddressPolicy(&egress.Policy{}) // production policy: no loopback exception
	dialed := false
	p.connectDial = func(string, string, time.Duration) (net.Conn, error) {
		dialed = true
		return nil, errors.New("must not be called")
	}
	for _, target := range []string{"172.16.5.4:443", "10.0.0.10:443", "[fd00::1]:443", "169.254.169.254:443", "[2002:a00:1::1]:443"} {
		req := httptest.NewRequest(http.MethodConnect, "//"+target, nil)
		req.Host = target
		rec := httptest.NewRecorder()
		p.HandleProxy(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Errorf("CONNECT %s: status = %d, want 403", target, rec.Code)
		}
	}
	if dialed {
		t.Fatal("a private IP literal must be refused before any dial")
	}
}

// A CONNECT to a hostname is checked on the address it resolves to, through
// the production dialer.
func TestConnectRefusesHostnameResolvingToPrivateAddress(t *testing.T) {
	p := NewCacheProxy(nil, nil, nil)
	p.setOriginAddressPolicy(&egress.Policy{}) // production policy: no loopback exception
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

// A public origin that redirects to a private address must not get the proxy
// to follow it: the policy applies to every connection the origin client
// opens, redirects included. 127.0.0.1 stands in for the public origin and
// 127.0.0.2 (refused before any connect) for the private target.
func TestOriginRedirectToPrivateAddressIsRefused(t *testing.T) {
	var originCalls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		http.Redirect(w, r, "http://127.0.0.2:8081/cache/get", http.StatusFound)
	})
	// GET takes the cached path, HEAD the uncached forward path.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		p := newTestProxy(t)
		p.setOriginAddressPolicy(&egress.Policy{AllowedPrefixes: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}})
		before := testutil.ToFloat64(originAddressRefusalsTotal.WithLabelValues("forward"))
		rec := doForwardProxyRequest(p, method, originURL+"/bucket/file.parquet", http.Header{"Range": []string{"bytes=0-9"}})
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s: status = %d, want 403; body %q", method, rec.Code, rec.Body.String())
		}
		if got := testutil.ToFloat64(originAddressRefusalsTotal.WithLabelValues("forward")) - before; got != 1 {
			t.Errorf("%s: refusals counted = %v, want 1", method, got)
		}
	}
	if originCalls.Load() == 0 {
		t.Fatal("the allowed origin was never reached, so the redirect was not exercised")
	}
}

// A redirect to another origin must not carry the caller's S3 credentials,
// SSE-C key, or the previous hop's (possibly presigned) URL.
func TestOriginClientRedirectDropsCredentialsAcrossOrigins(t *testing.T) {
	credentialHeaders := []string{
		"Authorization",
		"X-Amz-Security-Token",
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Server-Side-Encryption-Customer-Key-Md5",
	}
	var got http.Header
	// The other origin redirects once more within itself: Go rebuilds every
	// hop from the first request's headers, so the second hop must be
	// stripped too.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/final", http.StatusTemporaryRedirect)
			return
		}
		got = r.Header.Clone()
	}))
	defer other.Close()
	var sameOrigin http.Header
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/landed?X-Amz-Signature=abc", http.StatusTemporaryRedirect)
		case "/landed":
			sameOrigin = r.Header.Clone()
		default:
			http.Redirect(w, r, other.URL+"/moved", http.StatusTemporaryRedirect)
		}
	}))
	defer first.Close()

	client := newOriginClient(&egress.Policy{AllowedPrefixes: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}}, 5*time.Second)
	send := func(path string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, first.URL+path+"?X-Amz-Signature=abc", nil)
		for _, h := range credentialHeaders {
			req.Header.Set(h, "secret")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}

	send("/cross")
	if got == nil {
		t.Fatal("redirect target was not reached")
	}
	for _, h := range append(credentialHeaders, "Referer") {
		if v := got.Get(h); v != "" {
			t.Errorf("cross-origin redirect forwarded %s", h)
		}
	}

	// S3 can redirect within the same endpoint; the request must still
	// authenticate there, but the signed URL stays out of Referer.
	send("/same")
	if sameOrigin == nil {
		t.Fatal("same-origin redirect target was not reached")
	}
	if sameOrigin.Get("X-Amz-Security-Token") == "" {
		t.Error("same-origin redirect dropped X-Amz-Security-Token")
	}
	if v := sameOrigin.Get("Referer"); v != "" {
		t.Errorf("same-origin redirect sent Referer %q", v)
	}
}

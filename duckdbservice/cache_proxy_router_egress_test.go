package duckdbservice

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// newStrictRouter builds a router with the production direct-path policy (no
// loopback exception), so a loopback origin stands in for a private address.
func newStrictRouter(t *testing.T, cacheAddr string) *cacheProxyRouter {
	t.Helper()
	saved := defaultDirectAllowedPrefixes
	defaultDirectAllowedPrefixes = nil
	t.Cleanup(func() { defaultDirectAllowedPrefixes = saved })
	return newCacheProxyRouter(cacheAddr, false)
}

func proxiedClient(t *testing.T, router *cacheProxyRouter) *http.Client {
	t.Helper()
	proxy := httptest.NewServer(router)
	t.Cleanup(proxy.Close)
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
}

func TestCacheProxyRouterDirectPathRefusesNonPublicAddresses(t *testing.T) {
	var originCalls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		originCalls.Add(1)
	}))
	defer origin.Close()

	for _, mode := range []cacheProxyMode{cacheProxyModeBypassed, cacheProxyModeCached} {
		// In cached mode the daemon address is dead, so the router falls back
		// to the direct path: the fallback must apply the same policy.
		router := newStrictRouter(t, closedLocalAddress(t))
		router.setMode(mode)
		before := testutil.ToFloat64(cacheProxyDirectRefusalsTotal.WithLabelValues("forward"))
		resp, err := proxiedClient(t, router).Get(origin.URL + "/internal/status")
		if err != nil {
			t.Fatalf("%s: GET: %v", mode, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("%s: status = %d, want 403 for a loopback origin", mode, resp.StatusCode)
		}
		if got := testutil.ToFloat64(cacheProxyDirectRefusalsTotal.WithLabelValues("forward")) - before; got != 1 {
			t.Errorf("%s: forward refusals counted = %v, want 1", mode, got)
		}
	}
	if originCalls.Load() != 0 {
		t.Fatalf("a refused origin was reached %d times", originCalls.Load())
	}
}

// connectThrough sends a CONNECT for target through router and returns the
// response status.
func connectThrough(t *testing.T, router *cacheProxyRouter, target string) int {
	t.Helper()
	proxy := httptest.NewServer(router)
	defer proxy.Close()
	conn, err := net.Dial("tcp", proxy.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, _ = conn.Write([]byte("CONNECT " + target + " HTTP/1.1\r\nHost: " + target + "\r\n\r\n"))
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("CONNECT %s: %v", target, err)
	}
	return resp.StatusCode
}

func TestCacheProxyRouterDirectConnectOnlyTunnelsToPublicPort443(t *testing.T) {
	var accepted atomic.Int32
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = c.Close()
		}
	}()

	// Port rule: refused even where the address would be allowed (the test
	// default lets loopback through).
	permissive := newCacheProxyRouter(closedLocalAddress(t), false)
	if got := connectThrough(t, permissive, ln.Addr().String()); got != http.StatusForbidden {
		t.Errorf("CONNECT to a non-443 port: status = %d, want 403", got)
	}

	// Address rule: a private address on 443 is refused at dial time.
	strict := newStrictRouter(t, closedLocalAddress(t))
	if got := connectThrough(t, strict, "127.0.0.1:443"); got != http.StatusForbidden {
		t.Errorf("CONNECT to loopback:443: status = %d, want 403", got)
	}
	if got := connectThrough(t, strict, netip.AddrPortFrom(netip.MustParseAddr("10.0.0.10"), 443).String()); got != http.StatusForbidden {
		t.Errorf("CONNECT to a private address: status = %d, want 403", got)
	}
	if accepted.Load() != 0 {
		t.Fatalf("a refused CONNECT reached the listener %d times", accepted.Load())
	}
}

// A public origin that redirects to a private address must not get the
// router's direct client to follow it. 127.0.0.1 stands in for the public
// origin and 127.0.0.2 (refused before any connect) for the private target.
func TestCacheProxyRouterDirectPathRefusesRedirectToPrivateAddress(t *testing.T) {
	var originCalls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		http.Redirect(w, r, "http://127.0.0.2:8081/cache/get", http.StatusFound)
	}))
	defer origin.Close()

	saved := defaultDirectAllowedPrefixes
	defaultDirectAllowedPrefixes = []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")}
	t.Cleanup(func() { defaultDirectAllowedPrefixes = saved })
	router := newCacheProxyRouter(closedLocalAddress(t), false)

	before := testutil.ToFloat64(cacheProxyDirectRefusalsTotal.WithLabelValues("forward"))
	// Don't follow redirects in the test client: any redirect must be the
	// router's to follow (or refuse), not the client's.
	client := proxiedClient(t, router)
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Get(origin.URL + "/bucket/file.parquet")
	if err != nil {
		t.Fatalf("GET: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for a redirect to a private address", resp.StatusCode)
	}
	if got := testutil.ToFloat64(cacheProxyDirectRefusalsTotal.WithLabelValues("forward")) - before; got != 1 {
		t.Errorf("forward refusals counted = %v, want 1", got)
	}
	if originCalls.Load() != 1 {
		t.Fatalf("origin calls = %d, want 1", originCalls.Load())
	}
}

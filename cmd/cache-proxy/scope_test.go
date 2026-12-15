package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestTenantScope(t *testing.T) {
	const stsAuth = "AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE123/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=abc"
	cases := []struct {
		name          string
		auth          []string
		token         []string
		wantCacheable bool
		wantPublic    bool // scope must be the shared empty (public) namespace
	}{
		{name: "sts credentials", auth: []string{stsAuth}, token: []string{"TOKEN-A"}, wantCacheable: true},
		{name: "unsigned", wantCacheable: true, wantPublic: true},
		// Long-term keys carry no secret the proxy can see, so the access key
		// ID alone would be a forgeable scope.
		{name: "static credentials", auth: []string{"AWS4-HMAC-SHA256 Credential=AKIAEXAMPLE/20260101/eu-west-1/s3/aws4_request, SignedHeaders=host, Signature=def"}},
		{name: "empty session token", auth: []string{stsAuth}, token: []string{""}},
		{name: "duplicate session token", auth: []string{stsAuth}, token: []string{"TOKEN-A", "TOKEN-B"}},
		{name: "duplicate authorization", auth: []string{stsAuth, stsAuth}, token: []string{"TOKEN-A"}},
		// Authorization headers that are not SigV4 must not land in the
		// public namespace, where any unsigned request would match them.
		{name: "sigv2", auth: []string{"AWS AKIAEXAMPLE:c2lnbmF0dXJl"}, token: []string{"TOKEN-A"}},
		{name: "bearer", auth: []string{"Bearer token"}, token: []string{"TOKEN-A"}},
		{name: "algorithm without credential", auth: []string{"AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc"}, token: []string{"TOKEN-A"}},
		{name: "credential without scope path", auth: []string{"AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE123"}, token: []string{"TOKEN-A"}},
		{name: "empty access key id", auth: []string{"AWS4-HMAC-SHA256 Credential=/20260101/us-east-1/s3/aws4_request"}, token: []string{"TOKEN-A"}},
		{name: "missing signed headers", auth: []string{"AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE123/20260101/us-east-1/s3/aws4_request, Signature=abc"}, token: []string{"TOKEN-A"}},
		{name: "missing signature", auth: []string{"AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE123/20260101/us-east-1/s3/aws4_request, SignedHeaders=host"}, token: []string{"TOKEN-A"}},
		{name: "empty signature", auth: []string{"AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE123/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature="}, token: []string{"TOKEN-A"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://s3/bucket/f", nil)
			for _, v := range c.auth {
				r.Header.Add("Authorization", v)
			}
			for _, v := range c.token {
				r.Header.Add("X-Amz-Security-Token", v)
			}
			scope, cacheable := TenantScope(r)
			if cacheable != c.wantCacheable {
				t.Fatalf("cacheable = %v, want %v", cacheable, c.wantCacheable)
			}
			if !cacheable {
				return
			}
			if (scope == "") != c.wantPublic {
				t.Fatalf("scope = %q, want public namespace: %v", scope, c.wantPublic)
			}
			if strings.Contains(scope, "TOKEN-A") || strings.Contains(scope, "ASIAEXAMPLE123") {
				t.Fatalf("scope %q must not contain the raw session token or access key ID", scope)
			}
		})
	}
}

// TestTenantScopeBindsSessionToken: the scope must depend on the session
// token, a secret, and not only on the access key ID, which is an
// identifier. A request that copies another tenant's access key ID but
// cannot present its session token must land in a different scope.
func TestTenantScopeBindsSessionToken(t *testing.T) {
	scopeOf := func(akid, token string) string {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "http://s3/bucket/f", nil)
		r.Header.Set("Authorization", stsHeader(akid))
		r.Header.Set("X-Amz-Security-Token", token)
		scope, ok := TenantScope(r)
		if !ok {
			t.Fatalf("STS request (%s) must be cacheable", akid)
		}
		return scope
	}
	victim := scopeOf("ASIAVICTIM", "victim-token")
	if victim != scopeOf("ASIAVICTIM", "victim-token") {
		t.Fatal("scope must be deterministic for one credential set")
	}
	if victim == scopeOf("ASIAVICTIM", "attacker-token") {
		t.Fatal("same access key ID with a different session token must not share the victim's scope")
	}
	if victim == scopeOf("ASIAOTHER", "victim-token") {
		t.Fatal("different access key IDs must produce different scopes")
	}
	// The field boundary must be unambiguous: moving bytes between the access
	// key ID and the token must not reproduce the scope.
	if scopeOf("ASIAAB", "C") == scopeOf("ASIAA", "BC") {
		t.Fatal("access key ID / token boundary must be unambiguous")
	}
}

// TestCacheKeyTenantScope: the tenant scope is part of the cache key. Two
// access key IDs reading the same URL+range must produce different keys, and
// unsigned requests (empty scope) must share one namespace.
func TestCacheKeyTenantScope(t *testing.T) {
	const url = "http://s3/bucket/org-a/data.parquet"
	const rng = "bytes=0-1023"
	a := CacheKey("ASIAAAAA", url, rng)
	b := CacheKey("ASIABBBB", url, rng)
	if a == b {
		t.Fatal("different access key IDs must produce different cache keys")
	}
	if a != CacheKey("ASIAAAAA", url, rng) {
		t.Fatal("CacheKey must be deterministic for a fixed scope")
	}
	unsigned := CacheKey("", url, rng)
	if unsigned == a || unsigned == b {
		t.Fatal("unsigned requests must not collide with a signed tenant namespace")
	}
	if CacheKey("", url, rng) != unsigned {
		t.Fatal("unsigned requests must share one cache namespace")
	}

	if BlockKey("ASIAAAAA", url, 0, 8<<20) == BlockKey("ASIABBBB", url, 0, 8<<20) {
		t.Fatal("different access key IDs must produce different block keys")
	}
	unsignedBlock := BlockKey("", url, 0, 8<<20)
	if BlockKey("", url, 0, 8<<20) != unsignedBlock {
		t.Fatal("unsigned requests must share one block namespace")
	}
}

func stsHeader(accessKeyID string) string {
	return "AWS4-HMAC-SHA256 Credential=" + accessKeyID + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date;x-amz-security-token, Signature=abc"
}

// stsRequestHeaders returns the headers DuckDB sends for an S3 GET signed with
// STS credentials. An empty token omits X-Amz-Security-Token.
func stsRequestHeaders(accessKeyID, token, rangeHeader string) http.Header {
	h := http.Header{"Range": []string{rangeHeader}}
	if accessKeyID != "" {
		h.Set("Authorization", stsHeader(accessKeyID))
	}
	if token != "" {
		h.Set("X-Amz-Security-Token", token)
	}
	return h
}

// newAuthorizingOrigin returns an origin that, like S3, serves the object only
// to the credential set it trusts (accessKeyID + sessionToken) and answers
// 403 to everything else, including a request that reuses the access key ID
// with a forged signature but cannot present the session token.
func newAuthorizingOrigin(t *testing.T, accessKeyID, sessionToken string, body []byte) (*atomic.Int32, string) {
	t.Helper()
	var calls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != stsHeader(accessKeyID) || r.Header.Get("X-Amz-Security-Token") != sessionToken {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
			return
		}
		serveSyntheticRanged(w, r, body)
	})
	return &calls, originURL
}

// TestHandleProxyTenantIsolation: a warm cache entry for tenant A must never
// be served to tenant B. Same URL, same Range, different STS credentials:
// B's request must MISS and hit the origin, not receive A's bytes from cache.
func TestHandleProxyTenantIsolation(t *testing.T) {
	proxy := newTestProxy(t)

	var originCalls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		serveSyntheticRanged(w, r, []byte("tenant-shared-object-bytes"))
	})

	target := originURL + "/bucket/org-a/data.parquet"
	rangeHeader := "bytes=0-24"
	tenantA := stsRequestHeaders("ASIATENANTAAAAA", "token-a", rangeHeader)
	tenantB := stsRequestHeaders("ASIATENANTBBBBB", "token-b", rangeHeader)

	// Tenant A warms the cache.
	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, tenantA); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant A: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 1 {
		t.Fatalf("origin calls after tenant A = %d, want 1", got)
	}

	// Tenant A again: cache hit, no origin call.
	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, tenantA); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant A repeat: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 1 {
		t.Fatalf("origin calls after tenant A repeat = %d, want 1 (cache hit)", got)
	}

	// Tenant B requests the same URL+range. It must MISS and go to origin —
	// under no circumstances may it be served tenant A's cached entry.
	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, tenantB); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant B: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 2 {
		t.Fatalf("origin calls after tenant B = %d, want 2 (B must miss A's entry)", got)
	}

	// Both tenants now hold independent entries: a repeat from each hits its
	// own namespace and the origin sees no further calls.
	for name, h := range map[string]http.Header{"A": tenantA, "B": tenantB} {
		if rec := doForwardProxyRequest(proxy, http.MethodGet, target, h); rec.Code != http.StatusPartialContent {
			t.Fatalf("tenant %s repeat: status = %d, want 206", name, rec.Code)
		}
	}
	if got := originCalls.Load(); got != 2 {
		t.Fatalf("origin calls after warm repeats = %d, want 2", got)
	}
}

// TestHandleProxyForgedAccessKeyIDMisses is the regression test for serving a
// warm entry to a request that only copies the victim's access key ID. The
// attacker signs with garbage and either omits the session token or sends one
// of its own. Each attempt must reach the origin, which denies it, and the
// attacker must receive the origin's 403, never the victim's cached bytes.
func TestHandleProxyForgedAccessKeyIDMisses(t *testing.T) {
	for _, blockMode := range []bool{false, true} {
		name := "legacy"
		if blockMode {
			name = "block"
		}
		t.Run(name, func(t *testing.T) {
			const blockSize = 1024
			secret := []byte(strings.Repeat("victim-secret-", 300))
			calls, originURL := newAuthorizingOrigin(t, "ASIAVICTIM", "victim-token", secret)
			proxy := newTestProxy(t)
			proxy.blockMode = blockMode
			proxy.blockSize = blockSize
			proxy.maxSpanBlocks = 8

			target := originURL + "/bucket/org-victim/data.parquet"
			const rangeHeader = "bytes=0-2047"

			rec := doForwardProxyRequest(proxy, http.MethodGet, target, stsRequestHeaders("ASIAVICTIM", "victim-token", rangeHeader))
			if rec.Code != http.StatusPartialContent {
				t.Fatalf("victim: status = %d, want 206 (body: %s)", rec.Code, rec.Body.String())
			}
			rec = doForwardProxyRequest(proxy, http.MethodGet, target, stsRequestHeaders("ASIAVICTIM", "victim-token", rangeHeader))
			if rec.Code != http.StatusPartialContent {
				t.Fatalf("victim repeat: status = %d, want 206", rec.Code)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("origin calls after victim warm-up = %d, want 1 (repeat must be a cache hit)", got)
			}

			forged := map[string]http.Header{
				"no session token":       stsRequestHeaders("ASIAVICTIM", "", rangeHeader),
				"attacker session token": stsRequestHeaders("ASIAVICTIM", "attacker-token", rangeHeader),
			}
			want := calls.Load()
			for attempt, h := range forged {
				rec := doForwardProxyRequest(proxy, http.MethodGet, target, h)
				want++
				body, _ := io.ReadAll(rec.Body)
				if rec.Code != http.StatusForbidden {
					t.Errorf("%s: status = %d, want origin's 403", attempt, rec.Code)
				}
				if strings.Contains(string(body), "victim-secret") {
					t.Errorf("%s: received the victim's cached bytes", attempt)
				}
				if got := calls.Load(); got != want {
					t.Errorf("%s: origin calls = %d, want %d (forged request must reach the origin)", attempt, got, want)
				}
			}
		})
	}
}

// TestHandleProxyUnboundCredentialsBypassCache: a signed request the proxy
// cannot bind to a secret (long-term keys without a session token, SigV2, or
// any other Authorization scheme) is forwarded to the origin on every request
// and never cached, so it can neither be served from nor populate an entry
// that another request could match.
func TestHandleProxyUnboundCredentialsBypassCache(t *testing.T) {
	cases := map[string]string{
		"static sigv4": "AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc",
		"sigv2":        "AWS AKIASTATIC:c2lnbmF0dXJl",
	}
	for name, auth := range cases {
		t.Run(name, func(t *testing.T) {
			proxy := newTestProxy(t)
			var calls atomic.Int32
			_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Header.Get("Authorization") != auth {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("private-bytes"))
			})
			target := originURL + "/bucket/org-a/data.parquet"
			signed := http.Header{"Range": []string{"bytes=0-12"}, "Authorization": []string{auth}}
			bypassesBefore := testutil.ToFloat64(credentialBypassTotal)

			for i := 1; i <= 2; i++ {
				rec := doForwardProxyRequest(proxy, http.MethodGet, target, signed)
				if rec.Code != http.StatusPartialContent || rec.Body.String() != "private-bytes" {
					t.Fatalf("signed request %d: status = %d body = %q, want origin's 206 private-bytes", i, rec.Code, rec.Body.String())
				}
				if got := calls.Load(); got != int32(i) {
					t.Fatalf("origin calls after signed request %d = %d, want %d (must not be cached)", i, got, i)
				}
			}

			if got := testutil.ToFloat64(credentialBypassTotal) - bypassesBefore; got != 2 {
				t.Fatalf("credential bypasses = %v, want 2", got)
			}

			// An unsigned request for the same URL must not find the signed
			// response in the public namespace.
			rec := doForwardProxyRequest(proxy, http.MethodGet, target, http.Header{"Range": []string{"bytes=0-12"}})
			if rec.Code != http.StatusForbidden {
				t.Fatalf("unsigned request: status = %d, want origin's 403", rec.Code)
			}
			if got := calls.Load(); got != 3 {
				t.Fatalf("origin calls after unsigned request = %d, want 3", got)
			}
		})
	}
}

// TestHandleProxyUnsignedRequestsShareCache: requests without an
// Authorization header share one cache namespace (correct for public
// objects).
func TestHandleProxyUnsignedRequestsShareCache(t *testing.T) {
	proxy := newTestProxy(t)

	var originCalls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		serveSyntheticRanged(w, r, []byte("public-object-bytes"))
	})

	target := originURL + "/bucket/public/data.parquet"
	headers := http.Header{"Range": []string{"bytes=0-18"}}

	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, headers); rec.Code != http.StatusPartialContent {
		t.Fatalf("first unsigned: status = %d, want 206", rec.Code)
	}
	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, headers); rec.Code != http.StatusPartialContent {
		t.Fatalf("second unsigned: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 1 {
		t.Fatalf("origin calls = %d, want 1 (unsigned requests share one entry)", got)
	}
}

// TestBlockModeTenantIsolation: the block-aligned path keys blocks by tenant
// scope too. Tenant B reading the same object blocks as a warm tenant A must
// miss and fetch its own span from the origin.
func TestBlockModeTenantIsolation(t *testing.T) {
	const blockSize = 1024
	body := make([]byte, 4*blockSize)
	for i := range body {
		body[i] = byte(i % 251)
	}
	var originCalls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		serveSyntheticRanged(w, r, body)
	}))
	defer origin.Close()

	p, _ := newBlockProxy(t, origin, blockSize)
	p.blockMode = true
	target := origin.URL + "/bucket/org-a/f.parquet"

	get := func(akid, token string) *httptest.ResponseRecorder {
		return doForwardProxyRequest(p, http.MethodGet, target, stsRequestHeaders(akid, token, "bytes=0-2047"))
	}

	if rec := get("ASIATENANTAAAAA", "token-a"); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant A: status = %d, want 206 (body: %s)", rec.Code, rec.Body.String())
	}
	if got := originCalls.Load(); got != 1 {
		t.Fatalf("origin calls after tenant A = %d, want 1", got)
	}
	// Tenant A repeat: warm hit, no origin call.
	if rec := get("ASIATENANTAAAAA", "token-a"); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant A repeat: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 1 {
		t.Fatalf("origin calls after tenant A repeat = %d, want 1 (cache hit)", got)
	}
	// Tenant B: same URL, same range, same blocks — but a different scope, so
	// it must fetch from the origin rather than adopt A's cached blocks.
	if rec := get("ASIATENANTBBBBB", "token-b"); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant B: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 2 {
		t.Fatalf("origin calls after tenant B = %d, want 2 (B must miss A's blocks)", got)
	}
	if rec := get("ASIATENANTBBBBB", "token-b"); rec.Code != http.StatusPartialContent {
		t.Fatalf("tenant B repeat: status = %d, want 206", rec.Code)
	}
	if got := originCalls.Load(); got != 2 {
		t.Fatalf("origin calls after tenant B repeat = %d, want 2", got)
	}
}

// TestBlockModeObjectSizeIsScoped: the object length block mode learns from a
// fill is private metadata. A request outside the filler's scope must reach
// the origin and get its 403, not a local 416 carrying the exact length.
func TestBlockModeObjectSizeIsScoped(t *testing.T) {
	const blockSize = 1024
	body := []byte(strings.Repeat("victim-secret-", 300)) // 4200 bytes
	calls, originURL := newAuthorizingOrigin(t, "ASIAVICTIM", "victim-token", body)
	proxy := newTestProxy(t)
	proxy.blockMode = true
	proxy.blockSize = blockSize
	proxy.maxSpanBlocks = 8
	target := originURL + "/bucket/org-victim/data.parquet"

	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, stsRequestHeaders("ASIAVICTIM", "victim-token", "bytes=0-2047")); rec.Code != http.StatusPartialContent {
		t.Fatalf("victim: status = %d, want 206", rec.Code)
	}
	outsiders := map[string]http.Header{
		"unsigned":      {"Range": []string{"bytes=10000-10999"}},
		"other session": stsRequestHeaders("ASIAVICTIM", "attacker-token", "bytes=10000-10999"),
	}
	for name, h := range outsiders {
		before := calls.Load()
		rec := doForwardProxyRequest(proxy, http.MethodGet, target, h)
		if rec.Code != http.StatusForbidden {
			t.Errorf("%s: status = %d (Content-Range %q), want origin's 403", name, rec.Code, rec.Header().Get("Content-Range"))
		}
		if got := calls.Load(); got == before {
			t.Errorf("%s: answered without asking the origin", name)
		}
	}
}

// TestHandleProxyUnboundCredentialsRetryTransientOrigin: a GET that bypasses
// the cache keeps the origin retry policy cacheable GETs get, so a transient
// S3 503 does not fail the read.
func TestHandleProxyUnboundCredentialsRetryTransientOrigin(t *testing.T) {
	proxy := newTestProxy(t)
	var calls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Error><Code>SlowDown</Code></Error>"))
			return
		}
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("private-bytes"))
	})
	h := http.Header{
		"Range":         []string{"bytes=0-12"},
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
	}
	rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/org-a/data.parquet", h)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "private-bytes" {
		t.Fatalf("status = %d body = %q, want 206 private-bytes after a retry", rec.Code, rec.Body.String())
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("origin calls = %d, want 2", got)
	}
}

// TestCacheGenerationRetiresLegacyEntries: entries written before credential
// binding are addressable by keys anyone can compute from an access key ID,
// so the upgraded proxy must neither derive those keys nor serve those files
// through the peer API, and the files are purged.
func TestCacheGenerationRetiresLegacyEntries(t *testing.T) {
	const url = "http://s3/bucket/org-a/data.parquet"
	legacyKey := func(format string, args ...any) string {
		return fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf(format, args...))))
	}
	// The pre-upgrade formats, computed independently of CacheKey/BlockKey.
	if CacheKey("", url, "bytes=0-9") == legacyKey("%s\x00%s|%s", "", url, "bytes=0-9") {
		t.Fatal("public-namespace CacheKey must differ from the legacy format")
	}
	if BlockKey("", url, 0, 1024) == legacyKey("%s\x00%s|blk|%d|%d", "", url, 0, 1024) {
		t.Fatal("public-namespace BlockKey must differ from the legacy format")
	}

	root := t.TempDir()
	legacy := legacyKey("%s\x00%s|%s", "ASIAVICTIM", url, "bytes=0-9")
	mustWrite := func(path string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("victim-secret"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(filepath.Join(root, legacy))
	mustWrite(filepath.Join(root, ".tmp", "partial"))
	mustWrite(filepath.Join(root, "unrelated.txt"))

	store, err := NewDiskCache(cacheGenerationDir(root), 80)
	if err != nil {
		t.Fatal(err)
	}
	proxy := NewCacheProxy(store, nil, nil)
	rec := httptest.NewRecorder()
	proxy.HandlePeerGet(rec, httptest.NewRequest(http.MethodGet, "/cache/get?key="+legacy, nil))
	if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "victim-secret") {
		t.Fatalf("peer get of a legacy key: status = %d body = %q, want 404", rec.Code, rec.Body.String())
	}

	removed, err := purgeLegacyCache(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 1 {
		t.Fatalf("removed = %d, want 1 legacy entry", removed)
	}
	for _, gone := range []string{legacy, ".tmp"} {
		if _, err := os.Stat(filepath.Join(root, gone)); !os.IsNotExist(err) {
			t.Errorf("%s still exists after purge (err=%v)", gone, err)
		}
	}
	for _, kept := range []string{"unrelated.txt", cacheGeneration} {
		if _, err := os.Stat(filepath.Join(root, kept)); err != nil {
			t.Errorf("%s must survive the purge: %v", kept, err)
		}
	}
}

// TestObjectSizeCacheIsBounded: credential rotation adds one size entry per
// session per object, so the scoped size cache must stay within a fixed
// capacity and drop the least recently used entries.
func TestObjectSizeCacheIsBounded(t *testing.T) {
	p := newTestProxy(t)
	const url = "http://s3/bucket/f.parquet"
	for i := 0; i <= objectSizeCacheEntries; i++ {
		p.rememberObjectSize(fmt.Sprintf("session-%d", i), url, int64(i))
	}
	if got := p.objectSizes.Len(); got != objectSizeCacheEntries {
		t.Fatalf("size cache holds %d entries, want %d", got, objectSizeCacheEntries)
	}
	if _, ok := p.knownObjectSize("session-0", url); ok {
		t.Fatal("oldest session's size must be evicted")
	}
	if size, ok := p.knownObjectSize(fmt.Sprintf("session-%d", objectSizeCacheEntries), url); !ok || size != objectSizeCacheEntries {
		t.Fatalf("newest size = %d, %v; want %d, true", size, ok, objectSizeCacheEntries)
	}
}

// TestHandleProxyUnboundCredentialsGETWithBodyNotRetried: a body cannot be
// replayed once the first attempt consumed it, so a bypassed GET that carries
// one is forwarded once and the origin's answer is returned as is.
func TestHandleProxyUnboundCredentialsGETWithBodyNotRetried(t *testing.T) {
	proxy := newTestProxy(t)
	var calls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	req := httptest.NewRequest(http.MethodGet, originURL+"/bucket/org-a/data.parquet", strings.NewReader("payload"))
	req.Host = req.URL.Host
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	rec := httptest.NewRecorder()
	proxy.HandleProxy(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want origin's 503", rec.Code)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("origin calls = %d, want 1 (a GET with a body must not be retried)", got)
	}
}

// TestHandleProxyUnboundCredentialsLargeTerminalError: a terminal origin error
// on a bypassed GET reaches the client intact even when its body exceeds the
// error-body buffer, which only bounds what the proxy holds in memory.
func TestHandleProxyUnboundCredentialsLargeTerminalError(t *testing.T) {
	proxy := newTestProxy(t)
	body := strings.Repeat("x", originErrorBodyCap+4096)
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(body))
	})
	h := http.Header{
		"Range":         []string{"bytes=0-12"},
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
	}
	rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/org-a/data.parquet", h)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", rec.Code)
	}
	if rec.Body.Len() != len(body) {
		t.Fatalf("body length = %d, want %d", rec.Body.Len(), len(body))
	}
}

// TestHandleProxyUnboundCredentialsAbortsTruncatedBody: once a bypassed GET
// has started streaming, an origin that drops the connection mid-body must
// break the client's response, not end it cleanly with bytes missing.
func TestHandleProxyUnboundCredentialsAbortsTruncatedBody(t *testing.T) {
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_, _ = buf.WriteString("HTTP/1.1 206 Partial Content\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n")
		_ = buf.Flush()
		_ = conn.Close()
	})
	proxySrv := httptest.NewServer(http.HandlerFunc(newTestProxy(t).HandleProxy))
	t.Cleanup(proxySrv.Close)
	proxyURL, _ := neturl.Parse(proxySrv.URL)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}

	req, _ := http.NewRequest(http.MethodGet, originURL+"/bucket/org-a/data.parquet", nil)
	req.Header.Set("Range", "bytes=0-99")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	resp, err := client.Do(req)
	if err != nil {
		return // the response broke before headers, which also signals the failure
	}
	defer func() { _ = resp.Body.Close() }()
	if body, err := io.ReadAll(resp.Body); err == nil {
		t.Fatalf("client read %q with no error; a truncated origin body must abort the response", body)
	}
}

// TestBlockModeWarmTailAfterSizeEviction: a range that starts in the cached
// tail block and extends past EOF is fully cached. Losing the remembered
// object size must not send it to the origin.
func TestBlockModeWarmTailAfterSizeEviction(t *testing.T) {
	const blockSize = 1024
	body := make([]byte, 4200)
	for i := range body {
		body[i] = byte(i % 251)
	}
	var calls atomic.Int32
	var originDown atomic.Bool
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if originDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		serveSyntheticRanged(w, r, body)
	})
	proxy := newTestProxy(t)
	proxy.blockMode = true
	proxy.blockSize = blockSize
	proxy.maxSpanBlocks = 8
	target := originURL + "/bucket/public/data.parquet"

	if rec := doForwardProxyRequest(proxy, http.MethodGet, target, http.Header{"Range": []string{"bytes=0-4199"}}); rec.Code != http.StatusPartialContent {
		t.Fatalf("fill: status = %d, want 206", rec.Code)
	}
	proxy.objectSizes.Purge()
	originDown.Store(true)
	before := calls.Load()

	rec := doForwardProxyRequest(proxy, http.MethodGet, target, http.Header{"Range": []string{"bytes=4100-6000"}})
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("warm tail read: status = %d, want 206 from cache", rec.Code)
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes 4100-4199/4200" {
		t.Errorf("Content-Range = %q, want bytes 4100-4199/4200", got)
	}
	if !bytes.Equal(rec.Body.Bytes(), body[4100:]) {
		t.Errorf("body mismatch: got %d bytes", rec.Body.Len())
	}
	if got := calls.Load() - before; got != 0 {
		t.Errorf("origin calls = %d, want 0", got)
	}
}

// TestBlockModePeerTailClampsRange: a short tail block fetched from a peer
// bounds the range just like a local one, so the first read past EOF does
// not ask the origin for blocks that cannot exist.
func TestBlockModePeerTailClampsRange(t *testing.T) {
	const blockSize = 1024
	body := make([]byte, 4200)
	for i := range body {
		body[i] = byte(i % 251)
	}
	var calls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	target := originURL + "/bucket/public/data.parquet"

	peerStore := newTestCache(t)
	if _, err := peerStore.PutStream(BlockKey("", target, 4, blockSize), bytes.NewReader(body[4*blockSize:])); err != nil {
		t.Fatal(err)
	}
	peer := NewCacheProxy(peerStore, nil, nil)
	mux := http.NewServeMux()
	mux.HandleFunc("/cache/has", peer.HandlePeerHas)
	mux.HandleFunc("/cache/get", peer.HandlePeerGet)
	peerSrv := httptest.NewServer(mux)
	t.Cleanup(peerSrv.Close)

	proxy := NewCacheProxy(newTestCache(t), peerManagerWith([]string{strings.TrimPrefix(peerSrv.URL, "http://")}), nil)
	proxy.originRetryInitialBackoff = 0
	proxy.originRetryMaxBackoff = 0
	proxy.blockMode = true
	proxy.blockSize = blockSize
	proxy.maxSpanBlocks = 8

	rec := doForwardProxyRequest(proxy, http.MethodGet, target, http.Header{"Range": []string{"bytes=4100-6000"}})
	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206 from the peer's tail block", rec.Code)
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes 4100-4199/4200" {
		t.Errorf("Content-Range = %q, want bytes 4100-4199/4200", got)
	}
	if !bytes.Equal(rec.Body.Bytes(), body[4100:]) {
		t.Errorf("body mismatch: got %d bytes", rec.Body.Len())
	}
	if got := calls.Load(); got != 0 {
		t.Errorf("origin calls = %d, want 0", got)
	}
}

// TestOpenCacheGenerationReclaimsLegacySpace: a disk filled by the legacy
// cache can make creating the new generation fail. Startup must reclaim the
// legacy files and try again rather than exit on every restart.
func TestOpenCacheGenerationReclaimsLegacySpace(t *testing.T) {
	root := t.TempDir()
	legacy := filepath.Join(root, strings.Repeat("ef", 32))
	if err := os.WriteFile(legacy, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	store, err := openCacheGeneration(context.Background(), root, func() (*DiskCache, error) {
		attempts++
		if attempts == 1 {
			return nil, fmt.Errorf("create cache dir: %w", &os.PathError{Op: "mkdir", Path: cacheGenerationDir(root), Err: syscall.ENOSPC})
		}
		if _, err := os.Stat(legacy); !os.IsNotExist(err) {
			t.Errorf("legacy entry must be purged before the retry (err=%v)", err)
		}
		return NewDiskCache(cacheGenerationDir(root), 80)
	})
	if err != nil || store == nil {
		t.Fatalf("openCacheGeneration = %v, %v; want a store after reclaiming space", store, err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}

	// Any other failure is returned as is, without a purge or a retry.
	attempts = 0
	other := errors.New("permission denied")
	if _, err := openCacheGeneration(context.Background(), root, func() (*DiskCache, error) {
		attempts++
		return nil, other
	}); !errors.Is(err, other) || attempts != 1 {
		t.Fatalf("non-space failure: err = %v after %d attempts, want it returned after 1", err, attempts)
	}
}

// TestPurgeLegacyCacheContinuesPastFailures: one undeletable legacy file must
// not leave every later one on disk. The failure is reported after the scan,
// without the key.
func TestPurgeLegacyCacheContinuesPastFailures(t *testing.T) {
	root := t.TempDir()
	stuck := strings.Repeat("0a", 32)
	for i := 0; i < 5; i++ {
		name := strings.Repeat(fmt.Sprintf("%02x", i+1), 32)
		if err := os.WriteFile(filepath.Join(root, name), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, stuck), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	prev := removeLegacyFile
	removeLegacyFile = func(path string) error {
		if filepath.Base(path) == stuck {
			return &os.PathError{Op: "remove", Path: path, Err: syscall.EBUSY}
		}
		return os.Remove(path)
	}
	t.Cleanup(func() { removeLegacyFile = prev })

	removed, err := purgeLegacyCache(context.Background(), root)
	if removed != 5 {
		t.Fatalf("removed = %d, want 5", removed)
	}
	if err == nil || !errors.Is(err, syscall.EBUSY) || strings.Contains(err.Error(), stuck) || !strings.Contains(err.Error(), "1 legacy cache entries") {
		t.Fatalf("err = %v, want the EBUSY failure without the key", err)
	}
}

// TestCacheAndBlockKeyFormatsAreDistinct: an exact-range key must never equal
// a block key, whatever Range value a client sends, or an unparseable Range
// could fill a block entry with bytes from the wrong offset.
func TestCacheAndBlockKeyFormatsAreDistinct(t *testing.T) {
	const url = "http://s3/bucket/f.parquet"
	for _, scope := range []string{"", "scope"} {
		if CacheKey(scope, url, "blk|3|1024") == BlockKey(scope, url, 3, 1024) {
			t.Fatalf("scope %q: Range %q collides with block 3", scope, "blk|3|1024")
		}
	}
	// The URL / Range boundary must be unambiguous too.
	if CacheKey("", url+"?a=1|bytes=0-9", "") == CacheKey("", url+"?a=1", "bytes=0-9") {
		t.Fatal("URL / Range boundary must be unambiguous")
	}
}

// TestPurgeLegacyCacheContinuesPastStagingFailure: a staging directory that
// cannot be removed must not stop the committed-file purge, which is what
// frees space for an ENOSPC retry.
func TestPurgeLegacyCacheContinuesPastStagingFailure(t *testing.T) {
	root := t.TempDir()
	staging := filepath.Join(root, ".tmp")
	if err := os.MkdirAll(filepath.Join(staging, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "sub", "partial"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(staging, "sub"), 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(staging, "sub"), 0o750) })
	if os.Remove(filepath.Join(staging, "sub", "partial")) == nil {
		t.Skip("running with privileges that ignore directory permissions")
	}
	legacy := filepath.Join(root, strings.Repeat("ab", 32))
	if err := os.WriteFile(legacy, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	removed, err := purgeLegacyCache(context.Background(), root)
	if removed != 1 {
		t.Fatalf("removed = %d, want the committed legacy entry", removed)
	}
	if err == nil {
		t.Fatal("the staging failure must still be reported")
	}
	if _, statErr := os.Stat(legacy); !os.IsNotExist(statErr) {
		t.Fatalf("legacy entry still exists (err=%v)", statErr)
	}
}

// TestHandleProxySSECRequestsBypassCache: an SSE-C read carries a decryption
// key the cache key cannot include, so it is never cached. Otherwise a caller
// holding only a presigned URL would get the decrypted bytes.
func TestHandleProxySSECRequestsBypassCache(t *testing.T) {
	const keyHeader = "X-Amz-Server-Side-Encryption-Customer-Key"
	for _, blockMode := range []bool{false, true} {
		var calls atomic.Int32
		_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Header.Get(keyHeader) != "customer-key" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			serveSyntheticRanged(w, r, []byte("plaintext-bytes"))
		})
		proxy := newTestProxy(t)
		proxy.blockMode = blockMode
		proxy.blockSize = 8
		proxy.maxSpanBlocks = 8
		target := originURL + "/bucket/public/data.parquet?X-Amz-Signature=presigned"
		withKey := http.Header{"Range": []string{"bytes=0-9"}, keyHeader: []string{"customer-key"}}
		if rec := doForwardProxyRequest(proxy, http.MethodGet, target, withKey); rec.Code != http.StatusPartialContent {
			t.Fatalf("block=%v: SSE-C read: status = %d, want 206", blockMode, rec.Code)
		}
		rec := doForwardProxyRequest(proxy, http.MethodGet, target, http.Header{"Range": []string{"bytes=0-9"}})
		if rec.Code != http.StatusBadRequest || strings.Contains(rec.Body.String(), "plaintext") {
			t.Fatalf("block=%v: read without the key: status = %d body = %q, want the origin's 400", blockMode, rec.Code, rec.Body.String())
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("block=%v: origin calls = %d, want 2", blockMode, got)
		}
	}
}

// TestHandleProxyAbortsTruncatedErrorResponse: a terminal error whose body
// breaks mid-stream must not reach the client as a complete response.
func TestHandleProxyAbortsTruncatedErrorResponse(t *testing.T) {
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		_, _ = buf.WriteString("HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n7\r\n<Error>\r\n")
		_ = buf.Flush()
		_ = conn.Close()
	})
	proxySrv := httptest.NewServer(http.HandlerFunc(newTestProxy(t).HandleProxy))
	t.Cleanup(proxySrv.Close)
	proxyURL, _ := neturl.Parse(proxySrv.URL)
	client := &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxyURL)}}
	req, _ := http.NewRequest(http.MethodGet, originURL+"/bucket/org-a/data.parquet", nil)
	req.Header.Set("Range", "bytes=0-9")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")
	resp, err := client.Do(req)
	if err != nil {
		return // broke before headers, which also signals the failure
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusForbidden {
		if body, err := io.ReadAll(resp.Body); err == nil {
			t.Fatalf("client read a complete 403 %q from a truncated origin response", body)
		}
	}
}

// TestHandleProxyUnboundCredentialsFinalRetryStreamsOriginError: once the
// retries are spent, the last origin error goes through the bounded
// forwarding path. A body that breaks early becomes a 502 instead of a
// complete-looking partial 503, and a body past the error-body buffer
// reaches the client intact.
func TestHandleProxyUnboundCredentialsFinalRetryStreamsOriginError(t *testing.T) {
	h := http.Header{
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
	}
	t.Run("truncated", func(t *testing.T) {
		proxy := newTestProxy(t)
		var calls atomic.Int32
		_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Err"))
		})
		rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/org-a/data.parquet", h)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d body = %q, want 502", rec.Code, rec.Body.String())
		}
		if got := calls.Load(); got != int32(proxy.originRetryMaxAttempts) {
			t.Fatalf("origin calls = %d, want %d", got, proxy.originRetryMaxAttempts)
		}
	})
	t.Run("large", func(t *testing.T) {
		proxy := newTestProxy(t)
		body := strings.Repeat("x", originErrorBodyCap+4096)
		_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(body))
		})
		rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/org-a/data.parquet", h)
		if rec.Code != http.StatusServiceUnavailable || rec.Body.Len() != len(body) {
			t.Fatalf("status = %d body length = %d, want 503 with %d bytes", rec.Code, rec.Body.Len(), len(body))
		}
	})
}

// TestHandleProxyForwardsUncachedWhileLegacyPurgeRuns: until the previous
// generation's files are deleted, the new generation's free-space budget can
// overstate the disk, so a cache fill could fail an otherwise good S3 read.
// Cacheable reads are forwarded uncached until the purge finishes, in both
// cache modes.
func TestHandleProxyForwardsUncachedWhileLegacyPurgeRuns(t *testing.T) {
	for _, blockMode := range []bool{false, true} {
		body := []byte("0123456789abcdefghij")
		var calls atomic.Int32
		lastRange := make(chan string, 4)
		_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			lastRange <- r.Header.Get("Range")
			serveSyntheticRanged(w, r, body)
		})
		proxy := newTestProxy(t)
		proxy.blockMode = blockMode
		proxy.blockSize = 8
		proxy.maxSpanBlocks = 8
		proxy.legacyPurgeRunning.Store(true)
		h := http.Header{"Range": []string{"bytes=10-19"}}
		get := func() {
			t.Helper()
			rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/public/data.parquet", h)
			if rec.Code != http.StatusPartialContent || rec.Body.String() != "abcdefghij" {
				t.Fatalf("block mode %v: got %d %q, want 206 abcdefghij", blockMode, rec.Code, rec.Body.String())
			}
		}
		get()
		get()
		if got := calls.Load(); got != 2 {
			t.Fatalf("block mode %v: origin calls during purge = %d, want 2 (uncached)", blockMode, got)
		}
		<-lastRange
		<-lastRange
		proxy.legacyPurgeRunning.Store(false)
		get()
		// Block mode fetches the aligned span of blocks 1-2 once the purge
		// is done; exact-range mode fetches the requested span.
		wantRange := "bytes=10-19"
		if blockMode {
			wantRange = "bytes=8-23"
		}
		if got := <-lastRange; got != wantRange {
			t.Fatalf("block mode %v: first fetch after purge asked for %q, want %q", blockMode, got, wantRange)
		}
		get()
		if got := calls.Load(); got != 3 {
			t.Fatalf("block mode %v: origin calls after purge = %d, want 3 (cached again)", blockMode, got)
		}
	}
}

// TestHandleProxyUnboundCredentialsRetryReusesConnection: a retried S3 error
// body is drained, so the retry reuses the connection instead of opening a
// new one while the origin is throttling.
func TestHandleProxyUnboundCredentialsRetryReusesConnection(t *testing.T) {
	var calls, conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Error><Code>SlowDown</Code></Error>"))
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	proxy := newTestProxy(t)
	h := http.Header{
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
	}
	rec := doForwardProxyRequest(proxy, http.MethodGet, srv.URL+"/bucket/org-a/data.parquet", h)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("status = %d body = %q, want 200 ok after a retry", rec.Code, rec.Body.String())
	}
	if got := conns.Load(); got != 1 {
		t.Fatalf("origin connections = %d, want 1 (retry reuses the connection)", got)
	}
}

// TestPurgeLegacyCacheRemovesRetiredGenerations: entries from a retired
// generation may have been filled from responses that did not match their
// key, so the purge deletes those directories too and keeps the current one.
func TestPurgeLegacyCacheRemovesRetiredGenerations(t *testing.T) {
	root := t.TempDir()
	key := strings.Repeat("a", 64)
	for _, dir := range append(append([]string{}, retiredCacheGenerations...), cacheGeneration) {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, dir, key), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	removed, err := purgeLegacyCache(context.Background(), root)
	if err != nil {
		t.Fatal(err)
	}
	// The count drives the completion log, so retired entries are counted.
	if removed != len(retiredCacheGenerations) {
		t.Fatalf("removed = %d, want %d (one entry per retired generation)", removed, len(retiredCacheGenerations))
	}
	if len(retiredCacheGenerations) == 0 || retiredCacheGenerations[0] != "g2" {
		t.Fatalf("retired generations = %v, want g2 retired", retiredCacheGenerations)
	}
	for _, dir := range retiredCacheGenerations {
		if _, err := os.Stat(filepath.Join(root, dir)); !os.IsNotExist(err) {
			t.Errorf("retired generation %s still exists (err=%v)", dir, err)
		}
	}
	if _, err := os.Stat(filepath.Join(root, cacheGeneration, key)); err != nil {
		t.Errorf("current generation entry must survive: %v", err)
	}
}

// TestHandleProxyRetryDrainIsTimeBounded: draining a retried error body is
// best effort, so an origin that stalls mid-body cannot hold up the retry
// until the origin timeout.
func TestHandleProxyRetryDrainIsTimeBounded(t *testing.T) {
	var calls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Err"))
			_ = http.NewResponseController(w).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		}
		_, _ = w.Write([]byte("ok"))
	})
	proxy := newTestProxy(t)
	h := http.Header{
		"Authorization": []string{"AWS4-HMAC-SHA256 Credential=AKIASTATIC/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
	}
	start := time.Now()
	rec := doForwardProxyRequest(proxy, http.MethodGet, originURL+"/bucket/org-a/data.parquet", h)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("status = %d body = %q, want 200 ok after a retry", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("retry took %v; a stalled error body must not delay it", elapsed)
	}
}

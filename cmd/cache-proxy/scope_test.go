package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

const testSessionToken = "FwoGZXIvYXdzEXAMPLE/session/token+0123456789abcdefghijklmnopqrstuvwxyz=="

// sigv4Header is a syntactically complete SigV4 Authorization header for the
// given access key ID. The signature is not verified by anything in this
// file; the authenticating origin lives in s3_fake_test.go.
func sigv4Header(accessKeyID string) string {
	return "AWS4-HMAC-SHA256 Credential=" + accessKeyID + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=abc"
}

// stsHeaders are the credential headers of an STS-signed request.
func stsHeaders(accessKeyID, sessionToken string) http.Header {
	return http.Header{
		"Authorization":        []string{sigv4Header(accessKeyID)},
		"X-Amz-Security-Token": []string{sessionToken},
	}
}

func TestClassifyRequest(t *testing.T) {
	const akid = "ASIAEXAMPLE123"
	wantSTS := stsScope(akid, testSessionToken)

	cases := []struct {
		name      string
		url       string
		header    http.Header
		wantClass string
		wantScope string // "" means not cacheable
	}{
		{
			name:      "sts credentials",
			header:    stsHeaders(akid, testSessionToken),
			wantClass: credentialClassSTS, wantScope: wantSTS,
		},
		{
			name: "sts credentials, components without spaces",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 Credential=" + akid + "/20260101/us-east-1/s3/aws4_request,SignedHeaders=host,Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: credentialClassSTS, wantScope: wantSTS,
		},
		{name: "no credentials", wantClass: credentialClassAnonymous, wantScope: anonymousScope},
		{
			name:      "list query without credentials",
			url:       "http://s3/bucket?list-type=2&prefix=org-a/",
			wantClass: credentialClassAnonymous, wantScope: anonymousScope,
		},
		{
			name:      "static key: sigv4 without a session token",
			header:    http.Header{"Authorization": []string{sigv4Header("AKIAEXAMPLE")}},
			wantClass: bypassStaticCredentials,
		},
		{
			name: "empty session token",
			header: http.Header{
				"Authorization":        []string{sigv4Header(akid)},
				"X-Amz-Security-Token": []string{""},
			},
			wantClass: bypassStaticCredentials,
		},
		{
			name:      "session token without authorization",
			header:    http.Header{"X-Amz-Security-Token": []string{testSessionToken}},
			wantClass: bypassAmbiguousCredentials,
		},
		{
			name: "two authorization headers",
			header: http.Header{
				"Authorization":        []string{sigv4Header(akid), sigv4Header("ASIAOTHER")},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassAmbiguousCredentials,
		},
		{
			name: "two session tokens",
			header: http.Header{
				"Authorization":        []string{sigv4Header(akid)},
				"X-Amz-Security-Token": []string{testSessionToken, "another"},
			},
			wantClass: bypassAmbiguousCredentials,
		},
		{name: "bearer", header: http.Header{"Authorization": []string{"Bearer token"}}, wantClass: bypassUnsupportedAuth},
		{name: "cookie without authorization", header: http.Header{"Cookie": []string{"session=abc"}}, wantClass: bypassUnsupportedAuth},
		{name: "api key without authorization", header: http.Header{"X-Api-Key": []string{"abc"}}, wantClass: bypassUnsupportedAuth},
		{
			name:      "x-amz header without authorization",
			header:    http.Header{"X-Amz-Request-Payer": []string{"requester"}},
			wantClass: bypassUnsupportedAuth,
		},
		{
			name:      "sse-c key without authorization",
			header:    http.Header{"X-Amz-Server-Side-Encryption-Customer-Key": []string{"a2V5"}},
			wantClass: bypassUnsupportedAuth,
		},
		{
			name: "sse-c key with sts credentials",
			header: func() http.Header {
				h := stsHeaders(akid, testSessionToken)
				h.Set("X-Amz-Server-Side-Encryption-Customer-Key", "a2V5")
				return h
			}(),
			wantClass: bypassUnsupportedAuth,
		},
		{
			name:      "ordinary headers without credentials",
			header:    http.Header{"User-Agent": []string{"duckdb"}, "Range": []string{"bytes=0-9"}, "Accept": []string{"*/*"}},
			wantClass: credentialClassAnonymous, wantScope: anonymousScope,
		},
		{name: "empty authorization", header: http.Header{"Authorization": []string{""}}, wantClass: bypassUnsupportedAuth},
		{name: "sigv2", header: http.Header{"Authorization": []string{"AWS AKIAEXAMPLE:c2lnbmF0dXJl"}}, wantClass: bypassUnsupportedAuth},
		{
			name: "sigv4a",
			header: http.Header{
				"Authorization":        []string{"AWS4-ECDSA-P256-SHA256 Credential=" + akid + "/20260101/s3/aws4_request, SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassUnsupportedAuth,
		},
		{
			name: "algorithm without credential",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			name: "credential without scope path",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 Credential=" + akid + ", SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			name: "empty access key id",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 Credential=/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			// Which Credential would the origin read? Not cached, so it does
			// not matter.
			name: "two credential components",
			header: http.Header{
				"Authorization": []string{"AWS4-HMAC-SHA256 Credential=ASIAVICTIM/20260101/us-east-1/s3/aws4_request, " +
					"Credential=" + akid + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			name: "credential smuggled inside another component",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 Foo=Credential=ASIAVICTIM/x, Credential=" + akid + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			name: "missing signature",
			header: http.Header{
				"Authorization":        []string{"AWS4-HMAC-SHA256 Credential=" + akid + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host"},
				"X-Amz-Security-Token": []string{testSessionToken},
			},
			wantClass: bypassMalformedAuth,
		},
		{
			name:      "sigv4 presigned url",
			url:       "http://s3/bucket/f?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ASIAEXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=abc",
			wantClass: bypassPresignedURL,
		},
		{
			name:      "presigned parameter in lower case",
			url:       "http://s3/bucket/f?x-amz-signature=abc",
			wantClass: bypassPresignedURL,
		},
		{
			name:      "presigned parameter with an escaped name",
			url:       "http://s3/bucket/f?X%2DAmz%2DSignature=abc",
			wantClass: bypassPresignedURL,
		},
		{
			name:      "sigv2 presigned url",
			url:       "http://s3/bucket/f?AWSAccessKeyId=AKIAEXAMPLE&Expires=1700000000&Signature=abc",
			wantClass: bypassPresignedURL,
		},
		{
			name:      "session token in the query",
			url:       "http://s3/bucket/f?X-Amz-Security-Token=" + url.QueryEscape(testSessionToken),
			wantClass: bypassPresignedURL,
		},
		{
			name:      "query that does not parse",
			url:       "http://s3/bucket/f?a=%zz",
			wantClass: bypassPresignedURL,
		},
		{
			name:      "presigned url with sts headers too",
			url:       "http://s3/bucket/f?X-Amz-Signature=abc",
			header:    stsHeaders(akid, testSessionToken),
			wantClass: bypassPresignedURL,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			target := c.url
			if target == "" {
				target = "http://s3/bucket/f"
			}
			r := httptest.NewRequest(http.MethodGet, target, nil)
			for k, vv := range c.header {
				r.Header[k] = vv
			}
			got := classifyRequest(r)
			if got.class != c.wantClass {
				t.Errorf("class = %q, want %q", got.class, c.wantClass)
			}
			if got.cacheable != (c.wantScope != "") {
				t.Errorf("cacheable = %v, want %v", got.cacheable, c.wantScope != "")
			}
			if got.scope != c.wantScope {
				t.Errorf("scope = %q, want %q", got.scope, c.wantScope)
			}
		})
	}
}

// TestSTSScopeNeedsTheSessionToken: the access key ID alone must not select
// a scope, and the raw credential material must not appear in it.
func TestSTSScopeNeedsTheSessionToken(t *testing.T) {
	const akid = "ASIAEXAMPLE123"
	scope := stsScope(akid, testSessionToken)
	if scope != stsScope(akid, testSessionToken) {
		t.Fatal("stsScope must be deterministic: peers and restarts depend on it")
	}
	if scope == stsScope(akid, testSessionToken+"x") {
		t.Fatal("a different session token must give a different scope")
	}
	if scope == stsScope(akid+"x", testSessionToken) {
		t.Fatal("a different access key ID must give a different scope")
	}
	// Length prefixes: moving a byte across the field boundary is a
	// different credential set.
	if stsScope("ASIAAB", "Ctoken") == stsScope("ASIAABC", "token") {
		t.Fatal("field boundary is ambiguous")
	}
	if strings.Contains(scope, akid) || strings.Contains(scope, testSessionToken) {
		t.Fatalf("scope %q contains raw credential material", scope)
	}
	if !strings.HasPrefix(scope, stsScopePrefix) {
		t.Fatalf("scope %q lacks the versioned prefix", scope)
	}
}

// TestScopedKeysNeverEqualLegacyKeys: no current scope may reproduce a key
// of the previous key format, whose scope was the access key ID (or "")
// cut at the first "/".
func TestScopedKeysNeverEqualLegacyKeys(t *testing.T) {
	const akid = "ASIAEXAMPLE123"
	const target = "http://s3/bucket/org-a/data.parquet"
	const rng = "bytes=0-1023"
	const blockSize = 8 << 20

	current := []string{stsScope(akid, testSessionToken), anonymousScope}
	legacy := []string{akid, ""}
	for _, scope := range current {
		// The old parser returned the text before the first "/", so a scope
		// containing "/" was unreachable for it whatever header it was fed.
		if !strings.Contains(scope, "/") {
			t.Errorf("scope %q has no '/': an older proxy could be made to compute it", scope)
		}
		for _, old := range legacy {
			if CacheKey(scope, target, rng) == CacheKey(old, target, rng) {
				t.Errorf("CacheKey under scope %q equals the legacy key for %q", scope, old)
			}
			if BlockKey(scope, target, 0, blockSize) == BlockKey(old, target, 0, blockSize) {
				t.Errorf("BlockKey under scope %q equals the legacy key for %q", scope, old)
			}
		}
	}
}

// TestCacheKeyTenantScope: the tenant scope is part of the cache key. Two
// scopes reading the same URL+range must produce different keys, and a key
// is deterministic for a fixed scope.
func TestCacheKeyTenantScope(t *testing.T) {
	const url = "http://s3/bucket/org-a/data.parquet"
	const rng = "bytes=0-1023"
	scopeA := stsScope("ASIAAAAA", "token-a")
	scopeB := stsScope("ASIABBBB", "token-b")
	a := CacheKey(scopeA, url, rng)
	b := CacheKey(scopeB, url, rng)
	if a == b {
		t.Fatal("different credential sets must produce different cache keys")
	}
	if a != CacheKey(scopeA, url, rng) {
		t.Fatal("CacheKey must be deterministic for a fixed scope")
	}
	unsigned := CacheKey(anonymousScope, url, rng)
	if unsigned == a || unsigned == b {
		t.Fatal("unsigned requests must not collide with a signed tenant namespace")
	}

	if BlockKey(scopeA, url, 0, 8<<20) == BlockKey(scopeB, url, 0, 8<<20) {
		t.Fatal("different credential sets must produce different block keys")
	}
	if BlockKey(anonymousScope, url, 0, 8<<20) == BlockKey(scopeA, url, 0, 8<<20) {
		t.Fatal("unsigned requests must not collide with a signed tenant block namespace")
	}
}

// TestScopeLogID: the logged ID identifies a scope without being the scope.
func TestScopeLogID(t *testing.T) {
	scope := stsScope("ASIAEXAMPLE123", testSessionToken)
	id := scopeLogID(scope)
	if len(id) != 16 {
		t.Fatalf("scope log ID %q: want 16 hex characters", id)
	}
	if id != scopeLogID(scope) {
		t.Fatal("scope log ID must be stable so hits can be attributed across pods and restarts")
	}
	if strings.Contains(scope, id) {
		t.Fatal("scope log ID is a substring of the scope; it must be a separate one-way hash")
	}
	if id == scopeLogID(stsScope("ASIAEXAMPLE123", testSessionToken+"x")) {
		t.Fatal("different scopes must have different log IDs")
	}
	if got := scopeLogID(anonymousScope); got != credentialClassAnonymous {
		t.Fatalf("anonymous scope log ID = %q", got)
	}
	key := CacheKey(scope, "http://s3/bucket/f", "bytes=0-1")
	if got := cacheKeyLogID(key); len(got) != 16 || !strings.HasPrefix(key, got) {
		t.Fatalf("cacheKeyLogID(%q) = %q", key, got)
	}
}

func TestLogURLRedactsQueryAuth(t *testing.T) {
	cases := []struct{ in, want string }{
		{"http://s3/bucket/f.parquet", "http://s3/bucket/f.parquet"},
		{"http://s3/bucket?list-type=2&prefix=org-a/", "http://s3/bucket?list-type=2&prefix=org-a/"},
		{
			"http://s3/bucket/f?X-Amz-Credential=ASIAEXAMPLE%2F20260101&X-Amz-Security-Token=SECRETTOKEN&X-Amz-Signature=deadbeef&versionId=7",
			"http://s3/bucket/f?X-Amz-Credential=REDACTED&X-Amz-Security-Token=REDACTED&X-Amz-Signature=REDACTED&versionId=REDACTED",
		},
		{
			"http://s3/bucket/f?AWSAccessKeyId=AKIAEXAMPLE&Expires=1700000000&Signature=c2ln",
			"http://s3/bucket/f?AWSAccessKeyId=REDACTED&Expires=REDACTED&Signature=REDACTED",
		},
		{"http://user:hunter2@s3/bucket/f", "http://user:xxxxx@s3/bucket/f"},
	}
	for _, c := range cases {
		u, err := url.Parse(c.in)
		if err != nil {
			t.Fatal(err)
		}
		if got := logURL(u); got != c.want {
			t.Errorf("logURL(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestOriginErrorSummaryDropsEchoedCredentials(t *testing.T) {
	body := []byte(`<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated does not match the signature you provided.</Message>` +
		`<AWSAccessKeyId>ASIAEXAMPLE123</AWSAccessKeyId><StringToSign>AWS4-HMAC-SHA256 20260101T000000Z</StringToSign>` +
		`<SignatureProvided>deadbeef</SignatureProvided><CanonicalRequest>x-amz-security-token:` + testSessionToken + `</CanonicalRequest></Error>`)
	got := originErrorSummary(body)
	want := "SignatureDoesNotMatch: The request signature we calculated does not match the signature you provided."
	if got != want {
		t.Fatalf("summary = %q, want %q", got, want)
	}
	oe := &originStatusError{status: http.StatusForbidden, body: body}
	for _, leaked := range []string{"ASIAEXAMPLE123", "deadbeef", testSessionToken} {
		if strings.Contains(oe.Error(), leaked) {
			t.Errorf("originStatusError.Error() contains %q", leaked)
		}
	}
	if got := originErrorSummary([]byte(testSessionToken)); strings.Contains(got, testSessionToken) || !strings.Contains(got, "bytes") {
		t.Errorf("summary of an unrecognized body = %q, want its length only", got)
	}
	long := []byte("<Error><Code>AccessDenied</Code><Message>" + strings.Repeat("m", 1000) + "</Message></Error>")
	if got := originErrorSummary(long); len(got) > 300 || !strings.HasSuffix(got, "...(truncated)") {
		t.Errorf("long message not capped: %d bytes", len(got))
	}
}

// TestObjectSizeCacheIsScopedAndBounded: sizes do not cross scopes, and the
// map stays bounded although scopes change with every credential set.
func TestObjectSizeCacheIsScopedAndBounded(t *testing.T) {
	const target = "http://s3/bucket/org-a/data.parquet"
	sizes := &objectSizeCache{generationEntries: 8}

	sizes.remember("scope-a", target, 4196)
	if got, ok := sizes.known("scope-a", target); !ok || got != 4196 {
		t.Fatalf("own scope: got %d, %v", got, ok)
	}
	for _, other := range []string{"scope-b", anonymousScope, ""} {
		if _, ok := sizes.known(other, target); ok {
			t.Fatalf("scope %q can read a size learned by another scope", other)
		}
	}
	sizes.remember("scope-a", target, -1)
	if got, _ := sizes.known("scope-a", target); got != 4196 {
		t.Fatalf("a negative size overwrote a valid one: %d", got)
	}

	for i := 0; i < 1000; i++ {
		sizes.remember("scope-"+strings.Repeat("x", i%7)+string(rune('a'+i%26)), target+"/"+strings.Repeat("y", i%13), int64(i))
		// A size in active use survives generation turnover.
		if _, ok := sizes.known("scope-a", target); !ok {
			t.Fatalf("recently used size was dropped after %d inserts", i)
		}
		if got := sizes.len(); got > 16 {
			t.Fatalf("size map holds %d entries, want at most two generations of 8", got)
		}
	}
}

// TestHandleProxyTenantIsolation: a warm cache entry for one credential set
// must never be served to another. Same URL, same Range: a different access
// key ID, the same access key ID with a different session token, and the
// access key ID with no token at all must each go to the origin.
func TestHandleProxyTenantIsolation(t *testing.T) {
	proxy := newTestProxy(t)

	var originCalls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("tenant-shared-object-bytes"))
	})

	target := originURL + "/bucket/org-a/data.parquet"
	get := func(credentials http.Header) *httptest.ResponseRecorder {
		headers := credentials.Clone()
		if headers == nil {
			headers = http.Header{}
		}
		headers.Set("Range", "bytes=0-24")
		return doForwardProxyRequest(proxy, http.MethodGet, target, headers)
	}
	tenantA := stsHeaders("ASIATENANTAAAAA", "token-of-tenant-a")
	tenantB := stsHeaders("ASIATENANTBBBBB", "token-of-tenant-b")

	steps := []struct {
		name        string
		credentials http.Header
		wantCalls   int32
	}{
		{"tenant A warms the cache", tenantA, 1},
		{"tenant A repeats: hit", tenantA, 1},
		{"tenant B misses A's entry", tenantB, 2},
		{"tenant A's key ID with another token misses", stsHeaders("ASIATENANTAAAAA", "not-the-token"), 3},
		{"tenant A's key ID with no token is not served from cache", http.Header{"Authorization": []string{sigv4Header("ASIATENANTAAAAA")}}, 4},
		{"unsigned misses A's entry", nil, 5},
		{"tenant A still hits", tenantA, 5},
		{"tenant B still hits", tenantB, 5},
	}
	for _, step := range steps {
		rec := get(step.credentials)
		if rec.Code != http.StatusPartialContent && rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d", step.name, rec.Code)
		}
		if got := originCalls.Load(); got != step.wantCalls {
			t.Fatalf("%s: origin calls = %d, want %d", step.name, got, step.wantCalls)
		}
	}
}

// TestHandleProxyUnsignedRequestsShareCache: requests with no credentials at
// all share one cache namespace (correct for public objects).
func TestHandleProxyUnsignedRequestsShareCache(t *testing.T) {
	proxy := newTestProxy(t)

	var originCalls atomic.Int32
	_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("public-object-bytes"))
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
	if !proxy.store.Has(CacheKey(anonymousScope, target, "bytes=0-18")) {
		t.Fatal("unsigned entry is not under the anonymous scope")
	}
}

// TestUncacheableCredentialsBypassTheCache: every credential shape that
// cannot scope an entry is forwarded on each request, counted by reason, and
// leaves the cache empty.
func TestUncacheableCredentialsBypassTheCache(t *testing.T) {
	cases := []struct {
		reason string
		query  string
		header http.Header
	}{
		{reason: bypassStaticCredentials, header: http.Header{"Authorization": []string{sigv4Header("AKIAEXAMPLE")}}},
		{reason: bypassPresignedURL, query: "?X-Amz-Credential=ASIAEXAMPLE&X-Amz-Signature=deadbeefsignature&X-Amz-Security-Token=" + url.QueryEscape(testSessionToken)},
		{reason: bypassMalformedAuth, header: http.Header{"Authorization": []string{"AWS4-HMAC-SHA256 Credential=ASIAEXAMPLE"}}},
		{reason: bypassUnsupportedAuth, header: http.Header{"Authorization": []string{"Bearer token"}}},
		{reason: bypassAmbiguousCredentials, header: http.Header{"X-Amz-Security-Token": []string{testSessionToken}}},
	}
	for _, mode := range proxyModes {
		for _, c := range cases {
			t.Run(mode.name+"/"+c.reason, func(t *testing.T) {
				logs, restore := captureSlog(t)
				defer restore()

				proxy := newTestProxy(t)
				if mode.blockSize > 0 {
					proxy.blockMode = true
					proxy.blockSize = mode.blockSize
					proxy.maxSpanBlocks = 8
				}
				var originCalls atomic.Int32
				_, originURL := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
					originCalls.Add(1)
					serveSyntheticRanged(w, r, bytes.Repeat([]byte("z"), 4096))
				})
				target := originURL + "/bucket/org-a/data.parquet" + c.query
				before := counterVecValue(t, cacheBypassTotal, c.reason)

				for i := 0; i < 2; i++ {
					headers := c.header.Clone()
					if headers == nil {
						headers = http.Header{}
					}
					headers.Set("Range", "bytes=0-99")
					if rec := doForwardProxyRequest(proxy, http.MethodGet, target, headers); rec.Code != http.StatusPartialContent {
						t.Fatalf("request %d: status = %d, want the origin's 206", i, rec.Code)
					}
				}
				if got := originCalls.Load(); got != 2 {
					t.Fatalf("origin calls = %d, want 2 (never served from cache)", got)
				}
				if got := counterVecValue(t, cacheBypassTotal, c.reason) - before; got != 2 {
					t.Fatalf("cache_proxy_cache_bypass_total{reason=%q} delta = %v, want 2", c.reason, got)
				}
				proxy.store.mu.Lock()
				entries := len(proxy.store.index)
				proxy.store.mu.Unlock()
				if entries != 0 {
					t.Fatalf("cache holds %d entries, want 0", entries)
				}
				for _, secret := range []string{testSessionToken, url.QueryEscape(testSessionToken), "deadbeefsignature"} {
					if strings.Contains(logs.String(), secret) {
						t.Errorf("log output contains credential material %q:\n%s", secret, logs.String())
					}
				}
			})
		}
	}
}

// TestBlockModeTenantIsolation: the block-aligned path keys blocks by tenant
// scope too. Another credential set reading the same object blocks as a warm
// tenant must miss and fetch its own span from the origin.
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

	get := func(credentials http.Header) *httptest.ResponseRecorder {
		headers := credentials.Clone()
		if headers == nil {
			headers = http.Header{}
		}
		headers.Set("Range", "bytes=0-2047")
		return doForwardProxyRequest(p, http.MethodGet, target, headers)
	}
	tenantA := stsHeaders("ASIATENANTAAAAA", "token-of-tenant-a")
	tenantB := stsHeaders("ASIATENANTBBBBB", "token-of-tenant-b")

	steps := []struct {
		name        string
		credentials http.Header
		wantCalls   int32
	}{
		{"tenant A warms the cache", tenantA, 1},
		{"tenant A repeats: hit", tenantA, 1},
		{"tenant B misses A's blocks", tenantB, 2},
		{"tenant B repeats: hit", tenantB, 2},
		{"tenant A's key ID with another token misses", stsHeaders("ASIATENANTAAAAA", "not-the-token"), 3},
		{"tenant A's key ID with no token is not served from cache", http.Header{"Authorization": []string{sigv4Header("ASIATENANTAAAAA")}}, 4},
		{"unsigned misses A's blocks", nil, 5},
		{"tenant A still hits", tenantA, 5},
	}
	for _, step := range steps {
		rec := get(step.credentials)
		if rec.Code != http.StatusPartialContent {
			t.Fatalf("%s: status = %d, want 206 (body: %s)", step.name, rec.Code, rec.Body.String())
		}
		if got := originCalls.Load(); got != step.wantCalls {
			t.Fatalf("%s: origin calls = %d, want %d", step.name, got, step.wantCalls)
		}
	}
}

// TestServedLogAttributesHitsWithoutSecrets drives hits, misses and origin
// refusals through a real listener and checks the log: every "Served." line
// names the scope ID and the client address, and nothing anywhere in the
// output is credential material, the scope itself, or a full cache key.
func TestServedLogAttributesHitsWithoutSecrets(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			logs, restore := captureSlog(t)
			defer restore()

			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath

			p.get(t, target, &victimCredentials, "bytes=0-99", nil) // miss
			p.get(t, target, &victimCredentials, "bytes=0-99", nil) // hit
			for _, forger := range forgers() {
				p.get(t, target, forger.credentials, "bytes=0-99", forger.mutate)
			}
			// An expired session: the origin's error envelope echoes the
			// token. It is relayed to the client and must not be logged.
			origin.expire(victimCredentials.AccessKeyID)
			expired := p.get(t, target, &victimCredentials, "bytes=2048-2147", nil)
			if expired.status != http.StatusBadRequest || !bytes.Contains(expired.body, []byte(victimCredentials.SessionToken)) {
				t.Fatalf("expired-token response not relayed verbatim: status %d body %q", expired.status, expired.body)
			}

			out := logs.String()
			scope := stsScope(victimCredentials.AccessKeyID, victimCredentials.SessionToken)
			served := 0
			for _, line := range strings.Split(out, "\n") {
				if !strings.Contains(line, `msg=Served.`) {
					continue
				}
				served++
				if !strings.Contains(line, "scope="+scopeLogID(scope)) {
					t.Errorf("Served line lacks the scope ID: %s", line)
				}
				if !strings.Contains(line, "client=127.0.0.1:") {
					t.Errorf("Served line lacks the client address: %s", line)
				}
			}
			if served != 2 {
				t.Errorf("got %d Served lines, want 2 (the victim's miss and hit):\n%s", served, out)
			}

			var keys []string
			p.store.mu.Lock()
			for key := range p.store.index {
				keys = append(keys, key)
			}
			p.store.mu.Unlock()
			forbidden := append(keys,
				victimCredentials.AccessKeyID, victimCredentials.SecretKey, victimCredentials.SessionToken,
				otherTenantCredentials.SessionToken, "unissued-session-token",
				scope, strings.TrimPrefix(scope, stsScopePrefix),
				"Signature=", "Credential=",
			)
			for _, secret := range forbidden {
				if strings.Contains(out, secret) {
					t.Errorf("log output contains %q:\n%s", secret, out)
				}
			}
			if !strings.Contains(out, "ExpiredToken: The provided token has expired.") {
				t.Errorf("origin error code and message missing from the log:\n%s", out)
			}
		})
	}
}

// TestPeerSummaryExposesNoKeysOrLocators: /cache/summary publishes Bloom
// bits and counters only. A peer, or anything else that can read it, learns
// neither a cache key nor a URL nor a scope from it.
func TestPeerSummaryExposesNoKeysOrLocators(t *testing.T) {
	store, err := NewDiskCache(t.TempDir(), 100, DiskCacheOptions{IncrementalSummary: true})
	if err != nil {
		t.Fatal(err)
	}
	const target = "http://s3.us-east-1.amazonaws.com/bucket/org-a/data.parquet"
	scope := stsScope("ASIAEXAMPLE123", testSessionToken)
	keys := []string{
		CacheKey(scope, target, "bytes=0-1023"),
		BlockKey(scope, target, 0, 8<<20),
		CacheKey(anonymousScope, target, ""),
	}
	for _, key := range keys {
		if _, err := store.PutStream(key, strings.NewReader("cached")); err != nil {
			t.Fatal(err)
		}
	}
	pm := peerManagerWith(nil)
	pm.ConfigureSummary(peerLookupSummary, "snapshot-server", SummaryConfig{})
	pm.buildLocalSummary(store)
	proxy := NewCacheProxy(store, pm, nil)

	rec := httptest.NewRecorder()
	proxy.HandlePeerSummary(rec, httptest.NewRequest(http.MethodGet, "/cache/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("summary status = %d", rec.Code)
	}
	body := rec.Body.String()

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil {
		t.Fatalf("summary is not a JSON object: %v", err)
	}
	allowed := map[string]bool{"v": true, "l": true, "c": true, "e": true, "n": true, "d": true, "m": true, "k": true, "b": true}
	for name := range fields {
		if !allowed[name] {
			t.Errorf("summary publishes an unexpected field %q", name)
		}
	}
	forbidden := append(keys, target, "org-a", "amazonaws", scope, "ASIAEXAMPLE123", testSessionToken)
	for _, key := range keys {
		forbidden = append(forbidden, key[:16])
	}
	for _, s := range forbidden {
		if strings.Contains(body, s) || strings.Contains(rec.Header().Get("ETag"), s) {
			t.Errorf("summary response contains %q", s)
		}
	}
}

// BenchmarkClassifyRequestSTS measures what the scope derivation adds to
// every cacheable request: one strict header parse and one SHA-256 over the
// access key ID and a session token of realistic length.
func BenchmarkClassifyRequestSTS(b *testing.B) {
	r := httptest.NewRequest(http.MethodGet, "http://s3.us-east-1.amazonaws.com/bucket/org-a/data.parquet", nil)
	r.Header = stsHeaders("ASIAEXAMPLE1234567890", strings.Repeat("T", 1024))
	b.ReportAllocs()
	for b.Loop() {
		if scope := classifyRequest(r); !scope.cacheable {
			b.Fatal("not cacheable")
		}
	}
}

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Tenant-isolation scenarios, run through a real proxy listener against the
// authenticating origin in s3_fake_test.go. They assert what a caller
// receives, not how many origin calls happened: a caller without credentials
// the origin accepts must get the origin's refusal and never cached bytes, a
// cached LIST, or a size.

var (
	victimCredentials = testCredentials{
		AccessKeyID:  "ASIAVICTIMTENANT0001",
		SecretKey:    "victim-secret-access-key",
		SessionToken: "victim-session-token/" + strings.Repeat("Vq7", 40),
	}
	otherTenantCredentials = testCredentials{
		AccessKeyID:  "ASIAOTHERTENANT00002",
		SecretKey:    "other-secret-access-key",
		SessionToken: "other-session-token/" + strings.Repeat("Ox3", 40),
	}
	staticCredentials = testCredentials{
		AccessKeyID: "AKIASTATICTENANT0003",
		SecretKey:   "static-secret-access-key",
	}
)

const (
	testBlockSize    = 1024
	victimObjectPath = "/bucket/org-a/data.parquet"
	staticObjectPath = "/bucket/org-static/data.parquet"
	publicObjectPath = "/bucket/public/open.parquet"
)

// proxyModes runs a scenario on both serve paths: block-aligned and the
// legacy exact-range path.
var proxyModes = []struct {
	name      string
	blockSize int64
}{
	{"block mode", testBlockSize},
	{"legacy mode", 0},
}

func testObjectBody(seed byte, size int) []byte {
	body := make([]byte, size)
	for i := range body {
		body[i] = seed + byte(i%191)
	}
	return body
}

// newTenantOrigin returns an origin with three tenants and one public
// object. Object sizes are not block multiples, so each has a short tail.
func newTenantOrigin(t testing.TB) *fakeS3 {
	t.Helper()
	origin := newFakeS3(t)
	origin.addPrincipal(victimCredentials, "/bucket/org-a/")
	origin.addPrincipal(otherTenantCredentials, "/bucket/org-b/")
	origin.addPrincipal(staticCredentials, "/bucket/org-static/")
	origin.putObject(victimObjectPath, testObjectBody(1, 4*testBlockSize+100))
	origin.putObject(staticObjectPath, testObjectBody(2, 2*testBlockSize+7))
	origin.putObject(publicObjectPath, testObjectBody(3, 3*testBlockSize+5))
	return origin
}

// caller is one way of asking the proxy for a URL.
type caller struct {
	name        string
	credentials *testCredentials
	mutate      func(*http.Request)
}

// forgers are callers who hold no credentials the origin accepts for the
// victim's objects.
func forgers() []caller {
	return []caller{
		{
			name:        "victim key ID, no session token, wrong secret",
			credentials: &testCredentials{AccessKeyID: victimCredentials.AccessKeyID, SecretKey: "wrong-secret-key"},
		},
		{
			name: "victim key ID, invented session token, wrong secret",
			credentials: &testCredentials{
				AccessKeyID: victimCredentials.AccessKeyID, SecretKey: "wrong-secret-key", SessionToken: "unissued-session-token",
			},
		},
		{
			name: "victim key ID in a bare Authorization header",
			mutate: func(r *http.Request) {
				r.Header.Set("Authorization", bareSigV4Authorization(victimCredentials.AccessKeyID))
			},
		},
		{name: "another tenant's valid credentials", credentials: &otherTenantCredentials},
		{name: "unsigned"},
	}
}

func assertRefused(t *testing.T, who string, resp proxiedResponse, secret []byte) {
	t.Helper()
	if resp.status != http.StatusForbidden {
		t.Errorf("%s: status = %d, want the origin's 403", who, resp.status)
	}
	if len(secret) > 0 && bytes.Contains(resp.body, secret) {
		t.Errorf("%s: response body contains the victim's data", who)
	}
	if cr := resp.header.Get("Content-Range"); cr != "" {
		t.Errorf("%s: response carries Content-Range %q", who, cr)
	}
}

// TestForgedKeyIDGetsNoCachedObject: a request the origin would reject must
// not be served another caller's warm entry.
func TestForgedKeyIDGetsNoCachedObject(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath
			want := origin.objects[victimObjectPath][:100]

			if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("victim warm-up: status %d, %d bytes", resp.status, len(resp.body))
			}
			warm := origin.counts()
			if p.entries() == 0 {
				t.Fatal("victim warm-up cached nothing; the scenario would prove nothing")
			}

			// Twice each: a refusal must not leave anything behind that a
			// repeat could be served from.
			for round := 1; round <= 2; round++ {
				for _, forger := range forgers() {
					resp := p.get(t, target, forger.credentials, "bytes=0-99", forger.mutate)
					assertRefused(t, fmt.Sprintf("%s (round %d)", forger.name, round), resp, want)
				}
			}
			if got := origin.counts().objectBodies; got != warm.objectBodies {
				t.Errorf("origin served %d more object bodies to forgers", got-warm.objectBodies)
			}
		})
	}
}

// TestSameCredentialStillHits: the legitimate credential set keeps its hits,
// across re-signed requests (a new date gives a new signature) and, in block
// mode, across drifting ranges.
func TestSameCredentialStillHits(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath
			object := origin.objects[victimObjectPath]

			if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent {
				t.Fatalf("warm-up status %d", resp.status)
			}
			warm := origin.counts()

			resigned := func(r *http.Request) { signSigV4(r, victimCredentials, time.Now().Add(-90*time.Second)) }
			resp := p.get(t, target, &victimCredentials, "bytes=0-99", resigned)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, object[:100]) {
				t.Fatalf("repeat: status %d, %d bytes", resp.status, len(resp.body))
			}
			if mode.blockSize > 0 {
				resp = p.get(t, target, &victimCredentials, "bytes=50-149", resigned)
				if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, object[50:150]) {
					t.Fatalf("drifted range: status %d, %d bytes", resp.status, len(resp.body))
				}
			}
			if got := origin.counts(); got.requests != warm.requests {
				t.Errorf("origin saw %d requests for warm reads, want 0", got.requests-warm.requests)
			}
		})
	}
}

// TestNoObjectSizeLeakAcrossScopes: once the victim's reads taught the proxy
// an object's length, a range starting past the end is answered 416 with
// that length. Only the victim's scope may get that answer; everyone else
// gets the origin's refusal.
func TestNoObjectSizeLeakAcrossScopes(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath
			size := len(origin.objects[victimObjectPath])
			const pastEOF = "bytes=1000000-1000099"

			if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent {
				t.Fatalf("warm-up status %d", resp.status)
			}
			warm := origin.counts()

			resp := p.get(t, target, &victimCredentials, pastEOF, nil)
			if resp.status != http.StatusRequestedRangeNotSatisfiable {
				t.Fatalf("victim past-EOF status = %d, want 416", resp.status)
			}
			if got, want := resp.header.Get("Content-Range"), fmt.Sprintf("bytes */%d", size); got != want {
				t.Fatalf("victim past-EOF Content-Range = %q, want %q", got, want)
			}
			if mode.blockSize > 0 && origin.counts().requests != warm.requests {
				t.Fatal("block mode answered the victim's 416 from the origin; the size was not remembered and the leak check below would be vacuous")
			}

			for _, forger := range forgers() {
				resp := p.get(t, target, forger.credentials, pastEOF, forger.mutate)
				assertRefused(t, forger.name, resp, nil)
				if strings.Contains(string(resp.body), fmt.Sprint(size)) {
					t.Errorf("%s: response body names the object size", forger.name)
				}
			}
		})
	}
}

// TestForgedKeyIDGetsNoCachedList: LIST responses are GETs with a query
// string and no Range, cached by the exact-range path. They are scoped the
// same way as objects.
func TestForgedKeyIDGetsNoCachedList(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + "/bucket?list-type=2&prefix=org-a/"
			listedKey := []byte("org-a/data.parquet")

			for i := 0; i < 2; i++ {
				resp := p.get(t, target, &victimCredentials, "", nil)
				if resp.status != http.StatusOK || !bytes.Contains(resp.body, listedKey) {
					t.Fatalf("victim LIST %d: status %d body %q", i, resp.status, resp.body)
				}
			}
			warm := origin.counts()
			if warm.lists != 1 {
				t.Fatalf("origin answered %d LISTs for the victim, want 1 (second from cache)", warm.lists)
			}

			for _, forger := range forgers() {
				resp := p.get(t, target, forger.credentials, "", forger.mutate)
				assertRefused(t, forger.name, resp, listedKey)
			}
			if got := origin.counts().lists; got != warm.lists {
				t.Errorf("origin answered %d LISTs for forgers", got-warm.lists)
			}
		})
	}
}

// TestStaticCredentialsAreNotCached: a long-lived key sends no session
// token, so nothing secret can scope its entries. Its requests work, through
// the origin every time, and leave nothing in the cache.
func TestStaticCredentialsAreNotCached(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + staticObjectPath
			want := origin.objects[staticObjectPath][:100]

			for i := 1; i <= 2; i++ {
				resp := p.get(t, target, &staticCredentials, "bytes=0-99", nil)
				if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
					t.Fatalf("static read %d: status %d, %d bytes", i, resp.status, len(resp.body))
				}
				if got := origin.counts().objectBodies; got != i {
					t.Fatalf("origin object bodies after static read %d = %d, want %d (never from cache)", i, got, i)
				}
			}
			if got := p.entries(); got != 0 {
				t.Fatalf("cache holds %d entries after static-key reads, want 0", got)
			}

			forged := testCredentials{AccessKeyID: staticCredentials.AccessKeyID, SecretKey: "wrong-secret-key"}
			assertRefused(t, "static key ID with wrong secret", p.get(t, target, &forged, "bytes=0-99", nil), want)
		})
	}
}

// TestUnsignedRequestsCannotSeeSignedEntries: the anonymous scope holds only
// what the origin served to a caller with no credentials. A signed fetch of
// the same public URL does not populate it, and private objects stay
// refused.
func TestUnsignedRequestsCannotSeeSignedEntries(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			private := origin.URL + victimObjectPath
			public := origin.URL + publicObjectPath
			wantPublic := origin.objects[publicObjectPath][:100]

			// The victim warms both a private and a public object, signed.
			for _, target := range []string{private, public} {
				if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent {
					t.Fatalf("victim warm-up of %s: status %d", target, resp.status)
				}
			}
			warm := origin.counts()

			assertRefused(t, "unsigned read of a private object", p.get(t, private, nil, "bytes=0-99", nil), origin.objects[victimObjectPath][:100])

			// Unsigned read of the public object: the victim's signed entry
			// must not answer it, so the origin serves it once.
			resp := p.get(t, public, nil, "bytes=0-99", nil)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, wantPublic) {
				t.Fatalf("unsigned public read: status %d, %d bytes", resp.status, len(resp.body))
			}
			if got := origin.counts().objectBodies; got != warm.objectBodies+1 {
				t.Fatalf("origin object bodies = %d, want %d (unsigned read must not reuse the signed entry)", got, warm.objectBodies+1)
			}
			// The repeat is an anonymous-scope hit.
			resp = p.get(t, public, nil, "bytes=0-99", nil)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, wantPublic) {
				t.Fatalf("unsigned public repeat: status %d, %d bytes", resp.status, len(resp.body))
			}
			if got := origin.counts().objectBodies; got != warm.objectBodies+1 {
				t.Fatalf("origin object bodies = %d, want %d (unsigned repeat is a hit)", got, warm.objectBodies+1)
			}
		})
	}
}

// TestPeerGetWithScopedKeys: two proxies that are each other's only peer.
// An entry the victim warmed on one node is fetched over the peer API by the
// other for the same credential set, and by nobody else. The guessable
// pre-change keys address nothing.
func TestPeerGetWithScopedKeys(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			peersA, peersB := peerManagerWith(nil), peerManagerWith(nil)
			a := newProxyUnderTest(t, peersA, mode.blockSize)
			b := newProxyUnderTest(t, peersB, mode.blockSize)
			peerAPI := func(p *CacheProxy) string {
				mux := http.NewServeMux()
				mux.HandleFunc("/cache/has", p.HandlePeerHas)
				mux.HandleFunc("/cache/get", p.HandlePeerGet)
				srv := httptest.NewServer(mux)
				t.Cleanup(srv.Close)
				return strings.TrimPrefix(srv.URL, "http://")
			}
			addrA, addrB := peerAPI(a.proxy), peerAPI(b.proxy)
			peersA.peers = []string{addrB}
			peersB.peers = []string{addrA}

			target := origin.URL + victimObjectPath
			want := origin.objects[victimObjectPath][:100]

			if resp := a.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent {
				t.Fatalf("warm-up on node A: status %d", resp.status)
			}
			warm := origin.counts()
			peerHitsBefore := counterValue(t, peerHitsTotal)

			// Same credential set on node B: served from node A's entry.
			resp := b.get(t, target, &victimCredentials, "bytes=0-99", nil)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("node B read: status %d, %d bytes", resp.status, len(resp.body))
			}
			if got := origin.counts().requests; got != warm.requests {
				t.Fatalf("origin saw %d requests for node B's read, want 0 (peer fetch)", got-warm.requests)
			}
			if got := counterValue(t, peerHitsTotal) - peerHitsBefore; got < 1 {
				t.Fatalf("peer hits delta = %v, want at least 1", got)
			}

			// Forgers on a third, cold node whose only peer is node A: the
			// peer lookup must find nothing for them.
			peersC := peerManagerWith([]string{addrA})
			c := newProxyUnderTest(t, peersC, mode.blockSize)
			for _, forger := range forgers() {
				assertRefused(t, forger.name, c.get(t, target, forger.credentials, "bytes=0-99", forger.mutate), want)
			}

			// Keys of the previous key format must not address the entry on
			// the peer API.
			guessable := []string{
				CacheKey(victimCredentials.AccessKeyID, target, "bytes=0-99"),
				BlockKey(victimCredentials.AccessKeyID, target, 0, testBlockSize),
				CacheKey("", target, "bytes=0-99"),
				BlockKey("", target, 0, testBlockSize),
			}
			for _, key := range guessable {
				for _, endpoint := range []string{"has", "get"} {
					peerResp, err := http.Get("http://" + addrA + "/cache/" + endpoint + "?key=" + key)
					if err != nil {
						t.Fatal(err)
					}
					_ = peerResp.Body.Close()
					if peerResp.StatusCode != http.StatusNotFound {
						t.Errorf("/cache/%s with a key of the previous format: status %d, want 404", endpoint, peerResp.StatusCode)
					}
				}
			}
		})
	}
}

// Known limitations.
//
// The proxy does not ask the origin again before it serves a cached entry
// (README, "Security boundaries": "What this does not do"). The two tests
// below pin that behavior as it is today. They describe a limitation, not a
// goal: a change that adds per-request authorization or an entry lifetime is
// expected to change their assertions, and should do so on purpose.

// evictEverything empties the cache the way eviction under pressure does.
func (p *proxyUnderTest) evictEverything(t testing.TB) {
	t.Helper()
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	for p.store.order.Len() > 0 {
		if err := p.store.evictOldest(cacheEvictionPhaseRequest, cacheEvictionReasonEntry); err != nil {
			t.Fatalf("evict: %v", err)
		}
	}
}

// TestKnownLimitationWarmEntryIsServedWithoutSignatureCheck: a request that
// carries the access key ID and the session token of a warm scope is served
// from the cache whatever its signature, because the proxy cannot verify a
// signature. The session token works as a bearer credential for the entries
// of its own scope. A range that is not cached still goes to the origin.
func TestKnownLimitationWarmEntryIsServedWithoutSignatureCheck(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath
			want := origin.objects[victimObjectPath][:100]

			if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("warm-up: status %d, %d bytes", resp.status, len(resp.body))
			}
			warm := origin.counts()

			wrongSecret := testCredentials{
				AccessKeyID:  victimCredentials.AccessKeyID,
				SecretKey:    "not-the-secret-access-key",
				SessionToken: victimCredentials.SessionToken,
			}
			resp := p.get(t, target, &wrongSecret, "bytes=0-99", nil)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("known limitation changed: warm range with the session token and a wrong signature got status %d, %d bytes", resp.status, len(resp.body))
			}
			if got := origin.counts(); got.requests != warm.requests {
				t.Fatalf("known limitation changed: the origin saw %d more requests for the warm range, want 0 (served from cache)", got.requests-warm.requests)
			}

			// The origin still decides everything that is not cached.
			cold := p.get(t, target, &wrongSecret, "bytes=2048-2147", nil)
			if cold.status != http.StatusForbidden || !bytes.Contains(cold.body, []byte("SignatureDoesNotMatch")) {
				t.Fatalf("uncached range with a wrong signature: status %d body %q, want the origin's 403", cold.status, cold.body)
			}
		})
	}
}

// TestKnownLimitationExpiredSessionReadsWarmEntryUntilEviction: entries have
// no lifetime of their own. After the origin stops accepting a session, that
// session still reads what its scope already holds, until the entry is
// evicted. Nothing new enters the scope, because the origin refuses the fill.
func TestKnownLimitationExpiredSessionReadsWarmEntryUntilEviction(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			origin := newTenantOrigin(t)
			p := newProxyUnderTest(t, nil, mode.blockSize)
			target := origin.URL + victimObjectPath
			want := origin.objects[victimObjectPath][:100]

			if resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil); resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("warm-up: status %d, %d bytes", resp.status, len(resp.body))
			}
			origin.expire(victimCredentials.AccessKeyID)
			warm := origin.counts()

			resp := p.get(t, target, &victimCredentials, "bytes=0-99", nil)
			if resp.status != http.StatusPartialContent || !bytes.Equal(resp.body, want) {
				t.Fatalf("known limitation changed: warm range after the session expired got status %d, %d bytes", resp.status, len(resp.body))
			}
			if got := origin.counts(); got.requests != warm.requests {
				t.Fatalf("known limitation changed: the origin saw %d more requests for the warm range, want 0 (served from cache)", got.requests-warm.requests)
			}

			// A range that is not cached gets the origin's refusal.
			cold := p.get(t, target, &victimCredentials, "bytes=2048-2147", nil)
			if cold.status != http.StatusBadRequest || !bytes.Contains(cold.body, []byte("ExpiredToken")) {
				t.Fatalf("uncached range after expiry: status %d body %q, want the origin's 400", cold.status, cold.body)
			}

			// Once the entry is evicted, the warm range is refused too.
			p.evictEverything(t)
			evicted := p.get(t, target, &victimCredentials, "bytes=0-99", nil)
			if evicted.status != http.StatusBadRequest || bytes.Contains(evicted.body, want) {
				t.Fatalf("warm range after eviction: status %d, want the origin's 400 and no object bytes", evicted.status)
			}
			if got := p.entries(); got != 0 {
				t.Fatalf("cache holds %d entries after the refused refill, want 0", got)
			}
		})
	}
}

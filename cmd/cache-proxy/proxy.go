package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/posthog/duckgres/internal/egress"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// logURL renders u for logs and traces without its query string. A
// presigned S3 URL carries its signature there, and anyone holding the full
// URL can read the object.
func logURL(u *url.URL) string {
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// telemetryError renders err for logs and traces without URL query strings.
// A transport error carries the URL of the hop that failed, which after a
// redirect is not the inbound one, and a redirect it could not follow puts
// the raw Location in its cause. The message is rebuilt from the error's
// fields with the hop in logURL form, and any query left in the text, such
// as that Location's, is cut.
func telemetryError(err error, u *url.URL) string {
	msg := err.Error()
	var ue *url.Error
	if errors.As(err, &ue) {
		hop := "<url>"
		if parsed, perr := url.Parse(ue.URL); perr == nil {
			hop = logURL(parsed)
		}
		msg = fmt.Sprintf("%s %q: %v", ue.Op, hop, ue.Err)
	}
	msg = strings.ReplaceAll(msg, u.String(), logURL(u))
	return queryInText.ReplaceAllString(msg, "?<redacted>")
}

// queryInText matches a URL query string inside free text, up to the next
// whitespace.
var queryInText = regexp.MustCompile(`\?\S*=\S*`)

// requestSpanAttrs returns the attributes common to every proxied request,
// chosen to be the cross-reference anchors for correlating a cache-proxy trace
// back to a duckgres query trace by hand: the worker pod IP (client.address),
// the S3 object (server.address + url.path + range), and the HTTP method.
// org_id is deliberately absent — the proxy has no per-request tenant identity;
// map client.address → org via Kubernetes when correlating.
func requestSpanAttrs(r *http.Request) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("http.request.method", r.Method),
		attribute.String("server.address", r.URL.Host),
		attribute.String("url.path", r.URL.Path),
		attribute.String("duckgres.s3.range", r.Header.Get("Range")),
		attribute.String("client.address", r.RemoteAddr),
	}
}

// CacheProxy is a forward HTTP proxy that caches responses on local NVMe.
// DuckDB httpfs sends each S3 request as a signed plain-HTTP request to the
// proxy; the proxy caches by tenant scope (bound to the STS session token, see
// TenantScope) + URL + Range and forwards misses verbatim. The SigV4
// signature stays valid because Host/URL are unchanged, so the proxy needs no
// AWS credentials of its own.
type CacheProxy struct {
	store   *DiskCache
	peers   *PeerManager
	client  *http.Client
	flights singleFlight

	// connectDial dials CONNECT targets with the origin address policy; tests
	// replace it where an allowed target cannot resolve to a real listener.
	connectDial func(network, addr string, timeout time.Duration) (net.Conn, error)

	originTimeout             time.Duration
	originRetryMaxAttempts    int
	originRetryInitialBackoff time.Duration
	originRetryMaxBackoff     time.Duration

	// cacheHostSuffixes are the host suffixes that identify DuckLake bucket
	// traffic worth caching (hostMatchesSuffix: the host equals a suffix or is
	// a subdomain of one). Requests whose host matches none of these are
	// passed through without caching. When the list is non-empty it also
	// bounds the plain-HTTP forward path: a host matching no suffix is
	// refused with 403 (see forward).
	cacheHostSuffixes []string

	// connectAllowedSuffixes optionally bounds CONNECT tunnel targets. When
	// non-empty, the target hostname must match one (hostMatchesSuffix). Empty
	// means any hostname on port 443; the port rule and the origin address
	// policy always apply. See connectRefusalReason.
	connectAllowedSuffixes []string

	// originPolicy is applied by client and connectDial (egress.go).
	originPolicy *egress.Policy

	// blockMode, blockSize, and maxSpanBlocks configure the block-aligned
	// serve path (serveBlockAligned): whether it's active, the fixed block
	// size in bytes, and the max number of blocks coalesced into one origin
	// fetch. Wired to HandleProxy in a later task.
	blockMode     bool
	blockSize     int64
	maxSpanBlocks int64

	// objectSizes remembers validated complete lengths learned from origin
	// Content-Range responses. Disk blocks remain the durable cache; this map
	// lets subsequent requests in the same process emit precise range headers
	// and reject starts beyond EOF without another origin request.
	// Keyed by objectSizeKey(scope, URL) and bounded, because every
	// credential rotation adds an entry per object it reads.
	objectSizes *lru.Cache[[sha256.Size]byte, int64]

	// legacyPurgeRunning is set while the previous cache generation's files
	// are being deleted. They are outside the current generation's index, so
	// its free-space budget can overstate the disk until the purge ends, and
	// cacheable reads are forwarded uncached meanwhile.
	legacyPurgeRunning atomic.Bool
}

// fetchResult describes a body that fetchDedup has materialized onto local
// disk under its cache key. It deliberately carries no body bytes — the data
// lives on NVMe and is served by streaming straight from the file, so a flood
// of concurrent fetches no longer pins one buffer per request in memory.
type fetchResult struct {
	size        int64
	contentType string // origin Content-Type ("" for peer fetches and hits)
	source      string // "peer" or "miss"
}

const (
	defaultOriginTimeout             = 60 * time.Second
	defaultOriginRetryMaxAttempts    = 4
	defaultOriginRetryInitialBackoff = 100 * time.Millisecond
	defaultOriginRetryMaxBackoff     = 1 * time.Second
)

type singleFlight struct {
	mu sync.Mutex
	m  map[string]*call
}

type call struct {
	wg    sync.WaitGroup
	start time.Time
	res   fetchResult
	err   error
}

func (sf *singleFlight) Do(key string, fn func() (fetchResult, error)) (fetchResult, error) {
	sf.mu.Lock()
	if sf.m == nil {
		sf.m = make(map[string]*call)
	}
	if c, ok := sf.m[key]; ok {
		sf.mu.Unlock()
		c.wg.Wait()
		return c.res, c.err
	}
	c := &call{start: time.Now()}
	c.wg.Add(1)
	sf.m[key] = c
	sf.mu.Unlock()

	c.res, c.err = fn()
	c.wg.Done()

	sf.mu.Lock()
	delete(sf.m, key)
	sf.mu.Unlock()

	return c.res, c.err
}

// InFlight reports whether a fill for key is currently executing, and how
// long ago it started. HandlePeerHas consults it to answer 202, telling a
// peer that missed the index we are ALREADY fetching the key — so that peer
// waits for our fill instead of firing its own origin request for the same
// bytes.
func (sf *singleFlight) InFlight(key string) (time.Duration, bool) {
	sf.mu.Lock()
	defer sf.mu.Unlock()
	c, ok := sf.m[key]
	if !ok {
		return 0, false
	}
	return time.Since(c.start), true
}

func NewCacheProxy(store *DiskCache, peers *PeerManager, cacheHostSuffixes []string) *CacheProxy {
	p := &CacheProxy{
		store:                     store,
		peers:                     peers,
		originTimeout:             defaultOriginTimeout,
		originRetryMaxAttempts:    defaultOriginRetryMaxAttempts,
		originRetryInitialBackoff: defaultOriginRetryInitialBackoff,
		originRetryMaxBackoff:     defaultOriginRetryMaxBackoff,
		cacheHostSuffixes:         cacheHostSuffixes,
	}
	// lru.New fails only for a non-positive size.
	p.objectSizes, _ = lru.New[[sha256.Size]byte, int64](objectSizeCacheEntries)
	p.setOriginAddressPolicy(&egress.Policy{AllowedPrefixes: defaultOriginAllowedPrefixes})
	return p
}

// objectSizeCacheEntries bounds the block-mode object-size cache. An entry is
// a 32-byte digest plus an int64 and LRU bookkeeping, a few MiB in total.
const objectSizeCacheEntries = 65536

// defaultOriginAllowedPrefixes seeds each new proxy's policy: nil in the
// binary (main applies ORIGIN_ALLOWED_PRIVATE_CIDRS); tests allow loopback in
// TestMain for their httptest origins.
var defaultOriginAllowedPrefixes []netip.Prefix

// How long a peer's /cache/get (or a local wait on a peer's in-flight fill)
// may block waiting for that peer's fill to land before giving up to origin.
// Long enough for a healthy multi-block fill, short enough that a wedged peer
// can't hold request latency hostage once the origin would have answered.
const peerFillWait = 10 * time.Second

// shouldCache returns true if the request targets a host we want to cache.
// When no suffixes are configured, all GETs are cached (legacy behavior).
func (p *CacheProxy) shouldCache(r *http.Request) bool {
	if len(p.cacheHostSuffixes) == 0 {
		return true
	}
	host := r.URL.Host
	if host == "" {
		host = r.Host
	}
	for _, s := range p.cacheHostSuffixes {
		if hostMatchesSuffix(host, s) {
			return true
		}
	}
	return false
}

// handleConnect tunnels an HTTPS CONNECT request. We don't cache — just copy
// bytes between client and origin. Required because SET GLOBAL http_proxy
// makes DuckDB tunnel all HTTPS through us, including external sources.
//
// What we CAN log: tunnel open (Info), dial / hijack errors (Warn / Error),
// final byte counts and duration on close (Info). What we CANNOT log: the
// actual HTTP request / response inside the tunnel — TLS terminates between
// the worker and the origin, so the encrypted bytes flowing past us are
// opaque. An S3 501 with an XML error envelope going through CONNECT is
// invisible to us at the body level; only "CONNECT to s3:443 → N bytes
// in / M bytes out / closed in T ms" is recoverable.
//
// We log this anyway because a black hole is worse than a partial trail —
// at least we can confirm a request was attempted, see the target host,
// and spot dial failures. For full request/response visibility on writes,
// DuckDB has to actually use plain HTTP via forwardUncached (s3_use_ssl =
// false), which httpfs has been observed ignoring for some PUT paths.
//
// The proxy binds a hostPort and is reachable cluster-wide without
// authentication, so the tunnel target is restricted (connectRefusalReason):
// port 443 only, no local IP literals, optionally a hostname suffix list.
// Without this the CONNECT path is an open relay into every TCP service
// reachable from the node's network context.
func (p *CacheProxy) handleConnect(w http.ResponseWriter, r *http.Request) {
	connectStart := time.Now()
	target := r.Host
	_, span := proxyTracer.Start(r.Context(), "cache.connect", trace.WithAttributes(
		attribute.String("server.address", target),
		attribute.String("client.address", r.RemoteAddr),
	))
	if reason := p.connectRefusalReason(target); reason != "" {
		span.SetStatus(codes.Error, reason)
		span.End()
		slog.Warn("Forward-proxy CONNECT target refused.", "target", target, "reason", reason, "client", r.RemoteAddr)
		http.Error(w, "CONNECT target not allowed: "+reason, http.StatusForbidden)
		return
	}
	upstream, err := p.connectDial("tcp", target, 10*time.Second)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
		span.End()
		if writeOriginAddressRefusal(w, r, "connect", err) {
			return
		}
		slog.Warn("Forward-proxy CONNECT dial failed.", "target", target, "error", err)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		_ = upstream.Close()
		span.SetStatus(codes.Error, "hijacking not supported")
		span.End()
		slog.Error("Forward-proxy CONNECT hijack unsupported.", "target", target)
		http.Error(w, "hijacking not supported", http.StatusInternalServerError)
		return
	}
	client, _, err := hijacker.Hijack()
	if err != nil {
		_ = upstream.Close()
		span.SetStatus(codes.Error, err.Error())
		span.End()
		slog.Warn("Forward-proxy CONNECT hijack failed.", "target", target, "error", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if _, err := client.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n")); err != nil {
		_ = upstream.Close()
		_ = client.Close()
		span.SetStatus(codes.Error, err.Error())
		span.End()
		slog.Warn("Forward-proxy CONNECT 200 write failed.", "target", target, "error", err)
		return
	}
	slog.Info("Forward-proxy CONNECT opened.", "target", target)

	// Track byte counts in both directions and emit a single closed log
	// once both legs finish, so a single CONNECT produces exactly one
	// opened + one closed pair with the bytes transferred. Wait on both
	// goroutines so the close-log fires once, not racy.
	var sentToUpstream, recvFromUpstream int64
	upstreamDone := make(chan struct{})
	clientDone := make(chan struct{})

	go func() {
		defer close(upstreamDone)
		n, _ := io.Copy(upstream, client)
		sentToUpstream = n
		_ = upstream.Close()
		_ = client.Close()
	}()
	go func() {
		defer close(clientDone)
		n, _ := io.Copy(client, upstream)
		recvFromUpstream = n
		_ = upstream.Close()
		_ = client.Close()
	}()

	go func() {
		<-upstreamDone
		<-clientDone
		span.SetAttributes(
			attribute.Int64("duckgres.connect.sent_bytes", sentToUpstream),
			attribute.Int64("duckgres.connect.recv_bytes", recvFromUpstream),
		)
		span.End()
		slog.Info("Forward-proxy CONNECT closed.",
			"target", target,
			"sent_bytes", sentToUpstream,
			"recv_bytes", recvFromUpstream,
			"duration_ms", time.Since(connectStart).Milliseconds())
	}()
}

// connectRefusalReason returns "" when a CONNECT target may be dialed, else
// a short reason for the Warn log. Only port 443 is allowed: DuckDB tunnels
// external HTTPS reads through the proxy while http_proxy is set globally,
// and 443 is the only port those reads need. Refusing every other port keeps
// the tunnel from relaying into node-internal services (peer APIs, the
// control plane, Kubelet). An IP literal the origin address policy refuses
// (private, loopback, link-local, ...) is refused here without dialing. When
// connectAllowedSuffixes is configured the hostname must also match one of
// its suffixes.
//
// A hostname's resolved address is checked when connectDial dials it.
func (p *CacheProxy) connectRefusalReason(target string) string {
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return "target is not host:port"
	}
	if port != "443" {
		return "port is not 443"
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		// A nil policy (a proxy not built by NewCacheProxy) is the strict one.
		if reason := p.originPolicy.RefusalReason(addr); reason != "" {
			return "IP literal: " + reason
		}
	}
	if len(p.connectAllowedSuffixes) > 0 {
		for _, s := range p.connectAllowedSuffixes {
			if hostMatchesSuffix(host, s) {
				return ""
			}
		}
		return "hostname not in CONNECT_ALLOWED_SUFFIXES"
	}
	return ""
}

// Hop-by-hop headers per RFC 7230 §6.1 — must not be forwarded.
var hopByHop = map[string]bool{
	"connection":          true,
	"keep-alive":          true,
	"proxy-authenticate":  true,
	"proxy-authorization": true,
	"te":                  true,
	"trailers":            true,
	"transfer-encoding":   true,
	"upgrade":             true,
}

// cachePassthroughHeader is added only by duckgres's worker-local router.
// It selects the proxy's observable-but-uncached request path and is stripped
// before the origin request so it cannot affect S3 or a SigV4 request.
const cachePassthroughHeader = "X-Duckgres-Cache-Passthrough"

func isInternalPropagationHeader(header string) bool {
	return strings.EqualFold(header, "traceparent") || strings.EqualFold(header, "tracestate")
}

// HandleProxy handles forward HTTP proxy requests from DuckDB httpfs.
// Expects absolute-form URIs (scheme + host + path in the request-line).
func (p *CacheProxy) HandleProxy(w http.ResponseWriter, r *http.Request) {
	inflightRequests.Inc()
	defer inflightRequests.Dec()
	r = r.WithContext(otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header)))

	// HTTPS via CONNECT tunnel — we can't cache encrypted traffic, but we must
	// still tunnel it so DuckDB can reach external HTTPS sources (e.g.
	// read_parquet('https://datasets.clickhouse.com/...')) while
	// http_proxy is set globally.
	if r.Method == http.MethodConnect {
		p.handleConnect(w, r)
		return
	}

	if r.URL.Scheme == "" || r.URL.Host == "" {
		http.Error(w, "expected forward-proxy absolute-form URL", http.StatusBadRequest)
		return
	}

	// Non-GET (HEAD, etc.) is never cached — forward and return.
	if r.Method != http.MethodGet {
		p.forward(w, r)
		return
	}
	if r.Header.Get(cachePassthroughHeader) == "true" {
		p.forward(w, r)
		return
	}
	// Only cache URLs that look like DuckLake bucket traffic. Anything else
	// (non-bucket HTTP) is a passthrough.
	if !p.shouldCache(r) {
		p.forward(w, r)
		return
	}
	// The cache key is URL + Range. A request whose response cannot be
	// checked against that key is never cached: several Range lines (the
	// origin may honor another), a Range other than one absolute span
	// (suffix, open-ended, multi-range), or a conditional header (the origin
	// may answer 304, or a full 200 for a failed If-Range).
	// shouldCache already admitted the host, so these go straight to the
	// retrying uncached path that other bypassed reads use.
	if !cacheableRange(r) {
		if p.blockMode {
			// The rollout runbook watches this series for range shapes the
			// block cache cannot serve.
			blockFallbackTotal.WithLabelValues("range_shape").Inc()
		}
		p.forwardUncached(w, r, true)
		return
	}
	if hasConditionalHeader(r) {
		p.forwardUncached(w, r, true)
		return
	}

	// The tenant scope is part of every cache key, so an entry written for
	// one tenant's credentials is never served to a request that cannot
	// present them. A signed request the proxy cannot bind to a secret is
	// left entirely to the origin's authorization.
	scope, cacheable := TenantScope(r)
	if !cacheable {
		credentialBypassTotal.Inc()
		p.forwardUncached(w, r, true)
		return
	}
	if p.legacyPurgeRunning.Load() {
		p.forwardUncached(w, r, true)
		return
	}
	rangeHeader := r.Header.Get("Range")

	if p.blockMode && p.serveBlockAligned(w, r, rangeHeader, scope) {
		return
	}
	// Legacy exact-range path (also the fallback for non-absolute ranges).
	cacheKey := CacheKey(scope, r.URL.String(), rangeHeader)

	// Requests without a propagated parent still start a standalone trace.
	// Thread the cache request span context into origin/peer work below.
	ctx, span := proxyTracer.Start(r.Context(), "cache.get", trace.WithAttributes(requestSpanAttrs(r)...))
	defer span.End()
	r = r.WithContext(ctx)

	if reader, size, ok := p.store.Open(cacheKey); ok {
		cacheBytesServed.WithLabelValues("local").Add(float64(size))
		span.SetAttributes(
			attribute.String("duckgres.cache.source", "hit"),
			attribute.Bool("duckgres.cache.hit", true),
			attribute.Int64("duckgres.bytes", size),
		)
		slog.Info("Served.", "source", "hit", "url", logURL(r.URL), "range", rangeHeader, "bytes", size)
		p.serveStream(w, reader, size, rangeHeader, "")
		_ = reader.Close()
		return
	}
	cacheMissesTotal.Inc()
	span.SetAttributes(attribute.Bool("duckgres.cache.hit", false))

	res, err := p.fetchDedup(cacheKey, r, rangeHeader)
	if err != nil {
		span.SetStatus(codes.Error, telemetryError(err, r.URL))
		// An origin that responded with a non-2xx (e.g. S3 returning a 400 with
		// <Code>ExpiredToken</Code> in an XML envelope) is forwarded back to
		// DuckDB verbatim — same status code, same body, same headers minus
		// hop-by-hop. This preserves the error class so httpfs can distinguish
		// transient (5xx) from terminal (4xx) failures, and gives DuckLake the
		// raw S3 error body it knows how to parse.
		var oe *originStatusError
		if errors.As(err, &oe) {
			span.SetAttributes(attribute.Int("http.response.status_code", oe.status))
			slog.Warn("Origin returned non-2xx; forwarding verbatim.",
				"url", logURL(r.URL), "range", rangeHeader, "status", oe.status, "s3_code", s3ErrorCode(oe.body))
			oe.writeTo(w)
			return
		}
		if writeOriginAddressRefusal(w, r, "forward", err) {
			return
		}
		// True transport-level failure (DNS, connection refused, TLS, timeout):
		// no upstream status exists, so 502 Bad Gateway is the right answer
		// here — and it's also the one DuckDB's httpfs treats as transient.
		slog.Error("Failed to fetch.", "url", logURL(r.URL), "range", rangeHeader, "error", telemetryError(err, r.URL))
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	// fetchDedup already committed the body to disk under cacheKey. Serve it by
	// streaming from the file (openFile, not Open — the miss was already counted,
	// so this must not also register a hit).
	reader, size, ok := p.store.openFile(cacheKey)
	if !ok {
		// The entry was evicted in the narrow window between commit and serve.
		// 502 so httpfs retries rather than receiving a truncated body.
		slog.Warn("Cached entry vanished before serve.", "url", logURL(r.URL), "range", rangeHeader)
		http.Error(w, "cache entry vanished", http.StatusBadGateway)
		return
	}
	defer func() { _ = reader.Close() }()
	span.SetAttributes(
		attribute.String("duckgres.cache.source", res.source),
		attribute.Int64("duckgres.bytes", size),
	)
	slog.Info("Served.", "source", res.source, "url", logURL(r.URL), "range", rangeHeader, "bytes", size)
	p.serveStream(w, reader, size, rangeHeader, res.contentType)
}

// fetchDedup resolves a local miss to on-disk bytes with as little origin
// traffic as the cluster state allows. On success the body has been committed
// to local disk under cacheKey; the caller serves it by streaming from the
// file. Nothing here holds the body in memory.
func (p *CacheProxy) fetchDedup(cacheKey string, r *http.Request, rangeHeader string) (fetchResult, error) {
	return p.flights.Do(cacheKey, func() (fetchResult, error) {
		if p.peers != nil {
			if p.peers.lookupMode == peerLookupSummary {
				// One logical lookup uses local Bloom tests first. Peers without a
				// valid summary remain on the legacy probe path only while this
				// proxy is converging after startup or membership changes.
				peerFetchesTotal.Inc()
				positive, uncovered := p.peers.SummaryLookup(cacheKey, time.Now())
				if holder, flight, ok, _ := p.peers.LocateSummaryKey(r.Context(), cacheKey, positive, uncovered, p.peers.peerMaxProbes); ok {
					if res, ok := p.fetchFromPeer(holder, flight, cacheKey, r); ok {
						summaryConfirmedGetsTotal.WithLabelValues("success").Inc()
						return res, nil
					}
					summaryConfirmedGetsTotal.WithLabelValues("miss_or_error").Inc()
				}
			} else if holder, flight, ok := p.peers.LocateKey(r.Context(), cacheKey); ok {
				res, ok := p.fetchFromPeer(holder, flight, cacheKey, r)
				if ok {
					return res, nil
				}
			}
		}
		originFetchInFlight.Inc()
		defer originFetchInFlight.Dec()
		size, ct, err := p.fetchOrigin(cacheKey, r)
		if err != nil {
			originFetchesTotal.WithLabelValues(originFetchOutcome(err)).Inc()
			return fetchResult{}, err
		}
		originFetchesTotal.WithLabelValues("success").Inc()
		cacheBytesServed.WithLabelValues("s3").Add(float64(size))
		return fetchResult{size: size, contentType: ct, source: "miss"}, nil
	})
}

// fetchFromPeer pulls cacheKey's body from a peer that has it (flight=false)
// or is mid-flight filling it (flight=true; the peer's /cache/get then blocks
// briefly on its fill instead of 404ing, so we read the bytes the peer just
// fetched rather than re-fetching them from the origin ourselves).
func (p *CacheProxy) fetchFromPeer(holder string, flight bool, cacheKey string, r *http.Request) (fetchResult, bool) {
	n, ok := p.peers.FetchFromPeer(r.Context(), holder, cacheKey, flight, func(body io.Reader) (int64, error) {
		return p.store.PutStream(cacheKey, body)
	})
	if !ok {
		return fetchResult{}, false
	}
	cacheBytesServed.WithLabelValues("peer").Add(float64(n))
	return fetchResult{size: n, source: "peer"}, true
}

// fetchOrigin forwards the request verbatim (headers, Host, signature) to the
// real origin and streams a successful body straight to the on-disk cache,
// returning the stored size and Content-Type. The SigV4 signature remains valid
// because the URL and Host header are unchanged. Streaming to disk (rather than
// io.ReadAll into a []byte) is what keeps proxy memory flat under concurrent
// large range reads. A non-2xx response is NOT cached — its (capped) error body
// is captured and returned as an originStatusError for verbatim forwarding.
func (p *CacheProxy) fetchOrigin(cacheKey string, r *http.Request) (int64, string, error) {
	_, originSpan := proxyTracer.Start(r.Context(), "cache.origin_fetch")
	defer originSpan.End()

	var size int64
	var contentType string
	err := p.retryOriginFetch(r, originSpan, func() error {
		var attemptErr error
		size, contentType, attemptErr = p.fetchOriginOnce(cacheKey, r)
		return attemptErr
	})
	if err != nil {
		return 0, "", err
	}
	originSpan.SetAttributes(attribute.Int64("duckgres.bytes", size))
	return size, contentType, nil
}

// retryOriginFetch runs attempt (one origin fetch) up to
// originRetryMaxAttempts times with jittered exponential backoff, while the
// error is retriable (isRetriableOriginFetchError) and the request context is
// alive. Shared by the legacy exact-range path (fetchOrigin) and the
// block-aligned path (fetchOriginSpan) so a transient origin 5xx or transport
// blip is absorbed by the cache layer instead of surfacing to DuckDB as a
// 502. Terminal origin statuses (4xx) and poisoned-response guards fail on
// the first attempt.
func (p *CacheProxy) retryOriginFetch(r *http.Request, originSpan trace.Span, attempt func() error) error {
	attempts := p.originRetryMaxAttempts
	if attempts < 1 {
		attempts = 1
	}
	backoff := p.originRetryInitialBackoff
	var lastErr error
	for i := 1; i <= attempts; i++ {
		err := attempt()
		originSpan.SetAttributes(attribute.Int("duckgres.origin.attempts", i))
		if err == nil {
			return nil
		}
		lastErr = err
		var oe *originStatusError
		if errors.As(err, &oe) {
			originSpan.SetAttributes(attribute.Int("http.response.status_code", oe.status))
		}
		if err := r.Context().Err(); err != nil {
			originSpan.SetStatus(codes.Error, telemetryError(err, r.URL))
			return err
		}
		if i == attempts || !isRetriableOriginFetchError(err) {
			originSpan.SetStatus(codes.Error, telemetryError(err, r.URL))
			return err
		}

		delay := jitteredOriginRetryDelay(backoff, p.originRetryMaxBackoff)
		slog.Warn("Origin fetch failed with retriable error, retrying.",
			"url", logURL(r.URL),
			"range", r.Header.Get("Range"),
			"attempt", i,
			"max_attempts", attempts,
			"backoff", delay,
			"error", telemetryError(err, r.URL))
		if !sleepContext(r.Context(), delay) {
			err := r.Context().Err()
			if err == nil {
				err = context.Canceled
			}
			originSpan.SetStatus(codes.Error, telemetryError(err, r.URL))
			return err
		}
		if err := r.Context().Err(); err != nil {
			originSpan.SetStatus(codes.Error, telemetryError(err, r.URL))
			return err
		}
		originFetchRetriesTotal.WithLabelValues(originRetryReason(err)).Inc()
		if backoff > 0 {
			backoff *= 2
			if p.originRetryMaxBackoff > 0 && backoff > p.originRetryMaxBackoff {
				backoff = p.originRetryMaxBackoff
			}
		}
	}
	if lastErr != nil {
		originSpan.SetStatus(codes.Error, lastErr.Error())
	}
	return lastErr
}

func jitteredOriginRetryDelay(backoff, maxBackoff time.Duration) time.Duration {
	if backoff <= 0 {
		return 0
	}
	if maxBackoff > 0 && backoff > maxBackoff {
		backoff = maxBackoff
	}
	return time.Duration(float64(backoff) * (0.5 + rand.Float64()*0.5))
}

func (p *CacheProxy) fetchOriginOnce(cacheKey string, r *http.Request) (int64, string, error) {
	timeout := p.originTimeout
	if timeout <= 0 {
		timeout = defaultOriginTimeout
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, r.Method, r.URL.String(), nil)
	if err != nil {
		return 0, "", err
	}
	for k, vv := range r.Header {
		if hopByHop[strings.ToLower(k)] || isInternalPropagationHeader(k) {
			continue
		}
		for _, v := range vv {
			req.Header.Add(k, v)
		}
	}
	req.Host = r.Host

	resp, err := p.client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 400 {
		// Capture the body up to a generous cap. S3 error envelopes are
		// typically <1 KiB; the cap is just a guard against a misbehaving
		// origin streaming forever. The 60s context above also protects us.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, originErrorBodyCap))
		return 0, "", &originStatusError{
			status:  resp.StatusCode,
			headers: resp.Header.Clone(),
			body:    body,
		}
	}

	// The cached body is served as-is for its key, so it must be exactly the
	// requested bytes: a 206 for a ranged request, a 200 for a whole object.
	// Any other success (a 200 ignoring Range, a 203, a 304) fails closed
	// rather than being stored or forwarded truncated.
	if want := expectedCacheStatus(r); resp.StatusCode != want {
		return 0, "", fmt.Errorf("origin answered %d where %d was expected: refusing to cache a response that does not match its key", resp.StatusCode, want)
	}
	body := io.Reader(resp.Body)
	if start, end, ok := parseAbsoluteRange(r.Header.Get("Range")); ok {
		// Like fetchOriginSpan: the 206 must cover exactly the requested
		// span (clamped at EOF), and exactly that many bytes are stored.
		// An unknown object length ("/*") hides whether a shorter span was
		// clamped at EOF, so it must match the requested span exactly:
		// standing in end+1 for the length makes the clamp a no-op.
		contentRange := singleContentRange(resp.Header)
		if spec, unknown := strings.CutSuffix(contentRange, "/*"); unknown {
			contentRange = spec + "/" + strconv.FormatInt(end+1, 10)
		}
		gotStart, gotEnd, objectSize, ok := parsePartialContentRange(contentRange)
		if !ok || gotStart != start || gotEnd != min(end, objectSize-1) {
			return 0, "", fmt.Errorf("origin returned Content-Range %q for requested bytes %d-%d: refusing to cache", resp.Header.Get("Content-Range"), start, end)
		}
		want := gotEnd - gotStart + 1
		if resp.ContentLength >= 0 && resp.ContentLength != want {
			return 0, "", fmt.Errorf("origin Content-Length %d does not match Content-Range length %d", resp.ContentLength, want)
		}
		// After the advertised bytes the origin body must end cleanly, so a
		// cut-off or overlong chunked response is never committed.
		body = io.MultiReader(&exactLengthReader{r: resp.Body, remaining: want}, cleanEOF{resp.Body})
	}
	size, err := p.store.PutStream(cacheKey, body)
	if err != nil {
		return 0, "", err
	}
	return size, resp.Header.Get("Content-Type"), nil
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func isRetriableOriginFetchError(err error) bool {
	if err == nil {
		return false
	}
	var oe *originStatusError
	if errors.As(err, &oe) {
		switch oe.status {
		case http.StatusRequestTimeout,
			http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	// A refused origin address is a policy decision, not a blip.
	var oae *egress.AddressError
	if errors.As(err, &oae) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset by peer") ||
		strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "unexpected eof") ||
		strings.Contains(msg, "timeout")
}

func originFetchOutcome(err error) string {
	if err == nil {
		return "success"
	}
	var oe *originStatusError
	if errors.As(err, &oe) {
		return "http_error"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "error"
}

func originRetryReason(err error) string {
	var oe *originStatusError
	if errors.As(err, &oe) {
		return fmt.Sprintf("http_%d", oe.status)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "connection reset by peer"):
		return "connection_reset"
	case strings.Contains(msg, "connection refused"):
		return "connection_refused"
	case strings.Contains(msg, "unexpected eof"):
		return "unexpected_eof"
	case strings.Contains(msg, "timeout"):
		return "timeout"
	default:
		return "transport_error"
	}
}

// originErrorBodyCap is the maximum number of bytes we'll buffer from a
// non-2xx origin response. S3 XML error envelopes are tiny; this is just a
// safety net.
const originErrorBodyCap = 1 << 20 // 1 MiB

// retryDrainLimit bounds how much of a retried error body is read so its
// connection can be reused. S3 error envelopes are well under this.
const retryDrainLimit = 64 << 10

// retryDrainTimeout bounds how long that drain may take, so a slow error
// body cannot delay the retry.
const retryDrainTimeout = 250 * time.Millisecond

// originStatusError captures a non-2xx response from the origin so the
// proxy can forward it back to the client verbatim. The status code, body,
// and response headers are all preserved (minus hop-by-hop) so DuckDB sees
// exactly what S3 said — including the XML error envelope DuckLake may
// inspect.
type originStatusError struct {
	status  int
	headers http.Header
	body    []byte
}

// Error names only the status and S3's error code. The body goes to the
// client verbatim, but it must not reach logs or traces: S3 signature errors
// echo the canonical request, including the session token that binds a cache
// scope.
func (e *originStatusError) Error() string {
	if code := s3ErrorCode(e.body); code != "" {
		return fmt.Sprintf("origin %d: %s", e.status, code)
	}
	return fmt.Sprintf("origin %d", e.status)
}

// s3ErrorCode returns the <Code> of an S3 XML error envelope, or "" when the
// body has none. The code is a short fixed identifier such as AccessDenied,
// safe to log, unlike the rest of the envelope.
func s3ErrorCode(body []byte) string {
	m := s3ErrorCodePattern.FindSubmatch(body)
	if m == nil {
		return ""
	}
	return string(m[1])
}

var s3ErrorCodePattern = regexp.MustCompile(`<Code>([A-Za-z0-9.]{1,64})</Code>`)

// writeTo replays the captured origin response onto w. Any header the origin
// set that isn't a hop-by-hop is forwarded — except Content-Length, which is
// always rewritten to the length of the body we ACTUALLY captured. The error
// body is read capped (originErrorBodyCap) precisely because we don't trust
// the origin to stop; forwarding the origin's declared length for bytes we
// never received would hang the client waiting for the remainder.
func (e *originStatusError) writeTo(w http.ResponseWriter) {
	for k, vv := range e.headers {
		if hopByHop[strings.ToLower(k)] || strings.EqualFold(k, "Content-Length") {
			continue
		}
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(e.body)))
	w.WriteHeader(e.status)
	_, _ = w.Write(e.body)
}

// serveStream copies a cached body from r back to the client, reconstructing
// 206 Partial Content semantics when the original request had a Range header.
// size is the on-disk length (known up front), so Content-Length and the
// Content-Range total are set before any body bytes flow — same response shape
// the old buffered serveBody produced, without holding the body in memory.
func (p *CacheProxy) serveStream(w http.ResponseWriter, r io.Reader, size int64, rangeHeader, contentType string) {
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	w.Header().Set("Content-Length", fmt.Sprintf("%d", size))
	if rangeHeader != "" {
		// Describe the bytes actually stored, which the origin may have
		// clamped at EOF. The cache does not keep the object's complete
		// length, so it is reported as unknown, as the block path does.
		rangeSpec := strings.TrimPrefix(rangeHeader, "bytes=") + "/*"
		if start, _, ok := parseAbsoluteRange(rangeHeader); ok {
			rangeSpec = fmt.Sprintf("%d-%d/*", start, start+size-1)
		}
		w.Header().Set("Content-Range", "bytes "+rangeSpec)
		w.WriteHeader(http.StatusPartialContent)
	}
	_, _ = io.Copy(w, r)
}

// forward gates the uncached plain-HTTP forward path on the configured host
// list, then forwards. The proxy binds a hostPort and is reachable
// cluster-wide without authentication, so an unbounded forward path is an
// open relay to any URL reachable from the node. When cacheHostSuffixes is
// configured, a target host matching no suffix is refused with 403. Signed
// S3 traffic is unaffected: S3 endpoints match the suffixes by definition.
// When no suffixes are configured (legacy mode) every host is allowed —
// deployments predating CACHE_HOST_SUFFIXES rely on unrestricted
// passthrough, and with no configured host list there is no boundary to
// enforce.
func (p *CacheProxy) forward(w http.ResponseWriter, r *http.Request) {
	if len(p.cacheHostSuffixes) > 0 && !p.shouldCache(r) {
		slog.Warn("Forward-proxy target host not in CACHE_HOST_SUFFIXES; refusing.",
			"method", r.Method, "url", logURL(r.URL), "client", r.RemoteAddr)
		http.Error(w, "forward target host not allowed", http.StatusForbidden)
		return
	}
	p.forwardUncached(w, r, false)
}

// forwardUncached forwards a request to the origin without caching. Used for
// HEAD and other non-GET methods that shouldn't consume cache space.
//
// Logs symmetrically with HandleProxy's GET path so a non-2xx PUT/POST
// (e.g. an S3 501 on a parquet write) is visible in Loki — without this,
// the non-cached path was a black hole and an upstream-rejected write
// surfaced only as a DuckDB-side "HTTP code 501" with no proxy-side
// breadcrumb to correlate against.
//
// Transparency: the proxy must not silently mutate the request shape DuckDB
// chose, because AWS Sigv4 signs `host;x-amz-content-sha256;x-amz-date` (see
// duckdb-httpfs/src/s3fs.cpp:84) — which means Content-Length and
// Transfer-Encoding are NOT signed and we're free to set them, but we
// should match what the client sent so the wire shape is preserved.
//
// The bug we're fixing here: http.NewRequestWithContext only auto-populates
// req.ContentLength when the body is *bytes.Buffer / *bytes.Reader /
// *strings.Reader (per its docstring). For a generic io.ReadCloser like
// http.Request.Body, ContentLength stays 0 and Go's Transport falls back
// to Transfer-Encoding: chunked on the outbound. AWS S3 returns
// 501 NotImplemented for chunked PUT — so even though DuckDB sent a clean
// Content-Length-bearing PUT, the proxy was rewriting it as chunked and
// S3 rejected it. The fix is to mirror ContentLength + TransferEncoding +
// Trailer from the inbound request so the proxy is wire-shape-transparent.
//
// retryGET applies the origin retry policy of cacheable GETs
// (retryOriginFetch) to a GET that bypasses the cache, so a transient S3 503
// or transport blip does not fail the read. A GET with a body is still
// forwarded once, because its body cannot be replayed.
func (p *CacheProxy) forwardUncached(w http.ResponseWriter, r *http.Request, retryGET bool) {
	forwardRequestsTotal.WithLabelValues(r.Method).Inc()
	forwardStart := time.Now()
	ctx, span := proxyTracer.Start(r.Context(), "cache.forward", trace.WithAttributes(requestSpanAttrs(r)...))
	defer span.End()
	passthrough := r.Header.Get(cachePassthroughHeader) == "true"
	if passthrough {
		span.SetAttributes(attribute.Bool("duckgres.cache.passthrough", true))
	}
	r = r.WithContext(ctx)

	newRequest := func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(r.Context(), r.Method, r.URL.String(), r.Body)
		if err != nil {
			return nil, err
		}
		// Mirror body-framing fields the inbound request had so Go's Transport
		// sends the same encoding (Content-Length vs chunked) as DuckDB chose.
		req.ContentLength = r.ContentLength
		req.TransferEncoding = r.TransferEncoding
		req.Trailer = r.Trailer
		for k, vv := range r.Header {
			if hopByHop[strings.ToLower(k)] || strings.EqualFold(k, cachePassthroughHeader) || isInternalPropagationHeader(k) {
				continue
			}
			for _, v := range vv {
				req.Header.Add(k, v)
			}
		}
		req.Host = r.Host
		return req, nil
	}
	req, err := newRequest()
	if err != nil {
		span.SetStatus(codes.Error, telemetryError(err, r.URL))
		slog.Warn("Forward-proxy request build failed.",
			"method", r.Method, "url", logURL(r.URL), "error", telemetryError(err, r.URL))
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	var resp *http.Response
	// Only a bodiless GET can be replayed: an attempt consumes the inbound body.
	if retryGET && r.Method == http.MethodGet && (r.Body == nil || r.Body == http.NoBody) {
		attemptReq := req
		attempt := 0
		err = p.retryOriginFetch(r, span, func() error {
			attempt++
			if attemptReq == nil {
				var err error
				if attemptReq, err = newRequest(); err != nil {
					return err
				}
			}
			defer func() { attemptReq = nil }() // later attempts need a fresh request
			res, err := p.client.Do(attemptReq)
			if err != nil {
				return err
			}
			// A retriable status is retried while attempts remain. The last
			// answer is forwarded below like any other, so a broken body
			// becomes a 502 or an aborted stream and a large one is streamed.
			oe := &originStatusError{status: res.StatusCode}
			if isRetriableOriginFetchError(oe) && attempt < p.originRetryMaxAttempts {
				// Drain a small error body so the connection can be reused
				// for the retry while the origin is throttling.
				// A stalled body is cut off by closing it after a short budget.
				stop := time.AfterFunc(retryDrainTimeout, func() { _ = res.Body.Close() })
				_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, retryDrainLimit))
				stop.Stop()
				_ = res.Body.Close()
				return oe
			}
			resp = res
			return nil
		})
	} else {
		resp, err = p.client.Do(req)
	}
	if err != nil {
		span.SetStatus(codes.Error, telemetryError(err, r.URL))
		if writeOriginAddressRefusal(w, r, "forward", err) {
			return
		}
		slog.Warn("Forward-proxy origin transport failed.",
			"method", r.Method, "url", logURL(r.URL), "error", telemetryError(err, r.URL))
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))

	// Copy origin headers only once the response is committed to forwarding,
	// so a generated 502 below does not inherit them (e.g. Content-Encoding).
	copyOriginHeaders := func() {
		for k, vv := range resp.Header {
			if hopByHop[strings.ToLower(k)] {
				continue
			}
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
	}

	// Capture the body for the log preview on non-2xx responses so the
	// origin's error envelope (e.g. S3's <Error><Code>...</Code>...) is
	// available without an additional debug round-trip. On 2xx we pass the
	// body straight through to the client without buffering — successful
	// writes can be large.
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		copyOriginHeaders()
		w.WriteHeader(resp.StatusCode)
		n, err := io.Copy(w, resp.Body)
		span.SetAttributes(attribute.Int64("duckgres.bytes", n))
		if err != nil {
			// Headers are committed, so the response can no longer be
			// retried or replaced. Abort it: returning normally would end a
			// chunked response cleanly and hand the client a truncated body.
			span.SetStatus(codes.Error, telemetryError(err, r.URL))
			slog.Warn("Forward-proxy body copy failed; aborting response.",
				"method", r.Method, "url", logURL(r.URL), "bytes", n, "error", telemetryError(err, r.URL))
			panic(http.ErrAbortHandler)
		}
		dur := time.Since(forwardStart)
		requestDurationSeconds.WithLabelValues("forward", "origin").Observe(dur.Seconds())
		slog.Info("Forward-proxy served.",
			"method", r.Method, "url", logURL(r.URL),
			"status", resp.StatusCode, "bytes", n, "dur_ms", dur.Milliseconds())
		return
	}

	span.SetStatus(codes.Error, fmt.Sprintf("origin %d", resp.StatusCode))
	// Buffer at most originErrorBodyCap for the log preview and stream the
	// rest, so a huge error body cannot exhaust the shared proxy's memory.
	head, err := io.ReadAll(io.LimitReader(resp.Body, originErrorBodyCap))
	if err != nil {
		// Nothing is committed yet, so report the broken origin response
		// instead of forwarding a partial error envelope as complete.
		slog.Warn("Forward-proxy origin error body read failed.",
			"method", r.Method, "url", logURL(r.URL), "status", resp.StatusCode, "error", telemetryError(err, r.URL))
		http.Error(w, "origin error response truncated", http.StatusBadGateway)
		return
	}
	slog.Warn("Forward-proxy origin returned non-2xx.",
		"method", r.Method, "url", logURL(r.URL),
		"status", resp.StatusCode, "s3_code", s3ErrorCode(head))
	copyOriginHeaders()
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(head)
	if _, err := io.Copy(w, resp.Body); err != nil {
		slog.Warn("Forward-proxy error body copy failed; aborting response.",
			"method", r.Method, "url", logURL(r.URL), "status", resp.StatusCode, "error", telemetryError(err, r.URL))
		panic(http.ErrAbortHandler)
	}
}

// HandlePeerHas answers "do you have this cache key?" from peers:
//
//	200 — tracked in the local index (probe counts as an access, so a block
//	      that is hot with peers is not evicted as least-recently-used while
//	      it is in fact one of the busiest entries on the node)
//	202 — not here yet, but a local fill is mid-flight; the requester should
//	      call /cache/get?flight=1 and wait for that fill instead of issuing
//	      its own origin fetch for the same bytes
//	404 — neither
func (p *CacheProxy) HandlePeerHas(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header)))
	key := r.URL.Query().Get("key")
	if !IsValidCacheKey(key) {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	if p.store.Has(key) {
		p.store.Touch(key)
		w.WriteHeader(http.StatusOK)
		return
	}
	if _, ok := p.flights.InFlight(key); ok {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}

// HandlePeerSummary serves the current immutable Bloom snapshot over the
// existing unauthenticated peer transport. Receivers decide whether this peer
// belongs in their bounded retained subset before pulling the body.
func (p *CacheProxy) HandlePeerSummary(w http.ResponseWriter, r *http.Request) {
	if p.peers == nil || p.peers.lookupMode != peerLookupSummary || r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	body, etag := p.peers.localSummarySnapshot()
	if len(body) == 0 || len(body) > maxSummaryBodyBytes {
		summaryServesTotal.WithLabelValues("unavailable").Inc()
		http.Error(w, "summary unavailable", http.StatusServiceUnavailable)
		return
	}
	// The peer server intentionally has no server-wide WriteTimeout because
	// /cache/get streams large bodies. Bound only this small snapshot response.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(summaryServeTimeout))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("ETag", etag)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	if r.Header.Get("If-None-Match") == etag {
		summaryServesTotal.WithLabelValues("not_modified").Inc()
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil {
		summaryServesTotal.WithLabelValues("write_error").Inc()
		return
	}
	summaryServesTotal.WithLabelValues("success").Inc()
}

// HandlePeerGet returns cached data to a peer. With flight=1 and the key not
// yet on disk, it blocks (bounded by peerFillWait) for the local in-flight
// fill to land and then serves those bytes — the requester gets the fill it
// waited for instead of a 404 that would send it to the origin for the same
// bytes the peer is already fetching.
func (p *CacheProxy) HandlePeerGet(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header)))
	ctx, span := proxyTracer.Start(r.Context(), "cache.peer_serve", trace.WithAttributes(
		attribute.String("http.request.method", r.Method),
		attribute.String("client.address", r.RemoteAddr),
	))
	defer span.End()
	r = r.WithContext(ctx)

	key := r.URL.Query().Get("key")
	if !IsValidCacheKey(key) {
		span.SetAttributes(attribute.Int("http.response.status_code", http.StatusBadRequest))
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}

	if r.URL.Query().Get("flight") == "1" && !p.store.Has(key) {
		p.waitForLocalFill(r, key)
	}

	// Peer traffic keeps the entry warm but must not inflate the worker-facing
	// local-hit counter. openFile touches LRU recency without recording a hit.
	reader, size, ok := p.store.openFile(key)
	if !ok {
		span.SetAttributes(attribute.Int("http.response.status_code", http.StatusNotFound))
		w.WriteHeader(http.StatusNotFound)
		return
	}
	defer func() { _ = reader.Close() }()

	w.Header().Set("Content-Length", fmt.Sprintf("%d", size))
	n, _ := io.Copy(w, reader)
	span.SetAttributes(
		attribute.Int("http.response.status_code", http.StatusOK),
		attribute.Int64("duckgres.bytes", n),
	)
}

// waitForLocalFill blocks (bounded) until key lands on local disk or the
// in-flight fill for it finishes. Best-effort: a timeout just means the
// caller gets a 404 and falls back to the origin, same as before.
func (p *CacheProxy) waitForLocalFill(r *http.Request, key string) {
	deadline := time.Now().Add(peerFillWait)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if p.store.Has(key) {
			return
		}
		if _, ok := p.flights.InFlight(key); !ok || time.Now().After(deadline) {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
		}
	}
}

// expectedCacheStatus is the only origin status whose body matches the cache
// key of r: 206 for a ranged GET, 200 otherwise.
func expectedCacheStatus(r *http.Request) int {
	if r.Header.Get("Range") != "" {
		return http.StatusPartialContent
	}
	return http.StatusOK
}

// cleanEOF succeeds only if its reader is already at a clean end of stream.
type cleanEOF struct{ r io.Reader }

func (c cleanEOF) Read([]byte) (int, error) {
	var one [1]byte
	n, err := c.r.Read(one[:])
	switch {
	case n > 0:
		return 0, errors.New("origin sent more bytes than its Content-Range")
	case err == nil:
		return 0, errors.New("origin body did not end after its Content-Range")
	case errors.Is(err, io.EOF):
		return 0, io.EOF
	default:
		return 0, err
	}
}

// hasConditionalHeader reports whether r carries an HTTP precondition field,
// whatever its lines contain: an empty first line can precede a real one.
func hasConditionalHeader(r *http.Request) bool {
	for _, h := range []string{"If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since", "If-Range"} {
		if len(r.Header.Values(h)) > 0 {
			return true
		}
	}
	return false
}

// cacheableRange reports whether r's Range, if any, is a single absolute
// span whose response the cache can validate.
func cacheableRange(r *http.Request) bool {
	ranges := r.Header.Values("Range")
	if len(ranges) == 0 {
		return true
	}
	if len(ranges) > 1 {
		return false
	}
	_, _, ok := parseAbsoluteRange(ranges[0])
	return ok
}

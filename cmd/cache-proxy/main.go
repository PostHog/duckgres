// cache-proxy is a caching S3 proxy for DuckDB workloads.
//
// It acts as an S3-compatible endpoint that caches HTTP range request
// responses to local NVMe storage. Worker nodes discover each other
// via a Kubernetes headless Service and share cached data over VPC.
//
// Request flow:
//  1. DuckDB sends S3 GET with Range header to localhost:8080
//  2. Proxy checks local NVMe cache → hit? serve
//  3. Cache miss → ask all peers in parallel → peer hit? serve + cache locally
//  4. All miss → fetch from real S3, cache locally, serve
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/posthog/duckgres/internal/egress"
	"github.com/posthog/duckgres/internal/netlisten"
)

// stampedHandler emits log records in the order: time, level, pod, node,
// msg, attrs. Go's built-in TextHandler forces time/level/msg to the front
// and appends all other attrs after msg, which hides pod/node at the end
// of long lines. Having pod/node up front makes log triage scannable.
//
// logfmtValue quotes any attribute value that would otherwise read as more
// than one field or more than one line. Some values come from outside the
// process (origin error text, request URLs).
type stampedHandler struct {
	out   io.Writer
	level slog.Level
	stamp []slog.Attr
}

func (h *stampedHandler) Enabled(_ context.Context, l slog.Level) bool {
	return l >= h.level
}

func (h *stampedHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "time=%s level=%s", r.Time.UTC().Format(time.RFC3339Nano), r.Level.String())
	for _, a := range h.stamp {
		fmt.Fprintf(&b, " %s=%s", a.Key, logfmtValue(a.Value.String()))
	}
	fmt.Fprintf(&b, " msg=%q", r.Message)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%s", a.Key, logfmtValue(a.Value.String()))
		return true
	})
	b.WriteByte('\n')
	_, err := io.WriteString(h.out, b.String())
	return err
}

// logfmtValue returns s as a log attribute value. A value that contains a
// space, '"', a non-printable rune (control characters, line separators) or
// invalid UTF-8 is quoted with Go escapes, so a newline becomes the two
// characters \n and a space can no longer start a new key=value field.
//
// Every other value is written unchanged. That deliberately includes values
// containing '=' and the empty value, which slog's TextHandler would quote:
// neither can add a field or a line, and "Served." logs range=bytes=0-99 on
// every request, so those lines keep their exact shape.
func logfmtValue(s string) string {
	for _, r := range s {
		if r == ' ' || r == '"' || r == utf8.RuneError || !unicode.IsPrint(r) {
			return strconv.Quote(s)
		}
	}
	return s
}

func (h *stampedHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	nh := *h
	nh.stamp = append(append([]slog.Attr{}, h.stamp...), attrs...)
	return &nh
}

func (h *stampedHandler) WithGroup(_ string) slog.Handler { return h }

// Build metadata, set at link time via -ldflags (see Dockerfile).
var (
	version = "dev"
	commit  = "unknown"
	date    = "unknown"
)

func main() {
	// Attach pod/node identifiers to every log line (Downward API) so they
	// appear right after level for quick triage.
	var stamp []slog.Attr
	if pod := os.Getenv("POD_NAME"); pod != "" {
		stamp = append(stamp, slog.String("pod", pod))
	}
	if node := os.Getenv("NODE_NAME"); node != "" {
		stamp = append(stamp, slog.String("node", node))
	}
	slog.SetDefault(slog.New(&stampedHandler{out: os.Stderr, level: slog.LevelInfo, stamp: stamp}))

	slog.Info("Cache-proxy build info.", "version", version, "commit", commit, "built", date)

	// OTLP tracing (no-op unless an OTEL/DUCKGRES trace endpoint is set).
	// Emits standalone cache-proxy traces; flushed on shutdown.
	shutdownTracing := initTracing()
	defer shutdownTracing()

	cacheDir := envOrDefault("CACHE_DIR", "/cache")
	maxPercent, _ := strconv.Atoi(envOrDefault("CACHE_MAX_PERCENT", "80"))
	maxEntries, err := positiveEnvInt("CACHE_MAX_ENTRIES", defaultCacheMaxEntries)
	if err != nil {
		slog.Error("Invalid cache entry limit.", "error", err)
		return
	}
	summaryMemoryLimit, err := configuredSummaryMemoryLimit(debug.SetMemoryLimit(-1))
	if err != nil {
		slog.Error("Invalid summary memory limit.", "error", err)
		return
	}
	summaryPublishFormat, err := parseSummaryPublishFormat(os.Getenv("CACHE_SUMMARY_PUBLISH_FORMAT"))
	if err != nil {
		slog.Error("Invalid summary publish format.", "error", err)
		return
	}
	peerMaxProbes, usedDeprecatedPeerMaxProbes, err := positiveEnvIntWithDeprecatedAlias("CACHE_PEER_MAX_PROBES_PER_REQUEST", "CACHE_PEER_MAX_PROBES", defaultPeerMaxProbes)
	if err != nil {
		slog.Error("Invalid per-request peer probe limit.", "error", err)
		return
	}
	if usedDeprecatedPeerMaxProbes {
		slog.Warn("Deprecated cache-proxy setting in use; rename it before the next release.", "deprecated", "CACHE_PEER_MAX_PROBES", "replacement", "CACHE_PEER_MAX_PROBES_PER_REQUEST")
	}
	maxPeerProbesInFlight, usedDeprecatedMaxPeerProbesInFlight, err := positiveEnvIntWithDeprecatedAlias("CACHE_MAX_CONCURRENT_PEER_PROBES", "CACHE_MAX_PEER_PROBES_IN_FLIGHT", defaultMaxPeerProbesInFlight)
	if err != nil {
		slog.Error("Invalid concurrent peer probe limit.", "error", err)
		return
	}
	if usedDeprecatedMaxPeerProbesInFlight {
		slog.Warn("Deprecated cache-proxy setting in use; rename it before the next release.", "deprecated", "CACHE_MAX_PEER_PROBES_IN_FLIGHT", "replacement", "CACHE_MAX_CONCURRENT_PEER_PROBES")
	}
	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")
	peerAddr := envOrDefault("PEER_ADDR", ":8081")
	healthAddr := envOrDefault("HEALTH_ADDR", ":8082")
	peerService := os.Getenv("PEER_SERVICE") // headless K8s service for peer discovery
	lookupMode, err := parsePeerLookupMode(os.Getenv("CACHE_PEER_LOOKUP_MODE"))
	if err != nil {
		slog.Error("Invalid cache peer lookup mode.", "error", err)
		return
	}
	if lookupMode == peerLookupSummary {
		summaryMemoryLimitBytes.Set(float64(summaryMemoryLimit))
		if err := validateSummaryMemoryLimitBeforeCache(summaryPublishFormat, summaryMemoryLimit); err != nil {
			slog.Error("Invalid summary memory limit.", "error", err)
			return
		}
	} else {
		summaryMemoryLimitBytes.Set(0)
	}
	hostname, _ := os.Hostname()
	identity := envOrDefault("CACHE_PROXY_ID", envOrDefault("POD_NAME", envOrDefault("NODE_NAME", hostname)))
	if identity == "" {
		identity = peerAddr
	}

	// Comma-separated Host substrings we should cache. Anything else is tunneled
	// or forwarded without caching. Empty means "cache everything" (legacy).
	var cacheHostSuffixes []string
	if raw := os.Getenv("CACHE_HOST_SUFFIXES"); raw != "" {
		for _, s := range strings.Split(raw, ",") {
			if s = strings.TrimSpace(s); s != "" {
				cacheHostSuffixes = append(cacheHostSuffixes, s)
			}
		}
	}

	// Comma-separated hostname substrings a CONNECT target must contain.
	// Empty means any hostname on port 443 is allowed; the port and local-IP
	// rules apply either way. See connectRefusalReason.
	var connectAllowedSuffixes []string
	if raw := os.Getenv("CONNECT_ALLOWED_SUFFIXES"); raw != "" {
		for _, s := range strings.Split(raw, ",") {
			if s = strings.TrimSpace(s); s != "" {
				connectAllowedSuffixes = append(connectAllowedSuffixes, s)
			}
		}
	}

	slog.Info("Starting cache-proxy.",
		"cache_dir", cacheDir,
		"max_percent", maxPercent,
		"max_entries", maxEntries,
		"summary_memory_limit", summaryMemoryLimit,
		"summary_publish_format", summaryPublishFormat,
		"peer_max_probes", peerMaxProbes,
		"max_peer_probes_in_flight", maxPeerProbesInFlight,
		"listen", listenAddr,
		"peer_listen", peerAddr,
		"health", healthAddr,
		"peer_service", peerService,
		"peer_lookup_mode", lookupMode,
		"cache_host_suffixes", cacheHostSuffixes,
		"connect_allowed_suffixes", connectAllowedSuffixes,
	)

	// Block-aligned cache mode: fixed-size, content-addressed blocks instead of
	// exact-range keys, so repeat reads over drifting ranges of the same object
	// still hit cache. See README.md "Block-aligned mode".
	blockMode := os.Getenv("CACHE_BLOCK_MODE") == "on"
	blockSize := envInt64("CACHE_BLOCK_SIZE_BYTES", 8<<20)
	maxSpanBlocks := envInt64("CACHE_BLOCK_MAX_SPAN_BLOCKS", 8)
	slog.Info("Block mode configured.", "enabled", blockMode, "block_size", blockSize, "max_span_blocks", maxSpanBlocks)

	// Install cancellation before the potentially long bounded startup scan so
	// Kubernetes termination never has to wait for enumeration or hard pruning.
	rootCtx, stopBackground := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stopBackground()

	// Initialize cache store
	store, err := NewDiskCache(cacheDir, maxPercent, DiskCacheOptions{
		IncrementalSummary:      lookupMode == peerLookupSummary && peerService != "",
		DynamicSummary:          summaryPublishFormat == summaryPublishDynamic,
		SummaryMemoryLimitBytes: summaryMemoryLimit,
		DurableRecency:          true,
		BackgroundConvergence:   true,
		MaxEntries:              maxEntries,
		BlockSizeBytes:          blockSize,
		startupContext:          rootCtx,
	})
	if err != nil {
		slog.Error("Failed to initialize cache store.", "error", err)
		if errors.Is(err, context.Canceled) {
			return
		}
		os.Exit(1)
	}
	// Track the disk's free space: when something outside the cache consumes
	// it, the cache's budget shrinks instead of evicting healthy entries for
	// room it never actually had and then ENOSPC-ing the fill.
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-rootCtx.Done():
				return
			case <-ticker.C:
				store.refreshCapacity(maxPercent)
			}
		}
	}()

	// Initialize peer manager
	var peers *PeerManager
	if peerService != "" {
		peers = NewPeerManager(peerService, peerAddr)
		peers.ConfigureSummary(lookupMode, identity, SummaryConfig{
			PeerMaxProbes:         peerMaxProbes,
			MaxPeerProbesInFlight: maxPeerProbesInFlight,
			MemoryLimitBytes:      summaryMemoryLimit,
			PublishFormat:         summaryPublishFormat,
			LocalBloom:            store.SummaryBloomCapacity(),
		})
		peers.StartSummarySynchronizer(rootCtx, store)
		go peers.WatchEndpoints(rootCtx)
	}

	proxy := NewCacheProxy(store, peers, cacheHostSuffixes)
	proxy.blockMode = blockMode
	proxy.blockSize = blockSize
	proxy.maxSpanBlocks = maxSpanBlocks
	proxy.connectAllowedSuffixes = connectAllowedSuffixes

	// Non-public CIDRs origins may still reach (see README); empty in production.
	allowedPrivate, err := parseAllowedPrivateCIDRs(os.Getenv("ORIGIN_ALLOWED_PRIVATE_CIDRS"))
	if err != nil {
		slog.Error("Invalid origin address policy.", "error", err)
		os.Exit(1)
	}
	proxy.setOriginAddressPolicy(&egress.Policy{AllowedPrefixes: allowedPrivate})
	if len(allowedPrivate) > 0 {
		slog.Warn("Origin address policy allows private destinations.", "cidrs", allowedPrivate)
	}

	// Forward HTTP proxy (DuckDB httpfs traffic). ServeMux can't match absolute
	// URLs in forward-proxy requests, so use the handler directly.
	s3Server := &http.Server{Addr: listenAddr, Handler: http.HandlerFunc(proxy.HandleProxy)}

	// Peer API (cache lookups from other nodes)
	peerMux := http.NewServeMux()
	peerMux.HandleFunc("/cache/has", proxy.HandlePeerHas)
	peerMux.HandleFunc("/cache/get", proxy.HandlePeerGet)
	peerMux.HandleFunc("/cache/summary", proxy.HandlePeerSummary)
	peerServer := &http.Server{Addr: peerAddr, Handler: peerMux}

	// Health + metrics
	healthMux := http.NewServeMux()
	healthMux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "OK")
	})
	healthMux.Handle("/metrics", promhttp.Handler())
	// net/http/pprof's init() only registers on http.DefaultServeMux; since
	// this server uses its own mux, the handlers must be added explicitly.
	healthMux.HandleFunc("/debug/pprof/", pprof.Index)
	healthMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	healthMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	healthMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	healthMux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	healthServer := &http.Server{Addr: healthAddr, Handler: healthMux}

	// Bind before serving: the listener carries the socket options, so every port
	// has to come from netlisten rather than http.Server.ListenAndServe (see
	// internal/netlisten for why, and go.mod's godebug directive for the default).
	s3Listener, err := netlisten.Listen("tcp", listenAddr)
	if err != nil {
		slog.Error("Failed to bind forward HTTP proxy.", "addr", listenAddr, "error", err)
		os.Exit(1)
	}
	peerListener, err := netlisten.Listen("tcp", peerAddr)
	if err != nil {
		slog.Error("Failed to bind peer API.", "addr", peerAddr, "error", err)
		os.Exit(1)
	}
	healthListener, err := netlisten.Listen("tcp", healthAddr)
	if err != nil {
		slog.Error("Failed to bind health/metrics.", "addr", healthAddr, "error", err)
		os.Exit(1)
	}

	// Start servers
	go func() {
		slog.Info("Forward HTTP proxy listening.", "addr", listenAddr)
		if err := s3Server.Serve(s3Listener); err != http.ErrServerClosed {
			slog.Error("Forward HTTP proxy error.", "error", err)
		}
	}()
	go func() {
		slog.Info("Peer API listening.", "addr", peerAddr)
		if err := peerServer.Serve(peerListener); err != http.ErrServerClosed {
			slog.Error("Peer API error.", "error", err)
		}
	}()
	go func() {
		slog.Info("Health/metrics listening.", "addr", healthAddr)
		if err := healthServer.Serve(healthListener); err != http.ErrServerClosed {
			slog.Error("Health server error.", "error", err)
		}
	}()

	// Wait for shutdown signal.
	<-rootCtx.Done()

	slog.Info("Shutting down...")
	stopBackground()
	if peers != nil {
		peers.StopSummarySynchronizer()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = s3Server.Shutdown(ctx)
	_ = peerServer.Shutdown(ctx)
	_ = healthServer.Shutdown(ctx)
	if err := store.Close(ctx); err != nil {
		slog.Warn("Cache background work did not fully drain before shutdown.", "error", err)
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func positiveEnvInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be a positive integer: %w", key, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("%s must be positive", key)
	}
	return n, nil
}

// positiveEnvIntWithDeprecatedAlias reads canonicalKey first and falls back to
// deprecatedKey only while the old setting remains supported. The canonical
// setting always wins when both are supplied.
func positiveEnvIntWithDeprecatedAlias(canonicalKey, deprecatedKey string, def int) (value int, usedDeprecated bool, err error) {
	if os.Getenv(canonicalKey) != "" {
		value, err = positiveEnvInt(canonicalKey, def)
		return value, false, err
	}
	if os.Getenv(deprecatedKey) != "" {
		value, err = positiveEnvInt(deprecatedKey, def)
		return value, true, err
	}
	return def, false, nil
}

func configuredSummaryMemoryLimit(goMemoryLimit int64) (int64, error) {
	derived := deriveSummaryMemoryLimit(goMemoryLimit)
	if derived <= 0 {
		return 0, errors.New("runtime GOMEMLIMIT must produce a positive summary memory ceiling")
	}
	value := os.Getenv("CACHE_SUMMARY_MEMORY_LIMIT_BYTES")
	if value == "" {
		return derived, nil
	}
	override, err := strconv.ParseInt(value, 10, 64)
	if err != nil || override <= 0 {
		return 0, fmt.Errorf("CACHE_SUMMARY_MEMORY_LIMIT_BYTES must be a positive integer")
	}
	return min(derived, override), nil
}

func validateSummaryMemoryLimitBeforeCache(format summaryPublishFormat, limit int64) error {
	// Fixed publishing has a known layout and can fail before the cache scan.
	// Dynamic publishing must wait for statfs because its actual local reserve
	// can be smaller than the fixed-layout reserve; NewDiskCache validates it as
	// soon as the disk-derived layout is known.
	if format == summaryPublishDynamic {
		return nil
	}
	return validateSummaryMemoryLimit(limit)
}

// envInt64 parses an integer env var, falling back to def (with a warning)
// when the variable is unset or fails to parse.
func envInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		slog.Warn("Invalid integer env var; using default.", "key", key, "value", v, "default", def, "error", err)
		return def
	}
	return n
}

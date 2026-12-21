package server

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx" driver for direct PostgreSQL connections
	"github.com/posthog/duckgres/internal/netkeepalive"
	"github.com/posthog/duckgres/internal/netlisten"
	"github.com/posthog/duckgres/server/auth"
	"github.com/posthog/duckgres/server/chsql"
	"github.com/posthog/duckgres/server/ducklake"
	"github.com/posthog/duckgres/server/observe"
	"github.com/posthog/duckgres/server/pgfederation"
	"github.com/posthog/duckgres/server/sysinfo"
	"github.com/posthog/duckgres/server/wire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// DuckLakeConfig is an alias for ducklake.Config retained so the dozens of
// references to server.DuckLakeConfig across this package and others continue
// to compile after the migration code moved to server/ducklake. New code
// should import server/ducklake and use ducklake.Config directly.
type DuckLakeConfig = ducklake.Config

// DefaultDuckLakeSpecVersion is re-exported for callers that referenced the
// constant under the server package before the migration code moved.
const DefaultDuckLakeSpecVersion = ducklake.DefaultSpecVersion

// DefaultSessionInitTimeout bounds startup metadata initialization and catalog probes.
//
// 10s → 60s (2026-09-16): session init runs its probes with the DuckLake
// catalog as the session default, so each statement starts a DuckLake
// transaction. When the catalog's schema version changed since the DuckDB
// instance last loaded it, that transaction pays a full catalog reload before
// the probe returns. On a large tenant catalog (measured on mw-prod-us: ~5,900
// live tables, ~1.0M live columns) the reload takes 12-22s, so a 10s budget
// expired mid-reload. The failure is client-facing and fatal: the worker
// returns "detect ducklake attachment: INTERRUPT Error", flight_handler maps
// it to ResourceExhausted, and the control plane refuses the connection with
// 58000 rather than retrying. It hit ~3% of worker spawns for that tenant.
//
// 60s rather than 30s because one reload is not the worst case: the tenants
// that hit this churn DDL (sqlmesh creates and drops tables continuously), so
// a second schema-version bump inside a single init window is plausible, and
// 30s covers one 12-22s reload but not two.
//
// This bounds a pathological metadata store, not the steady state: a warm
// instance completes session init in milliseconds, so raising the ceiling
// costs nothing on a healthy path. The only price is a slower time-to-FATAL
// for the one client already waiting on that worker. Override per deployment
// with DUCKGRES_SESSION_INIT_TIMEOUT / --session-init-timeout.
//
// Nothing upstream clips this: the control plane derives the init context from
// the cancel-only connection context, the worker queue timeout is minutes, and
// workerSpawnActivateTimeout governs the spawn/activate phase instead.
const DefaultSessionInitTimeout = 60 * time.Second

// Re-exports of the migration / backup / delta-path entry points so callers
// that referenced them under the server package continue to compile after
// the implementation moved to server/ducklake. New code should import
// server/ducklake directly.
var (
	CheckDuckLakeMigrationVersion   = ducklake.CheckMigrationVersion
	CheckAndBackupDuckLakeMigration = ducklake.CheckAndBackupMigration
	BackupDuckLakeMetadata          = ducklake.BackupMetadata
	DefaultDeltaCatalogPath         = ducklake.DefaultDeltaCatalogPath
)

// processStartTime is captured at process init, used to distinguish server vs child process uptime.
var processStartTime = time.Now()

// processVersion is set from main() via SetProcessVersion. Defaults to "dev".
var processVersion = "dev"

// startupReadTimeout bounds pre-TLS startup negotiation reads to avoid stalled
// clients pinning connection goroutines indefinitely.
var startupReadTimeout = 30 * time.Second

var bundledDuckDBExtensionsDir = "/app/extensions"

var bundledExtensionBootstrap struct {
	mu     sync.Mutex
	byPath map[string]error
}

// SetProcessVersion sets the version string for this process. Called from main().
func SetProcessVersion(v string) { processVersion = v }

// ProcessVersion returns the version string for this process.
func ProcessVersion() string { return processVersion }

func bootstrapBundledExtensions(dataDir string) error {
	extDir := filepath.Join(dataDir, "extensions")

	bundledExtensionBootstrap.mu.Lock()
	defer bundledExtensionBootstrap.mu.Unlock()
	if bundledExtensionBootstrap.byPath == nil {
		bundledExtensionBootstrap.byPath = make(map[string]error)
	}
	if err, ok := bundledExtensionBootstrap.byPath[extDir]; ok {
		return err
	}

	err := seedBundledExtensions(bundledDuckDBExtensionsDir, extDir)
	bundledExtensionBootstrap.byPath[extDir] = err
	return err
}

// BootstrapBundledExtensions eagerly seeds bundled extension binaries into the
// configured extension_directory cache once per data directory.
func BootstrapBundledExtensions(dataDir string) error {
	return bootstrapBundledExtensions(dataDir)
}

func setExtensionDirectory(db *sql.DB, dataDir string) error {
	extDir := filepath.Join(dataDir, "extensions")
	if _, err := db.Exec(fmt.Sprintf("SET extension_directory = '%s'", extDir)); err != nil {
		return fmt.Errorf("set extension_directory %s: %w", extDir, err)
	}

	return nil
}

// passwordPattern + RedactSecrets moved to server/wire — see
// server/wire/redact.go. RedactSecrets is re-exported below for the
// existing server.RedactSecrets call sites.

// connectionsGauge, IncrementOpenConnections, DecrementOpenConnections moved
// to server/observe. The aliases below preserve the existing server.X
// spellings for the call sites in this package and the control plane.
var (
	IncrementOpenConnections = observe.IncrementOpenConnections
	DecrementOpenConnections = observe.DecrementOpenConnections
)

var queryDurationHistogram = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "duckgres_query_duration_seconds",
	Help:    "Query execution duration in seconds",
	Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600, 7200, 18000, 36000},
}, []string{"org"})

var queryCancellationsCounter = promauto.NewCounter(prometheus.CounterOpts{
	Name: "duckgres_query_cancellations_total",
	Help: "Total number of queries cancelled via cancel request",
})

var ducklakeConflictTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "duckgres_ducklake_conflict_total",
	Help: "Total number of DuckLake transaction conflicts encountered",
})

var ducklakeConflictRetriesTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "duckgres_ducklake_conflict_retries_total",
	Help: "Total number of DuckLake transaction conflict retry attempts",
})

var ducklakeConflictRetrySuccessesTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "duckgres_ducklake_conflict_retry_successes_total",
	Help: "Total number of DuckLake transaction conflict retries that succeeded",
})

var ducklakeConflictRetriesExhaustedTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "duckgres_ducklake_conflict_retries_exhausted_total",
	Help: "Total number of DuckLake transaction conflicts where all retries were exhausted",
})

// s3BytesReadTotal, scanWallSecondsHistogram, scanRowsPerSecondHistogram
// moved to server/observe alongside the tracing helpers that bump them.

// BackendKey moved to server/wire. Alias kept for back-compat with the
// dozens of references to server.BackendKey across this package and the
// control plane.
type BackendKey = wire.BackendKey

// RedactSecrets is a re-export var for callers that imported it from this
// package. See server/wire/redact.go for the implementation.
var RedactSecrets = wire.RedactSecrets

func redactConnectionString(connStr string) string {
	return wire.RedactSecrets(connStr)
}

type Config struct {
	Host    string
	Port    int
	DataDir string
	Users   map[string]string // username -> password

	// TLS configuration (required unless ACME is configured)
	TLSCertFile string // Path to TLS certificate file
	TLSKeyFile  string // Path to TLS private key file

	// ACME/Let's Encrypt configuration (alternative to static TLS cert/key)
	ACMEDomain   string // Domain for ACME certificate (e.g., "decisive-mongoose-wine.us.duckgres.com")
	ACMEEmail    string // Contact email for Let's Encrypt notifications
	ACMECacheDir string // Directory for cached certificates (default: "./certs/acme")

	// ACME DNS-01 challenge configuration (for private/internal interfaces)
	// When ACMEDNSProvider is set, DNS-01 challenges are used instead of HTTP-01.
	// This allows certificate issuance for hosts without public port 80 access.
	ACMEDNSProvider string // DNS provider for ACME DNS-01 challenges (currently only "route53")
	ACMEDNSZoneID   string // Route53 hosted zone ID for DNS-01 challenges

	// Rate limiting configuration
	RateLimit RateLimitConfig

	// Extensions to load on database initialization
	Extensions []string

	// DuckLake configuration
	DuckLake DuckLakeConfig

	// AlwaysDuckLake forces the SQL transpiler into DuckLake mode for every
	// session even when the global DuckLake.MetadataStore is empty. The
	// multitenant control plane sets this because metadata stores are
	// per-org (loaded from configstore), so the global field stays empty
	// even though every worker is DuckLake-backed.
	AlwaysDuckLake bool

	// BlockClientHTTPProxyChanges rejects client statements that reference
	// the HTTP proxy settings with 42501 (checkClientHTTPProxyOverride). Set
	// by the remote backend.
	BlockClientHTTPProxyChanges bool

	// Graceful shutdown timeout (default: 30s)
	ShutdownTimeout time.Duration

	// IdleTimeout is the maximum time a connection can be idle before being closed.
	// This prevents accumulation of zombie connections from clients that disconnect
	// uncleanly. Default: 24 hours. Set to a negative value (e.g., -1) to disable.
	IdleTimeout time.Duration

	// ClientIdleTimeoutMax is the largest timeout a client may request through
	// the connect-time duckgres.idle_timeout option. A non-positive value disables
	// client overrides. This must remain bounded because idle control-plane
	// sessions retain workers and admission capacity.
	ClientIdleTimeoutMax time.Duration

	// SessionInitTimeout bounds startup metadata initialization and catalog probes.
	// Default: 10 seconds.
	SessionInitTimeout time.Duration

	// StatementTimeout bounds how long a single statement may run before the
	// server cancels it. 0 (the default) disables it, preserving today's
	// unbounded behaviour.
	//
	// This is blast-radius containment, not a performance knob. Nothing else in
	// the stack bounds a wedged statement: DuckDB has no statement timeout,
	// `statement_timeout` from the client is an ignored SET (see
	// transform.SetShowTransform), the cnpg shards run
	// idle_in_transaction_session_timeout=0, and pgwire clients wait forever. A
	// single engine deadlock therefore cost 5h33m of a tenant's hourly refresh
	// pipeline on 2026-09-16 -- the statement only ended when the CI job hit its
	// own 6h wall, and every queued refresh behind it was cancelled.
	//
	// Size it well above the slowest legitimate statement (that tenant's real
	// INSERTs peak near 10 minutes) and well below whatever external wall would
	// otherwise be the only bound.
	//
	// NOTE: an engine that ignores cancellation (duckdb/duckdb#24961) will not
	// stop work when this fires; the client is freed and gets a clear error, but
	// the worker can stay wedged. Retiring a worker whose statement timed out is
	// a follow-up -- it has to respect the destroy-before-reuse ordering in
	// SessionManager.DestroySession.
	StatementTimeout time.Duration

	// ProtocolMemoryBudget bounds, in bytes, the memory the wire protocol
	// layer of this process holds for clients: message bodies being handled,
	// retained per-session state (prepared statements, portals, cursors) and
	// COPY FROM STDIN fallback buffers. In multi-tenant mode one organization
	// may use at most half of it. Admission past the budget fails with
	// SQLSTATE 53200. 0 selects DefaultProtocolMemoryBudget.
	ProtocolMemoryBudget int64

	// MaxWireMessageSize is the largest Query, Parse or Bind message, in
	// bytes, a client may send. A larger message (up to an internal framing
	// ceiling) is discarded and fails with SQLSTATE 54000 while the
	// connection stays usable; past the ceiling the connection is closed.
	// 0 selects DefaultMaxWireMessageSize.
	MaxWireMessageSize int64

	// FilePersistence stores DuckDB data in <DataDir>/<username>.duckdb instead of :memory:.
	// DuckDB memory-maps the file and serves queries from RAM, so performance is similar
	// to in-memory mode while data persists across connections and restarts.
	FilePersistence bool

	// ProcessIsolation enables spawning each client connection in a separate OS process.
	// This prevents DuckDB C++ crashes from taking down the entire server.
	// When enabled, rate limiting and cancel requests are handled by the parent process,
	// while TLS, authentication, and query execution happen in child processes.
	ProcessIsolation bool

	// PinSecretDirectory pins DuckDB's persistent-secret directory under DataDir
	// (<DataDir>/secrets) instead of DuckDB's $HOME default. Set for worker
	// processes (see duckdbservice.OpenDuckDBPair): it makes the persisted-secret
	// location deterministic and wipeable on recycle, and — by redirecting away
	// from the $HOME default — stops stale secrets in the old location from being
	// loaded and colliding with the in-memory secrets re-created at activation.
	// Left false for standalone, so upgrading doesn't relocate an existing
	// standalone user's persistent secrets.
	//
	// Note: we deliberately do NOT also set allow_persistent_secrets=false.
	// Disabling persistent secrets unregisters DuckDB's local_file secret
	// storage backend, which the DuckLake ATTACH path depends on ("Unknown
	// secret storage found: 'local_file'") — so the directory pinning plus the
	// recycle wipe is how workers stay clean.
	PinSecretDirectory bool

	// DeferLockdownUntilActivate is an internal lifecycle marker set ONLY by
	// shared-warm workers during Warmup() (duckdbservice.sharedWarmupConfig).
	// Shared-warm workers open DuckDB before they know which tenant they will
	// serve; ActivateDBConnection still needs to run ATTACH, http_proxy,
	// pg_pool_*, http_retries, and parquet-prefetch SETs before applying the
	// runtime lockdown (enable_external_access = false, disabled_filesystems,
	// lock_configuration = true). Shared-warm workers refuse all client
	// sessions until ActivateDBConnection finishes and locks the instance.
	DeferLockdownUntilActivate bool

	// PostgresFederationManager is the control plane's hook for
	// operator-enabled Postgres federation: it captures an opted-in user's
	// CREATE SECRET and names the org's federated catalogs. nil when the
	// feature is off. Set by the multitenant control plane.
	PostgresFederationManager PostgresFederationManager

	// PostgresFederation lists the read-only Postgres catalogs that tenant
	// activation attaches BEFORE the runtime lockdown, for an org the operator
	// opted in (see server/pgfederation). Carries credentials: never log it.
	PostgresFederation []pgfederation.Catalog

	// UserSecrets persists per-user CREATE PERSISTENT SECRET statements
	// across sessions and worker pods. Set by the multitenant control plane
	// (remote backend, config-store-backed); nil everywhere else, in which
	// case secret DDL passes through to DuckDB untouched.
	UserSecrets UserSecretManager

	// MemoryLimit is the DuckDB memory_limit per session (e.g., "4GB").
	// If empty, auto-detected from system memory.
	MemoryLimit string

	// Threads is the DuckDB threads per session.
	// If zero, defaults to 2.5x runtime.NumCPU(), rounded up.
	Threads int

	// MemoryBudget is the total memory available for all DuckDB sessions (e.g., "24GB").
	// Used in control-plane mode for dynamic per-session memory allocation.
	// If empty, defaults to 75% of system RAM.
	MemoryBudget string

	// MemoryRebalance enables dynamic per-connection memory reallocation in control-plane mode.
	// When enabled, the memory budget is redistributed across all active sessions on every
	// connect/disconnect. When disabled (default), each session gets a static allocation
	// of budget/max_workers at creation time.
	MemoryRebalance bool

	// PassthroughUsers are users that bypass the SQL transpiler and pg_catalog initialization.
	// Queries from these users go directly to DuckDB without any PostgreSQL compatibility layer.
	PassthroughUsers map[string]bool

	// QueryLog configures query-log collection and flushing.
	QueryLog QueryLogConfig

	// DisableParquetPrefetching turns off DuckDB's parquet prefetch, which
	// coalesces reads across non-projected columns on remote files. Set for
	// deployments whose cache proxy runs in block-aligned mode, where
	// prefetch's coalesced reads cause byte amplification the proxy can't
	// avoid. See applyParquetPrefetchPolicy / parquetPrefetchPolicyStatements.
	DisableParquetPrefetching bool

	// DisableExtensionLockdown keeps DuckDB's extension gates open after
	// startup, letting clients INSTALL/LOAD community and unsigned extensions
	// (e.g. shellfs, which executes shell commands). Escape hatch only; the
	// lockdown is on by default. See lockDownExtensions.
	DisableExtensionLockdown bool
}

// QueryLogConfig configures the query log feature.
type QueryLogConfig struct {
	Enabled       bool
	FlushInterval time.Duration
	BatchSize     int
	// StartEvents selects which statements emit a QueryStart event. Empty
	// behaves as the default ("data") so a config that predates this field
	// keeps working.
	StartEvents QueryStartEvents
	// Metadata enables per-statement extraction of the relations, columns,
	// functions, and access classes a statement touches (server/querymeta).
	// It costs one parse per distinct statement text, memoized.
	Metadata bool
}

// fileDBEntry tracks a shared *sql.DB for file-persistence mode.
// One entry per user file; multiple PG connections share the pool via pinned *sql.Conn.
type fileDBEntry struct {
	db          *sql.DB
	refs        int
	stopRefresh func() // credential refresh goroutine
}

type Server struct {
	cfg         Config
	listener    net.Listener
	tlsConfig   *tls.Config
	rateLimiter *RateLimiter
	wg          sync.WaitGroup
	closed      bool
	closeMu     sync.Mutex
	activeConns int64 // atomic counter for active connections

	// duckLakeSem serializes DuckLake attachment to avoid write-write conflicts.
	// Using a channel instead of mutex allows for timeout on acquisition.
	duckLakeSem chan struct{}

	// Query cancellation tracking (used in non-isolated mode)
	activeQueries   map[BackendKey]context.CancelFunc
	activeQueriesMu sync.RWMutex

	// Child process tracking (used when ProcessIsolation is enabled)
	childTracker *ChildTracker

	// External query cancel channel (used in child worker processes)
	// When this channel is closed, all active queries should be cancelled.
	// This is used to propagate SIGUSR1 from signal handler to query execution.
	externalCancelCh <-chan struct{}

	// ACME manager for Let's Encrypt certificates (nil when using static certs)
	acmeManager    *ACMEManager
	acmeDNSManager *ACMEDNSManager

	// Connection registry for pg_stat_activity
	connsMu sync.RWMutex
	conns   map[int32]*clientConn

	// recentErrors is a bounded in-memory ring of the most recent (redacted)
	// query errors, for the admin Errors page. Always on, independent of the
	// query-log sink.
	recentErrors *recentErrorRing

	// Query logger kept for existing call sites that install or inspect the
	// concrete batched logger.
	queryLogger *QueryLogger
	// Query-log sink used by query execution.
	queryLogSink QueryLogSink

	// Per-user shared DB pool for file persistence mode.
	// Each user gets one *sql.DB; PG connections share it via pinned *sql.Conn.
	fileDBsMu sync.Mutex
	fileDBs   map[string]*fileDBEntry

	// DuckLake checkpoint scheduler
	checkpointer *DuckLakeCheckpointer

	// Progress lookup function for pg_stat_activity.
	// In control plane mode, returns cached progress from worker health checks.
	// Nil in standalone mode.
	progressFn func(pid int32) (pct float64, rows, totalRows uint64, stalled bool)

	// protocolBudget accounts wire-protocol memory across all connections of
	// this process (see Config.ProtocolMemoryBudget). Nil admits everything.
	protocolBudget *ProtocolMemoryBudget
}

func New(cfg Config) (*Server, error) {
	// Apply default rate limit config for any unset fields
	defaults := DefaultRateLimitConfig()
	if cfg.RateLimit.MaxFailedAttempts == 0 {
		cfg.RateLimit.MaxFailedAttempts = defaults.MaxFailedAttempts
	}
	if cfg.RateLimit.FailedAttemptWindow == 0 {
		cfg.RateLimit.FailedAttemptWindow = defaults.FailedAttemptWindow
	}
	if cfg.RateLimit.BanDuration == 0 {
		cfg.RateLimit.BanDuration = defaults.BanDuration
	}
	if cfg.RateLimit.MaxConnectionsPerIP == 0 {
		cfg.RateLimit.MaxConnectionsPerIP = defaults.MaxConnectionsPerIP
	}
	if cfg.RateLimit.MaxConnections == 0 {
		cfg.RateLimit.MaxConnections = defaults.MaxConnections
	}

	// Use default shutdown timeout if not specified
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = 30 * time.Second
	}

	// Standalone defaults to a 24h connection idle timeout (an idle in-process
	// connection costs little). The control plane overrides this with a much
	// shorter default (see NormalizeIdleTimeout) because there an idle
	// connection pins a scarce worker.
	cfg.IdleTimeout = NormalizeIdleTimeout(cfg.IdleTimeout, 24*time.Hour)
	if cfg.SessionInitTimeout == 0 {
		cfg.SessionInitTimeout = DefaultSessionInitTimeout
	}

	if cfg.ACMEDNSProvider != "" && cfg.ACMEDomain == "" {
		return nil, errors.New("ACME DNS provider requires ACME domain")
	}
	if cfg.ACMEDNSProvider != "" && cfg.ACMEDNSProvider != "route53" {
		return nil, fmt.Errorf("unsupported ACME DNS provider %q (only \"route53\" is supported)", cfg.ACMEDNSProvider)
	}

	s := &Server{
		cfg:           cfg,
		rateLimiter:   NewRateLimiter(cfg.RateLimit),
		activeQueries: make(map[BackendKey]context.CancelFunc),
		duckLakeSem:   make(chan struct{}, 1),
		conns:         make(map[int32]*clientConn),
		fileDBs:       make(map[string]*fileDBEntry),
		recentErrors:  newRecentErrorRing(0),
	}
	s.protocolBudget = NewProtocolMemoryBudget(cfg.ProtocolMemoryBudget)

	// Configure TLS: ACME DNS-01, ACME HTTP-01, or static certificate files
	if cfg.ACMEDomain != "" && cfg.ACMEDNSProvider != "" {
		// DNS-01 challenge mode (for private/internal interfaces)
		mgr, err := NewACMEDNSManager(cfg.ACMEDomain, cfg.ACMEEmail, cfg.ACMEDNSZoneID, cfg.ACMECacheDir)
		if err != nil {
			return nil, fmt.Errorf("failed to start ACME DNS manager: %w", err)
		}
		s.acmeDNSManager = mgr
		s.tlsConfig = mgr.TLSConfig()
		slog.Info("TLS enabled via ACME DNS-01.", "domain", cfg.ACMEDomain, "provider", cfg.ACMEDNSProvider)
	} else if cfg.ACMEDomain != "" {
		// HTTP-01 challenge mode (requires port 80)
		mgr, err := NewACMEManager(cfg.ACMEDomain, cfg.ACMEEmail, cfg.ACMECacheDir, ":80")
		if err != nil {
			return nil, fmt.Errorf("failed to start ACME manager: %w", err)
		}
		s.acmeManager = mgr
		s.tlsConfig = mgr.TLSConfig()
		slog.Info("TLS enabled via ACME/Let's Encrypt.", "domain", cfg.ACMEDomain)
	} else {
		// Static certificate files
		if cfg.TLSCertFile == "" || cfg.TLSKeyFile == "" {
			return nil, fmt.Errorf("TLS certificate and key are required (or configure --acme-domain)")
		}
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load TLS certificates: %w", err)
		}
		s.tlsConfig = &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
		slog.Info("TLS enabled.", "cert_file", cfg.TLSCertFile)
	}

	// Initialize child tracker if process isolation is enabled
	if cfg.ProcessIsolation {
		s.childTracker = NewChildTracker()
		slog.Info("Process isolation enabled. Each connection will spawn a child process.")
	}

	slog.Info("Rate limiting enabled.", "max_failed_attempts", cfg.RateLimit.MaxFailedAttempts, "window", cfg.RateLimit.FailedAttemptWindow, "ban_duration", cfg.RateLimit.BanDuration)
	if cfg.IdleTimeout > 0 {
		slog.Info("Idle timeout enabled.", "timeout", cfg.IdleTimeout)
	} else {
		slog.Info("Idle timeout disabled.")
	}

	// Run DuckLake migration check before initializing query logger and checkpointer,
	// since they both attach DuckLake and need to know if migration is required.
	if cfg.DuckLake.MetadataStore != "" {
		ducklake.EnsureMigrationCheck(cfg.DuckLake, cfg.DataDir)
	}

	if err := bootstrapBundledExtensions(cfg.DataDir); err != nil {
		return nil, fmt.Errorf("failed to bootstrap bundled DuckDB extensions: %w", err)
	}

	// Initialize query logger (non-fatal on error)
	if sink, err := NewQueryLogSink(cfg); err != nil {
		slog.Warn("Failed to initialize query log, continuing without it.", "error", err)
	} else if sink != nil {
		s.queryLogSink = sink
		if ql, ok := sink.(*QueryLogger); ok {
			s.queryLogger = ql
		}
	}

	// Initialize DuckLake checkpoint scheduler (non-fatal on error)
	if cp, err := NewDuckLakeCheckpointer(cfg); err != nil {
		slog.Warn("Failed to initialize DuckLake checkpoint scheduler, continuing without it.", "error", err)
	} else if cp != nil {
		s.checkpointer = cp
	}

	return s, nil
}

func (s *Server) ListenAndServe() error {
	addr := fmt.Sprintf("%s:%d", s.cfg.Host, s.cfg.Port)
	listener, err := netlisten.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen: %w", err)
	}
	s.listener = listener

	for {
		conn, err := listener.Accept()
		if err != nil {
			s.closeMu.Lock()
			closed := s.closed
			s.closeMu.Unlock()
			if closed {
				return nil
			}
			slog.Error("Accept error.", "error", err)
			continue
		}

		netkeepalive.TuneAcceptedConn(conn)

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConnection(conn)
		}()
	}
}

func (s *Server) Close() error {
	s.closeMu.Lock()
	s.closed = true
	s.closeMu.Unlock()

	// Stop accepting new connections
	if s.listener != nil {
		_ = s.listener.Close()
	}

	// Check if there are active connections
	activeConns := atomic.LoadInt64(&s.activeConns)
	if activeConns > 0 {
		slog.Info("Waiting for active connections to finish.", "count", activeConns)
	}

	// If process isolation is enabled, signal children to terminate
	if s.cfg.ProcessIsolation && s.childTracker != nil {
		childCount := s.childTracker.Count()
		if childCount > 0 {
			slog.Info("Signaling child processes to terminate.", "count", childCount)
			s.childTracker.SignalAll(syscall.SIGTERM)
		}
	}

	// Wait for connections with timeout
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		// Also wait for child processes if isolation is enabled
		if s.cfg.ProcessIsolation && s.childTracker != nil {
			<-s.childTracker.WaitAll()
		}
		close(done)
	}()

	select {
	case <-done:
		slog.Info("All connections closed gracefully.")
	case <-time.After(s.cfg.ShutdownTimeout):
		slog.Warn("Shutdown timeout exceeded, force closing remaining connections.", "timeout", s.cfg.ShutdownTimeout)
		// Force kill remaining children
		if s.cfg.ProcessIsolation && s.childTracker != nil {
			s.childTracker.SignalAll(syscall.SIGKILL)
		}
	}

	// Shut down ACME managers if active
	if s.acmeManager != nil {
		if err := s.acmeManager.Close(); err != nil {
			slog.Warn("ACME manager shutdown error.", "error", err)
		}
	}
	if s.acmeDNSManager != nil {
		if err := s.acmeDNSManager.Close(); err != nil {
			slog.Warn("ACME DNS manager shutdown error.", "error", err)
		}
	}

	// Stop query logger (drains remaining entries)
	queryLogTimeout := s.cfg.ShutdownTimeout
	if queryLogTimeout <= 0 {
		queryLogTimeout = 30 * time.Second
	}
	queryLogCtx, queryLogCancel := context.WithTimeout(context.Background(), queryLogTimeout)
	if err := s.StopQueryLogging(queryLogCtx); err != nil {
		slog.Warn("Query log shutdown deadline exceeded.", "error", err)
	}
	queryLogCancel()

	// Stop DuckLake checkpoint scheduler
	if s.checkpointer != nil {
		s.checkpointer.Stop()
	}

	// Database connections are now closed by each clientConn when it terminates
	slog.Info("Shutdown complete.")
	return nil
}

// Shutdown performs a graceful shutdown with the given context
func (s *Server) Shutdown(ctx context.Context) error {
	s.closeMu.Lock()
	s.closed = true
	s.closeMu.Unlock()

	// Stop accepting new connections
	if s.listener != nil {
		_ = s.listener.Close()
	}

	// Check if there are active connections
	activeConns := atomic.LoadInt64(&s.activeConns)
	if activeConns > 0 {
		slog.Info("Waiting for active connections to finish.", "count", activeConns)
	}

	// If process isolation is enabled, signal children to terminate
	if s.cfg.ProcessIsolation && s.childTracker != nil {
		childCount := s.childTracker.Count()
		if childCount > 0 {
			slog.Info("Signaling child processes to terminate.", "count", childCount)
			s.childTracker.SignalAll(syscall.SIGTERM)
		}
	}

	// Wait for connections with context
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		// Also wait for child processes if isolation is enabled
		if s.cfg.ProcessIsolation && s.childTracker != nil {
			<-s.childTracker.WaitAll()
		}
		close(done)
	}()

	select {
	case <-done:
		slog.Info("All connections closed gracefully.")
	case <-ctx.Done():
		slog.Warn("Shutdown context cancelled, force closing remaining connections.")
		// Force kill remaining children
		if s.cfg.ProcessIsolation && s.childTracker != nil {
			s.childTracker.SignalAll(syscall.SIGKILL)
		}
	}

	// Shut down ACME managers if active
	if s.acmeManager != nil {
		if err := s.acmeManager.Close(); err != nil {
			slog.Warn("ACME manager shutdown error.", "error", err)
		}
	}
	if s.acmeDNSManager != nil {
		if err := s.acmeDNSManager.Close(); err != nil {
			slog.Warn("ACME DNS manager shutdown error.", "error", err)
		}
	}

	// Stop query logger (drains remaining entries)
	if err := s.StopQueryLogging(ctx); err != nil {
		slog.Warn("Query log shutdown deadline exceeded.", "error", err)
	}

	// Database connections are now closed by each clientConn when it terminates
	slog.Info("Shutdown complete.")
	return nil
}

// ActiveConnections returns the number of active connections
func (s *Server) ActiveConnections() int64 {
	return atomic.LoadInt64(&s.activeConns)
}

// RegisterQuery registers a cancel function for a backend key.
// This allows the query to be cancelled via a cancel request from another connection.
func (s *Server) RegisterQuery(key BackendKey, cancel context.CancelFunc) {
	s.activeQueriesMu.Lock()
	// Lazily initialized: production servers get the map from New, but test
	// fixtures (and InitMinimalServer paths) may construct a bare Server.
	if s.activeQueries == nil {
		s.activeQueries = make(map[BackendKey]context.CancelFunc)
	}
	s.activeQueries[key] = cancel
	s.activeQueriesMu.Unlock()
}

// UnregisterQuery removes the cancel function for a backend key.
// This should be called when a query completes (successfully or with error).
func (s *Server) UnregisterQuery(key BackendKey) {
	s.activeQueriesMu.Lock()
	delete(s.activeQueries, key)
	s.activeQueriesMu.Unlock()
}

// CancelQuery cancels a running query by its backend key.
// Returns true if a query was found and cancelled, false otherwise.
func (s *Server) CancelQuery(key BackendKey) bool {
	s.activeQueriesMu.RLock()
	cancel, ok := s.activeQueries[key]
	s.activeQueriesMu.RUnlock()

	if ok && cancel != nil {
		cancel()
		queryCancellationsCounter.Inc()
		slog.Info("Query cancelled via cancel request.", "pid", key.Pid)
		return true
	}
	return false
}

// initConnsMap initializes the connection registry map.
// This is a separate method to work around cases where a local variable
// named "clientConn" shadows the type name (e.g., in worker.go).
func (s *Server) initConnsMap() {
	s.conns = make(map[int32]*clientConn)
	if s.recentErrors == nil {
		s.recentErrors = newRecentErrorRing(0)
	}
}

// registerConn adds a client connection to the registry for pg_stat_activity.
func (s *Server) registerConn(c *clientConn) {
	s.connsMu.Lock()
	s.conns[c.pid] = c
	s.connsMu.Unlock()
}

// unregisterConn removes a client connection from the registry.
func (s *Server) unregisterConn(pid int32) {
	s.connsMu.Lock()
	delete(s.conns, pid)
	s.connsMu.Unlock()
}

// DrainOrgConnections requests a clean close of every PostgreSQL connection
// for orgID at its next idle protocol boundary. Connections already blocked
// waiting for client input are woken immediately; executing queries are not
// cancelled and close after their next ReadyForQuery.
func (s *Server) DrainOrgConnections(orgID string) int {
	return s.drainConnections(func(c *clientConn) bool {
		return c.orgID == orgID
	})
}

// DrainUserConnections requests a clean close of every PostgreSQL connection
// for one org user. It is used when a project reader's credentials or access
// policy changes so an established connection cannot retain stale access.
func (s *Server) DrainUserConnections(orgID, username string) int {
	return s.drainConnections(func(c *clientConn) bool {
		return c.orgID == orgID && c.username == username
	})
}

func (s *Server) drainConnections(matches func(*clientConn) bool) int {
	s.connsMu.RLock()
	conns := make([]*clientConn, 0)
	for _, c := range s.conns {
		if c != nil && matches(c) {
			conns = append(conns, c)
		}
	}
	s.connsMu.RUnlock()

	for _, c := range conns {
		c.drainRequested.Store(true)
		if c.conn != nil && c.idleRead.Load() {
			// Wake a message loop already blocked at an idle boundary. An active
			// query (including COPY reading client data) is not marked idle and is
			// therefore unaffected.
			_ = c.conn.SetReadDeadline(time.Now())
		}
	}
	return len(conns)
}

// listConns returns a snapshot of all registered client connections.
func (s *Server) listConns() []*clientConn {
	s.connsMu.RLock()
	defer s.connsMu.RUnlock()
	conns := make([]*clientConn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	return conns
}

// createDBConnection creates a DuckDB connection for a client session.
// This is a thin wrapper around CreateDBConnection using the server's config.
func (s *Server) createDBConnection(username string) (*sql.DB, error) {
	return CreateDBConnection(s.cfg, s.duckLakeSem, username, processStartTime, processVersion)
}

// acquireFileDB returns a shared *sql.DB for the given user, creating one if needed.
// The caller must call releaseFileDB when the connection is no longer needed.
func (s *Server) acquireFileDB(username string, passthrough bool) (*sql.DB, error) {
	s.fileDBsMu.Lock()
	defer s.fileDBsMu.Unlock()

	if entry, ok := s.fileDBs[username]; ok {
		entry.refs++
		return entry.db, nil
	}

	var db *sql.DB
	var err error
	if passthrough {
		db, err = CreatePassthroughDBConnection(s.cfg, s.duckLakeSem, username, processStartTime, processVersion)
	} else {
		db, err = CreateDBConnection(s.cfg, s.duckLakeSem, username, processStartTime, processVersion)
	}
	if err != nil {
		return nil, err
	}

	// openBaseDB sets MaxOpenConns(1) for single-session use; override for shared pool.
	db.SetMaxOpenConns(0) // unlimited
	db.SetMaxIdleConns(4)

	stopRefresh := StartCredentialRefresh(db, s.cfg.DuckLake)

	s.fileDBs[username] = &fileDBEntry{
		db:          db,
		refs:        1,
		stopRefresh: stopRefresh,
	}
	return db, nil
}

// releaseFileDB decrements the ref count for a user's shared DB.
// When the last reference is released, the DB is closed and removed from the pool.
func (s *Server) releaseFileDB(username string) {
	s.fileDBsMu.Lock()
	defer s.fileDBsMu.Unlock()

	entry, ok := s.fileDBs[username]
	if !ok {
		return
	}
	entry.refs--
	if entry.refs <= 0 {
		if entry.stopRefresh != nil {
			entry.stopRefresh()
		}
		_ = entry.db.Close()
		delete(s.fileDBs, username)
	}
}

// openBaseDB creates and configures a DuckDB connection with threads, memory
// limit, temp directory, extensions, and cache_httpfs settings.
// This shared setup is used by both regular and passthrough connections.
//
// When DataDir is set, the database is file-backed at <DataDir>/<username>.duckdb.
// DuckDB memory-maps the file and serves queries from RAM (like Redis with AOF),
// so performance is equivalent to in-memory while data persists across restarts.
// When DataDir is empty, falls back to a pure in-memory database.
func openBaseDB(cfg Config, username string) (*sql.DB, error) {
	dsn, err := DuckDBDSN(cfg, username)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open duckdb: %w", err)
	}

	// Single connection per client session. This is the isolation boundary:
	// DuckDB connections share a single catalog (tables, views, credentials),
	// so concurrent sessions on the same DB would see each other's data.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// Verify connection
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to ping duckdb: %w", err)
	}

	if err := ConfigureMainDB(db, cfg, username); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// DuckDBDSN returns the DSN openBaseDB / the duckdbservice pair builder use
// for cfg/username. Exported so duckdbservice (which holds the duckdb-go-v2
// import) can build a *duckdb.Connector against the same DSN that openBaseDB
// would have passed to sql.Open.
func DuckDBDSN(cfg Config, username string) (string, error) {
	dsn := ":memory:?allow_unsigned_extensions=true"
	if cfg.FilePersistence && cfg.DataDir != "" && username != "" {
		if strings.ContainsAny(username, "/\\") || strings.Contains(username, "..") {
			return "", fmt.Errorf("invalid username for file persistence: %q (contains path separator or ..)", username)
		}
		if err := os.MkdirAll(cfg.DataDir, 0750); err != nil {
			return "", fmt.Errorf("failed to create data directory %s: %w", cfg.DataDir, err)
		}
		dsn = filepath.Join(cfg.DataDir, username+".duckdb") + "?allow_unsigned_extensions=true"
		slog.Info("Opening file-backed DuckDB.", "path", dsn)
	}
	return dsn, nil
}

// SecretDirectory returns the directory DuckDB should use for persistent
// secrets for this instance, or "" to leave DuckDB's default in place.
//
// DuckDB defaults persistent secrets to $HOME/.duckdb/stored_secrets,
// independent of the database file. On a worker that means a CREATE PERSISTENT
// SECRET lands in whatever $HOME the process happens to have and survives
// across restarts on any non-ephemeral disk — long after the in-memory secret
// of the same name (recreated each activation) gets re-added, which is exactly
// what produces DuckDB's "secret occurs in multiple storage backends"
// ambiguity errors. Pinning it under DataDir makes the location deterministic
// and, crucially, wipeable on worker recycle (see duckdbservice.Warmup).
func SecretDirectory(cfg Config) string {
	if cfg.DataDir == "" {
		return ""
	}
	return filepath.Join(cfg.DataDir, "secrets")
}

// LegacySecretDirectory returns DuckDB's pre-pinning default persistent-secret
// location for a worker whose HOME is its DataDir (<DataDir>/.duckdb/stored_secrets).
// This is where secrets accumulated before SecretDirectory pinning existed, and
// the only reason it's a named helper is so the recycle wipe and this derivation
// stay colocated and can't drift apart. Returns "" when DataDir is unset.
func LegacySecretDirectory(cfg Config) string {
	if cfg.DataDir == "" {
		return ""
	}
	return filepath.Join(cfg.DataDir, ".duckdb", "stored_secrets")
}

// ConfigureMainDB applies the per-instance DuckDB settings (threads, memory,
// temp dir, extensions, profiling) that the client-query DB needs. Shared
// between openBaseDB (single-DB path) and OpenDuckDBPair (shared-connector
// path) so the main DB is configured identically either way.
func ConfigureMainDB(db *sql.DB, cfg Config, username string) error {
	// Set DuckDB threads
	threads := cfg.Threads
	if threads == 0 {
		threads = DefaultDuckDBThreads(int64(runtime.NumCPU()) * 1000)
	}
	if _, err := db.Exec(fmt.Sprintf("SET threads = %d", threads)); err != nil {
		slog.Warn("Failed to set DuckDB threads.", "threads", threads, "error", err)
	} else {
		slog.Debug("Set DuckDB threads.", "threads", threads)
	}

	// Set DuckDB memory limit
	memLimit := cfg.MemoryLimit
	if memLimit == "" {
		memLimit = sysinfo.AutoMemoryLimit()
	}
	if _, err := db.Exec(fmt.Sprintf("SET memory_limit = '%s'", memLimit)); err != nil {
		slog.Warn("Failed to set DuckDB memory_limit.", "memory_limit", memLimit, "error", err)
	} else {
		slog.Debug("Set DuckDB memory_limit.", "memory_limit", memLimit)
	}

	// Set temp directory to a subdirectory under DataDir to ensure DuckDB has a
	// writable location for intermediate results. This prevents "Read-only file system"
	// errors in containerized or restricted environments.
	tempDir := filepath.Join(cfg.DataDir, "tmp")
	if _, err := db.Exec(fmt.Sprintf("SET temp_directory = '%s'", tempDir)); err != nil {
		slog.Warn("Failed to set DuckDB temp_directory.", "temp_directory", tempDir, "error", err)
	} else {
		slog.Debug("Set DuckDB temp_directory.", "temp_directory", tempDir)
	}

	if err := setExtensionDirectory(db, cfg.DataDir); err != nil {
		return fmt.Errorf("failed to configure extension_directory: %w", err)
	}

	// Pin the persistent-secret directory under DataDir on workers
	// (PinSecretDirectory, set by duckdbservice.OpenDuckDBPair). secret_directory
	// is a global DuckDB setting, and this must run before the SecretManager's
	// first use — it does, since ConfigureMainDB is applied right after open,
	// before any ATTACH or CREATE SECRET. Standalone is left at DuckDB's $HOME
	// default so an upgrade doesn't relocate an existing user's secrets.
	//
	// We intentionally do NOT disable persistent secrets here
	// (allow_persistent_secrets=false): that unregisters DuckDB's local_file
	// secret storage, which the DuckLake ATTACH path requires. Pinning +
	// the recycle wipe (see duckdbservice.wipePersistedSecrets) is what keeps
	// workers from accumulating stale persisted secrets.
	if cfg.PinSecretDirectory {
		if secretDir := SecretDirectory(cfg); secretDir != "" {
			if _, err := db.Exec(fmt.Sprintf("SET secret_directory = '%s'", secretDir)); err != nil {
				slog.Warn("Failed to set DuckDB secret_directory.", "secret_directory", secretDir, "error", err)
			} else {
				slog.Debug("Set DuckDB secret_directory.", "secret_directory", secretDir)
			}
		}
	}

	// Load configured extensions
	if err := LoadExtensions(db, cfg.Extensions); err != nil {
		if cfg.DisableExtensionLockdown {
			slog.Warn("Failed to load some extensions.", "user", username, "error", err)
		} else {
			// Not fatal (a degraded database beats an outage), but with the
			// lockdown below a community or unsigned extension that failed here
			// cannot be loaded later in this database's lifetime.
			slog.Error("Failed to load some configured extensions; community or unsigned ones cannot be loaded later because extensions are locked down.", "user", username, "error", err)
		}
	}

	// Must run after every extension the server itself loads from an unsigned
	// or community source (configured extensions above, bundled forks inside
	// applyExtensionLockdown): from here on only DuckDB-signed core extensions
	// can be installed or loaded, for the lifetime of this database.
	if !cfg.DisableExtensionLockdown {
		if err := applyExtensionLockdown(db); err != nil {
			return err
		}
	} else {
		slog.Warn("DuckDB extension lockdown disabled: clients can install and load community and unsigned extensions.", "user", username)
	}

	// Enable query profiling so per-query operator timing can be extracted
	// and attached to OTEL trace spans. Standard mode adds sub-1% overhead
	// (just clock_gettime per operator boundary).
	// Output goes to a fixed temp file; in K8s mode the worker reads it
	// after each query and sends it to the control plane via gRPC trailer.
	//
	// These SETs are session-scoped in DuckDB and cannot be set globally,
	// so they only apply to whichever connection runs them now. In cluster
	// mode (sharedWarmMode) the worker evicts connections between sessions
	// (see duckdbservice.evictConnFromPool), so per-session re-application
	// is required — see ApplyProfilingSettings.
	for _, stmt := range ProfilingSetupSQL(ProfilingOutputPath) {
		if _, err := db.Exec(stmt); err != nil {
			slog.Warn("Failed to apply DuckDB profiling setting.", "stmt", stmt, "error", err)
		}
	}

	// Configure cache_httpfs cache directory if the extension is loaded.
	// cache_httpfs wraps httpfs with a local disk cache, avoiding repeated S3/HTTP downloads.
	if hasCacheHTTPFS(cfg.Extensions) {
		cacheDir := filepath.Join(cfg.DataDir, "cache")
		if err := os.MkdirAll(cacheDir, 0750); err != nil {
			slog.Warn("Failed to create cache_httpfs cache directory.", "cache_directory", cacheDir, "error", err)
		} else if _, err := db.Exec(fmt.Sprintf("SET cache_httpfs_cache_directory = '%s/'", cacheDir)); err != nil {
			// NOTE: cache directory path comes from trusted server config (DataDir), not user input.
			slog.Warn("Failed to set cache_httpfs cache directory.", "cache_directory", cacheDir, "error", err)
		} else {
			slog.Debug("Set cache_httpfs cache directory.", "cache_directory", cacheDir)
		}
	}

	return nil
}

// applyHTTPFSRetryBudget widens httpfs's retry budget for transient S3 throttling.
//
// S3 answers a sustained request burst with HTTP 503 SlowDown ("please reduce
// your request rate"). That's pure throttling — transient and safe to retry —
// and httpfs DOES retry 503 (RunRequestWithRetry → ShouldRetry in duckdb's
// http_util.cpp includes ServiceUnavailable_503), but its defaults are tiny:
// http_retries=3, http_retry_wait_ms=100, http_retry_backoff=4 → a cumulative
// backoff of only ~0.5s. A throttle that outlasts ~0.5s exhausts all 3 attempts
// and httpfs throws fatally; the error then surfaces all the way out as a fatal
// XX000 (no upper layer reclassifies an HTTP 503 as retryable — classifyErrorCode
// falls through to XX000), failing e.g. a DuckLake events DELETE that range-GETs
// parquet data files.
//
// Raising the budget to retries=10, wait=500ms, backoff=2 widens the cumulative
// backoff substantially. DuckDB's retry loop sleeps
// retry_wait_ms * retry_backoff^(tries-2) ms before each retry from the 2nd
// onward (the 1st is immediate): waits 0, 500, 1k, 2k, 4k, 8k, 16k, 32k, 64k,
// 128k ms — ~255s (~4.3min) cumulative, ~128s on the final single wait. That rides
// out a typical SlowDown burst (which clears in seconds to low minutes); the
// tradeoff is a single throttled request can block ~2min on its last retry
// (~4.3min worst case) — acceptable for a backfill, where retrying beats failing
// the partition, and well under the 55m worker drain timeout / 3600s pod grace.
//
// This MUST run after the catalog ATTACH call (AttachDuckLake), not in
// ConfigureMainDB. httpfs is auto-loaded by DuckLake's ATTACH on the first
// S3 touch, so it is NOT in
// cfg.Extensions — a gate on cfg.Extensions would never fire. By the time the
// ATTACH calls return, httpfs is loaded and the extension-registered options
// (http_retries/http_retry_wait_ms/http_retry_backoff in httpfs_extension.cpp)
// are settable. Warn-only: a SET failure (e.g. httpfs not loaded because no
// S3-backed catalog is configured) must not fail the connection; httpfs keeps
// its defaults.
//
// SET GLOBAL because workers recycle connections between sessions (see
// ProfilingSettings note in ConfigureMainDB / duckdbservice.evictConnFromPool)
// — a session-scoped SET would not survive to the next session's connection.
func applyHTTPFSRetryBudget(db *sql.DB) {
	for _, stmt := range []string{
		"SET GLOBAL http_retries = 10",
		"SET GLOBAL http_retry_wait_ms = 500",
		"SET GLOBAL http_retry_backoff = 2",
	} {
		if _, err := db.Exec(stmt); err != nil {
			slog.Warn("Failed to set httpfs retry config.", "stmt", stmt, "error", err)
		}
	}
}

// parquetPrefetchPolicyStatements returns the SET statements for the
// deployment's parquet prefetch policy. Prefetch coalesces reads across
// non-projected columns on remote files — measured at up to ~50x byte
// amplification on narrow scans of wide tables — so deployments whose
// cache proxy runs in block-aligned mode (which serves drifted lazy-read
// ranges from cache) turn it off. SET GLOBAL for the same reason as
// applyHTTPFSRetryBudget: workers recycle connections between sessions.
func parquetPrefetchPolicyStatements(disablePrefetch bool) []string {
	if !disablePrefetch {
		return nil
	}
	return []string{"SET GLOBAL disable_parquet_prefetching = true"}
}

// applyParquetPrefetchPolicy applies the deployment's parquet prefetch
// policy after the ATTACH calls, same call site as applyHTTPFSRetryBudget
// and for the same reason: httpfs (and its settable options) only exist
// once DuckLake's ATTACH has auto-loaded it. Warn-only: a SET failure must
// not fail the connection.
func applyParquetPrefetchPolicy(db *sql.DB, disablePrefetch bool) {
	for _, stmt := range parquetPrefetchPolicyStatements(disablePrefetch) {
		if _, err := db.Exec(stmt); err != nil {
			slog.Warn("Failed to set parquet prefetch policy.", "stmt", stmt, "error", err)
		}
	}
}

func seedBundledExtensions(srcRoot, dstRoot string) error {
	srcRoot = filepath.Clean(srcRoot)
	dstRoot = filepath.Clean(dstRoot)

	info, err := os.Stat(srcRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("stat bundled extensions dir: %w", err)
	}
	if !info.IsDir() {
		return fmt.Errorf("bundled extensions path %s is not a directory", srcRoot)
	}
	if err := os.MkdirAll(dstRoot, 0o750); err != nil {
		return fmt.Errorf("mkdir extension directory %s: %w", dstRoot, err)
	}

	return filepath.Walk(srcRoot, func(path string, walkInfo os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == srcRoot {
			return nil
		}

		rel, err := filepath.Rel(srcRoot, path)
		if err != nil {
			return err
		}
		dstPath := filepath.Join(dstRoot, rel)

		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if walkInfo != nil {
			info = walkInfo
		}
		if info.IsDir() {
			return os.MkdirAll(dstPath, 0o750)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(dstPath), 0o750); err != nil {
			return err
		}
		if _, err := os.Stat(dstPath); err == nil {
			if !shouldRefreshBundledExtension(path) {
				return nil
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}

		return copyFile(path, dstPath, info.Mode().Perm())
	})
}

// shouldRefreshBundledExtension returns true for bundled extensions whose
// on-disk copy in DataDir/extensions/v<ver>/<platform>/ must be overwritten
// at startup even when a file with the same name already exists. The path
// is keyed by DuckDB version, so a fresh major/minor/patch always seeds
// cleanly — these names are the ones that can change *within* a DuckDB
// version (intra-patch bundled-fork hotfixes), where the cached copy on
// persistent volumes would otherwise pin the previous binary.
//
// httpfs and ducklake are PostHog forks (stoull patch and the lakehouse
// metadata work) and ship updated binaries between DuckDB releases.
// postgres_scanner is here because PR #447 originally bundled it from the
// nightly repo to overwrite stale stable copies seeded on prior worker
// upgrades. It can also carry checksum-pinned upstream fixes within one
// DuckDB patch release, so refreshing on every boot keeps the on-disk
// extension cache in sync with whatever the running image bundles. json and
// delta are stock DuckDB extensions that we pull from the stable repo for the
// engine's version — they don't ship intra-version changes, so they're
// intentionally omitted.
func shouldRefreshBundledExtension(srcPath string) bool {
	switch filepath.Base(srcPath) {
	case "httpfs.duckdb_extension",
		"ducklake.duckdb_extension",
		"postgres_scanner.duckdb_extension":
		return true
	}
	return false
}

func copyFile(srcPath, dstPath string, mode os.FileMode) error {
	srcFile, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer func() { _ = srcFile.Close() }()

	tmpFile, err := os.CreateTemp(filepath.Dir(dstPath), ".bundled-extension-*")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	if err := tmpFile.Chmod(mode); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if _, err := io.Copy(tmpFile, srcFile); err != nil {
		_ = tmpFile.Close()
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}

	return os.Rename(tmpPath, dstPath)
}

// CreateDBConnection creates a DuckDB connection for a client session.
// Uses in-memory database as an anchor for DuckLake attachment (actual data lives in RDS/S3).
// This is a standalone function so it can be reused by both the server and control plane workers.
// serverStartTime is the time the top-level server process started (may differ from processStartTime
// in process isolation mode where each child has its own processStartTime).
// serverVersion is the version of the top-level server/control-plane process.
func CreateDBConnection(cfg Config, duckLakeSem chan struct{}, username string, serverStartTime time.Time, serverVersion string) (*sql.DB, error) {
	db, err := openBaseDB(cfg, username)
	if err != nil {
		return nil, err
	}

	if err := ConfigureDBConnection(db, cfg, duckLakeSem, username, serverStartTime, serverVersion); err != nil {
		_ = db.Close()
		return nil, err
	}

	return db, nil
}

func tryEnsureDuckLakeQueryLogSurface(db *sql.DB, cfg Config, username string) {
	queryLogCtx, queryLogCancel := context.WithTimeout(context.Background(), queryLogSurfaceInitTimeout)
	defer queryLogCancel()
	if err := ensureDuckLakeQueryLogSurface(queryLogCtx, db, cfg); err != nil {
		slog.Warn("Failed to initialize DuckLake query-log view.", "user", username, "error", err)
	}
}

func tryEnsurePostgresQueryLogStorageBeforeDuckLakeAttach(cfg Config) {
	queryLogCtx, queryLogCancel := context.WithTimeout(context.Background(), queryLogSurfaceInitTimeout)
	defer queryLogCancel()
	// Runtime pre-attach DDL is a compatibility bridge for existing orgs that
	// predate managed query-log storage. Remove it once org metadata
	// provisioning/migrations create querylog.query_log_entries before any
	// DuckLake attach, and all existing tenants have been migrated.
	if ensurePostgresQueryLogStorageForDuckLakeAttach(queryLogCtx, cfg) != nil {
		// Do not log or classify the error here: metadata-store connection
		// errors can carry DSNs with credentials, and even derived log fields can
		// be treated as sensitive by static analysis. The setup is best-effort.
		slog.Warn("Failed to initialize native Postgres query-log storage before DuckLake attach.")
	}
}

// ConfigureDBConnection initializes an existing DuckDB connection with pg_catalog,
// information_schema, and DuckLake catalog attachment.
func ConfigureDBConnection(db *sql.DB, cfg Config, duckLakeSem chan struct{}, username string, serverStartTime time.Time, serverVersion string) error {
	// Initialize pg_catalog schema for PostgreSQL compatibility
	// Must be done BEFORE attaching DuckLake so macros are created in memory.main,
	// not in the DuckLake catalog (which doesn't support macro storage).
	if err := initPgCatalog(db, serverStartTime, processStartTime, serverVersion, processVersion); err != nil {
		slog.Warn("Failed to initialize pg_catalog.", "user", username, "error", err)
		// Continue anyway - basic queries will still work
	}

	// Register ClickHouse SQL macros (chsql compat)
	chsql.InitMacros(db)

	// Attach DuckLake catalog if configured (but don't set as default yet)
	duckLakeMode := false
	tryEnsurePostgresQueryLogStorageBeforeDuckLakeAttach(cfg)
	if err := AttachDuckLake(db, cfg.DuckLake, duckLakeSem, cfg.DataDir); err != nil {
		// If DuckLake was explicitly configured, fail the connection.
		// Silent fallback to local DB causes schema/table mismatches.
		if cfg.DuckLake.MetadataStore != "" {
			return fmt.Errorf("DuckLake configured but attachment failed: %w", err)
		}
		// DuckLake not configured, this warning is just informational
		slog.Warn("Failed to attach DuckLake.", "user", username, "error", err)
	} else if cfg.DuckLake.MetadataStore != "" {
		duckLakeMode = true

		tryEnsureDuckLakeQueryLogSurface(db, cfg, username)

		// Recreate pg_class_full to source from DuckLake metadata instead of DuckDB's pg_catalog.
		// This ensures consistent PostgreSQL-compatible OIDs across all pg_class queries.
		if err := recreatePgClassForDuckLake(db); err != nil {
			slog.Warn("Failed to recreate pg_class_full for DuckLake.", "error", err)
			// Non-fatal: continue with DuckDB-based pg_class_full
		}

		// Recreate pg_namespace to source from DuckLake metadata.
		// This ensures OIDs match pg_class_full for JOINs (e.g., Metabase table discovery).
		if err := recreatePgNamespaceForDuckLake(db); err != nil {
			slog.Warn("Failed to recreate pg_namespace for DuckLake.", "error", err)
			// Non-fatal: continue with DuckDB-based pg_namespace
		}
	}
	if err := AttachDeltaCatalog(db, cfg.DuckLake, duckLakeSem); err != nil {
		if cfg.DuckLake.DeltaCatalogEnabled {
			return fmt.Errorf("delta catalog configured but attachment failed: %w", err)
		}
		slog.Warn("Failed to attach Delta catalog.", "user", username, "error", err)
	}
	// Initialize information_schema compatibility views in memory.main
	// Must be done AFTER attaching DuckLake (so views can reference ducklake.information_schema)
	// but BEFORE setting DuckLake as default (so views are created in memory.main, not ducklake.main)
	if err := initInformationSchema(db, duckLakeMode); err != nil {
		slog.Warn("Failed to initialize information_schema.", "user", username, "error", err)
		// Continue anyway - basic queries will still work
	}

	// Now set DuckLake as the default catalog so all user queries use it
	if duckLakeMode {
		if err := setDuckLakeDefault(db); err != nil {
			return fmt.Errorf("failed to set DuckLake as default: %w", err)
		}
	}

	// Widen httpfs's retry budget now that the ATTACH calls above have loaded
	// httpfs (DuckLake auto-loads it on the first S3 touch). See
	// applyHTTPFSRetryBudget for why this can't run in ConfigureMainDB.
	applyHTTPFSRetryBudget(db)
	applyParquetPrefetchPolicy(db, cfg.DisableParquetPrefetching)

	if !cfg.DeferLockdownUntilActivate {
		if err := applyRuntimeLockdown(db, cfg); err != nil {
			return err
		}
	}

	return nil
}

// ActivateDBConnection applies tenant-specific DuckLake runtime to an already
// initialized generic DuckDB connection used by a shared warm worker.
func ActivateDBConnection(db *sql.DB, cfg Config, duckLakeSem chan struct{}, username string) error {
	if cfg.DuckLake.MetadataStore == "" {
		return fmt.Errorf("tenant activation requires a ducklake metadata_store")
	}

	tryEnsurePostgresQueryLogStorageBeforeDuckLakeAttach(cfg)
	if err := AttachDuckLake(db, cfg.DuckLake, duckLakeSem, cfg.DataDir); err != nil {
		return fmt.Errorf("DuckLake configured but attachment failed: %w", err)
	}
	if err := AttachDeltaCatalog(db, cfg.DuckLake, duckLakeSem); err != nil {
		return fmt.Errorf("delta catalog configured but attachment failed: %w", err)
	}

	tryEnsureDuckLakeQueryLogSurface(db, cfg, username)

	// Catalog-scoped pg_class/pg_namespace/pg_attribute views are installed by
	// sessionmeta.InitSessionDatabaseMetadata for each Postgres session. Do not
	// install DuckLake-only global pg_catalog views here.
	if err := initInformationSchema(db, true); err != nil {
		slog.Warn("Failed to initialize information_schema during activation.", "user", username, "error", err)
	}

	if err := setDuckLakeDefault(db); err != nil {
		return fmt.Errorf("failed to set DuckLake as default: %w", err)
	}

	// Widen httpfs's retry budget now that the ATTACH calls above have loaded
	// httpfs (DuckLake auto-loads it on the first S3 touch). See
	// applyHTTPFSRetryBudget for why this can't run in ConfigureMainDB.
	applyHTTPFSRetryBudget(db)
	applyParquetPrefetchPolicy(db, cfg.DisableParquetPrefetching)

	// Operator-enabled Postgres federation. It must run here: the lockdown
	// below refuses ATTACH ... (TYPE postgres) for the life of the instance.
	AttachPostgresFederation(db, cfg.PostgresFederation)

	if err := applyRuntimeLockdown(db, cfg); err != nil {
		return err
	}

	return nil
}

// CreatePassthroughDBConnection creates a DuckDB connection without pg_catalog
// or information_schema initialization. DuckLake is still attached if configured
// so passthrough users can access the same data. This is used for passthrough users
// who send DuckDB-native SQL and don't need the PostgreSQL compatibility layer.
func CreatePassthroughDBConnection(cfg Config, duckLakeSem chan struct{}, username string, serverStartTime time.Time, serverVersion string) (*sql.DB, error) {
	db, err := openBaseDB(cfg, username)
	if err != nil {
		return nil, err
	}

	// Utility macros (uptime, version) are useful for all connections.
	initUtilityMacros(db, serverStartTime, processStartTime, serverVersion, processVersion)

	// Register ClickHouse SQL macros (chsql compat)
	chsql.InitMacros(db)

	// Attach DuckLake catalog if configured (same data, no pg_catalog views)
	tryEnsurePostgresQueryLogStorageBeforeDuckLakeAttach(cfg)
	if err := AttachDuckLake(db, cfg.DuckLake, duckLakeSem, cfg.DataDir); err != nil {
		if cfg.DuckLake.MetadataStore != "" {
			_ = db.Close()
			return nil, fmt.Errorf("DuckLake configured but attachment failed: %w", err)
		}
		slog.Warn("Failed to attach DuckLake.", "user", username, "error", err)
	} else if cfg.DuckLake.MetadataStore != "" {
		tryEnsureDuckLakeQueryLogSurface(db, cfg, username)

		if err := setDuckLakeDefault(db); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("failed to set DuckLake as default: %w", err)
		}
	}
	if err := AttachDeltaCatalog(db, cfg.DuckLake, duckLakeSem); err != nil {
		if cfg.DuckLake.DeltaCatalogEnabled {
			_ = db.Close()
			return nil, fmt.Errorf("delta catalog configured but attachment failed: %w", err)
		}
		slog.Warn("Failed to attach Delta catalog.", "user", username, "error", err)
	}
	// Widen httpfs's retry budget now that the ATTACH calls above have loaded
	// httpfs (DuckLake auto-loads it on the first S3 touch). See
	// applyHTTPFSRetryBudget for why this can't run in ConfigureMainDB.
	applyHTTPFSRetryBudget(db)
	applyParquetPrefetchPolicy(db, cfg.DisableParquetPrefetching)

	if err := applyRuntimeLockdown(db, cfg); err != nil {
		_ = db.Close()
		return nil, err
	}

	return db, nil
}

// parseExtensionName splits an extension string into its name and install command.
// For "cache_httpfs FROM community", returns ("cache_httpfs", "cache_httpfs FROM community").
// For "ducklake", returns ("ducklake", "ducklake").
func parseExtensionName(ext string) (name, installCmd string) {
	if idx := strings.Index(strings.ToUpper(ext), " FROM "); idx != -1 {
		return strings.TrimSpace(ext[:idx]), ext
	}
	return ext, ext
}

// LoadExtensions installs and loads DuckDB extensions.
// This is a standalone function so it can be reused by control plane workers.
// Extension strings can include a source, e.g. "cache_httpfs FROM community".
// INSTALL uses the full string; LOAD uses just the extension name.
//
// NOTE: Extension names come from trusted server config, not user input.
func LoadExtensions(db *sql.DB, extensions []string) error {
	return loadExtensionsWith(db, extensions)
}

// loadExtensionsWith is LoadExtensions over a duckLakeSQLExecer so the
// catalog-attachment paths can run INSTALL/LOAD under per-step deadlines via
// attachStepExecer (a hung extension LOAD is one of the documented activation
// stalls — see shouldInstallExtension).
func loadExtensionsWith(db duckLakeSQLExecer, extensions []string) error {
	if len(extensions) == 0 {
		return nil
	}

	var lastErr error
	for _, ext := range extensions {
		name, installCmd := parseExtensionName(ext)

		if shouldInstallExtension(name) {
			// First install the extension (downloads if needed). Bundled extensions
			// are preseeded into the extension cache and INSTALL can overwrite that
			// bundled binary with DuckDB's repository copy.
			if _, err := db.Exec("INSTALL " + installCmd); err != nil {
				slog.Warn("Failed to install extension.", "extension", installCmd, "error", err)
				lastErr = err
				continue
			}
		}

		// Then load it into the current session
		if _, err := db.Exec("LOAD " + name); err != nil {
			slog.Warn("Failed to load extension.", "extension", name, "error", err)
			lastErr = err
			continue
		}

		slog.Info("Loaded extension.", "extension", name)
	}

	return lastErr
}

func shouldInstallExtension(name string) bool {
	// The bundle-skip optimization assumes a bundled .duckdb_extension on disk
	// is enough — LOAD finds the file via extension_directory and DuckDB treats
	// it as installed. That holds for the PostHog-fork extensions (httpfs,
	// ducklake) and the upstream ones we ship (json, delta, postgres_scanner):
	// LOAD against the seeded extension_directory file just works.
	return !hasBundledExtensionBinary(name)
}

func hasBundledExtensionBinary(name string) bool {
	matches, err := filepath.Glob(filepath.Join(bundledDuckDBExtensionsDir, "*", "*", name+".duckdb_extension"))
	return err == nil && len(matches) > 0
}

func boolPtr(v bool) *bool { return &v }

func duckLakeDisableMetadataThreadLocalCacheEnabled(dlCfg DuckLakeConfig) bool {
	if dlCfg.DisableMetadataThreadLocalCache == nil {
		return true
	}
	return *dlCfg.DisableMetadataThreadLocalCache
}

func buildDuckLakePreAttachStatements(dlCfg DuckLakeConfig) []string {
	var statements []string
	if duckLakeDisableMetadataThreadLocalCacheEnabled(dlCfg) {
		statements = append(statements, "SET GLOBAL pg_pool_enable_thread_local_cache = false")
	}
	if dlCfg.ViaPgBouncer {
		statements = append(statements, "SET GLOBAL pg_pool_max_connections = 0")
	}
	return statements
}

type duckLakeSQLExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

func isMissingDuckLakePoolSettingError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unrecognized configuration parameter")
}

func applyDuckLakePreAttachSettingsWith(db duckLakeSQLExecer, loadPostgresScanner func() error, dlCfg DuckLakeConfig) error {
	statements := buildDuckLakePreAttachStatements(dlCfg)
	if len(statements) == 0 {
		return nil
	}

	for _, stmt := range statements {
		if _, err := db.Exec(stmt); err != nil {
			if isMissingDuckLakePoolSettingError(err) {
				if loadErr := loadPostgresScanner(); loadErr != nil {
					slog.Warn("DuckLake pre-attach pool setting unavailable; continuing without it.",
						"statement", stmt, "error", loadErr)
					continue
				}
				if _, retryErr := db.Exec(stmt); retryErr != nil {
					if isMissingDuckLakePoolSettingError(retryErr) {
						slog.Warn("DuckLake pre-attach pool setting still unavailable after loading postgres_scanner; continuing without it.",
							"statement", stmt, "error", retryErr)
						continue
					}
					return fmt.Errorf("apply DuckLake pre-attach setting %q after loading postgres_scanner: %w", stmt, retryErr)
				}
				continue
			}
			return fmt.Errorf("apply DuckLake pre-attach setting %q: %w", stmt, err)
		}
	}
	return nil
}

func applyDuckLakePreAttachSettings(db *sql.DB, dlCfg DuckLakeConfig) error {
	return applyDuckLakePreAttachSettingsWith(db, func() error {
		return LoadExtensions(db, []string{"postgres_scanner"})
	}, dlCfg)
}

func configureDuckLakeMetadataPool(db duckLakeSQLExecer) {
	// This is the only thing keeping the DuckLake metadata postgres_scanner
	// connection pool from leaking RDS connections (see the reaper-config
	// comment in AttachDuckLake). A silent failure here re-introduces the
	// steady-state RDS connection climb the SET exists to prevent — so
	// surface it at Error, not Warn, even though we don't abort the attach
	// (the catalog still works; only the reaper is missing).
	_, err := db.Exec(`SELECT * FROM postgres_configure_pool(
		catalog_name := '__ducklake_metadata_ducklake',
		enable_reaper_thread := true,
		idle_timeout_millis := 60000,
		max_lifetime_millis := 600000
	)`)
	if err != nil {
		slog.Error("Failed to configure DuckLake metadata pg pool — connection-pool reaper disabled, RDS connection count may climb.", "error", err)
	}
}

// hasCacheHTTPFS checks if cache_httpfs is in the extensions list.
func hasCacheHTTPFS(extensions []string) bool {
	for _, ext := range extensions {
		name, _ := parseExtensionName(ext)
		if name == "cache_httpfs" {
			return true
		}
	}
	return false
}

// AttachDuckLake attaches a DuckLake catalog if configured (but does NOT set it as default).
// Call setDuckLakeDefault after creating per-connection views in memory.main.
// This is a standalone function so it can be reused by control plane workers.
// dataDir is used for writing migration backup files if a schema upgrade is needed.
func AttachDuckLake(db *sql.DB, dlCfg DuckLakeConfig, sem chan struct{}, dataDir string) error {
	if dlCfg.MetadataStore == "" {
		return nil // DuckLake not configured
	}

	// In control-plane mode, the CP runs the migration check and sets
	// dlCfg.Migrate=true before sending the activation payload to workers.
	// Workers skip the check entirely to avoid redundant backups and
	// health-check timeouts during long backup operations.
	// In standalone mode, the check runs here (once per process).
	if !dlCfg.Migrate {
		ducklake.EnsureMigrationCheck(dlCfg, dataDir)
		if err := ducklake.MigrationCheckError(dlCfg.MetadataStore); err != nil {
			return fmt.Errorf("DuckLake migration check failed: %w", err)
		}
	}

	// Serialize DuckLake attachment to avoid race conditions where multiple
	// connections try to attach simultaneously, causing errors like
	// "database with name '__ducklake_metadata_ducklake' already exists".
	// Use a 30-second timeout to prevent connections from hanging indefinitely
	// if attachment is slow (e.g., network latency to metadata store).
	//
	// Every statement below runs through ae so a hung network dependency
	// (metadata Postgres, S3) fails fast at a per-step deadline instead of
	// silently eating the activate-tenant budget; releaseSem keeps the sem
	// held until any abandoned statement actually finishes.
	ae := newAttachStepExecer(db)
	select {
	case sem <- struct{}{}:
		defer ae.releaseSem(sem)
	case <-time.After(30 * time.Second):
		return fmt.Errorf("timeout waiting for DuckLake attachment lock")
	}

	// Check if DuckLake catalog is already attached
	var count int
	err := ae.queryRowScan("SELECT COUNT(*) FROM duckdb_databases() WHERE database_name = 'ducklake'", &count)
	if err == nil && count > 0 {
		// Already attached
		return nil
	}

	// Create S3 secret if using object store
	// - With explicit credentials (S3AccessKey set) or custom endpoint
	// - With credential_chain or aws_sdk provider (for AWS S3)
	if dlCfg.ObjectStore != "" {
		needsSecret := dlCfg.S3Endpoint != "" ||
			dlCfg.S3AccessKey != "" ||
			dlCfg.S3Provider == "credential_chain" ||
			dlCfg.S3Provider == "aws_sdk" ||
			dlCfg.S3Chain != "" ||
			dlCfg.S3Profile != ""

		if needsSecret {
			if err := createS3SecretWith(ae, dlCfg); err != nil {
				return fmt.Errorf("failed to create S3 secret: %w", err)
			}
		}
	}

	// Route httpfs traffic through a forward HTTP proxy (cache proxy DaemonSet).
	// DuckDB keeps SigV4 for the real S3 hostname; the proxy forwards the signed
	// request verbatim, so the proxy needs no AWS credentials.
	//
	// Use SET GLOBAL http_proxy (not a scoped HTTP secret) — DuckDB's S3
	// extension doesn't honor HTTP-secret SCOPE for S3 URLs, so proxying must
	// be global. The proxy itself CONNECT-tunnels non-bucket HTTPS traffic
	// (e.g. read_parquet('https://...')) and only caches DuckLake bucket URLs.
	//
	// Set BEFORE the ATTACH so the proxy is in effect for the initial catalog
	// read (some settings don't propagate to DuckLake's subcatalogs post-attach,
	// same gotcha as pg_pool_max_connections).
	if dlCfg.HTTPProxy != "" {
		// Only http_proxy is set globally. Session-level SET GLOBAL
		// s3_use_ssl = false / s3_url_style = 'path' used to live here too,
		// as a "belt and suspenders" against DuckDB allegedly tunnelling
		// HTTPS for AWS endpoints — but that read of the bug was wrong:
		// duckdb-httpfs/src/include/s3fs.hpp's TryGetSecretKeyOrSetting
		// explicitly *drops* GLOBAL-scope settings when reading the s3
		// secret's use_ssl/url_style, so those SET GLOBALs were no-ops on
		// the secret-backed S3 path. The actual fix is to embed
		// USE_SSL=false / URL_STYLE='path' on the secret itself, which
		// resolveS3SecretTransport now does whenever HTTPProxy is set —
		// see buildConfigSecret / buildCredentialChainSecret /
		// buildAWSSdkSecret.
		if _, err := ae.Exec(fmt.Sprintf("SET GLOBAL http_proxy = '%s'", dlCfg.HTTPProxy)); err != nil {
			slog.Warn("Failed to set httpfs proxy config.", "stmt", "SET GLOBAL http_proxy", "error", err)
		}
		slog.Info("Routed httpfs traffic through forward HTTP proxy.", "proxy", dlCfg.HTTPProxy)
	}

	// Warn if metadata store appears to connect via pgbouncer.
	// pgbouncer's connection lifecycle management (idle timeout, server_lifetime, etc.)
	// can kill connections that DuckLake's internal metadata database depends on,
	// causing cascading failures during long queries.
	if strings.Contains(dlCfg.MetadataStore, " port=6432") ||
		strings.Contains(dlCfg.MetadataStore, ":6432/") ||
		strings.HasSuffix(dlCfg.MetadataStore, ":6432") {
		slog.Warn("DuckLake metadata store appears to connect via pgbouncer (port 6432). " +
			"This can cause connection drops during long queries. " +
			"Consider connecting directly to PostgreSQL instead.")
	}

	// Build the ATTACH statement.
	// See: https://ducklake.select/docs/stable/duckdb/usage/connecting
	if err := applyDuckLakePreAttachSettingsWith(ae, func() error {
		return loadExtensionsWith(ae, []string{"postgres_scanner"})
	}, dlCfg); err != nil {
		return err
	}
	migrate := dlCfg.Migrate || ducklake.MigrationNeeded(dlCfg.MetadataStore)
	attachStmt := ducklake.BuildAttachStmt(dlCfg, migrate)

	dataPath := dlCfg.ObjectStore
	if dataPath == "" {
		dataPath = dlCfg.DataPath
	}
	if migrate {
		targetVersion := dlCfg.SpecVersion
		if targetVersion == "" {
			targetVersion = DefaultDuckLakeSpecVersion
		}
		slog.Info("Attaching DuckLake catalog with automatic migration.",
			"from", ducklake.MigrationCheckedVersion(dlCfg.MetadataStore), "to", targetVersion,
			"metadata", redactConnectionString(dlCfg.MetadataStore))
	} else if dataPath != "" {
		slog.Info("Attaching DuckLake catalog with data path.",
			"metadata", redactConnectionString(dlCfg.MetadataStore), "data", dataPath)
	} else {
		slog.Info("Attaching DuckLake catalog.", "metadata", redactConnectionString(dlCfg.MetadataStore))
	}

	// A migrating ATTACH rewrites metadata tables in the metadata store and
	// can legitimately run for minutes on a large catalog; give it a far
	// looser deadline than a normal ATTACH so per-step timeouts never break
	// a spec migration mid-flight.
	attachTimeout := attachStatementTimeout
	if migrate {
		attachTimeout = attachMigrateStatementTimeout
	}

	_, attachSpan := observe.Tracer().Start(context.Background(), "duckgres.ducklake_attach")
	if err := retryOnTransientAttach(func() error {
		_, err := ae.execTimeout(attachTimeout, attachStmt)
		return err
	}); err != nil {
		attachSpan.End()
		return fmt.Errorf("failed to attach DuckLake: %w", err)
	}
	attachSpan.End()

	slog.Info("Attached DuckLake catalog successfully.")

	// Set DuckLake max retry count to handle concurrent connections
	// DuckLake uses optimistic concurrency - when multiple connections commit
	// simultaneously, they may conflict on snapshot IDs. Default of 10 is too low
	// for tools like Fivetran that open many concurrent connections.
	if _, err := ae.Exec("SET ducklake_max_retry_count = 100"); err != nil {
		slog.Warn("Failed to set ducklake_max_retry_count.", "error", err)
		// Don't fail - this is not critical, DuckLake will use its default
	}

	// Reclaim idle metadata connections. DuckDB 1.5.3 / DuckLake 1.0 enabled
	// thread-local connection caching for postgres_scanner by default but ships
	// with reaper_thread=off and idle/lifetime timeouts=0, so every connection
	// a worker thread ever caches stays pinned forever — producing a steady-state
	// spike in metadata RDS connections post-upgrade. Enabling the reaper with a
	// 60s idle timeout reclaims idle cached connections while keeping the warm-
	// connection latency benefit for active workers; the 10-min max lifetime is
	// a belt-and-braces cap against stuck connections (NAT churn, pgbouncer kills).
	//
	// postgres_configure_pool() reconfigures the pool that ATTACH already created;
	// SET GLOBAL only affects pools created after it runs, so would be a no-op here.
	// See: https://github.com/duckdb/ducklake/issues/1031 and
	// https://github.com/duckdb/duckdb-postgres/pull/430
	configureDuckLakeMetadataPool(ae)

	// Ensure performance indexes exist on the DuckLake metadata tables.
	// Run in a goroutine so it doesn't block the DuckLake semaphore or
	// delay connection setup. Uses atomic flag to retry on transient failures.
	// See: https://github.com/duckdb/ducklake/issues/859
	go ensureDuckLakeMetadataIndexes(dlCfg)

	return nil
}

// AttachDeltaCatalog attaches the configured Delta Lake catalog/table alongside
// DuckLake. It reuses the DuckLake S3 secret settings so Delta scans can access
// the same object store credentials.
//
// Delta is enabled by default. When no path is derivable (e.g. a plain
// standalone DuckDB instance with no DuckLake object_store/data_path), this is
// a benign no-op: there's no Delta sibling to attach.
func AttachDeltaCatalog(db *sql.DB, dlCfg DuckLakeConfig, sem chan struct{}) error {
	if !dlCfg.DeltaCatalogEnabled {
		return nil
	}
	catalogPath := ducklake.DeltaCatalogPath(dlCfg)
	if catalogPath == "" {
		return nil
	}

	// Per-step deadlines: Delta attach + probe hit S3 directly, so a
	// blackholed object store fails fast instead of hanging activation.
	ae := newAttachStepExecer(db)
	select {
	case sem <- struct{}{}:
		defer ae.releaseSem(sem)
	case <-time.After(30 * time.Second):
		return fmt.Errorf("timeout waiting for Delta catalog attachment lock")
	}

	var count int
	err := ae.queryRowScan("SELECT COUNT(*) FROM duckdb_databases() WHERE database_name = 'delta'", &count)
	if err == nil && count > 0 {
		return nil
	}

	if err := loadExtensionsWith(ae, []string{"delta"}); err != nil {
		return fmt.Errorf("load delta extension: %w", err)
	}

	if deltaCatalogNeedsS3Secret(catalogPath, dlCfg) {
		if err := createS3SecretWith(ae, dlCfg); err != nil {
			return fmt.Errorf("failed to create S3 secret: %w", err)
		}
	}

	attachStmt := ducklake.BuildDeltaAttachStmt(dlCfg)
	slog.Info("Attaching Delta catalog.", "path", catalogPath)
	if _, err := ae.execTimeout(attachStatementTimeout, attachStmt); err != nil {
		// Delta is enabled by default. A fresh DuckLake tenant won't have any
		// Delta data at the sibling delta/ prefix yet, so DeltaKernel returns
		// "No files in log segment". That's expected — the catalog will start
		// resolving once Delta data lands at the path. Treat as a benign skip
		// instead of failing connection setup.
		if isDeltaCatalogEmptyError(err) {
			slog.Info("Skipping Delta catalog attach: no Delta data at path yet.", "path", catalogPath)
			return nil
		}
		return fmt.Errorf("failed to attach Delta catalog: %w", err)
	}
	// ATTACH '...' (TYPE delta) is lazy — it doesn't read the transaction log
	// until something forces resolution. With Delta attached but the path
	// empty, every unqualified-table query the user runs against DuckLake will
	// fail at prepare time when the planner walks all attached catalogs and
	// Delta tries to read a missing _delta_log/. Probe immediately and detach
	// if there's no Delta data here yet, so the catalog only sticks around
	// once it's actually queryable.
	if _, err := ae.execTimeout(attachStatementTimeout, "SHOW TABLES FROM delta"); err != nil {
		if isDeltaCatalogEmptyError(err) {
			if _, derr := ae.Exec("DETACH delta"); derr != nil {
				slog.Warn("Failed to detach empty Delta catalog after attach probe.", "error", derr)
			}
			slog.Info("Detached Delta catalog: no Delta data at path yet.", "path", catalogPath)
			return nil
		}
		return fmt.Errorf("failed to probe Delta catalog: %w", err)
	}
	slog.Info("Attached Delta catalog successfully.", "path", catalogPath)
	return nil
}

// isDeltaCatalogEmptyError reports whether err indicates the Delta location
// exists but contains no Delta transaction log yet (the common case for a
// fresh DuckLake tenant under the always-on Delta default). The DuckDB Delta
// extension surfaces this as "No files in log segment" via DeltaKernel.
func isDeltaCatalogEmptyError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "No files in log segment")
}

func deltaCatalogNeedsS3Secret(catalogPath string, dlCfg DuckLakeConfig) bool {
	if !strings.Contains(catalogPath, "://") {
		return false
	}
	provider := S3ProviderForConfig(dlCfg)
	return dlCfg.S3Endpoint != "" ||
		dlCfg.S3AccessKey != "" ||
		provider == "credential_chain" ||
		provider == "aws_sdk" ||
		dlCfg.S3Chain != "" ||
		dlCfg.S3Profile != ""
}

// duckLakeIndexDone tracks whether metadata indexes have been successfully created.
// Uses atomic.Bool instead of sync.Once so transient failures can be retried.
var duckLakeIndexDone atomic.Bool

// duckLakeIndexMu serializes concurrent index creation attempts.
var duckLakeIndexMu sync.Mutex

// duckLakeMetadataIndex pairs an index name with its CREATE statement so the
// fast-path existence check and the slow-path creation loop stay in sync.
type duckLakeMetadataIndex struct {
	name string
	stmt string
}

// duckLakeMetadataIndexes lists indexes that improve DuckDB postgres scanner
// performance. The scanner uses COPY with ctid batches and pushes down filters,
// but without indexes each batch requires a sequential scan.
//
// Keep in sync with the catalog-maintenance side of the house: the same index
// set (under ducklake_*_idx names) is applied to shared/standalone catalogs by
// the DuckLake maintenance tooling (PostHog/millpond, tools/ducklake_maintenance.py
// CATALOG_INDEXES). The two never overlap here because workers attach per-tenant
// catalogs, not the shared one.
var duckLakeMetadataIndexes = []duckLakeMetadataIndex{
	// Critical: ducklake_file_column_stats is often the largest table (millions of rows).
	// Filter pushdown CTEs query by (table_id, column_id) on every query.
	{
		name: "idx_ducklake_file_col_stats_tbl_col",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_file_col_stats_tbl_col ON ducklake_file_column_stats (table_id, column_id)",
	},
	// Catalog loading queries (GetCatalogForSnapshot) filter by snapshot ranges.
	{
		name: "idx_ducklake_tag_object_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_tag_object_snap ON ducklake_tag (object_id, begin_snapshot, end_snapshot)",
	},
	{
		name: "idx_ducklake_col_tag_tbl_col_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_col_tag_tbl_col_snap ON ducklake_column_tag (table_id, column_id, begin_snapshot, end_snapshot)",
	},
	{
		name: "idx_ducklake_table_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_table_snap ON ducklake_table (begin_snapshot, end_snapshot)",
	},
	{
		name: "idx_ducklake_column_tbl_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_column_tbl_snap ON ducklake_column (table_id, begin_snapshot, end_snapshot, column_order)",
	},
	// File and stats queries.
	{
		name: "idx_ducklake_data_file_tbl_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_data_file_tbl_snap ON ducklake_data_file (table_id, begin_snapshot, end_snapshot)",
	},
	// Per-file and table-scoped per-file reads of the stats/partition side
	// tables. Those tables have no index at all in the stock DuckLake schema,
	// so per-snapshot file listings seq-scan them once they grow (measured:
	// minutes per listing on a shared catalog with ~10^8 stats rows). The
	// (table_id, data_file_id) composites serve `WHERE table_id = ? AND
	// data_file_id IN (...)` fetches; the solo data_file_id indexes serve
	// per-file lookups.
	{
		name: "idx_ducklake_file_col_stats_file",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_file_col_stats_file ON ducklake_file_column_stats (data_file_id)",
	},
	{
		name: "idx_ducklake_file_col_stats_tbl_file",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_file_col_stats_tbl_file ON ducklake_file_column_stats (table_id, data_file_id)",
	},
	{
		name: "idx_ducklake_file_part_val_file",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_file_part_val_file ON ducklake_file_partition_value (data_file_id)",
	},
	{
		name: "idx_ducklake_file_part_val_tbl_file",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_file_part_val_tbl_file ON ducklake_file_partition_value (table_id, data_file_id)",
	},
	// Live-file scans ordered by size (compaction / metrics): partial on
	// end_snapshot IS NULL so expired files never bloat the index.
	{
		name: "idx_ducklake_data_file_compaction",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_data_file_compaction ON ducklake_data_file (table_id, end_snapshot, file_size_bytes) WHERE end_snapshot IS NULL",
	},
	{
		name: "idx_ducklake_delete_file_compaction",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_delete_file_compaction ON ducklake_delete_file (table_id, end_snapshot, file_size_bytes) WHERE end_snapshot IS NULL",
	},
	{
		name: "idx_ducklake_delete_file_tbl_snap",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_delete_file_tbl_snap ON ducklake_delete_file (table_id, begin_snapshot, end_snapshot)",
	},
	{
		name: "idx_ducklake_table_stats_tbl",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_table_stats_tbl ON ducklake_table_stats (table_id)",
	},
	{
		name: "idx_ducklake_table_col_stats_tbl",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_table_col_stats_tbl ON ducklake_table_column_stats (table_id)",
	},
	{
		name: "idx_ducklake_schema_versions_tbl_schema_version",
		stmt: "CREATE INDEX IF NOT EXISTS idx_ducklake_schema_versions_tbl_schema_version ON ducklake_schema_versions (table_id, schema_version)",
	},
}

// ensureDuckLakeMetadataIndexes connects directly to the DuckLake PostgreSQL
// metadata store and creates indexes that dramatically improve query planning
// performance. This is non-fatal — if it fails, DuckLake still works, just slower.
// Retries on subsequent AttachDuckLake calls until it succeeds.
func ensureDuckLakeMetadataIndexes(dlCfg DuckLakeConfig) {
	if duckLakeIndexDone.Load() {
		return
	}

	// Only relevant for PostgreSQL metadata stores.
	if !strings.HasPrefix(dlCfg.MetadataStore, "postgres:") {
		return
	}

	// Serialize concurrent attempts (multiple connections attaching simultaneously).
	duckLakeIndexMu.Lock()
	defer duckLakeIndexMu.Unlock()

	// Double-check after acquiring the lock.
	if duckLakeIndexDone.Load() {
		return
	}

	// Strip the "postgres:" DuckLake protocol prefix to get a standard libpq connection string.
	connStr := strings.TrimPrefix(dlCfg.MetadataStore, "postgres:")

	// pgx/stdlib accepts libpq key=value format directly.
	pgDB, err := sql.Open("pgx", connStr)
	if err != nil {
		slog.Warn("Failed to open connection for DuckLake metadata indexes.", "error", err)
		return
	}
	defer func() { _ = pgDB.Close() }()

	// Fast path: a single pg_indexes lookup avoids 9 CREATE INDEX round-trips
	// when all expected indexes already exist. Each CREATE INDEX IF NOT EXISTS
	// is a no-op at the storage layer but still costs a server round-trip; under
	// pgbouncer transaction pooling that round-trip can take 1-2s during burst
	// load (server-conn handover + TLS handshake to RDS). Collapsing the check
	// to one round-trip cuts the post-attach window from ~16s to a few hundred
	// ms in the steady state.
	expectedNames := make([]string, len(duckLakeMetadataIndexes))
	for i, ix := range duckLakeMetadataIndexes {
		expectedNames[i] = ix.name
	}
	checkCtx, checkCancel := context.WithTimeout(context.Background(), 5*time.Second)
	var present int
	err = pgDB.QueryRowContext(checkCtx, "SELECT count(*) FROM pg_indexes WHERE indexname = ANY($1)", expectedNames).Scan(&present)
	checkCancel()
	if err == nil && present == len(duckLakeMetadataIndexes) {
		duckLakeIndexDone.Store(true)
		slog.Info("DuckLake metadata indexes already present; skipped ensure.", "verified", present, "total", len(duckLakeMetadataIndexes))
		return
	}

	// Slow path: create any missing indexes.
	// Use a generous timeout — CREATE INDEX on large tables (e.g., ducklake_file_column_stats
	// at 1.2 GB) can take minutes on first run.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	if err := pgDB.PingContext(ctx); err != nil {
		slog.Warn("Failed to connect to DuckLake metadata store for index creation.", "error", err)
		return
	}

	created := 0
	for _, ix := range duckLakeMetadataIndexes {
		if _, err := pgDB.ExecContext(ctx, ix.stmt); err != nil {
			slog.Warn("Failed to create DuckLake metadata index.", "statement", ix.stmt, "error", err)
			// Continue — create as many indexes as possible
		} else {
			created++
		}
	}

	if created == len(duckLakeMetadataIndexes) {
		duckLakeIndexDone.Store(true)
	}
	slog.Info("Ensured DuckLake metadata indexes.", "created_or_verified", created, "total", len(duckLakeMetadataIndexes))
}

// setDuckLakeDefault sets the DuckLake catalog as the default so all queries use it.
// This should be called AFTER creating per-connection views in memory.main.
func setDuckLakeDefault(db *sql.DB) error {
	if _, err := db.Exec("USE ducklake"); err != nil {
		return fmt.Errorf("failed to set DuckLake as default catalog: %w", err)
	}
	slog.Info("Set DuckLake as default catalog.")
	return nil
}

// createS3Secret creates a DuckDB secret for S3/MinIO access.
// This is a standalone function so it can be reused by control plane workers.
// Supports three providers:
//   - "config": explicit credentials (for MinIO or when you have access keys)
//   - "credential_chain": DuckDB's built-in credential chain (does NOT support EKS Pod Identity)
//   - "aws_sdk": Go AWS SDK credential fetch → explicit config secret (supports EKS Pod Identity)
//
// Note: Caller must hold duckLakeSem to avoid race conditions.
// See: https://duckdb.org/docs/stable/core_extensions/httpfs/s3api
func createS3Secret(db *sql.DB, dlCfg DuckLakeConfig) error {
	return createS3SecretWith(plainAttachRunner{db: db}, dlCfg)
}

// createS3SecretWith is createS3Secret over an attachSQLRunner so the
// catalog-attachment paths can run the secret check + CREATE SECRET under
// per-step deadlines via attachStepExecer.
func createS3SecretWith(db attachSQLRunner, dlCfg DuckLakeConfig) error {
	// Check if secret already exists to avoid unnecessary creation
	var count int
	err := db.queryRowScan("SELECT COUNT(*) FROM duckdb_secrets() WHERE name = 'ducklake_s3'", &count)
	if err == nil && count > 0 {
		return nil // Secret already exists
	}

	// Determine provider: use credential_chain if explicitly set or if no access key provided
	provider := S3ProviderForConfig(dlCfg)

	var secretStmt string

	switch provider {
	case "aws_sdk":
		// Use Go AWS SDK to fetch credentials (supports EKS Pod Identity, IRSA, etc.)
		// Bounded so a hung credential source (e.g. a blackholed IMDS/Pod
		// Identity endpoint) fails fast instead of stalling the attach.
		sdkCtx, sdkCancel := context.WithTimeout(context.Background(), attachStepTimeout)
		defer sdkCancel()
		var err error
		secretStmt, err = buildAWSSdkSecret(sdkCtx, dlCfg)
		if err != nil {
			return fmt.Errorf("aws_sdk credential fetch failed: %w", err)
		}
		slog.Info("Creating S3 secret with aws_sdk provider (Go SDK credentials).")
	case "credential_chain":
		// Use DuckDB's built-in credential chain (does NOT support EKS Pod Identity)
		secretStmt = buildCredentialChainSecret(dlCfg)
		slog.Info("Creating S3 secret with credential_chain provider.")
	default:
		// Use explicit credentials (config provider)
		secretStmt = buildConfigSecret(dlCfg)
		slog.Info("Creating S3 secret with config provider.", "endpoint", dlCfg.S3Endpoint)
	}

	if _, err := db.Exec(secretStmt); err != nil {
		return err
	}

	slog.Info("Created S3 secret successfully.")
	return nil
}

// RefreshS3Secret replaces the DuckDB S3 secret with updated credentials.
// Used when a hot-idle worker is reclaimed and STS credentials have rotated.
// Respects the configured S3 provider (config, aws_sdk, credential_chain).
func RefreshS3Secret(db *sql.DB, dlCfg DuckLakeConfig, duckLakeSem chan struct{}) error {
	if dlCfg.ObjectStore == "" {
		return nil
	}
	ae := newAttachStepExecer(db)
	if duckLakeSem != nil {
		duckLakeSem <- struct{}{}
		defer ae.releaseSem(duckLakeSem)
	}

	provider := S3ProviderForConfig(dlCfg)
	var secretStmt string
	switch provider {
	case "aws_sdk":
		sdkCtx, sdkCancel := context.WithTimeout(context.Background(), attachStepTimeout)
		defer sdkCancel()
		var err error
		secretStmt, err = buildAWSSdkSecret(sdkCtx, dlCfg)
		if err != nil {
			return fmt.Errorf("refresh aws_sdk S3 secret: %w", err)
		}
	case "credential_chain":
		secretStmt = buildCredentialChainSecret(dlCfg)
	default:
		secretStmt = buildConfigSecret(dlCfg)
	}

	// If the previous session left the connection in DuckDB's "Current
	// transaction is aborted" state, the exec will always fail. Issue a
	// ROLLBACK to recover, matching the pattern in StartCredentialRefresh.
	if _, err := ae.Exec(secretStmt); err != nil {
		if isTransactionAborted(err) {
			_, _ = ae.Exec("ROLLBACK")
			if _, retryErr := ae.Exec(secretStmt); retryErr != nil {
				return fmt.Errorf("refresh S3 secret after rollback: %s", redactSecretStatementError(retryErr.Error()))
			}
		} else {
			return fmt.Errorf("refresh S3 secret: %s", redactSecretStatementError(err.Error()))
		}
	}
	slog.Debug("Refreshed S3 secret for hot-idle reuse.", "provider", provider)
	return nil
}

// redactSecretStatementError reduces an engine error from a CREATE SECRET
// statement to its error-class prefix ("Parser Error", "IO Error", ...) plus
// a fixed placeholder. RefreshS3Secret errors flow beyond internal logs —
// via the duckgres.s3_cache SET / session-create restore paths into
// client-facing error messages, the query log, and the admin recent-errors
// ring — so no engine detail may survive: DuckDB errors can echo the
// offending SQL, and the echo is ELLIPSIZED for long lines ("LINE 1:
// ...oken' ..."), so matching-and-replacing complete credential values is NOT
// sufficient — a truncated echo carries credential FRAGMENTS no exact match
// catches, and even the first line's `at or near "..."` token can hold
// string-literal content. Dropping everything after the class prefix is the
// only airtight shape (the repo precedent is usersecrets.RedactErrorForLog's
// whole-message placeholder; keeping the class preserves triage value at zero
// leak surface, and works regardless of where the credentials came from —
// dlCfg or buildAWSSdkSecret's internally-fetched ones).
func redactSecretStatementError(msg string) string {
	const placeholder = "[details redacted: engine errors may echo secret SQL]"
	// An error class is a short leading tag; a "prefix" long enough to carry
	// echoed SQL means the message doesn't follow the class-colon shape — drop
	// it entirely.
	if idx := strings.Index(msg, ":"); idx > 0 && idx <= 64 && !strings.ContainsAny(msg[:idx], "'\"\n") {
		return msg[:idx] + ": " + placeholder
	}
	return placeholder
}

// resolveS3SecretTransport picks the URL_STYLE and USE_SSL values to embed in
// the DuckDB S3 secret. When the cache proxy is in front of the worker
// (HTTPProxy set), we force url_style=path + use_ssl=false so all S3
// traffic flows as plain HTTP through forwardUncached/HandleProxy on the
// proxy side — that's the only path that gives us per-request log lines
// with method, status, and body preview. Without this override, an S3
// secret with use_ssl=true makes httpfs tunnel writes via HTTPS CONNECT,
// where the proxy can only log target+byte counts (handleConnect can't
// see inside the TLS stream).
//
// Per duckdb-httpfs/src/include/s3fs.hpp:30-38, S3KeyValueReader's
// TryGetSecretKeyOrSetting drops GLOBAL-scope settings unless the
// use_env_variables_for_secret_settings flag is on. So a session-level
// SET GLOBAL s3_use_ssl = false is silently ignored on the s3fs path —
// the only effective place to set USE_SSL is on the secret itself, which
// is what this helper does.
func resolveS3SecretTransport(dlCfg DuckLakeConfig) (urlStyle string, useSSL string) {
	if dlCfg.HTTPProxy != "" {
		return "path", "false"
	}
	urlStyle = dlCfg.S3URLStyle
	if urlStyle == "" {
		urlStyle = "path" // default for MinIO compatibility
	}
	useSSL = "false"
	if dlCfg.S3UseSSL {
		useSSL = "true"
	}
	return urlStyle, useSSL
}

// buildConfigSecret builds a CREATE SECRET statement with explicit credentials
func buildConfigSecret(dlCfg DuckLakeConfig) string {
	region := dlCfg.S3Region
	if region == "" {
		region = "us-east-1"
	}

	urlStyle, useSSL := resolveS3SecretTransport(dlCfg)

	// Build base secret with explicit credentials
	secret := fmt.Sprintf(`
		CREATE OR REPLACE SECRET ducklake_s3 (
			TYPE s3,
			PROVIDER config,
			KEY_ID '%s',
			SECRET '%s',
			REGION '%s',
			URL_STYLE '%s',
			USE_SSL %s`,
		dlCfg.S3AccessKey,
		dlCfg.S3SecretKey,
		region,
		urlStyle,
		useSSL,
	)

	// Add endpoint if specified (for MinIO or custom S3-compatible storage)
	if dlCfg.S3Endpoint != "" {
		secret += fmt.Sprintf(",\n\t\t\tENDPOINT '%s'", dlCfg.S3Endpoint)
	}

	// SESSION_TOKEN is ALWAYS emitted, even when empty: httpfs copies a host
	// AWS_SESSION_TOKEN env var into the global s3_session_token setting at
	// extension load (AWSEnvironmentCredentialsProvider::SetAll), and a secret
	// that omits the key falls back to that setting at request-signing time
	// (S3KeyValueReader::TryGetSecretKeyOrSetting) — signing with a mismatched
	// (key, token) pair. An explicit empty token pins "no token". (Verified
	// against httpfs v1.5.3 source.)
	secret += fmt.Sprintf(",\n\t\t\tSESSION_TOKEN '%s'", dlCfg.S3SessionToken)

	secret += "\n\t\t)"
	return secret
}

// buildCredentialChainSecret builds a CREATE SECRET statement using AWS SDK credential chain
func buildCredentialChainSecret(dlCfg DuckLakeConfig) string {
	// Start with base credential_chain secret
	secret := `
		CREATE OR REPLACE SECRET ducklake_s3 (
			TYPE s3,
			PROVIDER credential_chain`

	// Add chain if specified (e.g., "env;config" to check specific sources)
	if dlCfg.S3Chain != "" {
		secret += fmt.Sprintf(",\n\t\t\tCHAIN '%s'", dlCfg.S3Chain)
	}

	// Add profile if specified (for config chain)
	if dlCfg.S3Profile != "" {
		secret += fmt.Sprintf(",\n\t\t\tPROFILE '%s'", dlCfg.S3Profile)
	}

	// Add region override if specified
	if dlCfg.S3Region != "" {
		secret += fmt.Sprintf(",\n\t\t\tREGION '%s'", dlCfg.S3Region)
	}

	// Set URL style and SSL on the secret itself. duckdb-httpfs only honors
	// these from the secret (or env vars if the env-var-for-secret-settings
	// flag is on) — `SET GLOBAL s3_use_ssl = ...` at the session level is
	// dropped by S3KeyValueReader::TryGetSecretKeyOrSetting because it
	// filters GLOBAL-scope settings unless the env-var path is enabled.
	// Setting it on the secret is the only knob that actually controls the
	// http_proto = use_ssl ? "https://" : "http://" decision in s3fs.cpp.
	if dlCfg.S3Endpoint != "" || dlCfg.HTTPProxy != "" {
		if dlCfg.S3Endpoint != "" {
			secret += fmt.Sprintf(",\n\t\t\tENDPOINT '%s'", dlCfg.S3Endpoint)
		}
		urlStyle, useSSL := resolveS3SecretTransport(dlCfg)
		secret += fmt.Sprintf(",\n\t\t\tURL_STYLE '%s'", urlStyle)
		secret += fmt.Sprintf(",\n\t\t\tUSE_SSL %s", useSSL)
	}

	secret += "\n\t\t)"
	return secret
}

// fetchAWSSDKCredentials uses the Go AWS SDK's default credential chain to retrieve
// temporary credentials. This supports all credential sources that the Go SDK supports,
// including EKS Pod Identity (AWS_CONTAINER_CREDENTIALS_FULL_URI), IRSA, instance
// metadata, environment variables, and config files — unlike DuckDB's built-in
// credential_chain which does not support EKS Pod Identity.
func fetchAWSSDKCredentials(ctx context.Context, region string) (aws.Credentials, error) {
	var opts []func(*awsconfig.LoadOptions) error
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("failed to load AWS config: %w", err)
	}
	creds, err := cfg.Credentials.Retrieve(ctx)
	if err != nil {
		return aws.Credentials{}, fmt.Errorf("failed to retrieve AWS credentials: %w", err)
	}
	return creds, nil
}

// buildAWSSdkSecret fetches credentials via the Go AWS SDK and builds a
// CREATE SECRET statement with PROVIDER config using the explicit temporary credentials.
func buildAWSSdkSecret(ctx context.Context, dlCfg DuckLakeConfig) (string, error) {
	creds, err := fetchAWSSDKCredentials(ctx, dlCfg.S3Region)
	if err != nil {
		return "", err
	}

	region := dlCfg.S3Region
	if region == "" {
		region = "us-east-1"
	}

	secret := fmt.Sprintf(`
		CREATE OR REPLACE SECRET ducklake_s3 (
			TYPE s3,
			PROVIDER config,
			KEY_ID '%s',
			SECRET '%s',
			REGION '%s'`,
		creds.AccessKeyID,
		creds.SecretAccessKey,
		region,
	)

	if creds.SessionToken != "" {
		secret += fmt.Sprintf(",\n\t\t\tSESSION_TOKEN '%s'", creds.SessionToken)
	}

	if dlCfg.S3Endpoint != "" || dlCfg.HTTPProxy != "" {
		if dlCfg.S3Endpoint != "" {
			secret += fmt.Sprintf(",\n\t\t\tENDPOINT '%s'", dlCfg.S3Endpoint)
		}
		urlStyle, useSSL := resolveS3SecretTransport(dlCfg)
		secret += fmt.Sprintf(",\n\t\t\tURL_STYLE '%s'", urlStyle)
		secret += fmt.Sprintf(",\n\t\t\tUSE_SSL %s", useSSL)
	}

	secret += "\n\t\t)"
	return secret, nil
}

// credentialRefreshInterval is how often to refresh S3 credentials for long-lived connections.
// EC2 instance role credentials typically expire after 6 hours. Refreshing every 5 minutes
// ensures fresh credentials are always available without excessive IMDS calls.
var credentialRefreshInterval = 5 * time.Minute

// S3ProviderForConfig returns the effective S3 provider for the given DuckLake config.
func S3ProviderForConfig(dlCfg DuckLakeConfig) string {
	provider := dlCfg.S3Provider
	if provider == "" {
		if dlCfg.S3AccessKey != "" {
			provider = "config"
		} else {
			provider = "credential_chain"
		}
	}
	return provider
}

// needsCredentialRefresh returns true if the DuckLake config uses temporary credentials
// that need periodic refresh (credential_chain or aws_sdk provider with an S3 object store).
func needsCredentialRefresh(dlCfg DuckLakeConfig) bool {
	if dlCfg.ObjectStore == "" {
		return false
	}
	p := S3ProviderForConfig(dlCfg)
	return p == "credential_chain" || p == "aws_sdk" || dlCfg.S3SessionToken != ""
}

// isTransactionAborted returns true if the error indicates DuckDB's connection
// is stuck in an aborted transaction state (requires ROLLBACK to recover).
func isTransactionAborted(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Current transaction is aborted")
}

// sqlExecer is satisfied by both *sql.DB and *sql.Conn, allowing
// StartCredentialRefresh to work with either a connection pool or a pinned connection.
type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// StartCredentialRefresh starts a background goroutine that periodically refreshes
// S3 credentials for long-lived DuckDB connections using the credential_chain provider.
// This prevents credential expiration when running on EC2 with IAM instance roles,
// STS assume-role, or other temporary credential sources.
//
// The execer parameter accepts either *sql.DB (standalone mode) or *sql.Conn (worker
// mode where the pool's only connection is pinned by the session).
//
// The optional isTxActive callback reports whether the caller currently has an active
// user transaction on this connection. When provided and returning false, aborted
// transaction errors are auto-recovered by issuing ROLLBACK and retrying once.
// When omitted (or returning true), automatic rollback is skipped to avoid rolling
// back caller-owned transactions.
//
// Note: ExecContext serializes behind any running query (pool contention for *sql.DB,
// internal mutex for *sql.Conn). This means credentials are refreshed between queries,
// not during them. A query that runs longer than the credential TTL (~6h for instance
// roles) could still fail if DuckDB makes S3 requests with stale cached credentials.
//
// Returns a stop function that cancels the refresh goroutine. The caller must call
// the stop function when the connection is closed to prevent goroutine leaks.
// If credential refresh is not needed (static credentials, no S3, etc.), returns a no-op.
func StartCredentialRefresh(execer sqlExecer, dlCfg DuckLakeConfig, isTxActive ...func() bool) func() {
	if !needsCredentialRefresh(dlCfg) {
		return func() {}
	}

	var txActiveProbe func() bool
	if len(isTxActive) > 0 {
		txActiveProbe = isTxActive[0]
	}

	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(credentialRefreshInterval)
		defer ticker.Stop()
		var consecutiveFailures int
		provider := S3ProviderForConfig(dlCfg)
		for {
			select {
			case <-ticker.C:
				var secretStmt string
				var buildErr error
				if provider == "aws_sdk" {
					secretStmt, buildErr = buildAWSSdkSecret(context.Background(), dlCfg)
					if buildErr != nil {
						slog.Warn("Failed to fetch AWS SDK credentials for refresh.", "error", buildErr)
						continue
					}
				} else {
					secretStmt = buildCredentialChainSecret(dlCfg)
				}
				_, err := execer.ExecContext(context.Background(), secretStmt)

				// If stuck in aborted transaction, only auto-rollback when caller
				// confirms there is no active user transaction.
				if isTransactionAborted(err) {
					switch {
					case txActiveProbe == nil:
						slog.Warn("S3 credential refresh hit aborted transaction; skipping automatic ROLLBACK because transaction state is unknown.")
					case txActiveProbe():
						slog.Warn("S3 credential refresh hit aborted transaction; skipping automatic ROLLBACK while user transaction is active.")
					default:
						slog.Warn("S3 credential refresh hit aborted transaction, issuing ROLLBACK.")
						_, _ = execer.ExecContext(context.Background(), "ROLLBACK")
						_, err = execer.ExecContext(context.Background(), secretStmt)
					}
				}

				if err != nil {
					consecutiveFailures++
					lvl := slog.LevelWarn
					if consecutiveFailures >= 3 {
						lvl = slog.LevelError
					}
					slog.Log(context.Background(), lvl, "Failed to refresh S3 credentials.",
						"error", err, "consecutive_failures", consecutiveFailures)
				} else {
					if consecutiveFailures > 0 {
						slog.Info("S3 credential refresh recovered.", "after_failures", consecutiveFailures)
					}
					consecutiveFailures = 0
					slog.Debug("Refreshed S3 credentials.")
				}
			case <-done:
				return
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() { close(done) })
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	remoteAddr := conn.RemoteAddr()

	// Check rate limiting before doing anything
	if msg := s.rateLimiter.CheckConnection(remoteAddr); msg != "" {
		// Send PostgreSQL error and close
		slog.Warn("Connection rejected.", "remote_addr", remoteAddr, "reason", msg)
		auth.RateLimitRejectsCounter.Inc()
		_ = conn.Close()
		return
	}

	// Register this connection
	if !s.rateLimiter.RegisterConnection(remoteAddr) {
		slog.Warn("Connection rejected: rate limit exceeded.", "remote_addr", remoteAddr)
		auth.RateLimitRejectsCounter.Inc()
		_ = conn.Close()
		return
	}

	// Process isolation mode: handle SSL request and cancel in parent, spawn child for rest
	if s.cfg.ProcessIsolation {
		s.handleConnectionIsolated(conn, remoteAddr)
		return
	}

	// Non-isolated mode: handle everything in the current goroutine
	s.handleConnectionInProcess(conn, remoteAddr)
}

// handleConnectionInProcess handles a connection in the current process (non-isolated mode).
func (s *Server) handleConnectionInProcess(conn net.Conn, remoteAddr net.Addr) {
	slog.Debug("Connection accepted.", "remote_addr", remoteAddr)

	// Track active connections (only after rate limiting passes)
	atomic.AddInt64(&s.activeConns, 1)
	observe.IncrementOpenConnections()
	defer func() {
		atomic.AddInt64(&s.activeConns, -1)
		observe.DecrementOpenConnections()
	}()

	// Ensure we unregister when done
	defer func() {
		s.rateLimiter.UnregisterConnection(remoteAddr)
		_ = conn.Close()
	}()

	// Recover from Go-level panics (e.g., from DuckDB CGO boundary).
	// This won't catch C++ fatal signals (SIGABRT/SIGSEGV) — process isolation handles those.
	defer func() {
		if r := recover(); r != nil {
			slog.Error("Recovered from panic in connection handler.",
				"remote_addr", remoteAddr, "panic", r)
		}
	}()

	c := &clientConn{
		server: s,
		conn:   conn,
	}

	err := c.serve()
	// backendStart is set early in serve() (after the startup message); if serve
	// failed before that (e.g. TLS/startup error) it is zero — skip the histogram
	// and report duration_ms=0 rather than a bogus since-epoch value.
	var durMs int64
	if !c.backendStart.IsZero() {
		d := time.Since(c.backendStart)
		durMs = d.Milliseconds()
		observe.ObserveConnectionDuration(c.orgID, d.Seconds())
	}
	if err != nil {
		slog.Error("Connection error.", "user", c.username, "remote_addr", remoteAddr, "duration_ms", durMs, "error", err)
	} else {
		slog.Info("Client disconnected.", "user", c.username, "remote_addr", remoteAddr, "duration_ms", durMs)
	}
}

// handleConnectionIsolated handles a connection with process isolation.
// The parent handles SSL request and cancel requests, then spawns a child process
// for TLS handshake, authentication, and query execution.
func (s *Server) handleConnectionIsolated(conn net.Conn, remoteAddr net.Addr) {
	if err := conn.SetReadDeadline(time.Now().Add(startupReadTimeout)); err != nil {
		slog.Error("Failed to set startup deadline.", "remote_addr", remoteAddr, "error", err)
		s.rateLimiter.UnregisterConnection(remoteAddr)
		_ = conn.Close()
		return
	}

	// IMPORTANT: Use the raw connection (not a buffered reader) for reading the
	// SSL request message. This ensures we don't accidentally buffer data that
	// should be read by the child process after FD passing.
	// The SSL request is a single, small message and the client waits for 'S'
	// before sending the TLS ClientHello, so unbuffered reads are safe here.
	startup, err := wire.ReadStartupMessage(conn)
	if err != nil {
		if err == io.EOF || errors.Is(err, io.EOF) {
			slog.Debug("Client closed connection before sending startup message.", "remote_addr", remoteAddr)
		} else {
			slog.Error("Failed to read startup message.", "remote_addr", remoteAddr, "error", err)
		}
		s.rateLimiter.UnregisterConnection(remoteAddr)
		_ = conn.Close()
		return
	}

	// Handle GSSENCRequest - decline and re-read for SSLRequest.
	// Loop to handle the unlikely case of multiple GSSENCRequests.
	for range 3 {
		if !startup.GSSENCRequest {
			break
		}
		slog.Debug("GSSENCRequest received, declining.", "remote_addr", remoteAddr)
		if _, err := conn.Write([]byte("N")); err != nil {
			slog.Error("Failed to send GSSENC decline.", "remote_addr", remoteAddr, "error", err)
			s.rateLimiter.UnregisterConnection(remoteAddr)
			_ = conn.Close()
			return
		}
		// Re-read: client will send SSLRequest next
		startup, err = wire.ReadStartupMessage(conn)
		if err != nil {
			if err == io.EOF || errors.Is(err, io.EOF) {
				slog.Debug("Client closed connection after GSSENC decline.", "remote_addr", remoteAddr)
			} else {
				slog.Error("Failed to read startup message after GSSENC decline.", "remote_addr", remoteAddr, "error", err)
			}
			s.rateLimiter.UnregisterConnection(remoteAddr)
			_ = conn.Close()
			return
		}
	}

	// Handle cancel request in parent (no child spawn needed)
	if startup.CancelRequest {
		if startup.CancelCredentialsPresent {
			s.handleCancelRequestIsolated(BackendKey{Pid: startup.CancelPID, SecretKey: startup.CancelSecretKey})
		}
		s.rateLimiter.UnregisterConnection(remoteAddr)
		_ = conn.Close()
		return
	}

	// Handle SSL request: send 'S' then spawn child for TLS handshake
	if startup.SSLRequest {
		if err := conn.SetReadDeadline(time.Time{}); err != nil {
			slog.Error("Failed to clear startup deadline.", "remote_addr", remoteAddr, "error", err)
			s.rateLimiter.UnregisterConnection(remoteAddr)
			_ = conn.Close()
			return
		}

		// Send 'S' to indicate we support SSL
		if _, err := conn.Write([]byte("S")); err != nil {
			slog.Error("Failed to send SSL response.", "remote_addr", remoteAddr, "error", err)
			s.rateLimiter.UnregisterConnection(remoteAddr)
			_ = conn.Close()
			return
		}

		// After sending 'S', the client will do TLS handshake and then send the real startup message.
		// We spawn a child process to handle TLS and everything after.
		// Track active connections
		atomic.AddInt64(&s.activeConns, 1)
		observe.IncrementOpenConnections()

		// Spawn child process - it will do TLS handshake and read the startup message
		child, err := s.spawnChildForTLS(conn)
		if err != nil {
			slog.Error("Failed to spawn child process.", "remote_addr", remoteAddr, "error", err)
			s.rateLimiter.UnregisterConnection(remoteAddr)
			atomic.AddInt64(&s.activeConns, -1)
			observe.DecrementOpenConnections()
			_ = conn.Close()
			return
		}

		// Register child in tracker
		s.childTracker.Add(child)

		// Monitor child in background (handles cleanup when child exits)
		go func() {
			s.monitorChild(child)
			s.rateLimiter.UnregisterConnection(remoteAddr)
			atomic.AddInt64(&s.activeConns, -1)
			observe.DecrementOpenConnections()
		}()
	} else {
		// No SSL request - reject connection (TLS is required)
		slog.Warn("Connection rejected: SSL required.", "remote_addr", remoteAddr)
		s.rateLimiter.UnregisterConnection(remoteAddr)
		_ = conn.Close()
		return
	}
}

// handleCancelRequestIsolated handles a cancel request in process isolation mode.
func (s *Server) handleCancelRequestIsolated(key BackendKey) {
	s.CancelQueryBySignal(key)
}

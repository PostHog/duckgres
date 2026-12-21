package controlplane

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/cloudflare/tableflip"
	"github.com/posthog/duckgres/controlplane/configstore"
	"github.com/posthog/duckgres/internal/cliboot"
	"github.com/posthog/duckgres/internal/netkeepalive"
	"github.com/posthog/duckgres/internal/netlisten"
	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/ducklake"
	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/observe"
	"github.com/posthog/duckgres/server/sessionmeta"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// DefaultAdmissionReclaimerMaxReservations bounds cleanup ownership retained by
// one control-plane process when the operator does not configure a value.
const DefaultAdmissionReclaimerMaxReservations = defaultAdmissionReclaimerReservations

// ControlPlaneConfig extends server.Config with control-plane-specific settings.
type ControlPlaneConfig struct {
	server.Config

	Process ProcessConfig

	SocketDir            string
	ConfigPath           string // Path to config file, passed to workers
	HealthCheckInterval  time.Duration
	WorkerQueueTimeout   time.Duration // How long to wait for an available worker/org connection slot (default: 60s)
	WorkerIdleTimeout    time.Duration // How long to keep an idle worker alive (default: 5m)
	RetireOnSessionEnd   bool          // When true, process workers are retired immediately after their last session ends.
	HandoverDrainTimeout time.Duration // How long to wait for connections to drain during upgrade. 0 = unbounded (wait until k8s SIGKILL via terminationGracePeriodSeconds). Default: 0 in remote mode (so a CP rolling out doesn't kill in-flight customer queries at a self-imposed wall — see drainAndShutdown), 24h in process mode.
	MetricsServer        *http.Server  // Optional metrics server to shut down during upgrade

	AdmissionReclaimerMaxReservations int // Max queued/live admission identities whose cleanup ownership this CP may retain (default: 4096)

	// WorkerBackend selects the worker management backend.
	// "process" (default): workers are local child processes communicating over Unix sockets.
	// "remote": Kubernetes-backed multitenant workers communicating over TCP.
	//           Requires ConfigStoreConn and a binary built with -tags kubernetes.
	WorkerBackend string

	// K8s contains Kubernetes-specific configuration. Only used for remote
	// multitenant mode.
	K8s K8sConfig

	// ConfigStoreConn is the PostgreSQL connection string for the config store.
	// Required when WorkerBackend == "remote".
	ConfigStoreConn string

	// ConfigPollInterval is how often to poll the config store for changes.
	// Default: 30s.
	ConfigPollInterval time.Duration

	// InternalSecret is the shared secret for API authentication.
	// When empty, a random secret is generated and logged at startup.
	InternalSecret string

	// InternalSecretFallbacks are previous internal secrets still accepted
	// for API authentication during a rotation (newest first). Clients always
	// send the primary InternalSecret; the server accepts any of
	// {primary ∪ fallbacks}. Mirrors posthog's SECRET_KEY_FALLBACKS.
	InternalSecretFallbacks []string

	// ReadOnlySecret is a read-only secret accepted ONLY on the discovery
	// endpoints (GET /api/v1/warehouses, GET /api/v1/warehouse-team-ids), so
	// external writers (millpond, viaduck) don't have to carry the
	// admin-capable InternalSecret. It never grants access to any other
	// route. Empty disables the scoped path; the InternalSecret keeps
	// working on the discovery endpoints either way (operator/debug access
	// and rotation-window compatibility).
	ReadOnlySecret string

	// ReadOnlySecretFallbacks are previous read-only secrets still
	// accepted during a rotation (newest first). Same semantics as
	// InternalSecretFallbacks.
	ReadOnlySecretFallbacks []string

	// UserSecretKey is the base64-encoded 32-byte AES key for encrypting
	// user persistent secrets in the config store (env-only:
	// DUCKGRES_USER_SECRET_KEY). Empty disables the persistent secret
	// manager: CREATE PERSISTENT SECRET is rejected with a clear error.
	// Only used in multitenant remote mode.
	UserSecretKey string

	// SNIRoutingMode controls hostname-based org routing. Values:
	//   "" or "off"   - SNI is ignored; legacy database-param routing only
	//                   (default).
	//   "passthrough" - Managed Postgres SNI must resolve to the same org as
	//                   the requested startup database; when startup database is
	//                   empty, use the SNI-derived database fallback. Legacy
	//                   hostnames still fall back with a warn log.
	//   "enforce"     - Reject connections whose SNI doesn't match a managed
	//                   suffix. Explicit startup database still takes
	//                   priority when SNI is present, but must resolve to the
	//                   same org as the managed hostname.
	// Unknown values behave like "off" in the connection path.
	// Only consulted in multi-tenant control-plane builds (kubernetes tag);
	// other builds always behave as "off".
	SNIRoutingMode string

	// ManagedHostnameSuffixes lists DNS suffixes (each starting with a dot) for
	// managed tenant hostnames. When SNI matches one of these suffixes, the
	// single-label prefix is resolved as hostname_alias, database_name, or org
	// name. Postgres still honors an explicit startup database, but only when it
	// resolves to the same org as the managed hostname.
	ManagedHostnameSuffixes  []string
	MetadataHostnameSuffixes []string
	MetadataProxyMaxConns    int

	// DucklingBucketSuffix is the env suffix the control plane uses to name a
	// type=s3bucket Duckling's per-org S3 bucket
	// (posthog-duckling-<compact-org>-<suffix>). It MUST equal the
	// crossplane-config chart's envSuffix for this environment so the name the
	// CP writes onto the Duckling CR's spec.dataStore.bucketName is exactly what
	// the composition provisions. Empty ⇒ the CP does not name buckets and the
	// composition derives the name (legacy behavior). See
	// configstore.DucklingBucketName.
	DucklingBucketSuffix string

	// DuckLakeDefaultSpecVersion is the global default DuckLake spec version
	// used for migration checks when an org doesn't specify an override.
	DuckLakeDefaultSpecVersion string
}

type ProcessConfig struct {
	MinWorkers int
	MaxWorkers int
}

// K8sConfig holds Kubernetes worker backend configuration.
type K8sConfig struct {
	WorkerImage             string // Container image for worker pods (required)
	WorkerNamespace         string // K8s namespace (default: auto-detect from service account)
	ControlPlaneID          string // Unique CP identifier for labeling worker pods (default: os.Hostname())
	WorkerPort              int    // gRPC port on worker pods (default: 8816)
	WorkerSecret            string // Base name for per-worker K8s Secrets containing RPC bearer token and TLS material
	WorkerConfigMap         string // ConfigMap name for duckgres.yaml
	ImagePullPolicy         string // Image pull policy for worker pods (e.g., "Never", "IfNotPresent", "Always")
	ServiceAccount          string // ServiceAccount name for worker pods (default: "duckgres-worker")
	WorkerCPURequest        string // CPU request for worker pods (e.g., "500m")
	WorkerMemoryRequest     string // Memory request for worker pods (e.g., "1Gi")
	WorkerNodeSelector      string // JSON map for worker pod nodeSelector (e.g., '{"posthog.com/nodepool":"workers"}')
	WorkerTolerationKey     string // Taint key for worker pod NoSchedule toleration
	WorkerTolerationValue   string // Taint value for worker pod NoSchedule toleration
	WorkerPriorityClassName string // PriorityClass for worker pods, so they preempt overprovision headroom pause pods (empty = none)
	AWSRegion               string // AWS region for STS client

	// Reshard runner pod shape (env-only DUCKGRES_RESHARD_POD_CPU /
	// DUCKGRES_RESHARD_POD_MEMORY; requests=limits, Guaranteed QoS). Empty =
	// built-in defaults (2 CPU / 8Gi). Reshard ops run in dedicated per-op
	// pods so a catalog dump/copy never competes with live traffic for CP
	// resources.
	ReshardPodCPU    string
	ReshardPodMemory string

	// Node-headroom controller holds preemptible low-priority placeholder pods so
	// a worker spawn schedules immediately (preempting a placeholder) rather than
	// waiting on a fresh Karpenter node. Slot count and size are derived
	// dynamically from recent worker spawns (see controlplane/headroom.go) —
	// there is no configured count. Enabled iff PlaceholderPriorityClassName is
	// set; empty = disabled (existing placeholders converge to zero).
	PlaceholderImage             string // Image for placeholder pods (a pause image)
	PlaceholderPriorityClassName string // PriorityClass for placeholder pods — MUST rank below WorkerPriorityClassName. Empty = headroom disabled.

	// Connection-string worker sizing (duckgres.worker_cpu / worker_memory /
	// worker_ttl). All default to the off/empty state, so absent config = the
	// default worker shape. See docs/design/connection-string-worker-profile.md.
	AllowClientWorkerProfile bool          // Master gate: honor duckgres.* startup options at all
	WorkerProfileMinCPU      string        // Clamp floor for a client-supplied cpu (e.g. "1")
	WorkerProfileMaxCPU      string        // Clamp ceiling for a client-supplied cpu (e.g. "16")
	WorkerProfileMinMemory   string        // Clamp floor for a client-supplied memory (e.g. "4Gi")
	WorkerProfileMaxMemory   string        // Clamp ceiling for a client-supplied memory (e.g. "64Gi")
	WorkerMaxTTL             time.Duration // Clamp ceiling for a client-supplied duckgres.worker_ttl (0 = unbounded)

	// WorkerDefaultTTL is the hot-idle TTL applied when a request does not
	// specify duckgres.worker_ttl (and no org default does either) — the
	// "default TTL", pairing with WorkerMaxTTL (the clamp). It governs both
	// no-ttl paths the same way: default-shape workers (reaped by the janitor)
	// and sized-but-no-ttl workers (stamped at profile resolution). Per-request
	// precedence: client GUC > org default > this > built-in (1m,
	// defaultWorkerTTL). Raise it above a tenant's job cadence (e.g. 70m for
	// hourly jobs) so scheduled workloads reuse hot-idle workers instead of
	// cold-spawning every run — at the cost of idle worker nodes.
	WorkerDefaultTTL time.Duration

	// Exploratory small-worker tier (env-only DUCKGRES_EXPLORATORY_*): when
	// enabled, connections without client duckgres.worker_* GUCs first land on
	// a small worker of this shape and escalate to the org's normal profile on
	// the first state-mutating statement or an out-of-memory read. CPU+Memory
	// are both required for the tier to be usable; TTL 0 = built-in 48h.
	ExploratoryTierEnabled  bool
	ExploratoryWorkerCPU    string
	ExploratoryWorkerMemory string
	ExploratoryWorkerTTL    time.Duration
}

// ControlPlane manages the TCP listener and routes connections to Flight SQL workers.
// The control plane owns client connections end-to-end: TLS, authentication,
// PostgreSQL wire protocol, and SQL transpilation all happen here. Workers are
// thin DuckDB execution engines reachable via Arrow Flight SQL over Unix sockets.
type ControlPlane struct {
	cfg             ControlPlaneConfig
	pool            WorkerPool      // non-nil in single-tenant process mode
	sessions        *SessionManager // non-nil in single-tenant process mode
	rebalancer      *MemoryRebalancer
	srv             *server.Server // Minimal server for cancel request routing
	rateLimiter     *server.RateLimiter
	tlsConfig       *tls.Config
	pgListener      net.Listener
	upgrader        *tableflip.Upgrader
	parentPID       int // tableflip parent PID (0 if first generation)
	activeConns     int64
	closed          bool
	closeMu         sync.Mutex
	wg              sync.WaitGroup
	reloading       atomic.Bool            // guards against concurrent upgrade from double SIGUSR1
	upgradeDraining atomic.Bool            // true after upgrade succeeded; SIGTERM should exit immediately
	sessionDraining atomic.Bool            // true once any shutdown path closes session creation
	preReady        sessionLifecycle       // authenticated pgwire handshakes not yet handed to the message loop
	acmeManager     *server.ACMEManager    // ACME manager for Let's Encrypt HTTP-01 (nil when using static certs)
	acmeDNSManager  *server.ACMEDNSManager // ACME manager for DNS-01 (nil when not using DNS challenges)

	// isRemoteBackend is true when workers run as separate K8s pods (remote backend).
	isRemoteBackend bool

	// Multi-tenant fields (non-nil in remote multitenant mode)
	orgRouter      OrgRouterInterface
	configStore    ConfigStoreInterface
	apiServer      *http.Server // API server on :8080 (shut down on graceful exit)
	runtimeTracker *ControlPlaneRuntimeTracker
	janitorLeader  *JanitorLeaderManager

	// computeMeter accumulates per-org compute-usage and flushes it to the
	// durable buffer (remote/k8s backend with billing config only; nil
	// otherwise — every call site is nil-safe). The leader-only drain loop that
	// ships buffered usage to PostHog is wired separately in SetupMultiTenant.
	computeMeter            *computeMeter
	metadataPostgresURL     func(context.Context, string) (string, error)
	metadataPostgresConnect func(context.Context, string) (metadataPostgresConn, error)
	metadataSessions        *metadataProxySessionRegistry
	proxyCancels            sync.Map
}

// ConfigStoreInterface abstracts the config store for the control plane.
// Defined here to avoid circular imports with the configstore package.
type ConfigStoreInterface interface {
	ResolveDatabase(database string) (orgID string)
	DatabaseNameForSNIPrefix(prefix string) string // translates SNI hostname prefix → canonical database_name (alias-aware)
	// ResolveSNIPrefix maps a managed hostname prefix to its org and database.
	// It accepts hostname_alias, database_name, and DNS-safe org names.
	ResolveSNIPrefix(prefix string) (orgID, databaseName string)
	ResolvePostgresConnection(startupDatabase, sniPrefix string, useManagedSNI bool, username, password string) configstore.PostgresConnectionResolution
	// OrgWarehouseStatus reports an org's current warehouse provisioning state so
	// connection-time errors can distinguish "no such org" from "warehouse not
	// ready yet". Returns (state, orgExists). state is "" when the org has no
	// warehouse row (legacy single-tenant orgs); otherwise it is the lifecycle
	// string (pending/provisioning/ready/failed/deleting/deleted).
	OrgWarehouseStatus(orgID string) (state string, orgExists bool)
	// OrgDefaultWorkerProfile returns the org's operator-set default worker
	// profile (config-store columns default_worker_cpu/memory/ttl): cpu and
	// memory as k8s resource-quantity strings, ttl as a Go duration string.
	// Empty strings mean "not set" (including unknown orgs). Raw stored
	// values — validation happens in resolveWorkerProfile.
	OrgDefaultWorkerProfile(orgID string) (cpu, memory, ttl string)
	// OrgUsageTeamID resolves the informational PostHog Team.id for a connection
	// (the connecting user's team, else the org's oldest team; 0 when unknown).
	// A config-snapshot read, no I/O — the same resolver the compute meter uses.
	OrgUsageTeamID(orgID, username string) int64
	// OrgUserSessionQueryAccess re-resolves a user mid-connection from the same
	// in-memory snapshot the connect-time auth check reads. ok=false means the
	// user is missing OR disabled (the per-user kill switch), which is what the
	// tier-escalation re-check needs: a user disabled during the switcher's
	// destroy→create window must not come back on the escalated worker.
	OrgUserSessionQueryAccess(orgID, username string) (policy *configstore.OrgUserQueryAccess, revision string, ok bool)
}

// OrgRouterInterface abstracts the org router for the control plane.
type OrgRouterInterface interface {
	StackForOrg(orgID string) (pool WorkerPool, sessions *SessionManager, rebalancer *MemoryRebalancer, ok bool)
	IsMigratingForOrg(orgID string) bool
	BeginDrain()
	ShutdownAll()
	// ReleaseIdleHotWorkers parks idle (zero-session) Hot workers into hot_idle
	// at drain start so the TTL reaper reclaims them instead of letting them
	// linger for the whole drain wait. Returns the number parked.
	ReleaseIdleHotWorkers() int
}

// RunControlPlane is the entry point for the control plane process.
func RunControlPlane(cfg ControlPlaneConfig) {
	// Apply defaults
	if cfg.SocketDir == "" {
		cfg.SocketDir = "/var/run/duckgres"
	}
	if cfg.HealthCheckInterval == 0 {
		cfg.HealthCheckInterval = 2 * time.Second
	}
	if cfg.WorkerQueueTimeout == 0 {
		cfg.WorkerQueueTimeout = 60 * time.Second
	}
	if cfg.WorkerIdleTimeout == 0 {
		cfg.WorkerIdleTimeout = 5 * time.Minute
	}
	if cfg.SessionInitTimeout == 0 {
		cfg.SessionInitTimeout = server.DefaultSessionInitTimeout
	}
	if cfg.HandoverDrainTimeout == 0 {
		// Remote mode: no internal drain timeout. The CP waits for active
		// sessions to finish for as long as it takes; k8s
		// terminationGracePeriodSeconds is the only hard wall. The
		// previous 15m default cut off in-flight customer queries that
		// just happened to be running at the wall (see the worker-40761
		// incident) — moving the wall doesn't fix that race, removing it
		// does. Process mode keeps 24h since there's no k8s safety net.
		if cfg.WorkerBackend == "remote" {
			cfg.HandoverDrainTimeout = 0
		} else {
			cfg.HandoverDrainTimeout = 24 * time.Hour
		}
	}

	// Enforce secure defaults for control-plane mode.
	if err := validateControlPlaneSecurity(cfg); err != nil {
		slog.Error("Invalid control-plane security configuration.", "error", err)
		os.Exit(1)
	}
	if err := validateWorkerBackendConfig(cfg); err != nil {
		slog.Error("Invalid worker backend configuration.", "error", err)
		os.Exit(1)
	}

	isK8s := cfg.WorkerBackend == "remote"

	// --- tableflip upgrader for zero-downtime restarts ---
	// tableflip handles process spawning, listener FD inheritance, and the
	// parent/child ready/exit lifecycle. This replaces the bespoke handover
	// protocol (SCM_RIGHTS, JSON messages, handover socket).
	upg, err := tableflip.New(tableflip.Options{
		UpgradeTimeout: 30 * time.Second,
		// tableflip binds the client-facing PG listener, so the socket options
		// have to come from here. Without this the listener is an IPPROTO_MPTCP
		// socket on any node whose kernel has MPTCP enabled; see
		// internal/netlisten for why that is not wanted (CVE-2026-98432). This
		// applies when tableflip binds a fresh socket: a listener inherited from
		// the parent process keeps the protocol it was created with.
		ListenConfig: netlisten.Config(),
	})
	if err != nil {
		slog.Error("Failed to create tableflip upgrader.", "error", err)
		os.Exit(1)
	}

	if !isK8s {
		// Create socket directory.
		if err := os.MkdirAll(cfg.SocketDir, 0755); err != nil {
			slog.Error("Failed to create socket directory.", "error", err)
			os.Exit(1)
		}
	}

	// Configure TLS: ACME DNS-01, ACME HTTP-01, or static certificate files
	var tlsCfg *tls.Config
	var acmeMgr *server.ACMEManager
	var acmeDNSMgr *server.ACMEDNSManager
	if cfg.ACMEDomain != "" && cfg.ACMEDNSProvider != "" {
		mgr, err := server.NewACMEDNSManager(cfg.ACMEDomain, cfg.ACMEEmail, cfg.ACMEDNSZoneID, cfg.ACMECacheDir)
		if err != nil {
			slog.Error("Failed to start ACME DNS manager.", "error", err)
			os.Exit(1)
		}
		acmeDNSMgr = mgr
		tlsCfg = mgr.TLSConfig()
	} else if cfg.ACMEDomain != "" {
		mgr, err := server.NewACMEManager(cfg.ACMEDomain, cfg.ACMEEmail, cfg.ACMECacheDir, ":80")
		if err != nil {
			slog.Error("Failed to start ACME manager.", "error", err)
			os.Exit(1)
		}
		acmeMgr = mgr
		tlsCfg = mgr.TLSConfig()
	} else {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertFile, cfg.TLSKeyFile)
		if err != nil {
			slog.Error("Failed to load TLS certificates.", "error", err)
			os.Exit(1)
		}
		tlsCfg = &tls.Config{
			Certificates: []tls.Certificate{cert},
		}
	}

	// Inherit or bind the PG TCP listener. tableflip returns the inherited
	// listener from the parent process on upgrade, or creates a fresh one.
	pgAddr := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)
	pgLn, err := upg.Listen("tcp", pgAddr)
	if err != nil {
		slog.Error("Failed to listen.", "addr", pgAddr, "error", err)
		os.Exit(1)
	}

	// Save the tableflip parent PID before it potentially exits and we get
	// reparented to init. We need this to kill a stuck parent during future
	// upgrades (tableflip requires the parent to exit before the child can
	// do its own upgrade).
	var parentPID int
	if upg.HasParent() {
		parentPID = os.Getppid()
		slog.Info("Upgrade complete, inherited PG listener.", "addr", pgLn.Addr().String())
	}

	if !isK8s {
		// Verify socket directory is writable. On upgrade, the directory
		// may have gone read-only (EROFS under systemd ProtectSystem=strict);
		// PreBindSockets is non-fatal in that case, and workers will use the
		// /tmp fallback via effectiveSocketDir.
		if !upg.HasParent() {
			if err := checkSocketDirWritable(cfg.SocketDir); err != nil {
				slog.Error("Socket directory is not writable. Control plane will not be able to create worker sockets.", "dir", cfg.SocketDir, "error", err)
				os.Exit(1)
			}
		}
	}

	// Use default rate limit config if not specified
	if cfg.RateLimit.MaxFailedAttempts == 0 {
		cfg.RateLimit = server.DefaultRateLimitConfig()
	}

	// Initialize memory rebalancer. Every session gets the full memory budget
	// (75% of system RAM by default). DuckDB spills to disk/swap if needed.
	memBudget := server.ParseMemoryBytes(cfg.MemoryBudget)

	// Use a temporary rebalancer to auto-detect the budget and derive
	// process-mode default max_workers if not explicitly set. The K8s
	// backend does NOT derive max_workers from this budget — worker pods
	// run on separate nodes, so the CP's RAM tells us nothing about how
	// many worker pods the cluster can host. For K8s mode, MaxWorkers=0
	// means "unbounded" and the cluster's NodePool/autoscaler is the
	// natural ceiling.
	tempRebalancer := NewMemoryRebalancer(memBudget, 0, nil, false)
	memBudget = tempRebalancer.memoryBudget // capture auto-detected value

	processMaxWorkers := cfg.Process.MaxWorkers
	if processMaxWorkers == 0 {
		processMaxWorkers = tempRebalancer.DefaultMaxWorkers()
	}

	rebalancer := NewMemoryRebalancer(memBudget, 0, nil, cfg.MemoryRebalance)

	if !isK8s && cfg.Process.MaxWorkers == 0 {
		slog.Info("Derived process.max_workers from memory budget.",
			"process_max_workers", processMaxWorkers,
			"memory_budget", formatBytes(memBudget))
	}
	if isK8s {
		// K8s worker pools have no global/cluster cap. Per-org caps
		// (Org.MaxWorkers, 0 = unbounded) plus the cluster autoscaler
		// (e.g. Karpenter) are the only ceilings.
		slog.Info("K8s worker pool has no global cap; per-org Org.MaxWorkers (0=unbounded) + cluster autoscaler are the ceilings.")
	}

	processMinWorkers := cfg.Process.MinWorkers
	if processMinWorkers > processMaxWorkers {
		slog.Warn("process.min_workers exceeds process.max_workers; capping to process.max_workers.",
			"process_min_workers", processMinWorkers,
			"process_max_workers", processMaxWorkers)
		processMinWorkers = processMaxWorkers
	}

	// In remote (multitenant) mode the global DuckLake.MetadataStore is empty
	// because metadata stores are per-org (loaded from configstore), but every
	// worker is DuckLake-backed. Force the transpiler into DuckLake mode so
	// DDL stripping (e.g. ALTER TABLE ADD PRIMARY KEY → no-op) and the other
	// DuckLake-aware transforms still run.
	if cfg.WorkerBackend == "remote" {
		cfg.AlwaysDuckLake = true
		// Keep tenant SQL from clearing or replacing the worker's http_proxy.
		cfg.BlockClientHTTPProxyChanges = true
	}

	// Default the connection idle timeout to a short value: in control-plane
	// mode an idle client connection pins a worker (a scarce k8s pod / local
	// process), so a connection idle this long is closed and its worker released
	// to hot-idle. InitMinimalServer does NOT run server.New's defaulting, so set
	// it here. --idle-timeout overrides (negative disables). Standalone keeps the
	// 24h default applied in server.New.
	cfg.IdleTimeout = server.NormalizeIdleTimeout(cfg.IdleTimeout, server.DefaultControlPlaneIdleTimeout)
	slog.Info("Control-plane connection idle timeout.", "timeout", cfg.IdleTimeout)

	// Create a minimal server for cancel request routing
	srv := &server.Server{}
	server.InitMinimalServer(srv, cfg.Config, nil)

	// Initialize query logger (non-fatal on error)
	if sink, err := server.NewQueryLogSink(cfg.Config); err != nil {
		slog.Warn("Failed to initialize query log, continuing without it.", "error", err)
	} else if sink != nil {
		server.SetQueryLogSink(srv, sink)
	}

	cp := &ControlPlane{
		cfg:             cfg,
		srv:             srv,
		rateLimiter:     server.NewRateLimiter(cfg.RateLimit),
		tlsConfig:       tlsCfg,
		pgListener:      pgLn,
		upgrader:        upg,
		parentPID:       parentPID,
		acmeManager:     acmeMgr,
		acmeDNSManager:  acmeDNSMgr,
		isRemoteBackend: cfg.WorkerBackend == "remote",
	}

	// Multi-tenant mode: config store + per-org pools (K8s remote backend only)
	if cfg.WorkerBackend == "remote" {
		store, adapter, apiServer, runtimeTracker, janitorLeader, meter, err := SetupMultiTenant(cfg, srv, memBudget, cp.healthReady)
		if err != nil {
			slog.Error("Failed to set up multi-tenant config store.", "error", err)
			os.Exit(1)
		}
		cp.configStore = store
		cp.orgRouter = adapter
		if resolver, ok := adapter.(interface {
			MetadataPostgresURL(context.Context, string) (string, error)
			MetadataProxySessions() *metadataProxySessionRegistry
		}); ok {
			cp.metadataPostgresURL = resolver.MetadataPostgresURL
			cp.metadataSessions = resolver.MetadataProxySessions()
		}
		cp.apiServer = apiServer
		cp.runtimeTracker = runtimeTracker
		cp.janitorLeader = janitorLeader
		cp.computeMeter = meter
		cp.cfg = cfg
		_ = store // keep linter happy
		if cp.runtimeTracker != nil {
			if err := cp.runtimeTracker.Start(context.Background()); err != nil {
				slog.Error("Failed to start control-plane runtime tracker.", "error", err)
				os.Exit(1)
			}
		}
		if cp.janitorLeader != nil {
			if err := cp.janitorLeader.Start(context.Background()); err != nil {
				slog.Error("Failed to start janitor leader election.", "error", err)
				os.Exit(1)
			}
		}
	} else {
		// Single-tenant mode: one shared process pool + session manager
		procPool := NewFlightWorkerPool(cfg.SocketDir, cfg.ConfigPath, processMinWorkers, processMaxWorkers)
		procPool.idleTimeout = cfg.WorkerIdleTimeout
		procPool.retireOnSessionEnd = cfg.RetireOnSessionEnd

		// Pre-bind worker sockets. On upgrade with EROFS, this may fail —
		// that's OK, workers will fall back to effectiveSocketDir (/tmp).
		if processMaxWorkers > 0 {
			if err := procPool.PreBindSockets(processMaxWorkers); err != nil {
				if upg.HasParent() {
					slog.Warn("Failed to pre-bind worker sockets (will use dynamic sockets).", "error", err)
				} else {
					slog.Error("Failed to pre-bind worker sockets.", "error", err)
					os.Exit(1)
				}
			}
		}
		// Check if DuckLake migration is needed (fast PG version query, <1s).
		// If so, set the migrate flag immediately so workers use AUTOMATIC_MIGRATION
		// TRUE and skip their own slow backup+check. The backup runs asynchronously
		// as a safety net — it must not block startup or systemd will kill us
		// (TimeoutStartSec=180 is shorter than the backup of large metadata stores).
		if cfg.DuckLake.MetadataStore != "" {
			targetVersion := cfg.DuckLakeDefaultSpecVersion
			if targetVersion == "" {
				targetVersion = ducklake.DefaultSpecVersion
			}
			if needed, ver, err := ducklake.CheckMigrationVersion(cfg.DuckLake, targetVersion); err != nil {
				slog.Warn("DuckLake migration version check failed, workers will check independently.", "error", err)
			} else if needed {
				slog.Info("DuckLake migration needed, workers will use AUTOMATIC_MIGRATION.", "from", ver, "to", targetVersion)
				procPool.ducklakeMigrate = true
				// Run backup asynchronously — it's a safety net, not a gate.
				go func() {
					if err := ducklake.BackupMetadata(cfg.DuckLake, cfg.DataDir); err != nil {
						slog.Warn("DuckLake metadata backup failed (migration will still proceed).", "error", err)
					} else {
						slog.Info("DuckLake metadata backup completed.")
					}
				}()
			}
		}

		pool := WorkerPool(procPool)

		sessions := NewSessionManager(pool, rebalancer)

		// Wire the circular dependency: rebalancer needs sessions to iterate,
		// sessions needs rebalancer to trigger rebalance on create/destroy.
		rebalancer.SetSessionLister(sessions)

		cp.pool = pool
		cp.sessions = sessions
		cp.rebalancer = rebalancer

		// Wire progress lookup so pg_stat_activity can show query progress.
		server.SetProgressFn(srv, func(pid int32) (pct float64, rows, totalRows uint64, stalled bool) {
			sp := sessions.GetProgress(pid)
			if sp == nil {
				return -1, 0, 0, false
			}
			return sp.Percentage, sp.Rows, sp.TotalRows, sp.Stalled
		})

		warmTarget := processMinWorkers
		if warmTarget > 0 {
			if err := pool.SpawnMinWorkers(warmTarget); err != nil {
				slog.Error("Failed to spawn min workers.", "error", err)
				os.Exit(1)
			}
		}

		// Start health check loop with crash notification and progress caching.
		onCrash := func(workerID int) {
			sessions.OnWorkerCrash(workerID, func(pid int32) {
				slog.Warn("Session orphaned by worker crash.", "pid", pid, "worker", workerID)
			})
		}
		onProgress := func(workerID int, progress map[string]*SessionProgress) {
			sessions.UpdateProgress(workerID, progress)
		}
		go pool.HealthCheckLoop(makeShutdownCtx(), cfg.HealthCheckInterval, onCrash, onProgress)
	}

	// Handle SIGUSR1 for graceful upgrade (process mode only)
	if !isK8s {
		go func() {
			sig := make(chan os.Signal, 1)
			signal.Notify(sig, syscall.SIGUSR1)
			for range sig {
				cp.handleUpgrade()
			}
		}()
	}

	// Handle SIGTERM/SIGINT for shutdown
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
		s := <-sig
		if cp.upgradeDraining.Load() {
			slog.Info("Received shutdown signal during upgrade drain, exiting immediately.", "signal", s)
			cp.pool.ShutdownAll()
			cliboot.FlushLogging()
			os.Exit(0)
		}
		slog.Info("Received shutdown signal.", "signal", s)
		// Close local admission before publishing the durable draining state.
		// MarkDraining performs a database write and may block; no connection
		// creation may remain live behind that write.
		cp.stopAcceptingPGConnections()
		cp.beginSessionDrain()
		if cp.runtimeTracker != nil {
			if err := cp.runtimeTracker.MarkDraining(); err != nil {
				slog.Warn("Failed to mark control plane draining.", "error", err)
			}
		}
		if cp.janitorLeader != nil {
			cp.janitorLeader.Stop()
		}
		if isK8s {
			cp.drainAndShutdown(cp.cfg.HandoverDrainTimeout)
		} else {
			cp.shutdown()
		}
		cliboot.FlushLogging()
		os.Exit(0)
	}()

	// Signal readiness to tableflip (completes the upgrade handshake with the
	// parent process, if any) and to systemd.
	if upg.HasParent() {
		// We're the new process after an upgrade. Tell systemd our PID before
		// signaling Ready to the parent — the parent may exit shortly after.
		if err := sdNotify(fmt.Sprintf("MAINPID=%d\nREADY=1", os.Getpid())); err != nil {
			slog.Warn("sd_notify MAINPID+READY failed.", "error", err)
		}
	} else {
		if err := sdNotify("READY=1"); err != nil {
			slog.Warn("sd_notify READY failed.", "error", err)
		}
	}
	if err := upg.Ready(); err != nil {
		slog.Error("Failed to signal readiness.", "error", err)
		os.Exit(1)
	}

	slog.Info("Control plane listening.",
		"pg_addr", cp.pgListener.Addr().String(),
		"worker_backend", cfg.WorkerBackend,
		"process_min_workers", processMinWorkers,
		"process_max_workers", processMaxWorkers,
		"worker_queue_timeout", cfg.WorkerQueueTimeout,
		"session_init_timeout", cfg.SessionInitTimeout,
		"memory_budget", formatBytes(rebalancer.memoryBudget),
		"memory_rebalance", cfg.MemoryRebalance)

	// Accept loop in background
	go cp.acceptLoop()

	// Block until a successful upgrade causes tableflip to signal exit.
	// SIGTERM/SIGINT are handled above and call os.Exit directly.
	<-upg.Exit()

	// A successful upgrade completed — drain in-flight connections and exit.
	cp.drainAfterUpgrade()
}

func makeShutdownCtx() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		cancel()
	}()
	return ctx
}

func (cp *ControlPlane) acceptLoop() {
	for {
		conn, err := cp.pgListener.Accept()
		if err != nil {
			cp.closeMu.Lock()
			closed := cp.closed
			cp.closeMu.Unlock()
			if closed {
				// Block here instead of returning. Returning would cause
				// RunControlPlane() → main() to exit, killing all in-flight
				// connection goroutines before the drain completes.
				// The upgrade drain or shutdown handler will call os.Exit(0)
				// after draining connections.
				select {}
			}
			slog.Error("Accept error.", "error", err)
			continue
		}

		netkeepalive.TuneAcceptedConn(conn)

		cp.wg.Add(1)
		go func() {
			defer cp.wg.Done()
			cp.handleConnection(conn)
		}()
	}
}

func createSessionWithRegisteredCancel(
	parent context.Context,
	srv *server.Server,
	timeout time.Duration,
	key server.BackendKey,
	createFn func(context.Context) (int32, *flightclient.FlightExecutor, error),
) (int32, *flightclient.FlightExecutor, error) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	srv.RegisterQuery(key, cancel)
	defer srv.UnregisterQuery(key)

	pid, executor, err := createFn(ctx)
	if err == nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	return pid, executor, err
}

func sessionCreationErrorResponse(err error) (code string, message string) {
	var capacityErr *WorkerCapacityExhaustedError
	var rejection *configstore.OrgConnectionAdmissionRejectedError
	switch {
	case errors.As(err, &capacityErr):
		return "53300", capacityMissPolicyForReason(capacityErr.missReason()).sqlMessage(capacityErr.RetryAfter)
	case errors.As(err, &rejection):
		scope := "organization"
		if rejection.Reason == configstore.OrgConnectionAdmissionRejectedUserVCPU {
			scope = "user"
		}
		return "53400", fmt.Sprintf("requested worker requires %d vCPUs, exceeding the %s limit of %d vCPUs; request a smaller worker or raise the limit", rejection.RequestedVCPUs, scope, rejection.MaximumVCPUs)
	case errors.Is(err, ErrSessionManagerDraining):
		return "57P03", "control plane is draining, retry shortly"
	case errors.Is(err, context.Canceled):
		return "57014", "canceling authentication due to user request"
	case errors.Is(err, context.DeadlineExceeded):
		return "53300", "timed out waiting for an available worker"
	case errors.Is(err, ErrTooManyConnections):
		return "53300", "too many connections"
	default:
		return "58000", fmt.Sprintf("failed to create session: %v", err)
	}
}

// SNI routing modes (values for ControlPlaneConfig.SNIRoutingMode).
const (
	SNIRoutingOff         = "off"         // ignore SNI entirely; identity can no longer be resolved
	SNIRoutingPassthrough = "passthrough" // require managed SNI but warn on legacy hostnames
	SNIRoutingEnforce     = "enforce"     // default: require a managed SNI hostname that resolves to an org
)

type postgresSNIResolution struct {
	sniPrefix     string
	isManaged     bool
	useManagedSNI bool
}

func (cp *ControlPlane) resolvePostgresSNI(mode, sni string) postgresSNIResolution {
	sniPrefix, isManaged := cp.extractOrgFromSNI(sni)
	return postgresSNIResolution{
		sniPrefix:     sniPrefix,
		isManaged:     isManaged,
		useManagedSNI: postgresSNIRoutingModeEnabled(mode) && isManaged,
	}
}

func postgresSNIRoutingModeEnabled(mode string) bool {
	return mode == SNIRoutingPassthrough || mode == SNIRoutingEnforce
}

// managedHostnameHint formats the configured ManagedHostnameSuffixes into a
// "<org-id>.dw.<env>.postwh.com" string suitable for user-facing error
// messages and migration warnings. The leading dot of each suffix is
// preserved so the result is a syntactically valid hostname template.
//
// Examples:
//   - [".dw.dev.postwh.com"]                       → "<org-id>.dw.dev.postwh.com"
//   - [".dw.us.postwh.com", ".dw.eu.postwh.com"]   → "<org-id>.dw.us.postwh.com or <org-id>.dw.eu.postwh.com"
//   - []                                           → "<org-id>.<managed-suffix>" (generic, indicates misconfig)
func (cp *ControlPlane) managedHostnameHint() string {
	suffixes := cp.cfg.ManagedHostnameSuffixes
	if len(suffixes) == 0 {
		return "<org-id>.<managed-suffix>"
	}
	parts := make([]string, len(suffixes))
	for i, s := range suffixes {
		parts[i] = "<org-id>" + s
	}
	return strings.Join(parts, " or ")
}

// authHandshakeReadTimeout bounds the wait for the startup packet and the
// password once TLS is established. A variable so tests can shorten it.
var authHandshakeReadTimeout = server.AuthHandshakeReadTimeout

func (cp *ControlPlane) handleConnection(conn net.Conn) {
	remoteAddr := conn.RemoteAddr()
	// Connection-scoped logger: grows identity attrs as they resolve
	// (remote_addr -> user -> org -> worker), so every line in the request
	// lifecycle is filterable without joining log streams.
	clog := slog.With("remote_addr", remoteAddr)
	clog.Info("Connection accepted.")
	server.IncrementOpenConnections()
	defer server.DecrementOpenConnections()

	// Defense-in-depth: a panic in the pre-auth parsing path (e.g. a malformed
	// startup packet) must degrade to a single dropped connection, never crash
	// the shared multitenant control-plane process. Mirrors the standalone
	// server's connection-handler recover. Won't catch C++ fatal signals.
	defer func() {
		if r := recover(); r != nil {
			clog.Error("Recovered from panic in control-plane connection handler.", "panic", r)
			_ = conn.Close()
		}
	}()

	releaseRateLimit, msg := server.BeginRateLimitedAuthAttempt(cp.rateLimiter, remoteAddr)
	if msg != "" {
		clog.Warn("Connection rejected.", "reason", msg)
		_ = conn.Close()
		return
	}
	defer releaseRateLimit()

	// Set a startup read timeout to prevent goroutine leaks from clients
	// that connect but never send data (e.g., load balancer TCP health checks).
	if err := conn.SetReadDeadline(time.Now().Add(30 * time.Second)); err != nil {
		clog.Error("Failed to set startup deadline.", "error", err)
		_ = conn.Close()
		return
	}

	// Read startup message to determine SSL vs cancel.
	// readStartupFromRaw handles GSSENC probes by replying 'N' and continuing.
	params, err := readStartupFromRaw(conn)
	if err != nil {
		if err == io.EOF || errors.Is(err, io.EOF) {
			clog.Debug("Client closed connection before sending startup message.")
		} else {
			clog.Error("Failed to read startup.", "error", err)
		}
		_ = conn.Close()
		return
	}

	// Handle cancel request
	if params.cancelRequest {
		key := server.BackendKey{Pid: params.cancelPid, SecretKey: params.cancelSecretKey}
		if !cp.forwardMetadataCancel(key) {
			cp.srv.CancelQuery(key)
		}
		_ = conn.Close()
		return
	}

	// Clear the startup read deadline before proceeding to TLS (which sets its own).
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		clog.Error("Failed to clear startup deadline.", "error", err)
		_ = conn.Close()
		return
	}

	// Require SSL
	if !params.sslRequest {
		if params.startupMessage {
			// Client sent a v3.0 startup without negotiating SSL (e.g. sslmode=disable).
			// Send a PostgreSQL error so the client sees a clear message.
			_ = server.WriteErrorResponse(conn, "FATAL", "28000", "SSL/TLS connection required. Connect with sslmode=require or higher.")
		}
		clog.Warn("Connection rejected: SSL required.")
		_ = conn.Close()
		return
	}

	// Send 'S' to indicate SSL support
	if _, err := conn.Write([]byte("S")); err != nil {
		clog.Error("Failed to send SSL response.", "error", err)
		_ = conn.Close()
		return
	}

	atomic.AddInt64(&cp.activeConns, 1)
	defer atomic.AddInt64(&cp.activeConns, -1)

	// TLS handshake
	tlsConn := tls.Server(conn, cp.tlsConfig)
	if err := tlsConn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		clog.Error("Failed to set TLS deadline.", "error", err)
		_ = conn.Close()
		return
	}
	if err := tlsConn.Handshake(); err != nil {
		clog.Error("TLS handshake failed.", "error", err)
		_ = tlsConn.Close()
		return
	}
	clog.Info("TLS connection established.")
	defer func() { _ = tlsConn.Close() }()

	if err := tlsConn.SetDeadline(time.Time{}); err != nil {
		clog.Error("Failed to clear TLS deadline.", "error", err)
		return
	}
	// The startup packet and password must arrive within the startup bound.
	// Cleared as soon as the credentials are read, before the metadata proxy
	// or worker acquisition (which have their own timeouts).
	if err := tlsConn.SetReadDeadline(time.Now().Add(authHandshakeReadTimeout())); err != nil {
		clog.Error("Failed to set startup deadline.", "error", err)
		return
	}

	reader := bufio.NewReader(tlsConn)
	writer := bufio.NewWriter(tlsConn)

	// Read startup message (user/database)
	startup, err := server.ReadStartupMessage(reader)
	if err != nil {
		clog.Error("Failed to read startup message.", "error", err)
		return
	}

	startupParams := startup.Params
	username := startupParams["user"]
	database := startupParams["database"]
	applicationName := startupParams["application_name"]
	clog = clog.With("user", username)

	// Honor a client-supplied connect-time search_path from the startup
	// `options` parameter (libpq `options=-c search_path=...`, PGOPTIONS, or
	// pgjdbc `currentSchema`), so a session can pick its default catalog at
	// connect (e.g. ducklake.main). Sanitized here at the trust boundary;
	// empty/invalid falls back to the worker's default search_path.
	startupOptions := server.ParseStartupOptions(startupParams["options"])
	var clientSearchPath string
	if raw := startupOptions["search_path"]; raw != "" {
		if sp, ok := server.SanitizeSearchPath(raw); ok {
			clientSearchPath = sp
		} else {
			clog.Warn("Ignoring unsafe client search_path option.", "search_path", raw)
		}
	}

	if username == "" {
		server.RecordFailedAuthAttempt(cp.rateLimiter, remoteAddr)
		_ = server.WriteErrorResponse(writer, "FATAL", "28000", "no user specified")
		_ = writer.Flush()
		return
	}

	// Request password
	if err := server.WriteAuthCleartextPassword(writer); err != nil {
		clog.Error("Failed to request password.", "error", err)
		return
	}
	if err := writer.Flush(); err != nil {
		clog.Error("Failed to flush writer.", "error", err)
		return
	}

	// Read password response (type checked before the body is read; length
	// capped by the password-message limit)
	body, err := server.ReadPasswordMessage(reader)
	if err != nil {
		if code, msg, ok := server.PasswordReadFailure(err); ok {
			server.RecordFailedAuthAttempt(cp.rateLimiter, remoteAddr)
			_ = server.WriteErrorResponse(writer, "FATAL", code, msg)
			_ = writer.Flush()
			return
		}
		clog.Error("Failed to read password message.", "error", err)
		return
	}
	if err := tlsConn.SetReadDeadline(time.Time{}); err != nil {
		clog.Error("Failed to clear startup deadline.", "error", err)
		return
	}

	password := string(bytes.TrimRight(body, "\x00"))

	if cp.tryMetadataProxy(context.Background(), tlsConn, reader, writer,
		tlsConn.ConnectionState().ServerName, username, database, password) {
		return
	}

	// Authenticate.
	// In multi-tenant mode the org is resolved solely from the managed hostname
	// (SNI); the user is authenticated within that org. The startup `database`
	// param no longer identifies the org — it selects which attached catalog
	// (ducklake) the session defaults to, optionally under the org's own Trino
	// catalog name as a logical alias.
	var (
		orgID            string
		passthroughUser  bool
		requestedCatalog string // "" | "ducklake" (validated below)
		// logicalCatalog is the client-visible name for that same catalog when
		// the connection selected its org's Trino catalog name; "" otherwise.
		logicalCatalog    string
		queryAccessPolicy *server.QueryAccessPolicy
	)
	if cp.configStore != nil {
		sni := tlsConn.ConnectionState().ServerName
		sniResolution := cp.resolvePostgresSNI(cp.cfg.SNIRoutingMode, sni)
		if cp.cfg.SNIRoutingMode != SNIRoutingEnforce && cp.cfg.SNIRoutingMode != SNIRoutingPassthrough {
			// Identity now comes solely from the managed hostname. The legacy
			// database→org routing is gone, so an org cannot be resolved without
			// SNI routing enabled. Warn loudly — this is a misconfiguration.
			clog.Warn("Postgres connection: SNI routing disabled but identity now requires a managed hostname; set sni_routing_mode=enforce.",
				"mode", cp.cfg.SNIRoutingMode, "application_name", applicationName)
		}
		if !sniResolution.isManaged {
			hint := cp.managedHostnameHint()
			clog.Warn("Postgres connection rejected: SNI does not match a managed hostname.",
				"sni", sni, "expected", hint, "application_name", applicationName)
			_ = server.WriteErrorResponse(writer, "FATAL", "08006",
				fmt.Sprintf("this server requires connecting via %s", hint))
			_ = writer.Flush()
			return
		}

		resolution := cp.configStore.ResolvePostgresConnection(database, sniResolution.sniPrefix, sniResolution.useManagedSNI, username, password)
		if resolution.SNIResolved {
			observeSNIRoutingResolution("postgres", resolution.SNIAliasUsed)
		}
		if !resolution.SNIResolved {
			clog.Warn("Postgres connection rejected: managed hostname does not resolve to a known organization.",
				"sni", sni, "sni_prefix", sniResolution.sniPrefix, "application_name", applicationName)
			_ = server.WriteErrorResponse(writer, "FATAL", "08006",
				fmt.Sprintf("this server requires connecting via %s", cp.managedHostnameHint()))
			_ = writer.Flush()
			return
		}
		if !resolution.CatalogValid {
			// The startup `database` is now a catalog selector: "ducklake",
			// empty, or this org's own Trino catalog name. No org lookup — an
			// unrecognized name (a sibling tenant's catalog included) is refused
			// here, never routed.
			clog.Warn("Postgres connection rejected: requested database is not a selectable catalog.",
				"database", database, "org", resolution.OrgID)
			_ = server.WriteErrorResponse(writer, "FATAL", "3D000",
				fmt.Sprintf("database %q does not exist (connect with \"ducklake\")", database))
			_ = writer.Flush()
			return
		}
		if !resolution.Valid {
			clog.Warn("Authentication failed.", "org", resolution.OrgID, "database", database)
			banned := server.RecordFailedAuthAttempt(cp.rateLimiter, remoteAddr)
			if banned {
				clog.Warn("IP banned after too many failed auth attempts.")
			}
			_ = server.WriteErrorResponse(writer, "FATAL", "28P01", "password authentication failed")
			_ = writer.Flush()
			return
		}
		if resolution.Disabled {
			// Per-user kill switch: credentials are correct but the account is
			// administratively disabled. Distinct from a bad password (28P01) so
			// the user gets an actionable message; only reachable with valid creds,
			// so it never leaks account existence to a password-guessing attacker.
			clog.Warn("Postgres connection rejected: user is disabled.", "org", resolution.OrgID, "user", username)
			_ = server.WriteErrorResponse(writer, "FATAL", "28000", disabledUserMessage)
			_ = writer.Flush()
			return
		}
		orgID = resolution.OrgID
		clog = clog.With("org", orgID)
		passthroughUser = resolution.Passthrough
		requestedCatalog = resolution.EffectiveCatalog
		logicalCatalog = resolution.LogicalCatalog
		if resolution.QueryAccess != nil {
			queryAccessPolicy = &server.QueryAccessPolicy{
				ReadOnly:         resolution.QueryAccess.ReadOnly,
				AllowedSchemas:   resolution.QueryAccess.AllowedSchemas,
				AllowedRelations: resolution.QueryAccess.AllowedRelations,
			}
		}
		// `database` is finalized post-session to the real catalog the session
		// defaults to (once worker attachment is known), so logs and the
		// current_database() macro surface the actual catalog.
	} else {
		// Single-tenant: static users map
		if !server.ValidateUserPassword(cp.cfg.Users, username, password) {
			clog.Warn("Authentication failed.")
			banned := server.RecordFailedAuthAttempt(cp.rateLimiter, remoteAddr)
			if banned {
				clog.Warn("IP banned after too many failed auth attempts.")
			}
			_ = server.WriteErrorResponse(writer, "FATAL", "28P01", "password authentication failed")
			_ = writer.Flush()
			return
		}
	}
	clientSearchPath = authorizedClientSearchPath(clientSearchPath, queryAccessPolicy)

	// Send auth OK
	if err := server.WriteAuthOK(writer); err != nil {
		clog.Error("Failed to send auth OK.", "error", err)
		return
	}

	server.RecordSuccessfulAuthAttempt(cp.rateLimiter, remoteAddr)
	clog.Info("User authenticated.")
	sessionStart := observe.BeginSessionStart(orgID, "postgres")
	defer sessionStart.Finish("error", observe.SessionStartReasonUnknown)

	// Validate a client-requested idle timeout before acquiring a worker so a
	// rejected request cannot consume worker or admission capacity.
	var clientIdleTimeout time.Duration
	if raw, ok := startupOptions[server.ClientIdleTimeoutGUCName]; ok {
		var err error
		clientIdleTimeout, err = server.ValidateClientIdleTimeoutOption(raw, cp.cfg.ClientIdleTimeoutMax)
		if err != nil {
			sessionStart.Finish("error", observe.SessionStartReasonClient)
			clog.Warn("Rejected client idle-timeout request.", "error", err)
			_ = server.WriteErrorResponse(writer, "FATAL", "22023", err.Error())
			_ = writer.Flush()
			return
		}
	}

	// Resolve the requested worker shape from the connection-string startup
	// options (duckgres.worker_cpu / worker_memory / worker_ttl), layered on
	// top of the org's operator-set default profile (multi-tenant only).
	// nil => the default exclusive profile. Client sizing is gated off by
	// default; org defaults apply regardless of that gate (they are operator
	// config, not client input). A rejected client profile fails the connect.
	var orgProfileDefaults orgWorkerProfileDefaults
	if cp.configStore != nil && orgID != "" {
		c, m, t := cp.configStore.OrgDefaultWorkerProfile(orgID)
		orgProfileDefaults = orgWorkerProfileDefaults{CPU: c, Memory: m, TTL: t}
	}
	workerProfile, profileWarns, orgProfileApplied, profileErr := cp.resolveWorkerProfile(startupOptions, orgProfileDefaults)
	if profileErr != nil {
		sessionStart.Finish("error", observe.SessionStartReasonClient)
		clog.Warn("Rejected worker profile.", "error", profileErr)
		_ = server.WriteErrorResponse(writer, "FATAL", "22023", profileErr.Error())
		_ = writer.Flush()
		return
	}

	for _, w := range profileWarns {
		clog.Warn("Adjusted worker profile.", "detail", w)
	}
	// Exploratory tier: a connection that did not ask for a specific worker
	// shape starts on the small exploratory worker and escalates on demand
	// (first state-mutating statement, an OOM, or a heuristic — see
	// server/conn_tier.go). workerProfile — the org default, else the pool
	// default — stays the ESCALATION TARGET, so escalating lands exactly where
	// the connection would have started without the tier.
	//
	// Remote backend only: the process backend and standalone have no per-org
	// worker pods to size, and exploratoryWorkerProfile returns nil whenever
	// the tier is off or half-configured, which degrades to today's behavior.
	explProfile, explWarns := exploratoryWorkerProfile(cp.cfg.K8s)
	for _, w := range explWarns {
		clog.Warn("Exploratory tier config problem.", "detail", w)
	}
	useExploratory := cp.useExploratoryTier(explProfile, passthroughUser, startupOptions)
	initialProfile := workerProfile
	// Log the shape the connection actually STARTS on, once, so support never
	// sees two adjacent lines disagreeing about it. On the exploratory tier the
	// org default is only the escalation target, so it is not "applied" yet.
	if useExploratory {
		initialProfile = explProfile
		clog.Info("Connection starting on exploratory worker profile.",
			"cpu", explProfile.CPU, "memory", explProfile.Memory, "ttl", explProfile.TTL.String())
	} else if orgProfileApplied && workerProfile != nil {
		// Once per connection so support can see which shape a tenant got.
		clog.Info("Applied org default worker profile.", "cpu", workerProfile.CPU, "memory", workerProfile.Memory, "ttl", workerProfile.TTL.String())
	}

	// Validate a `-c duckgres.s3_cache=...` startup option BEFORE acquiring a
	// worker (same early-reject treatment as an invalid duckgres.worker_*
	// option). The option is applied after the session executor is bound,
	// below — application swaps the worker's S3 secret transport off the
	// node-local cache proxy for this session.
	rawS3Cache, s3CacheRequested := startupOptions[server.S3CacheGUCName]
	if s3CacheRequested {
		if err := server.ValidateS3CacheOption(rawS3Cache); err != nil {
			sessionStart.Finish("error", observe.SessionStartReasonClient)
			clog.Warn("Rejected s3_cache startup option.", "error", err)
			_ = server.WriteErrorResponse(writer, "FATAL", "22023", err.Error())
			_ = writer.Flush()
			return
		}
	}

	// Resolve the session manager and rebalancer for this connection.
	// In multi-tenant mode, each org has its own stack.
	var sessions *SessionManager
	var rebalancer *MemoryRebalancer
	if cp.orgRouter != nil {
		// Reject connections during DuckLake migration to prevent queries from
		// hitting a partially-migrated catalog. The client gets a clear error
		// and can retry after the migration completes.
		if cp.orgRouter.IsMigratingForOrg(orgID) {
			sessionStart.Finish("error", observe.SessionStartReasonLifecycle)
			clog.Info("Connection rejected during DuckLake migration.")
			_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
				"DuckLake catalog upgrade in progress for your organization, please retry in a few moments")
			_ = writer.Flush()
			return
		}

		// Reject connections while the org's metadata store is being resharded.
		// The org stack stays up so in-flight sessions drain naturally; this
		// gate stops NEW connections. (UX only — the sound cluster-wide barrier
		// is the lease-grant check in configstore/org_connections.go, which
		// serializes against the ready→resharding CAS under the org's
		// connection advisory lock.)
		if whState, ok := cp.configStore.OrgWarehouseStatus(orgID); ok &&
			whState == string(configstore.ManagedWarehouseStateResharding) {
			sessionStart.Finish("error", observe.SessionStartReasonLifecycle)
			clog.Info("Connection rejected during metadata-store reshard.")
			_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
				"metadata-store reshard in progress for your organization, please retry shortly")
			_ = writer.Flush()
			return
		}

		_, sess, rebal, ok := cp.orgRouter.StackForOrg(orgID)
		if !ok {
			// Distinguish "no such org" from "warehouse still provisioning". The
			// org stack only exists for warehouses in state=ready; before that,
			// the stack absence is expected and the client should be told to
			// retry rather than receive a misleading auth-style error.
			whState, orgExists := cp.configStore.OrgWarehouseStatus(orgID)
			sessionStart.Finish("error", missingOrgStackReason(whState, orgExists))
			switch {
			case !orgExists:
				_ = server.WriteErrorResponse(writer, "FATAL", "28000", "no org configured for user")
			case whState == "" || whState == string(configstore.ManagedWarehouseStateReady):
				// Org exists, warehouse says ready, but stack hasn't been built yet — a
				// transient race the router will resolve. Tell client to retry.
				_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
					"warehouse is starting up, please retry in a few seconds")
			case whState == string(configstore.ManagedWarehouseStateFailed):
				_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
					"warehouse provisioning failed; contact support")
			case whState == string(configstore.ManagedWarehouseStateDeleting) ||
				whState == string(configstore.ManagedWarehouseStateDeleted):
				_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
					"warehouse is being deleted")
			case whState == string(configstore.ManagedWarehouseStateResharding):
				// CP restarted mid-reshard: no stack was rebuilt for the
				// non-ready warehouse, but the client-facing message should
				// still say reshard, not "provisioning".
				_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
					"metadata-store reshard in progress for your organization, please retry shortly")
			default:
				// pending / provisioning
				_ = server.WriteErrorResponse(writer, "FATAL", "57P03",
					"warehouse is still provisioning, please retry in a few minutes")
			}
			_ = writer.Flush()
			return
		}
		sessions = sess
		rebalancer = rebal
	} else {
		sessions = cp.sessions
		rebalancer = cp.rebalancer
	}
	if cp.isDraining() {
		sessionStart.Finish("draining", observe.SessionStartReasonLifecycle)
		_ = server.WriteErrorResponse(writer, "FATAL", "57P03", "control plane is draining, retry shortly")
		_ = writer.Flush()
		return
	}
	preReadyCtx, finishPreReady, err := cp.beginPreReadyHandshake(context.Background())
	if err != nil {
		sessionStart.Finish("draining", observe.SessionStartReasonLifecycle)
		_ = server.WriteErrorResponse(writer, "FATAL", "57P03", "control plane is draining, retry shortly")
		_ = writer.Flush()
		return
	}
	defer finishPreReady()

	// Feed initial parameters and backend key data to the client IMMEDIATELY.
	// This keeps JDBC drivers happy while we perform the slow worker acquisition.
	pid := sessions.ReservePID()
	clog = clog.With("pid", pid)
	secretKey := server.GenerateSecretKey()

	// Use a temporary clientConn just to send initial params
	tmpCC := server.NewClientConn(cp.srv, nil, nil, writer, username, orgID, database, applicationName, nil, pid, secretKey, -1, "")
	defer server.CancelClientConn(tmpCC)
	server.SendInitialParams(tmpCC)
	if err := writer.Flush(); err != nil {
		sessionStart.Finish("error", observe.SessionStartReasonTransport)
		clog.Error("Failed to flush initial params.", "error", err)
		return
	}

	// Derive DuckDB resource limits for the session.
	// For remote workers (K8s pods), derive from the worker pod's resource
	// spec — the CP's own resources are irrelevant. For local process workers,
	// use the rebalancer which derives from the CP's system resources.
	var (
		memLimit string
		threads  int
	)
	if cp.isRemoteBackend {
		memLimit, threads = cp.workerDuckDBLimits(initialProfile)
	} else if rebalancer != nil {
		memLimit = rebalancer.MemoryLimit()
		threads = rebalancer.PerSessionThreads()
	}

	// Lazy acquisition: on the exploratory tier the worker is acquired by the
	// FIRST statement that needs an engine, not at connect, so a connection that
	// has not issued a statement yet holds no worker pod. (The connection idle
	// timeout still applies from ReadyForQuery and still closes such a
	// connection; it simply has no worker to release when it does.)
	// Deliberately scoped to the tier flag, and to
	// the multitenant config-store path whose catalog resolution is knowable
	// without a session (see the catalog block below) — every other connection
	// keeps today's eager acquire byte for byte.
	lazyActivation := useExploratory && cp.configStore != nil

	// baseClog keeps the pre-worker logger so a lazy activation or a tier
	// escalation can re-derive a logger for the acquired worker instead of
	// stamping a second, stale worker attribute.
	baseClog := clog

	var (
		executor         *flightclient.FlightExecutor
		workerID         = -1
		workerPod        string
		duckLakeAttached bool
		effectiveCatalog string
		// sessionEverCreated gates the teardown DestroySession: a lazily
		// activated connection that never ran a statement has no session, and
		// destroying an unknown pid is a spurious warn. Written by the activator
		// and the switcher, both of which run on this goroutine (the message
		// loop), which is also the goroutine that runs the deferred teardown.
		sessionEverCreated bool
		disconnectWatcher  *preReadyDisconnectWatcher
	)

	// destroySessionOnExit tears the connection's session down on every exit
	// path. Deferred at the SAME point on both paths — before the metadata init
	// that can fail — so a failed init never leaks a worker; the
	// sessionEverCreated guard makes it inert for a lazily activated connection
	// that never ran a statement (destroying an unknown pid is a spurious warn).
	destroySessionOnExit := func() {
		if !sessionEverCreated {
			return
		}
		sessions.DestroySession(pid)
		if orgID != "" {
			observeOrgSessionsActive(orgID, sessions.SessionCount())
		}
	}

	// sessionMeta carries the connect-time constants every session
	// initialization replays — at connect (eager), at lazy activation, and after
	// a tier escalation. Its clog is replaced per acquisition with one stamped
	// for the worker that acquisition landed on.
	sessionMeta := sessionMetadataInput{
		database:          database,
		requestedCatalog:  requestedCatalog,
		logicalCatalog:    logicalCatalog,
		passthroughUser:   passthroughUser,
		clientSearchPath:  clientSearchPath,
		queryAccessPolicy: queryAccessPolicy,
		clog:              clog,
	}

	if lazyActivation {
		// No worker, so no attach probe — but the catalog is not a guess. In the
		// multitenant path resolveEffectiveCatalog has exactly one successful
		// outcome (the DuckLake catalog, attached); every other resolution
		// REJECTS the connection. Run that resolution here against the only
		// attachment that can succeed, so a request for a catalog this
		// connection cannot have is still refused at CONNECT with the same
		// 3D000 the eager path sends — not deferred into a first-statement
		// fatal. What survives is the transpiler backend profile and catalog USE
		// rewriting, which is what lets statements the control plane answers
		// itself be transpiled correctly without spending a worker. The
		// activator re-derives both from the worker's real probe and re-applies
		// them, so a worker that did not attach the catalog fails activation
		// rather than running against the wrong profile.
		var ok bool
		effectiveCatalog, ok = resolveEffectiveCatalog(requestedCatalog, true)
		if !ok {
			clog.Warn("Postgres connection rejected: requested catalog is not available for this connection.",
				"requested", requestedCatalog, "ducklake_attached", true)
			msg := "no catalog is available for this connection"
			if requestedCatalog != "" {
				msg = fmt.Sprintf("database %q does not exist", requestedCatalog)
			}
			sessionStart.Finish("error", observe.SessionStartReasonMetadataStore)
			_ = server.WriteErrorResponse(writer, "FATAL", "3D000", msg)
			_ = writer.Flush()
			return
		}
		duckLakeAttached = true
		database = visibleCatalogName(logicalCatalog, effectiveCatalog)
		defer destroySessionOnExit()
		// No slow pre-ready acquisition to watch: ReadyForQuery follows the
		// initial parameters immediately, so the disconnect watcher would only
		// contend with a client that pipelines its first query.
	} else {
		var admissionCtx context.Context
		admissionCtx, disconnectWatcher = startPreReadyDisconnectWatcher(preReadyCtx, tlsConn, reader)
		defer disconnectWatcher.Stop()
		createdPID, exec, err := createSessionWithRegisteredCancel(
			admissionCtx,
			cp.srv,
			cp.cfg.WorkerQueueTimeout,
			server.BackendKey{Pid: pid, SecretKey: secretKey},
			func(ctx context.Context) (int32, *flightclient.FlightExecutor, error) {
				return sessions.CreateSession(ctx, username, pid, memLimit, threads, initialProfile)
			},
		)
		executor = exec
		if cp.isDraining() {
			err = ErrSessionManagerDraining
		}
		if err != nil {
			// Session creation may have committed at the same instant a CancelRequest,
			// client FIN/RST, or drain canceled its context. Never retain that raced
			// session without a live client to own it.
			if executor != nil {
				if createdPID == 0 {
					createdPID = pid
				}
				sessions.DestroySession(createdPID)
			}
			outcome, reason := controlPlaneSessionStartResult(err)
			sessionStart.Finish(outcome, reason)
			clog.Error("Failed to create session.", "error", err)
			code, message := sessionCreationErrorResponse(err)
			_ = server.WriteErrorResponse(writer, "FATAL", code, message)
			_ = writer.Flush()
			return
		}
		// Worker is now assigned — capture identity for log correlation.
		sessionEverCreated = true
		workerID = sessions.WorkerIDForPID(pid)
		workerPod = sessions.WorkerPodNameForPID(pid)
		clog = clog.With("worker", workerID, "worker_pod", workerPod)
		sessionMeta.clog = clog
		if orgID != "" {
			observeOrgSessionsActive(orgID, sessions.SessionCount())
		}
		defer destroySessionOnExit()

		// Probe which catalogs the worker actually attached for this session, then
		// resolve the real catalog the session defaults to and initialize the
		// session's metadata + connect-time session default. Factored into
		// initSessionMetadata so a lazy activation or tier escalation can re-run
		// it verbatim against the new worker's (cold) session.
		meta, initErr := cp.initSessionMetadata(admissionCtx, executor, sessionMeta)
		if initErr != nil {
			sessionStart.Finish(initErr.outcome, initErr.reason)
			_ = server.WriteErrorResponse(writer, "FATAL", initErr.code, initErr.message)
			_ = writer.Flush()
			return
		}
		duckLakeAttached = meta.duckLakeAttached
		effectiveCatalog = meta.effectiveCatalog
		// `database` now reflects the name the session's catalog answers to — the
		// logical alias when one was selected, else the real attached catalog.
		// This is what drives the current_database() macro/pg_database view, what
		// the transpiler rewrites three-part references from, and what logs and
		// observability surface.
		database = meta.visibleCatalog

		// Register the TCP connection so OnWorkerCrash can close it to unblock
		// the message loop if the backing worker dies.
		sessions.SetConnCloser(pid, tlsConn)
	}

	// Create real clientConn with FlightExecutor and worker assignment. On the
	// lazy path the executor argument must be an untyped nil: a typed-nil
	// *flightclient.FlightExecutor would make the QueryExecutor interface
	// non-nil and the connection would never activate.
	var sessionExec server.QueryExecutor
	if executor != nil {
		sessionExec = executor
	}
	cc := server.NewClientConn(cp.srv, tlsConn, reader, writer, username, orgID, database, applicationName, sessionExec, pid, secretKey, workerID, workerPod)
	server.SetConnectionIdleTimeout(cc, clientIdleTimeout)
	// Install the mid-session `SET duckgres.worker_ttl` capability
	// (remote/k8s only — the process backend and standalone have no per-worker
	// hot-idle TTL to override, so there SET/SHOW are session-state-only).
	// Apply/Current resolve the session's worker by pid at call time, so they
	// follow the worker across lazy activation and tier escalation.
	if cp.isRemoteBackend {
		server.SetConnectionWorkerTTLControl(cc, cp.workerTTLControlFor(sessions, pid, initialProfile, clog))
	}
	// Stamp the PostHog team id (config-snapshot read, no I/O) so this
	// connection's product-analytics events carry a PostHog-native key. Same
	// resolution the compute meter uses: the connecting user's team, else the
	// org's oldest team, else 0 (unknown / not-yet-loaded snapshot).
	if cp.configStore != nil && orgID != "" {
		server.SetConnectionTeamID(cc, cp.configStore.OrgUsageTeamID(orgID, username))
	}
	// Stamp the provisioned worker pod size for compute-usage billing. Only the
	// remote/k8s backend has a per-org worker pod with a known size; the process
	// backend leaves it zero so metering is skipped. Constant for the
	// connection's life (computed once at teardown over its full lifetime).
	//
	// Deliberately NOT stamped on the lazy path: a connection that never
	// acquires a worker consumed no compute, and a zero size means "skip
	// metering". The activator stamps it (and the switcher raises it) at the
	// moment a worker is actually acquired.
	if cp.isRemoteBackend && !lazyActivation {
		millicores, mib := cp.workerBillingSize(initialProfile)
		server.SetConnectionWorkerSize(cc, millicores, mib)
	}
	// Record the connection's full lifetime exactly once, on every exit path
	// (clean disconnect, message-loop error, or handshake-completion failure):
	// bumps duckgres_connection_duration_seconds (per org) and logs duration_ms,
	// and meters compute-usage (best-effort; never affects the client).
	defer func() {
		dur := server.CloseConnectionMetrics(cc)
		clog.Info("Client disconnected.", "duration_ms", dur.Milliseconds())
		// Best-effort compute-usage metering. cp.computeMeter is nil outside the
		// remote backend; Record is nil-safe and a zero worker size
		// (non-remote/unknown) is a no-op. A panic here must never escape
		// teardown.
		if cp.computeMeter != nil {
			func() {
				defer func() { _ = recover() }()
				billOrg, billUser, billSource, millicores, mib, billDur := server.ConnectionBilling(cc)
				cp.computeMeter.Record(billOrg, billUser, billSource, millicores, mib, time.Now(), billDur)
			}()
		}
	}()
	// Record the resolved physical catalog so the transpiler selects the right
	// backend profile (DuckLake DDL+DML policy) for this session.
	server.SetConnectionPhysicalCatalog(cc, effectiveCatalog)
	// Catalog USE rewriting (expanding bare `USE ducklake` to the reliable
	// two-part target) is a non-passthrough feature; passthrough sessions
	// talk raw DuckDB, so keep it disabled for them. Enabled whenever the
	// catalog is attached.
	server.SetCatalogUseRewrite(cc, duckLakeAttached && !passthroughUser)
	server.SetPassthrough(cc, passthroughUser)
	server.SetQueryAccessPolicy(cc, queryAccessPolicy)
	// Apply the connect-time `-c duckgres.s3_cache=...` option (validated
	// before worker acquisition, above) now that the session executor is
	// bound. Failure refuses the connection: a session that asked for
	// s3_cache=off must never silently run through the cache. On the lazy path
	// there is no executor yet, so the activator applies it against the worker
	// it just acquired instead (a failure there fails the activation, which is
	// connection-fatal — the same refusal, one statement later).
	if s3CacheRequested && !lazyActivation {
		if err := server.ApplyConnectionS3CacheOption(cc, rawS3Cache); err != nil {
			sessionStart.Finish("error", observe.SessionStartReasonWorker)
			clog.Error("Failed to apply s3_cache startup option.", "error", err)
			_ = server.WriteErrorResponse(writer, "FATAL", "XX000", err.Error())
			_ = writer.Flush()
			return
		}
	}
	// Install the tier escalation switcher: the connection is running on the
	// small exploratory worker and moves to a normal-size one (workerProfile —
	// the org/pool default that a non-tiered connection would have started on)
	// the first time it needs to. Invoked on the message-loop goroutine, so
	// every field it touches is single-threaded with statement handling.
	if useExploratory {
		server.SetConnectionExploratory(cc, func(ctx context.Context, reason string) (server.QueryExecutor, int, string, error) {
			// The exploratory session is stateless by construction (every
			// state-mutating statement escalates BEFORE executing), so
			// destroy-then-acquire is safe — and it releases the small worker
			// to hot-idle before the org's worker cap is checked for the big
			// one, so escalating can never deadlock against the org's own cap.
			sessions.DestroySession(pid)
			// The session is gone: keep the teardown guard honest for the
			// window that follows. An escalation that fails from here on leaves
			// the connection with NO session, and destroySessionOnExit
			// destroying an unknown pid is exactly the spurious warn the flag
			// exists to avoid. Re-armed the moment a replacement session exists.
			sessionEverCreated = false
			if orgID != "" {
				observeOrgSessionsActive(orgID, sessions.SessionCount())
			}
			escMemLimit, escThreads := cp.workerDuckDBLimits(workerProfile)
			createCtx, cancel := context.WithTimeout(ctx, cp.cfg.WorkerQueueTimeout)
			defer cancel()
			_, exec, err := sessions.CreateSession(createCtx, username, pid, escMemLimit, escThreads, workerProfile)
			if err != nil {
				// Classified with the same logic the eager connect path uses, so
				// the client sees the real SQLSTATE + message (53300 with a retry
				// hint at capacity, 53400 for a vCPU-admission rejection, 57P03
				// while draining) instead of a substring guess.
				return nil, 0, "", fmt.Errorf("escalate to standard worker: %w", newSessionAcquireError(err))
			}
			sessionEverCreated = true
			if orgID != "" {
				observeOrgSessionsActive(orgID, sessions.SessionCount())
			}
			newWorkerID := sessions.WorkerIDForPID(pid)
			newWorkerPod := sessions.WorkerPodNameForPID(pid)
			escClog := baseClog.With("worker", newWorkerID, "worker_pod", newWorkerPod)
			// The new worker's session is cold: re-run the same connect-time
			// metadata init against it, with the identical connect-time inputs.
			escMeta := sessionMeta
			escMeta.clog = escClog
			// Deliberately NOT createCtx: WorkerQueueTimeout budgets the worker
			// ACQUISITION, so reusing it here would leave init only whatever is
			// left of it. The switcher's own ctx gives each init step its full
			// SessionInitTimeout, exactly like the eager connect path.
			escInitMeta, initErr, gateErr := cp.finishSessionAcquisition(ctx, sessionAcquisition{
				sessions: sessions,
				pid:      pid,
				orgID:    orgID,
				username: username,
				tlsConn:  tlsConn,
				exec:     exec,
				meta:     escMeta,
			})
			if initErr != nil {
				// finishSessionAcquisition already destroyed the session, so
				// the teardown must not destroy it a second time.
				sessionEverCreated = false
				// Keep the init failure's own SQLSTATE (e.g. 3D000 for an
				// unavailable catalog) rather than re-deriving one.
				return nil, 0, "", fmt.Errorf("init session on standard worker: %w",
					&server.SessionAcquireError{Code: initErr.code, Message: initErr.message, Err: initErr})
			}
			if gateErr != nil {
				// Destroyed by finishSessionAcquisition, as above.
				sessionEverCreated = false
				return nil, 0, "", &server.SessionAcquireError{
					Code: "28000", Message: disabledUserMessage, Err: gateErr,
				}
			}
			// Apply the RE-DERIVED metadata: the standard worker attached its own
			// catalogs, so the transpiler backend profile and catalog USE
			// rewriting must follow this session, not the exploratory one's.
			server.SetConnectionPhysicalCatalog(cc, escInitMeta.effectiveCatalog)
			server.SetCatalogUseRewrite(cc, escInitMeta.duckLakeAttached && !passthroughUser)
			// Billing: the whole connection bills at the largest worker size it
			// used (v1). Stamping the escalation target IS that maximum —
			// escalation only ever goes exploratory→standard, and the
			// exploratory profile is the small tier by construction. Safe to
			// write here because the switcher runs on the message-loop
			// goroutine, the same one that computes the metric at teardown.
			millicores, mib := cp.workerBillingSize(workerProfile)
			server.SetConnectionWorkerSize(cc, millicores, mib)
			escClog.Info("Connection escalated to standard worker.", "reason", reason)
			// Typed-nil guard, as on the connect and activation paths: exec is a
			// *FlightExecutor, so returning a nil one directly would install a
			// NON-nil interface holding a nil pointer on the connection.
			var escalatedExec server.QueryExecutor
			if exec != nil {
				escalatedExec = exec
			}
			return escalatedExec, newWorkerID, newWorkerPod, nil
		})
	}

	// Install the lazy session activator: this connection has NO worker yet.
	// The first statement that needs an engine calls this, on the message-loop
	// goroutine (so it is single-threaded with statement handling and with the
	// escalation switcher above — the two can never run concurrently, and the
	// activator always runs first because the switcher is only reachable from a
	// connection that already has an executor).
	if lazyActivation {
		// The connect-time `-c duckgres.s3_cache=...` option cannot be applied
		// here (no worker to swap the S3 transport on) and MUST NOT be applied
		// inside the activator either: the executor is installed by
		// ensureSessionActive only after the activator returns, so an apply
		// there would silently no-op the worker swap while flipping the session
		// flag. Park it instead; ensureSessionActive applies it at the right
		// moment and fails the activation if the swap fails.
		if s3CacheRequested {
			server.SetPendingS3CacheOption(cc, rawS3Cache)
		}
		server.SetSessionActivator(cc, func(ctx context.Context, pinned bool) (server.QueryExecutor, int, string, error) {
			res, err := cp.activateConnectionSession(ctx, sessionActivationRequest{
				sessions:           sessions,
				srv:                cp.srv,
				backendKey:         server.BackendKey{Pid: pid, SecretKey: secretKey},
				pid:                pid,
				orgID:              orgID,
				username:           username,
				connCloser:         tlsConn,
				pinned:             pinned,
				exploratoryProfile: initialProfile,
				standardProfile:    workerProfile,
				meta:               sessionMeta,
				baseClog:           baseClog,
				finish:             cp.finishSessionAcquisition,
			})
			// Report whether a session now exists for this pid, so the
			// connection's teardown destroys it — and only then. Every failure
			// path inside activateConnectionSession cleans up after itself.
			sessionEverCreated = sessionEverCreated || res.sessionCreated
			if err != nil {
				return nil, 0, "", fmt.Errorf("acquire worker for connection: %w", err)
			}
			// The connect path assumed the DuckLake catalog (the only resolution
			// the multitenant path admits); apply what the worker actually
			// reported, so an unexpected answer changes the session rather than
			// being silently ignored.
			server.SetConnectionPhysicalCatalog(cc, res.meta.effectiveCatalog)
			server.SetCatalogUseRewrite(cc, res.meta.duckLakeAttached && !passthroughUser)
			server.SetConnectionDatabase(cc, res.meta.visibleCatalog)
			if pinned {
				// Off the tier without a worker switch: the connection is
				// already ON the escalation target, so escalating would destroy
				// a perfectly good session.
				server.MarkConnectionPinned(cc)
			}
			// Billing starts to count only once a worker exists. The size is the
			// profile just acquired (the switcher raises it later if the
			// connection escalates); the metric still covers the connection's
			// full lifetime, so the pre-activation idle prefix is billed at this
			// size — the same v1 "largest size wins over the whole connection"
			// approximation the switcher uses.
			millicores, mib := cp.workerBillingSize(res.profile)
			server.SetConnectionWorkerSize(cc, millicores, mib)
			res.clog.Info("Connection activated on worker.", "pinned", pinned,
				"cpu", workerProfileCPU(res.profile), "memory", workerProfileMemory(res.profile))
			// Same typed-nil guard the connect path uses (`var sessionExec
			// server.QueryExecutor` above): res.exec is a *FlightExecutor, so
			// returning a nil one directly would hand back a NON-nil interface
			// holding a nil pointer, and needsActivation()/c.executor==nil checks
			// would read the connection as active and dereference it. A successful
			// create never returns nil here — this keeps that from being load-bearing.
			var activatedExec server.QueryExecutor
			if res.exec != nil {
				activatedExec = res.exec
			}
			return activatedExec, res.workerID, res.workerPod, nil
		})
	}

	// The normal PostgreSQL message loop is about to take ownership of reader.
	// Join the disconnect watcher first; a FIN/RST at any point during session
	// admission or metadata initialization tears down the session via the defer
	// above instead of retaining its worker and vCPU lease. The lazy path never
	// started one — it holds no worker to release, and ReadyForQuery follows
	// the initial parameters immediately, so there is no pre-ready window worth
	// watching (and a client that pipelines its first query must not be read as
	// a disconnect).
	var disconnect preReadyDisconnectResult
	if disconnectWatcher != nil {
		disconnect = disconnectWatcher.Stop()
	}
	drained := finishPreReady()
	if disconnect.ClientCanceled {
		sessionStart.Finish("canceled", observe.SessionStartReasonCanceled)
		return
	}
	if drained {
		sessionStart.Finish("draining", observe.SessionStartReasonLifecycle)
		return
	}

	// Send ReadyForQuery to signal that the handshake is complete
	if err := server.WriteReadyForQuery(writer, 'I'); err != nil {
		sessionStart.Finish("error", observe.SessionStartReasonTransport)
		clog.Error("Failed to send ReadyForQuery.", "error", err)
		return
	}
	if err := writer.Flush(); err != nil {
		sessionStart.Finish("error", observe.SessionStartReasonTransport)
		clog.Error("Failed to flush writer.", "error", err)
		return
	}
	sessionStart.Finish("success", observe.SessionStartReasonNone)
	if orgID != "" {
		observeOrgPgSessionAccepted(orgID, passthroughUser)
	}

	// Run message loop. Disconnect log + duration histogram are emitted by the
	// deferred CloseConnectionMetrics above on every return path.
	if err := server.RunMessageLoop(cc); err != nil {
		clog.Error("Message loop error.", "error", err)
		return
	}
}

// sessionAcquisition is the input to finishSessionAcquisition: everything the
// shared post-CreateSession wiring needs about the session that was just
// created for a connection.
type sessionAcquisition struct {
	sessions activationSessions
	pid      int32
	orgID    string
	username string
	// tlsConn is re-registered as the session's conn closer so OnWorkerCrash
	// can still close the client socket.
	tlsConn io.Closer
	// exec is the freshly created session's executor.
	exec *flightclient.FlightExecutor
	// meta carries the connect-time constants, with a clog stamped for the
	// worker this session landed on.
	meta sessionMetadataInput
}

// finishSessionAcquisition runs the post-CreateSession wiring shared by the
// LAZY session activator and the tier-escalation switcher: metadata init
// against the (cold) new session, conn-closer re-registration, and the
// disabled-user re-check. Both callers reach this with a live session and no
// registered conn closer, so keeping it single is what stops the two paths
// from drifting on any of those three.
//
// Returns (result, initErr, gateErr): initErr is a metadata-init failure the
// caller wraps in its own wording, gateErr is errEscalationUserDisabled. On
// either failure the session has already been destroyed here.
//
// The disabled re-check exists because the create window is invisible to the
// per-user kill/disable fan-out (DestroySessionsForUser iterates sessions, and
// the connection has neither a session nor a registered conn-closer until this
// point). Re-read the same snapshot disabled state the auth-time check reads,
// so a user disabled inside that window does not come back alive on a fresh
// worker. ok=false is "missing or disabled"; both fail closed here.
func (cp *ControlPlane) finishSessionAcquisition(
	ctx context.Context,
	in sessionAcquisition,
) (sessionMetadataResult, *sessionInitError, error) {
	destroy := func() {
		in.sessions.DestroySession(in.pid)
		if in.orgID != "" {
			observeOrgSessionsActive(in.orgID, in.sessions.SessionCount())
		}
	}
	meta, initErr := cp.initSessionMetadata(ctx, in.exec, in.meta)
	if initErr != nil {
		destroy()
		return sessionMetadataResult{}, initErr, nil
	}
	in.sessions.SetConnCloser(in.pid, in.tlsConn)
	if cp.configStore != nil && in.orgID != "" && requiresOrgUserSessionRecheck(in.username) {
		if _, _, ok := cp.configStore.OrgUserSessionQueryAccess(in.orgID, in.username); !ok {
			destroy()
			in.meta.clog.Warn("Session acquisition aborted: user is disabled or no longer exists.")
			return sessionMetadataResult{}, nil, errEscalationUserDisabled
		}
	}
	return meta, nil, nil
}

// requiresOrgUserSessionRecheck reports whether the post-acquisition race
// gate must consult duckgres_org_users. Service credentials have already
// authenticated against their own grant row, and expiry/revocation are
// handshake-only: rechecking them here would kill an established connection
// while it lazily acquires or switches workers. Normal users still fail closed
// if disabled or deleted during the create window.
func requiresOrgUserSessionRecheck(username string) bool {
	return !strings.HasPrefix(username, configstore.ServiceCredentialPrefix)
}

// workerProfileCPU / workerProfileMemory render a possibly-nil worker profile
// for logging; nil is the pool default shape.
func workerProfileCPU(p *WorkerProfile) string {
	if p == nil {
		return "default"
	}
	return p.CPU
}

func workerProfileMemory(p *WorkerProfile) string {
	if p == nil {
		return "default"
	}
	return p.Memory
}

// sessionMetadataInput carries everything initSessionMetadata reads that is
// NOT derived from the worker session itself. Every field is a connect-time
// constant for the connection (startup message + authenticated org/user
// resolution), which is what makes the block safe to replay verbatim against a
// new worker after a tier escalation. Grouped in a struct rather than passed
// positionally because three of the fields are strings and two are bools —
// positional callers would be trivially mis-ordered at the second call site.
type sessionMetadataInput struct {
	// database is the client's startup database name. Read only by the
	// single-tenant (no config store) fallback that de-masks to the attached
	// catalog; the multitenant path resolves from requestedCatalog.
	database string
	// requestedCatalog is the multitenant user resolution's effective catalog
	// ("" = the connection's default).
	requestedCatalog string
	// logicalCatalog is the client-visible alias the connection selected for
	// that catalog (its org's Trino catalog name); "" when it connected with
	// "ducklake" or nothing. Renames the catalog on the PG wire only.
	logicalCatalog string
	// passthroughUser skips pg_catalog init + catalog USE rewriting.
	passthroughUser bool
	// clientSearchPath is the connect-time `-c search_path=...` (already
	// authorized/blanked for project-scoped users).
	clientSearchPath string
	// queryAccessPolicy scopes the generated metadata views for
	// project-scoped logins; nil for unscoped users.
	queryAccessPolicy *server.QueryAccessPolicy
	// clog is the connection-scoped logger; the helper owns all logging for
	// the block so log lines stay byte-identical to the inline version.
	clog *slog.Logger
}

// sessionMetadataResult is what the connect path (and the escalation switcher)
// needs from session metadata init in order to wire the clientConn.
type sessionMetadataResult struct {
	// duckLakeAttached reports whether the worker attached the DuckLake
	// catalog for this session (drives catalog USE rewriting).
	duckLakeAttached bool
	// effectiveCatalog is the real catalog the session defaults to.
	effectiveCatalog string
	// visibleCatalog is the name that catalog answers to on the PG wire — the
	// logical alias when the connection selected one, else effectiveCatalog.
	visibleCatalog string
}

// sessionInitError is a session-metadata init failure. It has ALREADY been
// logged by initSessionMetadata (the log lines carry per-site attributes); it
// carries the session-start classification and the exact FATAL response the
// connect path must send, so the extraction is byte-identical on the wire.
// Returned as a concrete pointer type so callers cannot trip the typed-nil
// interface trap on the success path.
type sessionInitError struct {
	outcome string
	reason  string
	code    string
	message string
	err     error
}

func (e *sessionInitError) Error() string {
	if e.err != nil {
		return fmt.Sprintf("%s: %v", e.message, e.err)
	}
	return e.message
}

func (e *sessionInitError) Unwrap() error { return e.err }

// initSessionMetadata runs the post-create session setup against exec: the
// attached-catalog probe, session database metadata init, and the connect-time
// search_path / passthrough catalog application. Runs once at session create
// and again after every worker switch (the new worker's session starts cold,
// so all of this has to be redone there).
func (cp *ControlPlane) initSessionMetadata(
	ctx context.Context,
	exec *flightclient.FlightExecutor,
	in sessionMetadataInput,
) (sessionMetadataResult, *sessionInitError) {
	clog := in.clog
	var res sessionMetadataResult

	// Probe which catalogs the worker actually attached for this session, then
	// resolve the real catalog the session defaults to. The startup `database`
	// selected "ducklake"/"" (default); fail closed (3D000) if the
	// requested catalog isn't attached.
	attachCtx, attachCancel := context.WithTimeout(ctx, cp.cfg.SessionInitTimeout)
	duckLakeAttached, probeErr := sessionmeta.HasAttachedCatalog(attachCtx, exec, physicalDuckLakeCatalog)
	attachContextErr := attachCtx.Err()
	attachCancel()
	if probeErr != nil {
		outcome, reason := controlPlaneSessionStartOperationResult(
			probeErr,
			attachContextErr,
			cp.isDraining(),
			observe.SessionStartReasonMetadataStore,
		)
		clog.Error("Failed to detect attached catalogs.", "error", probeErr)
		return res, &sessionInitError{
			outcome: outcome, reason: reason,
			code: "XX000", message: "failed to detect attached catalogs", err: probeErr,
		}
	}
	res.duckLakeAttached = duckLakeAttached

	var effectiveCatalog string
	if cp.configStore != nil {
		var ok bool
		effectiveCatalog, ok = resolveEffectiveCatalog(in.requestedCatalog, duckLakeAttached)
		if !ok {
			clog.Warn("Postgres connection rejected: requested catalog is not available for this connection.",
				"requested", in.requestedCatalog, "ducklake_attached", duckLakeAttached)
			msg := "no catalog is available for this connection"
			if in.requestedCatalog != "" {
				msg = fmt.Sprintf("database %q does not exist", in.requestedCatalog)
			}
			return res, &sessionInitError{
				outcome: "error", reason: observe.SessionStartReasonMetadataStore,
				code: "3D000", message: msg,
			}
		}
	} else {
		// Single-tenant (process backend / static users): de-mask to the real
		// attached catalog when present; otherwise keep the client's database name
		// (plain DuckDB, no masking concern). No catalog-selection rejection here.
		if duckLakeAttached {
			effectiveCatalog = physicalDuckLakeCatalog
		} else {
			effectiveCatalog = in.database
		}
	}
	res.effectiveCatalog = effectiveCatalog
	res.visibleCatalog = visibleCatalogName(in.logicalCatalog, effectiveCatalog)

	// Passthrough users skip pg_catalog initialization and the catalog USE
	// rewriting — they bypass the PG compatibility layer entirely. They still
	// need their selected catalog as the session default, though: without one the
	// worker session stays in DuckDB's empty in-memory catalog (see the
	// passthrough branch below).
	if !in.passthroughUser {
		initCtx, initCancel := context.WithTimeout(ctx, cp.cfg.SessionInitTimeout)
		var metadataAccess *sessionmeta.MetadataAccessPolicy
		if in.queryAccessPolicy != nil {
			metadataAccess = &sessionmeta.MetadataAccessPolicy{
				AllowedSchemas:   in.queryAccessPolicy.AllowedSchemas,
				AllowedRelations: in.queryAccessPolicy.AllowedRelations,
			}
		}
		// The metadata surfaces report the VISIBLE name — the logical alias when
		// the connection selected one — so current_database() and the
		// information_schema views agree with the name the client connected
		// with. Everything that executes below still uses effectiveCatalog.
		// duckLakeAttached comes from the probe above; passing it keeps
		// sessionmeta from repeating that `duckdb_databases()` query.
		if err := sessionmeta.InitSessionDatabaseMetadataWithAttached(initCtx, exec, res.visibleCatalog, metadataAccess, duckLakeAttached); err != nil {
			initContextErr := initCtx.Err()
			initCancel()
			outcome, reason := controlPlaneSessionStartOperationResult(
				err,
				initContextErr,
				cp.isDraining(),
				observe.SessionStartReasonMetadataStore,
			)
			clog.Error("Failed to initialize session database metadata.", "database", res.visibleCatalog, "error", err)
			return res, &sessionInitError{
				outcome: outcome, reason: reason,
				code: "XX000", message: "failed to initialize session database metadata", err: err,
			}
		}
		initCancel()

		// Apply the effective connect-time session default AFTER metadata init.
		// It must run here, not on the worker at session create:
		// InitSessionDatabaseMetadata's defer resets the catalog/search_path, so an
		// earlier value would be clobbered. A client-supplied search_path is
		// best-effort.
		if cmd, source := effectiveSessionDefaultCommand(in.clientSearchPath, effectiveCatalog); cmd != "" {
			spCtx, spCancel := context.WithTimeout(ctx, cp.cfg.SessionInitTimeout)
			_, err := exec.ExecContext(spCtx, cmd)
			spContextErr := spCtx.Err()
			spCancel()
			if err != nil {
				if source == sessionDefaultSourceConfiguredCatalog {
					outcome, reason := controlPlaneSessionStartOperationResult(
						err,
						spContextErr,
						cp.isDraining(),
						observe.SessionStartReasonMetadataStore,
					)
					clog.Error("Failed to apply session default catalog.", "catalog", effectiveCatalog, "error", err)
					return res, &sessionInitError{
						outcome: outcome, reason: reason,
						code: "XX000", message: "failed to apply default catalog", err: err,
					}
				}
				clog.Warn("Failed to apply client connect-time search_path; using default.", "search_path", in.clientSearchPath, "error", err)
			}
		}
	} else {
		// Passthrough: no pg_catalog views and no rewriting, but the session must
		// still land in its selected catalog instead of the empty in-memory one.
		// Standalone passthrough does this via server.setDuckLakeDefault;
		// the remote-worker path issues the equivalent here.
		if in.clientSearchPath != "" {
			clog.Warn("Ignoring client connect-time search_path for passthrough session.", "search_path", in.clientSearchPath)
		}
		if cmd := passthroughSessionDefaultCatalogCommand(effectiveCatalog); cmd != "" {
			initCtx, initCancel := context.WithTimeout(ctx, cp.cfg.SessionInitTimeout)
			_, err := exec.ExecContext(initCtx, cmd)
			initContextErr := initCtx.Err()
			initCancel()
			if err != nil {
				outcome, reason := controlPlaneSessionStartOperationResult(
					err,
					initContextErr,
					cp.isDraining(),
					observe.SessionStartReasonMetadataStore,
				)
				clog.Error("Failed to apply passthrough session default catalog.", "command", cmd, "error", err)
				return res, &sessionInitError{
					outcome: outcome, reason: reason,
					code: "XX000", message: "failed to apply default catalog", err: err,
				}
			}
		}
	}

	return res, nil
}

func controlPlaneSessionStartResult(err error) (outcome, reason string) {
	var capacityErr *WorkerCapacityExhaustedError
	var rejection *configstore.OrgConnectionAdmissionRejectedError
	switch {
	case err == nil:
		return "success", observe.SessionStartReasonNone
	case errors.As(err, &capacityErr):
		return "capacity", observe.SessionStartReasonCapacity
	case errors.As(err, &rejection):
		return "capacity", observe.SessionStartReasonClient
	case errors.Is(err, context.Canceled):
		return "canceled", observe.SessionStartReasonCanceled
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTooManyConnections):
		return "timeout", observe.SessionStartReasonCapacity
	case errors.Is(err, ErrSessionManagerDraining):
		return "draining", observe.SessionStartReasonLifecycle
	default:
		return "error", observe.SessionStartReasonWorker
	}
}

func controlPlaneSessionStartOperationResult(
	err, contextErr error,
	draining bool,
	reason string,
) (outcome, classifiedReason string) {
	if draining {
		return "draining", observe.SessionStartReasonLifecycle
	}
	terminalErr := err
	if contextErr != nil {
		terminalErr = contextErr
	}
	outcome, _ = controlPlaneSessionStartResult(terminalErr)
	switch outcome {
	case "success":
		return outcome, observe.SessionStartReasonNone
	case "canceled":
		return outcome, observe.SessionStartReasonCanceled
	case "draining":
		return outcome, observe.SessionStartReasonLifecycle
	default:
		return outcome, reason
	}
}

func missingOrgStackReason(warehouseState string, orgExists bool) string {
	if !orgExists {
		return observe.SessionStartReasonClient
	}
	if warehouseState == "" || warehouseState == string(configstore.ManagedWarehouseStateReady) {
		return observe.SessionStartReasonControlPlane
	}
	return observe.SessionStartReasonLifecycle
}

func authorizedClientSearchPath(searchPath string, policy *server.QueryAccessPolicy) string {
	if policy != nil {
		// Scoped users must use fully qualified project relations. Ignoring a
		// client-controlled startup search_path also prevents namespace changes
		// from influencing catalog compatibility views.
		return ""
	}
	return searchPath
}

// workerDuckDBLimits derives DuckDB memory_limit and threads from the worker
// pod's K8s resource spec. Gives DuckDB the pod's memory less
// workerMemoryHeadroomBytes, and 2.5x the CPU request, rounded up, as the
// thread count. Returns empty/zero if worker
// resources are not configured (DuckDB will then auto-detect on the worker).
func (cp *ControlPlane) workerDuckDBLimits(profile *WorkerProfile) (memLimit string, threads int) {
	// A non-default profile sizes DuckDB from the profile's pod shape, not the
	// pool-global request, so a smaller sized worker gets matching limits. An
	// empty profile field falls back to the pool-global request (today's value).
	memReq := cp.cfg.K8s.WorkerMemoryRequest
	cpuReq := cp.cfg.K8s.WorkerCPURequest
	if profile != nil {
		if profile.Memory != "" {
			memReq = profile.Memory
		}
		if profile.CPU != "" {
			cpuReq = profile.CPU
		}
	}

	if memReq != "" {
		memLimit = duckdbMemoryLimitForPodMemory(parseK8sMemory(memReq))
	}

	if cpuReq != "" {
		threads = duckDBThreadsForK8sCPU(cpuReq)
	}

	return memLimit, threads
}

// Worker memory headroom: the part of a worker pod's RAM deliberately left
// OUTSIDE DuckDB's memory_limit, for everything memory_limit does not govern
// (DuckDB C++ catalog objects, postgres_scanner/libpq result buffers, Arrow
// Flight batches in flight, the Go runtime, page cache).
//
// That overhead is cumulative, not a per-query peak. DuckDB does not return
// buffer-pool pages to the OS when a session ends, and a hot-idle worker
// deliberately serves many SEQUENTIAL sessions (one at a time — see the Worker
// Session Model contract), so RSS ratchets across them and settles near
// memory_limit + overhead. Nothing resets between sessions.
//
// Measured in mw-prod-us. A 16Gi worker climbed 5.4 -> 7.3 -> 9.1 -> 11.9 ->
// 13.1 -> 14.8GiB across ten sequential sessions, never dropping back, and was
// OOMKilled: 2.8GiB above its 12GiB limit, 1.2GiB of pod left. Across the
// fleet over 6h the 16Gi tier peaked at 13.8GiB (2.2GiB of pod left) while the
// 120Gi tier peaked at 105.6GiB against a 90GiB limit (15.6GiB above it,
// 14.4GiB of pod left) and was never OOMKilled.
//
// Note what those numbers do and do not say. The overhead is NOT constant:
// 2.8GiB on the small pod vs 15.6GiB on the large one. But it grows
// SUB-LINEARLY — 5.6x the overhead for 7.5x the pod — so a flat percentage
// leaves proportionally less usable margin the smaller the pod gets. The small
// pod burned ~70% of its 4GiB nominal reserve; the large pod ~52% of its
// 30GiB. Reserving a flat fraction is what fails; the fix is to reserve more,
// proportionally, as pods shrink.
const (
	// workerMemoryHeadroomNumerator/Denominator is the proportional reserve,
	// unchanged from the historical flat rule so large pods keep today's sizing.
	workerMemoryHeadroomNumerator   = 1
	workerMemoryHeadroomDenominator = 4

	// workerMinMemoryHeadroomBytes bounds the reserve in the band where the
	// proportional term is still too thin but 40% would be wasteful. Because
	// the cap below is 40%, this constant only binds for pods in
	// [15Gi, 24Gi) — below 15Gi the 40% cap is the smaller of the two, and at
	// or above 24Gi the 25% term already exceeds 6GiB. Raising it changes
	// nothing outside that band.
	workerMinMemoryHeadroomBytes uint64 = 6 * 1024 * 1024 * 1024

	// workerMaxMemoryHeadroomNumerator/Denominator caps the reserve at 40% so
	// a small pod is not handed an unusable budget. This is a judgement call,
	// not a figure derived from the measurements above: on a pod of a few GiB
	// no split survives multi-GiB overhead, and 40% is simply where we stopped
	// trading budget for margin.
	workerMaxMemoryHeadroomNumerator   = 2
	workerMaxMemoryHeadroomDenominator = 5
)

// workerMemoryHeadroomBytes returns the bytes of a worker pod's RAM to keep
// outside DuckDB's memory_limit:
//
//	max(25% of pod, min(6GiB, 40% of pod))
//
// Three regions, in increasing pod size:
//
//	< 15Gi        reserve 40% of the pod (the cap binds)
//	15Gi .. 24Gi  reserve exactly 6GiB   (the floor binds)
//	>= 24Gi       reserve 25% of the pod (the proportional term binds)
//
// At and above 24Gi that is the previous flat-75% rule exactly, so the 120Gi
// pool default and the 360Gi client-profile ceiling keep the sizing they have
// always had — byte-identical for any pod size expressible in Ki/Mi/Gi.
func workerMemoryHeadroomBytes(memBytes uint64) uint64 {
	proportional := memBytes * workerMemoryHeadroomNumerator / workerMemoryHeadroomDenominator
	floor := workerMinMemoryHeadroomBytes
	if capped := memBytes * workerMaxMemoryHeadroomNumerator / workerMaxMemoryHeadroomDenominator; capped < floor {
		floor = capped
	}
	if floor > proportional {
		return floor
	}
	return proportional
}

// duckdbMemoryLimitForPodMemory formats the DuckDB memory_limit for a worker
// pod of the given memory size: the pod minus workerMemoryHeadroomBytes.
// Returns "" when memBytes is 0/unparseable (DuckDB then auto-detects).
// Shared between session sizing (workerDuckDBLimits) and the spawn-time
// DUCKGRES_MEMORY_LIMIT env so the two can never disagree.
func duckdbMemoryLimitForPodMemory(memBytes uint64) string {
	if memBytes == 0 {
		return ""
	}
	duckdbBytes := memBytes - workerMemoryHeadroomBytes(memBytes)
	const gb = 1024 * 1024 * 1024
	const mb = 1024 * 1024
	// Format in GB only when the budget is a whole number of them. Below the
	// 24Gi crossover the reserve is 40%, which lands on a fractional GiB for
	// most pod sizes (8Gi -> 4.8GiB), and truncating that to "4GB" would
	// silently turn a 40% reserve into 50% — giving back exactly the budget
	// the cap exists to protect. MB granularity keeps the rule honest; the
	// process-mode path already sizes in MB for the same reason.
	if duckdbBytes >= gb && duckdbBytes%gb == 0 {
		return fmt.Sprintf("%dGB", duckdbBytes/gb)
	}
	return fmt.Sprintf("%dMB", duckdbBytes/mb)
}

// workerBillingSize returns the provisioned worker pod size for compute-usage
// billing, in milli-units (millicores, MiB). It mirrors workerDuckDBLimits's
// source-of-truth selection: a non-default profile sizes from the profile's pod
// shape, falling back to the pool-global request. Returns (0, 0) when the size
// is unconfigured (metering then skipped). NOTE: this is the *provisioned*
// pod size (the full vCPU/GiB billed), NOT the headroom-adjusted DuckDB
// memory_limit.
func (cp *ControlPlane) workerBillingSize(profile *WorkerProfile) (millicores, mib int64) {
	cpuReq := cp.cfg.K8s.WorkerCPURequest
	memReq := cp.cfg.K8s.WorkerMemoryRequest
	if profile != nil {
		if profile.CPU != "" {
			cpuReq = profile.CPU
		}
		if profile.Memory != "" {
			memReq = profile.Memory
		}
	}
	return parseK8sCPUMillicores(cpuReq), parseK8sMemoryMiB(memReq)
}

// parseK8sMemory parses a Kubernetes memory string (e.g., "360Gi", "8Gi", "512Mi", "4GB")
// into bytes. Supports both IEC (Ki/Mi/Gi/Ti) and SI (KB/MB/GB/TB) units.
func parseK8sMemory(s string) uint64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}

	// Try k8s IEC notation first (Ki, Mi, Gi, Ti)
	units := []struct {
		suffix     string
		multiplier uint64
	}{
		{"Ti", 1024 * 1024 * 1024 * 1024},
		{"Gi", 1024 * 1024 * 1024},
		{"Mi", 1024 * 1024},
		{"Ki", 1024},
	}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			var v float64
			if _, err := fmt.Sscanf(strings.TrimSuffix(s, u.suffix), "%f", &v); err == nil && v > 0 {
				return uint64(v * float64(u.multiplier))
			}
			return 0
		}
	}

	// Fall back to DuckDB/SI notation (KB, MB, GB, TB)
	return server.ParseMemoryBytes(s)
}

// duckDBThreadsForK8sCPU derives the default DuckDB thread count from a
// Kubernetes CPU quantity. The shared helper keeps this per-session value in
// sync with the worker's spawn-time DUCKGRES_THREADS value.
func duckDBThreadsForK8sCPU(s string) int {
	return server.DefaultDuckDBThreads(parseK8sCPUMillicores(s))
}

// parseK8sCPUMillicores parses a Kubernetes CPU string (e.g. "8", "8000m",
// "500m") into millicores (1 core = 1000 millicores). Used by compute-usage
// metering, which counts internally in millicore-seconds to avoid truncating a
// fractional-core worker. Returns 0 on empty/unparseable input.
func parseK8sCPUMillicores(s string) int64 {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0
	}
	if strings.HasSuffix(s, "m") {
		var millicores int64
		if _, err := fmt.Sscanf(strings.TrimSuffix(s, "m"), "%d", &millicores); err != nil || millicores < 0 {
			return 0
		}
		return millicores
	}
	var cores float64
	if _, err := fmt.Sscanf(s, "%f", &cores); err != nil || cores < 0 {
		return 0
	}
	return int64(cores * 1000)
}

// parseK8sMemoryMiB parses a Kubernetes memory string into whole mebibytes
// (MiB = 1024*1024 bytes). Used by compute-usage metering, which counts
// internally in MiB-seconds. Returns 0 on empty/unparseable input.
func parseK8sMemoryMiB(s string) int64 {
	bytes := parseK8sMemory(s)
	if bytes == 0 {
		return 0
	}
	return int64(bytes / (1024 * 1024))
}

// startupResult holds the parsed initial startup message.
type startupResult struct {
	sslRequest      bool
	gssRequest      bool
	startupMessage  bool // true when the client sent a v3.0 startup (no SSL negotiation)
	cancelRequest   bool
	cancelPid       int32
	cancelSecretKey int32
}

// readStartupFromRaw reads the startup message from a raw (unbuffered) connection.
// It handles GSSENCRequest negotiation (up to maxNegotiationRounds) before returning.
func readStartupFromRaw(conn net.Conn) (startupResult, error) {
	// A legitimate client sends at most one GSSENCRequest followed by SSLRequest.
	// Cap iterations to prevent a malicious client from looping indefinitely.
	const maxNegotiationRounds = 3

	for range maxNegotiationRounds {
		// Read length (4 bytes)
		var length int32
		if err := binary.Read(conn, binary.BigEndian, &length); err != nil {
			return startupResult{}, fmt.Errorf("read length: %w", err)
		}

		if length < 8 || length > 10000 {
			return startupResult{}, fmt.Errorf("invalid startup message length: %d", length)
		}

		remaining := make([]byte, length-4)
		if _, err := fullRead(conn, remaining); err != nil {
			return startupResult{}, fmt.Errorf("read body: %w", err)
		}

		protocolVersion := binary.BigEndian.Uint32(remaining[:4])

		// SSL request
		if protocolVersion == 80877103 {
			return startupResult{sslRequest: true}, nil
		}

		// Cancel request
		if protocolVersion == 80877102 && len(remaining) >= 12 {
			pid := int32(binary.BigEndian.Uint32(remaining[4:8]))
			key := int32(binary.BigEndian.Uint32(remaining[8:12]))
			return startupResult{cancelRequest: true, cancelPid: pid, cancelSecretKey: key}, nil
		}

		// GSSENCRequest (PostgreSQL 12+, JDBC driver gssEncMode=prefer)
		// Respond with 'N' (GSSAPI encryption not supported) and re-read.
		// The client will follow up with SSLRequest on the same connection.
		// The startup read deadline set in handleConnection covers all rounds.
		if protocolVersion == 80877104 {
			slog.Debug("GSSENCRequest received, declining.", "remote_addr", conn.RemoteAddr())
			if _, err := conn.Write([]byte("N")); err != nil {
				return startupResult{}, fmt.Errorf("write GSSENC decline: %w", err)
			}
			continue
		}

		// Protocol version 3.0 — client sent a startup message without
		// negotiating SSL first (e.g. sslmode=disable).
		if protocolVersion == 196608 {
			return startupResult{startupMessage: true}, nil
		}

		return startupResult{}, fmt.Errorf("unexpected protocol version: %d", protocolVersion)
	}

	return startupResult{}, fmt.Errorf("too many negotiation rounds")
}

// readStartupWithGSSFallback accepts a GSSAPI probe, rejects it with 'N',
// and keeps reading startup packets on the same connection so clients can
// continue with SSLRequest/startup without reconnecting.
func readStartupWithGSSFallback(conn net.Conn) (startupResult, error) {
	for i := 0; i < 4; i++ {
		params, err := readStartupFromRaw(conn)
		if err != nil {
			return startupResult{}, err
		}

		if !params.gssRequest {
			return params, nil
		}

		if _, err := conn.Write([]byte{'N'}); err != nil {
			return startupResult{}, fmt.Errorf("write GSSAPI rejection: %w", err)
		}
	}

	return startupResult{}, fmt.Errorf("too many GSSAPI startup requests")
}

func fullRead(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (cp *ControlPlane) shutdown() {
	cp.stopAcceptingPGConnections()
	cp.beginSessionDrain()
	if cp.janitorLeader != nil {
		cp.janitorLeader.Stop()
	}

	// Wait for in-flight connections to finish
	slog.Info("Waiting for connections to drain...")
	cp.wg.Wait()

	// Final compute-usage flush: drained connections fired their end records
	// into the in-process counter; land them in the durable buffer before exit
	// (best-effort, nil-safe). See billing plan §5.3.
	if cp.computeMeter != nil {
		cp.computeMeter.Flush()
	}

	cp.shutdownRuntimeResources()
}

func (cp *ControlPlane) drainAndShutdown(timeout time.Duration) {
	cp.stopAcceptingPGConnections()
	cp.beginSessionDrain()
	// Park idle (zero-session) Hot workers into hot_idle NOW, at drain start, so
	// the hot-idle TTL reaper (or a peer-CP takeover) reclaims them during the
	// drain wait below. Without this they linger for the entire — possibly
	// unbounded — wait, because ShutdownAll (which cleans idle workers) runs only
	// AFTER waitForDrain returns. No new sessions can land on them: PG accept is
	// already closed. Busy workers are untouched.
	if cp.orgRouter != nil {
		cp.orgRouter.ReleaseIdleHotWorkers()
	}
	if timeout > 0 {
		slog.Info("Waiting for planned shutdown drain.", "timeout", timeout)
	} else {
		slog.Info("Waiting for planned shutdown drain (unbounded — k8s SIGKILL is the wall).")
	}
	if cp.waitForDrain(timeout) {
		slog.Info("All pgwire connections drained before shutdown.")
	} else {
		slog.Warn("Planned shutdown drain timeout exceeded, forcing shutdown.", "timeout", timeout)
	}
	// Final compute-usage flush after connections have drained to their natural
	// end (best-effort, nil-safe). See billing plan §5.3.
	if cp.computeMeter != nil {
		cp.computeMeter.Flush()
	}
	cp.shutdownRuntimeResources()
}

func (cp *ControlPlane) stopAcceptingPGConnections() {
	cp.closeMu.Lock()
	cp.closed = true
	cp.closeMu.Unlock()

	if cp.pgListener != nil {
		_ = cp.pgListener.Close()
	}
}

func (cp *ControlPlane) beginSessionDrain() {
	cp.sessionDraining.Store(true)
	cp.preReady.close()
	if cp.orgRouter != nil {
		cp.orgRouter.BeginDrain()
		return
	}
	if cp.sessions != nil {
		cp.sessions.BeginDrain()
	}
}

func (cp *ControlPlane) beginPreReadyHandshake(ctx context.Context) (context.Context, func() bool, error) {
	return cp.preReady.begin(ctx)
}

// waitForDrain blocks until pgwire reports zero in-flight work or the timeout
// fires. timeout == 0 means
// unbounded — k8s terminationGracePeriodSeconds becomes the only wall.
// Returns true on clean drain, false on timeout.
func (cp *ControlPlane) waitForDrain(timeout time.Duration) bool {
	ctx := context.Background()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	pgDone := make(chan struct{})
	go func() {
		cp.wg.Wait()
		close(pgDone)
	}()

	select {
	case <-ctx.Done():
		return false
	case <-pgDone:
		return true
	}
}

func (cp *ControlPlane) shutdownRuntimeResources() {
	slog.Info("Shutting down workers...")
	if cp.orgRouter != nil {
		cp.orgRouter.ShutdownAll()
	} else if cp.pool != nil {
		cp.pool.ShutdownAll()
	}

	if cp.rebalancer != nil {
		cp.rebalancer.Stop()
	}

	// Shut down ACME managers if active
	if cp.acmeManager != nil {
		if err := cp.acmeManager.Close(); err != nil {
			slog.Warn("ACME manager shutdown error.", "error", err)
		}
	}
	if cp.acmeDNSManager != nil {
		if err := cp.acmeDNSManager.Close(); err != nil {
			slog.Warn("ACME DNS manager shutdown error.", "error", err)
		}
	}

	cp.stopQueryLogger()

	slog.Info("Control plane shutdown complete.")
}

func (cp *ControlPlane) isDraining() bool {
	return cp.sessionDraining.Load() || cp.upgradeDraining.Load() || (cp.runtimeTracker != nil && cp.runtimeTracker.Draining())
}

func (cp *ControlPlane) healthReady() bool {
	if cp == nil {
		return false
	}
	if cp.isDraining() {
		return false
	}
	return true
}

func (cp *ControlPlane) stopQueryLogger() {
	if cp.srv != nil {
		timeout := cp.cfg.ShutdownTimeout
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := cp.srv.StopQueryLogging(ctx); err != nil {
			slog.Warn("Query log shutdown deadline exceeded.", "error", err)
		}
	}
}

// handleUpgrade triggers a graceful upgrade via tableflip: stops subsystems
// that need exclusive ports, calls upg.Upgrade() to spawn the child process
// with inherited FDs, and on success lets the main goroutine proceed to drain.
func (cp *ControlPlane) handleUpgrade() {
	if !cp.reloading.CompareAndSwap(false, true) {
		slog.Warn("SIGUSR1 ignored, upgrade already in progress.")
		return
	}

	slog.Info("Received SIGUSR1, starting graceful upgrade.")

	// Stop metrics server before spawning the replacement so it can bind
	// to the same port.
	if cp.cfg.MetricsServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := cp.cfg.MetricsServer.Shutdown(ctx); err != nil {
			slog.Warn("Metrics server shutdown failed.", "error", err)
		}
		cancel()
	}
	if cp.apiServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := cp.apiServer.Shutdown(ctx); err != nil {
			slog.Warn("API server shutdown failed.", "error", err)
		}
		cancel()
	}

	// Stop ACME managers so the new CP can bind port 80 (HTTP-01) or
	// manage DNS records. Nil out after close so drainAfterUpgrade
	// doesn't double-close.
	if cp.acmeManager != nil {
		if err := cp.acmeManager.Close(); err != nil {
			slog.Warn("ACME manager shutdown failed.", "error", err)
		}
		cp.acmeManager = nil
	}
	if cp.acmeDNSManager != nil {
		if err := cp.acmeDNSManager.Close(); err != nil {
			slog.Warn("ACME DNS manager shutdown failed.", "error", err)
		}
		cp.acmeDNSManager = nil
	}

	if err := sdNotify("RELOADING=1"); err != nil {
		slog.Warn("sd_notify RELOADING failed.", "error", err)
	}

	// tableflip.Upgrade() spawns the child process with all Listen'd FDs
	// inherited, then blocks until the child calls Ready() or times out.
	if err := cp.upgrader.Upgrade(); err != nil {
		// tableflip requires the parent process to have fully exited before
		// the child can perform its own upgrade. If the parent is stuck
		// draining long-lived connections, kill it and retry.
		if strings.Contains(err.Error(), "parent hasn't exited") && cp.killStuckParent() {
			if retryErr := cp.upgrader.Upgrade(); retryErr == nil {
				slog.Info("Upgrade succeeded after terminating stuck parent.")
				cp.beginUpgradeDrain()
				cp.reloading.Store(false)
				return
			} else {
				err = retryErr
			}
		}

		slog.Error("Upgrade failed, recovering.", "error", err)
		cp.reloading.Store(false)
		if err := sdNotify("READY=1"); err != nil {
			slog.Warn("sd_notify READY (recovery) failed.", "error", err)
		}
		cp.recoverAfterFailedReload()
		return
	}

	slog.Info("Upgrade succeeded, child process is ready. Draining connections.")
	cp.beginUpgradeDrain()
	cp.reloading.Store(false)
	// upg.Exit() channel closes now, triggering drainAfterUpgrade in the main goroutine.
}

// killStuckParent sends SIGTERM (then SIGKILL) to the tableflip parent process
// that failed to exit after the previous upgrade. Returns true if the parent
// was found and terminated (or was already dead).
func (cp *ControlPlane) killStuckParent() bool {
	if cp.parentPID <= 1 {
		return false
	}

	// Verify the parent is still alive.
	if err := syscall.Kill(cp.parentPID, 0); err != nil {
		slog.Info("Tableflip parent already exited.", "parent_pid", cp.parentPID)
		return true
	}

	slog.Warn("Tableflip parent still alive, sending SIGTERM to unblock upgrade.", "parent_pid", cp.parentPID)
	_ = syscall.Kill(cp.parentPID, syscall.SIGTERM)

	// Wait up to 15 seconds for graceful exit.
	deadline := time.After(15 * time.Second)
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := syscall.Kill(cp.parentPID, 0); err != nil {
				slog.Info("Tableflip parent exited after SIGTERM.", "parent_pid", cp.parentPID)
				return true
			}
		case <-deadline:
			slog.Warn("Tableflip parent did not exit after SIGTERM, sending SIGKILL.", "parent_pid", cp.parentPID)
			_ = syscall.Kill(cp.parentPID, syscall.SIGKILL)
			time.Sleep(1 * time.Second)
			return true
		}
	}
}

func (cp *ControlPlane) beginUpgradeDrain() {
	cp.upgradeDraining.Store(true)
	cp.beginSessionDrain()
}

// drainAfterUpgrade is called after a successful tableflip upgrade. It stops
// accepting new connections, waits for in-flight connections to finish, shuts
// down workers, and exits.
func (cp *ControlPlane) drainAfterUpgrade() {
	// Stop accepting new connections. The new CP has its own listener copy
	// (inherited via tableflip), so closing ours doesn't affect it.
	cp.stopAcceptingPGConnections()
	cp.beginSessionDrain()

	// Wait for in-flight connections to finish (with timeout)
	drainDone := make(chan struct{})
	go func() {
		cp.wg.Wait()
		close(drainDone)
	}()

	select {
	case <-drainDone:
		slog.Info("All connections drained after upgrade.")
	case <-time.After(cp.cfg.HandoverDrainTimeout):
		slog.Warn("Upgrade drain timeout, forcing exit.", "timeout", cp.cfg.HandoverDrainTimeout)
	}

	// Shut down workers
	if cp.orgRouter != nil {
		cp.orgRouter.ShutdownAll()
	} else if cp.pool != nil {
		cp.pool.ShutdownAll()
	}
	cp.stopQueryLogger()

	// Give systemd time to process the MAINPID notification before we exit.
	if os.Getenv("NOTIFY_SOCKET") != "" {
		time.Sleep(2 * time.Second)
	}

	slog.Info("Old control plane exiting after upgrade.")
	cliboot.FlushLogging()
	os.Exit(0)
}

// recoverAfterFailedReload restores all subsystems that were shut down in the
// SIGUSR1 handler when the new CP fails to complete the upgrade.
func (cp *ControlPlane) recoverAfterFailedReload() {
	cp.recoverMetricsAfterFailedReload()
	cp.recoverACMEAfterFailedReload()
}

func (cp *ControlPlane) recoverMetricsAfterFailedReload() {
	if cp.cfg.MetricsServer == nil {
		return
	}

	// The old http.Server is in a "closed" state after Shutdown() and cannot
	// be restarted. Create a fresh one on the same address.
	addr := cp.cfg.MetricsServer.Addr
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	// Addr is informational only now that Serve takes a listener, but the recovery
	// path rebinds from it, so it has to stay populated.
	newSrv := &http.Server{Addr: addr, Handler: mux}
	cp.cfg.MetricsServer = newSrv
	go func() {
		ln, err := netlisten.Listen("tcp", addr)
		if err != nil {
			slog.Warn("Recovered metrics listener error.", "addr", addr, "error", err)
			return
		}
		slog.Info("Recovered metrics server after reload failure.", "addr", addr)
		if err := newSrv.Serve(ln); err != nil && err != http.ErrServerClosed {
			slog.Warn("Recovered metrics server error.", "error", err)
		}
	}()
}

func (cp *ControlPlane) recoverACMEAfterFailedReload() {
	if cp.cfg.ACMEDomain == "" {
		return
	}

	if cp.cfg.ACMEDNSProvider != "" {
		// DNS-01 mode
		mgr, err := server.NewACMEDNSManager(cp.cfg.ACMEDomain, cp.cfg.ACMEEmail, cp.cfg.ACMEDNSZoneID, cp.cfg.ACMECacheDir)
		if err != nil {
			slog.Error("Failed to recover ACME DNS manager after reload failure.", "error", err)
			return
		}
		cp.acmeDNSManager = mgr
		cp.tlsConfig = mgr.TLSConfig()
		slog.Info("Recovered ACME DNS manager after reload failure.")
		return
	}

	// HTTP-01 mode
	mgr, err := server.NewACMEManager(cp.cfg.ACMEDomain, cp.cfg.ACMEEmail, cp.cfg.ACMECacheDir, ":80")
	if err != nil {
		slog.Error("Failed to recover ACME manager after reload failure.", "error", err)
		return
	}
	cp.acmeManager = mgr
	cp.tlsConfig = mgr.TLSConfig()
	slog.Info("Recovered ACME manager after reload failure.")
}

package server

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"time"

	"github.com/posthog/duckgres/server/observe"
	"github.com/posthog/duckgres/server/sessionmeta"
	"github.com/posthog/duckgres/server/wire"
	"github.com/posthog/duckgres/transpiler/transform"
)

// Exported wrappers for protocol functions used by the control plane worker.
// These delegate to the internal (lowercase) implementations.

func ReadStartupMessage(r io.Reader) (wire.StartupMessage, error) {
	return wire.ReadStartupMessage(r)
}

func ReadMessage(r io.Reader) (byte, []byte, error) {
	return wire.ReadMessage(r)
}

// ReadPasswordMessage reads the authentication response with the
// password-message limits (type checked before any allocation, length
// capped at wire.MaxPasswordMessageLength).
func ReadPasswordMessage(r io.Reader) ([]byte, error) {
	return wire.ReadPasswordMessage(r)
}

// AuthHandshakeReadTimeout bounds the reads of the startup packet and the
// password message that follow the TLS handshake. Callers arm it once TLS is
// up and clear it as soon as the credentials are in hand.
func AuthHandshakeReadTimeout() time.Duration {
	return startupReadTimeout
}

// PasswordReadFailure maps an error from ReadPasswordMessage to the FATAL
// response to send (best effort) before closing the connection. ok is false
// for transport errors, which get no response.
func PasswordReadFailure(err error) (code, message string, ok bool) {
	var unexpected *wire.UnexpectedMessageError
	if errors.As(err, &unexpected) {
		return "28000", "expected password message", true
	}
	var frameErr *wire.FrameError
	if errors.As(err, &frameErr) {
		return "08P01", "invalid password message length", true
	}
	return "", "", false
}

func WriteAuthOK(w io.Writer) error {
	return wire.WriteAuthOK(w)
}

func WriteAuthCleartextPassword(w io.Writer) error {
	return wire.WriteAuthCleartextPassword(w)
}

func WriteReadyForQuery(w io.Writer, txStatus byte) error {
	return wire.WriteReadyForQuery(w, txStatus)
}

func WriteErrorResponse(w io.Writer, severity, code, message string) error {
	return wire.WriteErrorResponse(w, severity, code, message)
}

func WriteParameterStatus(w io.Writer, name, value string) error {
	return wire.WriteParameterStatus(w, name, value)
}

func WriteBackendKeyData(w io.Writer, pid, secretKey int32) error {
	return wire.WriteBackendKeyData(w, pid, secretKey)
}

// NewClientConn creates a clientConn with pre-initialized fields for use by
// the control plane worker. The returned value is opaque (*clientConn) but
// can be used with SendInitialParams and RunMessageLoop.
func NewClientConn(s *Server, conn net.Conn, reader *bufio.Reader, writer *bufio.Writer,
	username, orgID, database, applicationName string, executor QueryExecutor, pid, secretKey int32, workerID int, workerPod string) *clientConn {

	ctx, cancel := context.WithCancel(context.Background())
	return &clientConn{
		server:          s,
		conn:            conn,
		reader:          reader,
		writer:          writer,
		username:        username,
		orgID:           orgID,
		database:        database,
		applicationName: applicationName,
		executor:        executor,
		pid:             pid,
		secretKey:       secretKey,
		passthrough:     s.cfg.PassthroughUsers[username],
		stmts:           make(map[string]*preparedStmt),
		portals:         make(map[string]*portal),
		cursors:         make(map[string]*cursorState),
		txStatus:        txStatusIdle,
		ctx:             ctx,
		cancel:          cancel,
		backendStart:    time.Now(),
		workerID:        workerID,
		workerPod:       workerPod,
	}
}

// DefaultControlPlaneIdleTimeout is the connection idle timeout the control
// plane applies when none is configured. In remote/process control-plane mode
// an idle client connection pins a worker (a scarce k8s pod or local process),
// so an idle connection is closed after this long — its message loop hits the
// read deadline, returns, and the worker is released back to the hot-idle pool.
// Operators override it with --idle-timeout (a negative value disables it).
//
// This was 60s, which reclaimed a pinned worker quickly but broke any client
// that pauses between statements. A batch client running its DAG across
// several parallel connections idles a connection whenever a thread waits on
// work elsewhere. It then finds the connection closed and reports a lost
// connection rather than an idle one — and a client cannot safely replay a
// write that may already have committed, so the failure reaches the user.
//
// 5m fixed the worst of that but still sat inside the gaps clients actually
// leave. Measured over a production deployment, the connections it reaped were
// not abandoned: the client came back a median of 8s after the reap and at
// worst 58s, so every observed idle gap fell between 5m00s and 5m58s. Those
// clients were missing the threshold by seconds and paying a cold worker
// respawn to get back, which is churn with no reclaim benefit — and only ~4%
// of reaps had no client return at all, so a longer window is not exposing
// many genuinely abandoned connections.
//
// 15m clears that cluster with margin for a slower run, and costs on the order
// of one continuously-held worker across the fleet. It is deliberately at the
// ceiling the accompanying test enforces: past this, an abandoned connection
// holds a pinned worker too long to justify by default. Deployments that want
// tighter worker density set --idle-timeout / DUCKGRES_IDLE_TIMEOUT; a client
// that needs longer asks for it per connection with duckgres.idle_timeout,
// bounded by DUCKGRES_CLIENT_IDLE_TIMEOUT_MAX.
//
// This is a frequency reduction, not a correctness fix: a client whose gap can
// exceed any finite timeout still needs to treat the reap as retryable.
const DefaultControlPlaneIdleTimeout = 15 * time.Minute

// NormalizeIdleTimeout resolves a configured connection idle timeout: zero means
// "unset" → use zeroDefault; a negative value means "explicitly disabled" → 0
// (no timeout); a positive value is used as-is. Shared by standalone (24h
// default) and the control plane (DefaultControlPlaneIdleTimeout).
func NormalizeIdleTimeout(configured, zeroDefault time.Duration) time.Duration {
	switch {
	case configured == 0:
		return zeroDefault
	case configured < 0:
		return 0
	default:
		return configured
	}
}

// ConnDetail is a redacted snapshot of one live client connection, for the
// admin live-query detail view. Query is the ALREADY-redacted current/last
// query (usersecrets.RedactForLog, same as pg_stat_activity) — callers must
// never expose raw SQL here.
type ConnDetail struct {
	PID             int32
	OrgID           string
	Username        string
	Database        string
	ApplicationName string
	ClientAddr      string
	ClientPort      int32
	WorkerID        int
	WorkerPod       string
	State           string // active | idle | idle in transaction | idle in transaction (aborted)
	Query           string // redacted current/last query ("" when idle)
	BackendStart    time.Time
	QueryStart      time.Time // zero when no query is in flight
}

// ConnDetailByPID returns a redacted snapshot of the live connection for pid,
// or ok=false if no such connection is registered on this server. Used by the
// control-plane admin API to render the live-query detail view.
func (s *Server) ConnDetailByPID(pid int32) (ConnDetail, bool) {
	if s == nil {
		return ConnDetail{}, false
	}
	s.connsMu.RLock()
	c, ok := s.conns[pid]
	s.connsMu.RUnlock()
	if !ok {
		return ConnDetail{}, false
	}
	return c.connDetail(), true
}

// ConnDetailByWorkerID returns a redacted snapshot of the live connection bound
// to the given control-plane worker id, or ok=false if none is registered here.
//
// Worker ids are CLUSTER-UNIQUE (config-store issued) and there is exactly one
// session per worker, so this is the collision-free address for the admin
// live-query detail. PID is NOT safe: the CP allocates backend pids per-org
// (every org's SessionManager starts at 1000), so two orgs can share a pid and a
// lookup keyed by pid can return the wrong org's connection. A negative workerID
// (standalone / transient describe conns) never matches.
func (s *Server) ConnDetailByWorkerID(workerID int) (ConnDetail, bool) {
	if s == nil || workerID < 0 {
		return ConnDetail{}, false
	}
	s.connsMu.RLock()
	defer s.connsMu.RUnlock()
	for _, c := range s.conns {
		if c.workerID == workerID {
			return c.connDetail(), true
		}
	}
	return ConnDetail{}, false
}

// ConnLiveSummary is the per-connection live state the admin Live list needs:
// the pg_stat_activity-style State and the current-query start. State is
// "active" when a query is in flight; anything else means no in-flight query.
type ConnLiveSummary struct {
	State      string    // active | idle | idle in transaction | idle in transaction (aborted)
	QueryStart time.Time // zero when no query is in flight
}

// ConnSummariesByWorkerID returns a one-pass snapshot of every live connection
// keyed by cluster-unique worker id: its state and current-query start. Used to
// attach running-query duration AND the active/idle state to the live list in a
// single lock acquisition (keyed on worker id, not the collision-prone per-org
// pid). Connections with no worker (standalone / transient) are omitted.
func (s *Server) ConnSummariesByWorkerID() map[int]ConnLiveSummary {
	if s == nil {
		return nil
	}
	s.connsMu.RLock()
	defer s.connsMu.RUnlock()
	out := make(map[int]ConnLiveSummary, len(s.conns))
	for _, c := range s.conns {
		if c.workerID < 0 {
			continue
		}
		sum := ConnLiveSummary{State: c.connState()}
		if qs, ok := c.queryStart.Load().(time.Time); ok && !qs.IsZero() {
			sum.QueryStart = qs
		}
		out[c.workerID] = sum
	}
	return out
}

// SetConnectionWorkerSize records the provisioned worker pod size (in
// milli-units) on a control-plane connection for compute-usage billing.
// millicores == 0 means the size is unknown (non-remote / standalone) and
// metering is skipped. Constant for the connection's life, except that tier
// escalation may raise it once (largest size wins) from the message-loop
// goroutine — the same goroutine that reads it at teardown.
func SetConnectionWorkerSize(cc *clientConn, millicores, mib int64) {
	if cc != nil {
		cc.workerMillicores = millicores
		cc.workerMiB = mib
	}
}

// SetConnectionExploratory marks a control-plane connection as starting on
// the exploratory small worker and installs the switcher used to escalate it.
// Call before RunMessageLoop; the switcher runs on the message-loop goroutine.
func SetConnectionExploratory(cc *clientConn, switcher WorkerSwitcher) {
	if cc != nil {
		cc.onExploratoryWorker = true
		cc.workerSwitcher = switcher
	}
}

// SetSessionActivator installs the lazy first-acquisition hook on a
// control-plane connection created WITHOUT a worker (exploratory tier only).
// Call before RunMessageLoop; the activator runs on the message-loop goroutine.
// The connection must have been built with a nil executor — SetSessionActivator
// on a connection that already has one is inert by construction, since
// ensureSessionActive never replaces a live executor. See SessionActivator.
func SetSessionActivator(cc *clientConn, a SessionActivator) {
	if cc != nil {
		cc.sessionActivator = a
	}
}

// MarkConnectionPinned takes a connection off the exploratory tier WITHOUT a
// worker switch — used by the control-plane activator when the very first
// statement is already a pinning one and it therefore acquired the standard
// profile directly. Without this the connection would still believe it is on
// the small worker and escalate (destroy + re-acquire) one statement later.
func MarkConnectionPinned(cc *clientConn) {
	if cc != nil {
		cc.onExploratoryWorker = false
	}
}

// SetPendingS3CacheOption parks a connect-time `-c duckgres.s3_cache=...`
// startup option (already validated with ValidateS3CacheOption) on a lazily
// activated connection. The option cannot be applied at connect — there is no
// worker to swap the S3 transport on — so ensureSessionActive applies it right
// after the activator installs the executor. A failure there fails the
// activation, which is connection-fatal, matching the eager path's refusal.
//
// Do NOT reach for ApplyConnectionS3CacheOption from inside an activator: at
// that point the executor is still nil, the worker swap silently no-ops, and
// the session flag flips anyway.
func SetPendingS3CacheOption(cc *clientConn, raw string) {
	if cc != nil {
		cc.pendingS3Cache = raw
		cc.hasPendingS3Cache = true
	}
}

// SetConnectionWorkerTTLControl installs the control-plane capability behind
// the `duckgres.worker_ttl` session GUC on a remote/k8s connection. Call
// before RunMessageLoop; the hooks run on the message-loop goroutine (the
// same one that handles SET/SHOW and tier escalation), so they are
// single-threaded with statement handling. Connections without it
// (standalone, process backend) get session-state-only SET/SHOW.
func SetConnectionWorkerTTLControl(cc *clientConn, ctl *WorkerTTLControl) {
	if cc != nil {
		cc.workerTTLCtl = ctl
	}
}

// SetConnectionDatabase updates the PostgreSQL-visible database name for a
// control-plane connection after the fact. The eager connect path knows the
// resolved catalog before it builds the connection; the lazily-activated path
// learns it only when the session is created, so the activator restamps it.
func SetConnectionDatabase(cc *clientConn, database string) {
	if cc != nil {
		cc.database = database
	}
}

// SetConnectionTeamID records the PostHog Team.id this connection is attributed
// to for product analytics (query_initiated / query_completed / query_failed),
// giving those per-org events a PostHog-native key. Resolved from the config
// snapshot at setup (the connecting user's team, else the org's oldest team);
// 0 when unknown or non-multitenant. Constant for the connection's life.
func SetConnectionTeamID(cc *clientConn, teamID int64) {
	if cc != nil {
		cc.teamID = teamID
	}
}

// SetConnectionIdleTimeout applies a previously validated connect-time client
// idle-timeout request. The control plane calls this before RunMessageLoop.
func SetConnectionIdleTimeout(cc *clientConn, timeout time.Duration) {
	if cc != nil && timeout > 0 {
		cc.idleTimeout = timeout
	}
}

// ConnectionBilling returns the data needed to meter one connection's
// compute-usage at teardown: the org, the authenticated username (used to
// resolve the informational team id stamped onto the bucket — the user's own
// team when it has one, else the org's oldest team), the session's query
// source (the `duckgres.query_source` GUC — "standard" unless the client set
// it), the provisioned worker size in milli-units, and the connection's
// elapsed lifetime. millicores == 0 means metering should be skipped (unknown
// worker size). Call at the same teardown point as CloseConnectionMetrics. A
// mid-connection GUC change is not split: the whole connection is metered
// under the final value (documented in docs/design/billing-pull-api.md).
//
// The query source is clamped to the closed {standard, endpoints} set as
// defense in depth: every set path already validates (22023 at SET / startup
// time), so a non-canonical value here means a validation bypass — degrade it
// to the default rather than writing unbounded-cardinality client input into
// the billing bucket key (and onward into billing exports).
func ConnectionBilling(cc *clientConn) (orgID, username, querySource string, millicores, mib int64, dur time.Duration) {
	if cc == nil {
		return "", "", "", 0, 0, 0
	}
	qs := cc.QuerySource()
	if qs != transform.QuerySourceStandard && qs != transform.QuerySourceEndpoints {
		// Should be unreachable. Log the length, not the value — it is
		// arbitrary client input.
		cc.logger().Warn("Non-canonical duckgres.query_source at billing teardown; degrading to default.",
			"value_len", len(qs))
		qs = defaultQuerySource
	}
	return cc.orgID, cc.username, qs, cc.workerMillicores, cc.workerMiB, time.Since(cc.backendStart)
}

// CancelClientConn cancels the context of a clientConn.
func CancelClientConn(cc *clientConn) {
	if cc.cancel != nil {
		cc.cancel()
	}
}

// SetCatalogUseRewrite records whether this session should expand a bare
// `USE ducklake` into its reliable two-part target. This is not
// masking — the catalog name is real; it only works around DuckDB's
// bare-catalog `USE` resolution.
func SetCatalogUseRewrite(cc *clientConn, enabled bool) {
	if cc != nil {
		cc.catalogUseRewrite = enabled
	}
}

// SetPassthrough flips this session into passthrough mode (bypasses the SQL
// transpiler + pg_catalog). The control plane resolves the per-org flag from
// the config store after auth and calls this before the message loop starts.
// Single-tenant mode keeps using server.Config.PassthroughUsers and never
// calls this.
func SetPassthrough(cc *clientConn, enabled bool) {
	if cc != nil {
		cc.passthrough = enabled
	}
}

// SetQueryAccessPolicy binds a fail-closed project policy before the message
// loop starts and prevents scoped sessions from bypassing the SQL layer.
// nil keeps root and internal users unrestricted.
func SetQueryAccessPolicy(cc *clientConn, policy *QueryAccessPolicy) {
	if cc != nil {
		cc.queryAccessPolicy = policy
		if policy != nil {
			cc.passthrough = false
		}
	}
}

// SetConnectionPhysicalCatalog records the resolved DuckDB catalog for
// control-plane proxy connections. The PostgreSQL-visible database remains on
// clientConn.database; this value is used only for execution/transpiler policy.
func SetConnectionPhysicalCatalog(cc *clientConn, catalog string) {
	if cc != nil {
		cc.physicalCatalog = catalog
	}
}

// HasAttachedCatalog and InitSessionDatabaseMetadata moved to
// server/sessionmeta. Re-exports kept here for the dozen call sites in
// the control plane and elsewhere; new code should import server/sessionmeta
// directly.
var (
	HasAttachedCatalog          = sessionmeta.HasAttachedCatalog
	InitSessionDatabaseMetadata = sessionmeta.InitSessionDatabaseMetadata
)

// SendInitialParams sends the initial parameter status messages and backend key data.
func SendInitialParams(cc *clientConn) {
	cc.sendInitialParams()
}

// RunMessageLoop runs the main message loop for a client connection.
// It cancels the connection context when the loop exits, ensuring in-flight
// query contexts (and any gRPC calls derived from them) are cancelled promptly.
func RunMessageLoop(cc *clientConn) error {
	cc.ensureConnectionContext()
	defer cc.cancel()
	cc.server.registerConn(cc)
	defer cc.server.unregisterConn(cc.pid)
	return cc.messageLoop()
}

// CloseConnectionMetrics records the completed connection's lifetime in the
// duckgres_connection_duration_seconds histogram (per org) and returns the
// elapsed duration so the caller can log it. Call exactly once per connection
// at teardown. backendStart is always set in NewClientConn, so the duration is
// always meaningful for control-plane connections.
func CloseConnectionMetrics(cc *clientConn) time.Duration {
	d := time.Since(cc.backendStart)
	observe.ObserveConnectionDuration(cc.orgID, d.Seconds())
	return d
}

// InitMinimalServer initializes a Server struct with minimal fields for use
// in control plane worker sessions.
func InitMinimalServer(s *Server, cfg Config, queryCancelCh <-chan struct{}) {
	s.cfg = cfg
	s.activeQueries = make(map[BackendKey]context.CancelFunc)
	s.duckLakeSem = make(chan struct{}, 1)
	s.externalCancelCh = queryCancelCh
	s.conns = make(map[int32]*clientConn)
	s.recentErrors = newRecentErrorRing(0)
	s.protocolBudget = NewProtocolMemoryBudget(cfg.ProtocolMemoryBudget)
}

// ProtocolBudget returns the server's shared protocol memory budget.
func ProtocolBudget(s *Server) *ProtocolMemoryBudget {
	if s == nil {
		return nil
	}
	return s.protocolBudget
}

// GenerateSecretKey re-exports wire.GenerateSecretKey so existing callers
// that imported it from server keep compiling. New code should use
// server/wire directly.
var GenerateSecretKey = wire.GenerateSecretKey

// SetQueryLogger sets the query logger on a Server. Used by the control plane
// to attach a query logger to the minimal server after creation.
func SetQueryLogger(s *Server, ql *QueryLogger) {
	s.queryLogger = ql
	s.queryLogSink = ql
}

// SetQueryLogSink sets the active query-log sink on a Server.
func SetQueryLogSink(s *Server, sink QueryLogSink) {
	s.queryLogSink = sink
	if ql, ok := sink.(*QueryLogger); ok {
		s.queryLogger = ql
	} else {
		s.queryLogger = nil
	}
}

// StopQueryLogging drains and stops the active query-log sink, if any.
func (s *Server) StopQueryLogging(ctx context.Context) error {
	if s == nil {
		return nil
	}
	ctx, cancel := queryLogStopContext(ctx, 30*time.Second)
	defer cancel()
	if s.queryLogSink != nil {
		err := s.queryLogSink.StopContext(ctx)
		s.queryLogSink = nil
		s.queryLogger = nil
		return err
	}
	if s.queryLogger != nil {
		err := s.queryLogger.StopContext(ctx)
		s.queryLogger = nil
		return err
	}
	return nil
}

// SetUserSecretManager installs the per-user persistent secret manager on a
// Server. Used by the multitenant control plane after the config store is up.
// Must be called before the server starts accepting connections.
func SetUserSecretManager(s *Server, mgr UserSecretManager) {
	s.cfg.UserSecrets = mgr
}

// SetPostgresFederationManager installs the control plane's Postgres
// federation manager on a Server. Must be called before the server starts
// accepting connections.
func SetPostgresFederationManager(s *Server, mgr PostgresFederationManager) {
	s.cfg.PostgresFederationManager = mgr
}

// UserSecretManager returns the installed per-user persistent secret manager
// (nil when the feature is not configured).
func (s *Server) UserSecretManager() UserSecretManager {
	return s.cfg.UserSecrets
}

// QueryLogger returns the server's query logger (may be nil).
func (s *Server) QueryLogger() *QueryLogger {
	return s.queryLogger
}

// SetProgressFn sets the progress lookup function on a Server.
// Used by the control plane to provide cached query progress from worker health checks.
func SetProgressFn(s *Server, fn func(pid int32) (pct float64, rows, totalRows uint64, stalled bool)) {
	s.progressFn = fn
}

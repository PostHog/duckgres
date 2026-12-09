package controlplane

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/posthog/duckgres/controlplane/configstore"
	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/pgfederation"
	"go.opentelemetry.io/otel/attribute"
)

var ErrTooManyConnections = errors.New("too many connections")
var ErrSessionManagerDraining = errors.New("session manager is draining")

// SessionProgress holds cached query progress from a worker health check.
type SessionProgress struct {
	Percentage float64
	Rows       uint64
	TotalRows  uint64
	Stalled    bool
}

// ManagedSession tracks a client session bound to a worker.
type ManagedSession struct {
	PID          int32
	Username     string // org user the session was created for (for admin slicing/attribution)
	WorkerID     int
	Protocol     string    // "postgres" or "admin"
	StartedAt    time.Time // when the session was created (UTC); surfaced in the Live view
	SessionToken string
	Executor     *flightclient.FlightExecutor
	connCloser   io.Closer // TCP connection, closed on worker crash to unblock the message loop
	lease        connectionLease

	// Cached query progress from worker health checks.
	queryProgress atomic.Value // stores *SessionProgress (or nil)
}

// globalNextPID hands out backend PIDs that are unique across the WHOLE control
// plane process, not per-org. SessionManagers are per-org, but every client
// connection registers into the ONE server.conns map keyed by pid, so per-org
// pids (each manager starting at 1000) collided: two orgs' connections at the
// same pid value would shadow each other in that map, corrupting
// pg_stat_activity, cancel-by-pid routing, and any pid-keyed lookup. A single
// process-global counter makes pids unique within the CP and eliminates the
// collision. (Cross-CP pids can still coincide, but each CP has its own conns
// map; cross-CP addressing uses the cluster-unique worker id.)
var globalNextPID = func() *atomic.Int32 {
	v := new(atomic.Int32)
	v.Store(1000) // start above typical OS PIDs
	return v
}()

// reservePID returns the next backend pid from counter, skipping 0. Backend pids
// are int32; after ~2.1B connections in one process the counter wraps and passes
// through 0, which the session-create path treats as "unset" (re-allocating and
// shipping a stale pid to the client → broken cancel for that one connection).
// Skipping 0 closes that wrap-time edge with a single extra Add. Negative values
// after wrap are still unique within the CP's conns map and are left as-is
// (reaching them needs a further ~2.1B connections, and a CP restarts on every
// deploy long before either bound).
func reservePID(counter *atomic.Int32) int32 {
	p := counter.Add(1)
	if p == 0 {
		p = counter.Add(1)
	}
	return p
}

// SessionManager tracks all active sessions and their worker assignments.
type SessionManager struct {
	mu         sync.RWMutex
	sessions   map[int32]*ManagedSession // PID → session
	byWorker   map[int][]int32           // workerID → PIDs
	pool       WorkerPool
	rebalancer *MemoryRebalancer
	lifecycle  *sessionLifecycle
	// log carries the manager's org identity (multi-tenant: one manager per
	// org stack) so every session/worker lifecycle line is org-filterable.
	log *slog.Logger

	maxConnections int
	activeSlots    int
	waiters        []*connectionWaiter
	limiter        connectionLimiter
	resourceLimits func(username string) configstore.OrgResourceLimits
	requestedVCPUs func(profile *WorkerProfile) (int, error)

	// userSecretLoader returns the user's persistent CREATE SECRET statements
	// (decrypted) to replay on a worker at session creation. nil outside the
	// multitenant/remote backend. A loader error must not block the session:
	// callers log and continue without secrets.
	userSecretLoader func(ctx context.Context, username string) ([]string, error)
	// federationExpecter returns the federated Postgres catalogs the user
	// relies on, from the user's stored secret statements. nil = none.
	// It also returns the statements to replay (the input minus federation secrets).
	federationExpecter func(username string, statements []string) ([]pgfederation.Expected, []string)
}

type connectionWaiter struct {
	ready   chan struct{}
	granted bool
	err     error
}

// NewSessionManager creates a new session manager.
func NewSessionManager(pool WorkerPool, rebalancer *MemoryRebalancer) *SessionManager {
	return NewOrgSessionManager(pool, rebalancer, "")
}

// NewOrgSessionManager builds a SessionManager whose log lines all carry the
// owning org (multi-tenant remote backend: one manager per org stack).
func NewOrgSessionManager(pool WorkerPool, rebalancer *MemoryRebalancer, orgID string) *SessionManager {
	log := slog.Default()
	if orgID != "" {
		log = log.With("org", orgID)
	}
	sm := &SessionManager{
		sessions:   make(map[int32]*ManagedSession),
		byWorker:   make(map[int][]int32),
		pool:       pool,
		rebalancer: rebalancer,
		lifecycle:  newSessionLifecycle(),
		log:        log,
	}
	return sm
}

// SetMaxConnections sets the maximum connections for this SessionManager.
func (sm *SessionManager) SetMaxConnections(n int) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.maxConnections = n
	sm.grantWaitersLocked()
}

// SetUserSecretLoader installs the per-user persistent-secret loader used at
// session creation (multitenant/remote backend only).
func (sm *SessionManager) SetUserSecretLoader(loader func(ctx context.Context, username string) ([]string, error)) {
	sm.userSecretLoader = loader
}

// SetConnectionLimiter replaces the local process limiter with a cluster-wide
// admission limiter. Local session maps still track only this control-plane's
// live sessions.
// SetFederationExpecter installs the lookup of the federated Postgres catalogs
// a user's sessions expect on their worker.
func (sm *SessionManager) SetFederationExpecter(fn func(username string, statements []string) ([]pgfederation.Expected, []string)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.federationExpecter = fn
}

func (sm *SessionManager) SetConnectionLimiter(limiter connectionLimiter) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.limiter = limiter
}

// SetResourceLimitsProvider installs the dynamic org/user resource-limit lookup
// used by the runtime limiter. The callback must be safe for concurrent use.
func (sm *SessionManager) SetResourceLimitsProvider(fn func(username string) configstore.OrgResourceLimits) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.resourceLimits = fn
}

// SetRequestedVCPUsResolver installs the worker-profile-to-vCPU resolver used
// for resource admission. nil means every session costs one vCPU.
func (sm *SessionManager) SetRequestedVCPUsResolver(fn func(profile *WorkerProfile) (int, error)) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.requestedVCPUs = fn
}

// ReservePID generates a new unique PID for a session.
func (sm *SessionManager) ReservePID() int32 {
	return reservePID(globalNextPID)
}

func (sm *SessionManager) acquireSlot(ctx context.Context) error {
	_, err := sm.acquireConnectionSlot(ctx, 0, "", "postgres", nil)
	return err
}

func (sm *SessionManager) acquireConnectionSlot(ctx context.Context, pid int32, username string, protocol string, profile *WorkerProfile) (connectionLease, error) {
	sm.mu.Lock()
	if sm.lifecycle.isClosed() {
		sm.mu.Unlock()
		return nil, ErrSessionManagerDraining
	}
	limiter := sm.limiter
	resourceLimits := sm.resourceLimits
	requestedVCPUs := sm.requestedVCPUs
	sm.mu.Unlock()
	if limiter != nil {
		vcpus := 1
		if requestedVCPUs != nil {
			var err error
			vcpus, err = requestedVCPUs(profile)
			if err != nil {
				return nil, err
			}
		}
		if vcpus <= 0 {
			return nil, fmt.Errorf("requested vcpus must be positive, got %d", vcpus)
		}
		limits := func(user string) configstore.OrgResourceLimits {
			if resourceLimits == nil {
				return configstore.OrgResourceLimits{}
			}
			return resourceLimits(user)
		}
		lease, err := limiter.Acquire(ctx, connectionAdmissionRequest{
			PID:            pid,
			Username:       username,
			Protocol:       protocol,
			RequestedVCPUs: vcpus,
		}, limits)
		if err != nil {
			return nil, err
		}
		if sm.lifecycle.isClosed() {
			sm.releaseConnectionSlot(lease)
			return nil, ErrSessionManagerDraining
		}
		return lease, nil
	}

	sm.mu.Lock()
	if sm.lifecycle.isClosed() {
		sm.mu.Unlock()
		return nil, ErrSessionManagerDraining
	}
	if sm.maxConnections <= 0 || sm.activeSlots < sm.maxConnections {
		sm.activeSlots++
		sm.mu.Unlock()
		return nil, nil
	}
	waiter := &connectionWaiter{ready: make(chan struct{})}
	sm.waiters = append(sm.waiters, waiter)
	sm.mu.Unlock()

	select {
	case <-waiter.ready:
		if waiter.err != nil {
			return nil, waiter.err
		}
		return nil, nil
	case <-ctx.Done():
		sm.mu.Lock()
		defer sm.mu.Unlock()
		if waiter.granted {
			return nil, nil
		}
		sm.removeWaiterLocked(waiter)
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrTooManyConnections
		}
		return nil, ctx.Err()
	}
}

func (sm *SessionManager) releaseSlot() {
	sm.releaseConnectionSlot(nil)
}

func (sm *SessionManager) releaseConnectionSlot(lease connectionLease) {
	if lease != nil {
		releaseConnectionLease(lease)
		return
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	if sm.activeSlots > 0 {
		sm.activeSlots--
	}
	sm.grantWaitersLocked()
}

func (sm *SessionManager) grantWaitersLocked() {
	if sm.lifecycle.isClosed() {
		return
	}
	for len(sm.waiters) > 0 && (sm.maxConnections <= 0 || sm.activeSlots < sm.maxConnections) {
		waiter := sm.waiters[0]
		copy(sm.waiters, sm.waiters[1:])
		sm.waiters[len(sm.waiters)-1] = nil
		sm.waiters = sm.waiters[:len(sm.waiters)-1]
		sm.activeSlots++
		waiter.granted = true
		close(waiter.ready)
	}
}

func (sm *SessionManager) failWaitersLocked(err error) {
	for _, waiter := range sm.waiters {
		waiter.err = err
		close(waiter.ready)
	}
	clear(sm.waiters)
	sm.waiters = nil
}

func (sm *SessionManager) removeWaiterLocked(waiter *connectionWaiter) {
	for i, candidate := range sm.waiters {
		if candidate == waiter {
			copy(sm.waiters[i:], sm.waiters[i+1:])
			sm.waiters[len(sm.waiters)-1] = nil
			sm.waiters = sm.waiters[:len(sm.waiters)-1]
			return
		}
	}
}

// CreateSession acquires a worker from the configured pool, creates a session
// on it, and rebalances memory/thread limits across all active sessions.
// If pid is 0, a new one is generated.
func (sm *SessionManager) CreateSession(ctx context.Context, username string, pid int32, memoryLimit string, threads int, profile *WorkerProfile) (int32, *flightclient.FlightExecutor, error) {
	return sm.CreateSessionWithProtocol(ctx, username, pid, memoryLimit, threads, "postgres", profile)
}

func (sm *SessionManager) CreateSessionWithProtocol(ctx context.Context, username string, pid int32, memoryLimit string, threads int, protocol string, profile *WorkerProfile) (resultPID int32, resultExecutor *flightclient.FlightExecutor, resultErr error) {
	ctx, finishCreation, err := sm.beginSessionCreation(ctx)
	if err != nil {
		return 0, nil, err
	}
	defer func() {
		if !finishCreation() {
			return
		}
		if resultErr == nil && resultPID != 0 {
			// Drain can close the lifecycle just after createSessionOnWorker
			// publishes the session. Reclaim that raced success before returning
			// it to a client that shutdown has already rejected.
			sm.DestroySession(resultPID)
			resultPID = 0
			resultExecutor = nil
		}
		resultErr = ErrSessionManagerDraining
	}()

	lease, err := sm.acquireConnectionSlot(ctx, pid, username, protocol, profile)
	if err != nil {
		return 0, nil, err
	}
	success := false
	defer func() {
		if !success {
			sm.releaseConnectionSlot(lease)
		}
	}()

	memoryLimit, threads = sm.resolveSessionLimits(memoryLimit, threads)

	// Acquire a worker. Backend implementations may reuse warm workers, queue,
	// spawn, or return a typed capacity error when no worker is immediately available.
	observeControlPlaneWorkerQueueDepthDelta(1)
	defer observeControlPlaneWorkerQueueDepthDelta(-1)

	// Acquire a worker and create the session on it. Normally one pass. If the
	// worker rejects our session because it already holds its max session — a
	// CP↔worker accounting drift that must never happen under one-session-per-
	// worker — we do NOT fail the client for our own broken logic: recycle the
	// inconsistent worker and try a fresh one (bounded), logging loudly so the
	// drift is visible. ctx is the budget; each attempt also re-checks it.
	var lastCapDriftErr error
	federationStaleRecycles := 0
	for attempt := 1; attempt <= maxWorkerSessionCapDriftRetries+1; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}

		acquireStart := time.Now()
		actx, acquireSpan := server.Tracer().Start(ctx, "duckgres.worker_acquire")
		sm.log.Debug("Acquiring worker for session.", "pid", pid, "user", username, "attempt", attempt)
		worker, err := sm.pool.AcquireWorker(actx, profile)
		if err != nil {
			var capacityErr *WorkerCapacityExhaustedError
			if errors.As(err, &capacityErr) {
				missReason := capacityErr.missReason()
				observeControlPlaneWorkerAcquireFailure("worker_capacity_exhausted")
				observeControlPlaneWorkerAcquireFailure("worker_capacity_" + string(missReason))
				acquireSpan.SetAttributes(
					attribute.String("worker_capacity.reason", string(missReason)),
					attribute.Int("worker_capacity.retry_after_seconds", capacityRetrySeconds(capacityErr.RetryAfter)),
				)
				sm.log.Warn("Worker acquisition failed.",
					"pid", pid,
					"user", username,
					"duration", time.Since(acquireStart),
					"reason", missReason,
					"retry_after", capacityErr.RetryAfter,
					"retry_after_seconds", capacityRetrySeconds(capacityErr.RetryAfter),
					"error", err,
				)
			}
			acquireSpan.End()
			return 0, nil, fmt.Errorf("acquire worker: %w", err)
		}
		acquireSpan.End()
		sm.log.Debug("Worker acquired.", "pid", pid, "worker", worker.ID, "user", username, "duration", time.Since(acquireStart))

		newPID, exec, err := sm.createSessionOnWorker(actx, username, pid, memoryLimit, threads, worker, protocol, true, lease)
		if err == nil {
			success = true
			return newPID, exec, nil
		}
		switch {
		case isWorkerSessionCapError(err):
			// One-session-per-worker invariant violated: the CP scheduled this
			// worker believing it idle, but the worker still holds a session.
			// Loud ERROR + metric so we can find and fix the drift.
			observeWorkerSessionCapDrift()
			sm.log.Error("Worker rejected a CP-scheduled session at its session cap — one-session-per-worker accounting drift; recycling worker and re-acquiring.",
				"pid", pid,
				"user", username,
				"worker", worker.ID,
				"attempt", attempt,
				"error", err,
			)
		case isWorkerConnPoolTimeoutError(err):
			// The worker's single session connection never returned to its pool
			// (a previous session's cleanup is stuck) — the worker is WEDGED, and
			// because it still looks hot-idle, plain client retries deterministically
			// reuse it and fail again (observed live: 12 straight failures against
			// one worker). Recycle it and re-acquire a fresh one.
			observeWorkerConnPoolWedge()
			sm.log.Error("Worker session-create timed out acquiring its DB connection — wedged worker; recycling and re-acquiring.",
				"pid", pid,
				"user", username,
				"worker", worker.ID,
				"attempt", attempt,
				"error", err,
			)
		case isWorkerS3CacheRestoreError(err):
			// The worker couldn't restore the cache-proxy S3 transport a
			// previous session's `duckgres.s3_cache = off` left behind (the
			// mandatory pre-session restore in duckdbservice.CreateSession).
			// The worker fails the create rather than start the session in an
			// unknown transport state; a fresh (never-bypassed) worker's
			// restore is a no-op, so recycle and re-acquire instead of failing
			// the client — this is the retry the worker-side contract promises.
			sm.log.Warn("Worker failed to restore its S3 cache transport before session start; recycling and re-acquiring.",
				"pid", pid,
				"user", username,
				"worker", worker.ID,
				"attempt", attempt,
				"error", err,
			)
		case isWorkerFederationStaleError(err) && federationStaleRecycles < maxFederationStaleRecycles:
			// The worker attached its federated Postgres catalog from an older
			// secret, or not at all. The runtime lockdown stops it attaching
			// again, so replace it. A freshly activated worker reads the
			// current secret. These recycles have their own budget: after a
			// secret change every idle worker of the org is stale at once.
			federationStaleRecycles++
			attempt--
			sm.log.Info("Worker holds a stale Postgres federation catalog; recycling and re-acquiring.",
				"pid", pid,
				"user", username,
				"worker", worker.ID,
				"recycle", federationStaleRecycles,
			)
		default:
			return 0, nil, err
		}

		// Recycle (graceful drain via retire) so the worker leaves the
		// schedulable pool, and retry with a fresh worker.
		lastCapDriftErr = err
		sm.pool.RetireWorker(worker.ID)
	}

	// Exhausted retries — every fresh worker drifted, which means scheduling is
	// systemically broken. Surface a clear error rather than spinning.
	return 0, nil, fmt.Errorf("create session: worker session-cap drift persisted across %d attempts: %w", maxWorkerSessionCapDriftRetries+1, lastCapDriftErr)
}

// maxWorkerSessionCapDriftRetries bounds how many EXTRA fresh workers we try when
// a worker rejects a CP-scheduled session at its cap (one-session-per-worker
// accounting drift). Total attempts = this + 1. Small: a single drift is a rare
// race that a fresh worker fixes; persistent drift is a bug to surface, not spin on.
const maxWorkerSessionCapDriftRetries = 2

// maxFederationStaleRecycles bounds how many workers one session create may
// recycle because their federated Postgres catalog is stale.
const maxFederationStaleRecycles = 8

// isWorkerFederationStaleError reports whether err is a worker's refusal of a
// session because its federated Postgres catalog does not match the user's
// current secret (duckdbservice.checkExpectedFederation).
func isWorkerFederationStaleError(err error) bool {
	return err != nil && strings.Contains(err.Error(), pgfederation.ErrStaleWorker)
}

// isWorkerSessionCapError reports whether err is a worker's rejection of a new
// session because it already holds its configured maximum (MaxSessions). The
// worker maps this to gRPC ResourceExhausted with the duckdbservice message
// "max sessions reached (N)", which propagates through the wrapped error chain.
func isWorkerSessionCapError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "max sessions reached")
}

// isWorkerS3CacheRestoreError reports whether err is the worker-side failure
// to restore the cache-proxy S3 transport before a new session starts (a
// previous session's `duckgres.s3_cache = off` bypass that could not be
// undone; duckdbservice.CreateSession's "restore S3 cache transport before
// session start" error). The failed worker must not serve the session — its
// transport state is unknown — but a fresh worker's restore is a no-op, so
// this class is retried on a recycled acquisition instead of failing the
// client's connect.
func isWorkerS3CacheRestoreError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "restore S3 cache transport")
}

// isWorkerConnPoolTimeoutError reports whether err is the worker-side
// "failed to obtain connection from pool" session-create failure
// (duckdbservice acquires the single-session DB connection with a 30s
// timeout; see the MaxOpenConns=1 isolation contract). A worker returning
// this is wedged — its connection never came back from the previous
// session's cleanup — and because it parks hot-idle afterwards, plain
// client retries deterministically reuse it; it must be recycled instead.
func isWorkerConnPoolTimeoutError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "failed to obtain connection from pool")
}

func (sm *SessionManager) resolveSessionLimits(memoryLimit string, threads int) (string, int) {
	if sm.rebalancer == nil {
		return memoryLimit, threads
	}
	if memoryLimit == "" {
		memoryLimit = sm.rebalancer.MemoryLimit()
	}
	if threads <= 0 {
		threads = sm.rebalancer.PerSessionThreads()
	}
	return memoryLimit, threads
}

func (sm *SessionManager) beginSessionCreation(ctx context.Context) (context.Context, func() bool, error) {
	return sm.lifecycle.begin(ctx)
}

func (sm *SessionManager) createSessionOnWorker(ctx context.Context, username string, pid int32, memoryLimit string, threads int, worker *ManagedWorker, protocol string, retireOnFailure bool, lease connectionLease) (int32, *flightclient.FlightExecutor, error) {
	createStart := time.Now()
	sm.log.Info("Creating session on worker.",
		"pid", pid,
		"worker", worker.ID,
		"user", username,
		"protocol", protocol,
		"memory_limit", memoryLimit,
		"threads", threads,
		"owner_cp_instance_id", worker.OwnerCPInstanceID(),
		"owner_epoch", worker.OwnerEpoch(),
	)
	// Load the user's persistent secrets for replay. Failure to load degrades
	// to a session without user secrets (logged loudly) rather than a refused
	// connection: the config store being briefly unavailable must not lock
	// every returning user out of their warehouse.
	var secretStatements []string
	if sm.userSecretLoader != nil {
		var secretErr error
		secretStatements, secretErr = sm.userSecretLoader(ctx, username)
		if secretErr != nil {
			sm.log.Error("Failed to load user persistent secrets; session starts without them.",
				"pid", pid, "worker", worker.ID, "user", username, "error", secretErr)
		}
	}

	var expectedFederation []pgfederation.Expected
	if sm.federationExpecter != nil {
		expectedFederation, secretStatements = sm.federationExpecter(username, secretStatements)
	}

	sessionToken, secretWarnings, err := worker.CreateSessionWithFederation(ctx, username, memoryLimit, threads, secretStatements, expectedFederation, pid)
	if err != nil {
		sm.log.Warn("Failed to create session on worker.",
			"pid", pid,
			"worker", worker.ID,
			"user", username,
			"protocol", protocol,
			"duration", time.Since(createStart),
			"retire_on_failure", retireOnFailure,
			"error", err,
		)
		if retireOnFailure {
			sm.pool.RetireWorkerIfNoSessions(worker.ID)
		}
		return 0, nil, fmt.Errorf("create session on worker %d: %w", worker.ID, err)
	}

	for _, w := range secretWarnings {
		sm.log.Warn("User persistent secret replay warning.",
			"pid", pid, "worker", worker.ID, "user", username, "warning", w)
	}

	executor := flightclient.NewFlightExecutorFromClientWithQueryLogLimiter(
		worker.client,
		sessionToken,
		worker.workerQueryLogLimiter(),
	)
	executor.SetControlMetadata(worker.ID, worker.OwnerCPInstanceID(), worker.OwnerEpoch())

	if pid == 0 {
		pid = reservePID(globalNextPID)
	}

	session := &ManagedSession{
		PID:          pid,
		Username:     username,
		WorkerID:     worker.ID,
		Protocol:     protocol,
		StartedAt:    time.Now().UTC(),
		SessionToken: sessionToken,
		Executor:     executor,
		lease:        lease,
	}

	sm.mu.Lock()
	if sm.lifecycle.isClosed() {
		sm.mu.Unlock()
		sm.cleanupUnregisteredWorkerSession(worker, session)
		return 0, nil, ErrSessionManagerDraining
	}
	sm.sessions[pid] = session
	sm.byWorker[worker.ID] = append(sm.byWorker[worker.ID], pid)
	sessionCount := len(sm.sessions)
	workerSessionCount := len(sm.byWorker[worker.ID])
	sm.mu.Unlock()

	sm.log.Info("Session created on worker.",
		"pid", pid,
		"worker", worker.ID,
		"user", username,
		"protocol", protocol,
		"create_duration", time.Since(createStart),
		"session_count", sessionCount,
		"worker_session_count", workerSessionCount,
		"owner_cp_instance_id", worker.OwnerCPInstanceID(),
		"owner_epoch", worker.OwnerEpoch(),
	)
	if sm.rebalancer != nil {
		sm.rebalancer.RequestRebalance()
	}
	return pid, executor, nil
}

func (sm *SessionManager) cleanupUnregisteredWorkerSession(worker *ManagedWorker, session *ManagedSession) {
	if session.Executor != nil {
		_ = session.Executor.Close()
	}
	if worker != nil {
		var destroyErr error
		select {
		case <-worker.done:
		default:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			destroyErr = worker.DestroySession(ctx, session.SessionToken)
			if destroyErr != nil {
				sm.log.Warn("Failed to destroy unregistered worker session during drain.", "worker", worker.ID, "error", destroyErr)
			}
			cancel()
		}
		if destroyErr != nil {
			sm.pool.RetireWorker(worker.ID)
		} else {
			sm.pool.ReleaseWorker(worker.ID)
		}
	}
}

// DestroySession destroys a session, retires its dedicated worker, and rebalances
// memory/thread limits across remaining sessions.
func (sm *SessionManager) DestroySession(pid int32) {
	destroyStart := time.Now()
	sm.mu.Lock()
	session, sessionCount, workerSessionCount, ok := sm.detachSessionLocked(pid)
	if !ok {
		sm.mu.Unlock()
		sm.log.Warn("DestroySession called for unknown session.", "pid", pid)
		return
	}
	finishCleanup := sm.lifecycle.beginCleanup()
	sm.mu.Unlock()
	defer finishCleanup()

	sm.log.Info("Destroying session.",
		"pid", pid,
		"worker", session.WorkerID,
		"protocol", session.Protocol,
		"remaining_sessions", sessionCount,
		"remaining_worker_sessions", workerSessionCount,
	)

	// Close the executor
	if session.Executor != nil {
		_ = session.Executor.Close()
	}

	// Destroy session on worker (best effort, skip if worker already dead).
	// This must complete BEFORE ReleaseWorker so the next session doesn't
	// overlap with cleanup on the shared DuckDB instance (MaxOpenConns=1
	// enforces single-session isolation; releasing early would let a new
	// session block on db.Conn() or, worse, share catalog state).
	worker, ok := sm.pool.Worker(session.WorkerID)
	workerDestroyAttempted := false
	workerAlreadyDead := false
	var workerDestroyErr error
	if ok {
		select {
		case <-worker.done:
			workerAlreadyDead = true
			// Worker already dead, skip RPC
		default:
			workerDestroyAttempted = true
			workerDestroyStart := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			workerDestroyErr = worker.DestroySession(ctx, session.SessionToken)
			cancel()
			sm.log.Info("Worker session destroy RPC completed.",
				"pid", pid,
				"worker", session.WorkerID,
				"protocol", session.Protocol,
				"duration", time.Since(workerDestroyStart),
				"error", workerDestroyErr,
			)
		}
	}

	// A failed destroy means worker-side cleanup may still own the session's
	// sole DB connection. Never return that worker to the schedulable pool:
	// the next CreateSession would block on db.Conn() until its 30s timeout.
	if workerDestroyErr != nil {
		sm.pool.RetireWorker(session.WorkerID)
	} else {
		// Release the worker for reuse only after cleanup completed.
		sm.pool.ReleaseWorker(session.WorkerID)
	}
	sm.releaseSessionLease(session, "pid", pid)

	sm.log.Info("Session destroyed.",
		"pid", pid,
		"worker", session.WorkerID,
		"protocol", session.Protocol,
		"duration", time.Since(destroyStart),
		"worker_found", ok,
		"worker_already_dead", workerAlreadyDead,
		"worker_destroy_attempted", workerDestroyAttempted,
		"worker_destroy_error", workerDestroyErr,
	)

	// Rebalance remaining sessions
	if sm.rebalancer != nil {
		sm.rebalancer.RequestRebalance()
	}
}

// BeginDrain prevents new session creation and cancels every creation already
// in progress without disturbing established sessions. It is intentionally
// non-blocking: callers can continue waiting for established sessions to end
// naturally before invoking DestroyAllSessions for final teardown.
func (sm *SessionManager) BeginDrain() {
	sm.lifecycle.close()
	sm.mu.Lock()
	sm.failWaitersLocked(ErrSessionManagerDraining)
	sm.mu.Unlock()
}

// DestroyAllSessions destroys every active session without holding the manager
// lock while running per-session cleanup.
func (sm *SessionManager) DestroyAllSessions() {
	for {
		sm.BeginDrain()
		sm.mu.Lock()
		pids := sm.sessionPIDsLocked()
		sm.mu.Unlock()
		if len(pids) == 0 {
			sm.lifecycle.closeAndWait()
			return
		}
		for _, pid := range pids {
			sm.DestroySession(pid)
		}
	}
}

// DestroySessionsForUser tears down every active session owned by username (the
// per-user kill switch). Each DestroySession cancels the session's in-flight
// query (via the executor) and destroys the worker-side session; here we
// additionally force-close the client TCP connection so the client is dropped
// immediately rather than lingering until its next query returns ErrWorkerDead
// (mirrors OnWorkerCrash). Returns the number of sessions destroyed.
//
// Unlike DestroyAllSessions this does NOT close the manager lifecycle: the org
// stays open for other users, and (unless the user is also disabled) for the
// killed user's subsequent reconnects.
func (sm *SessionManager) DestroySessionsForUser(username string) int {
	type target struct {
		pid    int32
		closer io.Closer
	}
	sm.mu.Lock()
	var targets []target
	for pid, s := range sm.sessions {
		if s.Username == username {
			targets = append(targets, target{pid: pid, closer: s.connCloser})
		}
	}
	sm.mu.Unlock()

	for _, t := range targets {
		sm.DestroySession(t.pid)
		// Drop the client connection immediately. The deferred close in
		// handleConnection will also Close() this conn; a double close on a
		// socket is harmless (the error is discarded).
		if t.closer != nil {
			_ = t.closer.Close()
		}
	}
	return len(targets)
}

func (sm *SessionManager) sessionPIDsLocked() []int32 {
	pids := make([]int32, 0, len(sm.sessions))
	for pid := range sm.sessions {
		pids = append(pids, pid)
	}
	return pids
}

func (sm *SessionManager) detachSessionLocked(pid int32) (*ManagedSession, int, int, bool) {
	session, ok := sm.sessions[pid]
	if !ok {
		return nil, len(sm.sessions), 0, false
	}
	delete(sm.sessions, pid)
	sm.removeSessionFromWorkerLocked(session.WorkerID, pid)
	if session.lease == nil && sm.activeSlots > 0 {
		sm.activeSlots--
	}
	sm.grantWaitersLocked()
	return session, len(sm.sessions), len(sm.byWorker[session.WorkerID]), true
}

func (sm *SessionManager) removeSessionFromWorkerLocked(workerID int, pid int32) {
	pids := sm.byWorker[workerID]
	for i, p := range pids {
		if p == pid {
			pids = append(pids[:i], pids[i+1:]...)
			break
		}
	}
	if len(pids) == 0 {
		delete(sm.byWorker, workerID)
		return
	}
	sm.byWorker[workerID] = pids
}

func (sm *SessionManager) releaseSessionLease(session *ManagedSession, attrs ...any) {
	if session == nil || session.lease == nil {
		return
	}
	releaseConnectionLease(session.lease, attrs...)
}

func releaseConnectionLease(lease connectionLease, attrs ...any) {
	if err := lease.Release(context.Background()); err != nil {
		args := append([]any{"error", err}, attrs...)
		slog.Warn("Failed to submit org connection lease for reclamation.", args...)
	}
}

// OnWorkerCrash handles a worker crash by marking all affected executors as
// dead and notifying sessions. Executors are marked dead BEFORE the shared
// gRPC client is closed to prevent nil-pointer panics from concurrent RPCs.
// errorFn is called for each affected session to send an error to the client.
func (sm *SessionManager) OnWorkerCrash(workerID int, errorFn func(pid int32)) {
	sm.mu.Lock()
	pids := make([]int32, len(sm.byWorker[workerID]))
	copy(pids, sm.byWorker[workerID])

	// Mark all executors as dead first (under lock) so any concurrent RPC
	// sees the dead flag before the gRPC client is closed.
	for _, pid := range pids {
		if s, ok := sm.sessions[pid]; ok && s.Executor != nil {
			s.Executor.MarkDead()
		}
	}
	sm.mu.Unlock()

	sm.log.Warn("Worker crashed, notifying sessions.", "worker", workerID, "sessions", len(pids), "pids", pids)

	for _, pid := range pids {
		cleanupStart := time.Now()
		errorFn(pid)
		var executor *flightclient.FlightExecutor
		var connCloser io.Closer
		var session *ManagedSession
		var finishCleanup func()
		sm.mu.Lock()
		detached, remainingSessions, _, ok := sm.detachSessionLocked(pid)
		if ok {
			session = detached
			executor = detached.Executor
			connCloser = detached.connCloser
			finishCleanup = sm.lifecycle.beginCleanup()
		}
		sm.mu.Unlock()
		if executor != nil {
			_ = executor.Close()
		}
		// Close the TCP connection to unblock the message loop's read.
		// This causes the session goroutine to exit instead of looping
		// with ErrWorkerDead on every query. The deferred close in
		// handleConnection will also call Close() on the same conn;
		// that's harmless (net.Conn.Close on a closed socket returns
		// an error which is discarded).
		if connCloser != nil {
			_ = connCloser.Close()
		}
		sm.releaseSessionLease(session, "pid", pid)
		sm.log.Info("Worker crash session cleanup completed.",
			"pid", pid,
			"worker", workerID,
			"session_found", ok,
			"duration", time.Since(cleanupStart),
			"remaining_sessions", remainingSessions,
		)
		if ok {
			finishCleanup()
		}
	}

	sm.mu.Lock()
	delete(sm.byWorker, workerID)
	sm.mu.Unlock()

	// Rebalance remaining sessions after crash cleanup
	if sm.rebalancer != nil {
		sm.rebalancer.RequestRebalance()
	}
}

// SetConnCloser registers the client's TCP connection so it can be closed
// when the backing worker crashes. This unblocks the message loop's read,
// causing it to exit cleanly instead of looping on ErrWorkerDead.
func (sm *SessionManager) SetConnCloser(pid int32, closer io.Closer) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if s, ok := sm.sessions[pid]; ok {
		s.connCloser = closer
	}
}

// SessionCount returns the number of active sessions.
func (sm *SessionManager) SessionCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.sessions)
}

// SessionCountForWorker returns the number of sessions on a specific worker.
func (sm *SessionManager) SessionCountForWorker(workerID int) int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.byWorker[workerID])
}

// WorkerIDForPID returns the worker ID for a session, or -1 if not found.
func (sm *SessionManager) WorkerIDForPID(pid int32) int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if s, ok := sm.sessions[pid]; ok {
		return s.WorkerID
	}
	return -1
}

// SetWorkerTTLForPID overrides the hot-idle TTL of the worker bound to pid's
// session — the apply half of the `duckgres.worker_ttl` session GUC. It is a
// no-op success when the pool has no per-worker TTL (the process backend:
// its idle reaping is pool-global, and the GUC hook is only installed for the
// remote backend anyway). An error means the override did NOT take effect
// (the session or its worker is gone), so the caller must not update its
// session state.
func (sm *SessionManager) SetWorkerTTLForPID(pid int32, ttl time.Duration) error {
	sm.mu.RLock()
	s, ok := sm.sessions[pid]
	sm.mu.RUnlock()
	if !ok {
		return fmt.Errorf("no session for pid %d", pid)
	}
	pool, ok := sm.pool.(workerTTLPool)
	if !ok {
		return nil
	}
	if !pool.SetWorkerTTL(s.WorkerID, ttl) {
		return fmt.Errorf("worker %d is no longer in the pool", s.WorkerID)
	}
	return nil
}

// WorkerTTLForPID reports the hot-idle TTL the worker bound to pid's session
// would park with right now — the SHOW half of the `duckgres.worker_ttl`
// session GUC. ok=false when there is no session, no worker, or the pool has
// no per-worker TTL. A zero TTL with ok=true means the deployment default
// applies at reap time (the caller resolves it).
func (sm *SessionManager) WorkerTTLForPID(pid int32) (time.Duration, bool) {
	sm.mu.RLock()
	s, ok := sm.sessions[pid]
	sm.mu.RUnlock()
	if !ok {
		return 0, false
	}
	pool, ok := sm.pool.(workerTTLPool)
	if !ok {
		return 0, false
	}
	return pool.WorkerTTL(s.WorkerID)
}

// SessionForWorker returns the session bound to the given cluster-unique worker
// id, or ok=false if this stack has none. One session per worker, so the first
// (only) pid in the worker's index is authoritative. Used by the admin
// live-query detail to address a query by worker id instead of the per-org pid.
func (sm *SessionManager) SessionForWorker(workerID int) (*ManagedSession, bool) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	pids := sm.byWorker[workerID]
	if len(pids) == 0 {
		return nil, false
	}
	s, ok := sm.sessions[pids[0]]
	return s, ok
}

// ProtocolForPID returns the session interface ("postgres"/"admin"),
// or "" if not found. O(1) lookup for the admin live-query detail view.
func (sm *SessionManager) ProtocolForPID(pid int32) string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if s, ok := sm.sessions[pid]; ok {
		return s.Protocol
	}
	return ""
}

// WorkerPodNameForPID returns the K8s pod name of the worker hosting the
// session, or "" if not found or not running on K8s.
func (sm *SessionManager) WorkerPodNameForPID(pid int32) string {
	sm.mu.RLock()
	s, ok := sm.sessions[pid]
	sm.mu.RUnlock()
	if !ok {
		return ""
	}
	worker, ok := sm.pool.Worker(s.WorkerID)
	if !ok || worker == nil {
		return ""
	}
	return worker.PodName()
}

// WorkerProfile returns the pod-shape profile (cpu/memory/ttl) of a worker by
// ID, or false if the worker is not in the pool. The zero profile is the
// default profile (empty cpu/memory).
func (sm *SessionManager) WorkerProfile(workerID int) (WorkerProfile, bool) {
	w, ok := sm.pool.Worker(workerID)
	if !ok || w == nil {
		return WorkerProfile{}, false
	}
	return w.Profile(), true
}

// GetProgress returns the cached query progress for a session, or nil.
func (sm *SessionManager) GetProgress(pid int32) *SessionProgress {
	sm.mu.RLock()
	s, ok := sm.sessions[pid]
	sm.mu.RUnlock()
	if !ok {
		return nil
	}
	v := s.queryProgress.Load()
	if v == nil {
		return nil
	}
	return v.(*SessionProgress)
}

// UpdateProgress caches query progress data for sessions on the given worker.
// Called from the health check loop after parsing the worker's health check response.
// Progress keys are truncated session tokens (first 16 chars) to avoid leaking
// full bearer tokens in health check JSON.
func (sm *SessionManager) UpdateProgress(workerID int, progress map[string]*SessionProgress) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	for _, pid := range sm.byWorker[workerID] {
		s, ok := sm.sessions[pid]
		if !ok {
			continue
		}
		key := s.SessionToken
		if len(key) > 16 {
			key = key[:16]
		}
		if sp, ok := progress[key]; ok {
			s.queryProgress.Store(sp)
		}
	}
}

// SetProtocol updates the protocol label for an active session.
func (sm *SessionManager) SetProtocol(pid int32, protocol string) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	if s, ok := sm.sessions[pid]; ok {
		s.Protocol = protocol
	}
}

// AllSessions returns a snapshot of all active sessions.
// The returned slice is safe to iterate without holding the lock.
func (sm *SessionManager) AllSessions() []*ManagedSession {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	result := make([]*ManagedSession, 0, len(sm.sessions))
	for _, s := range sm.sessions {
		result = append(result, s)
	}
	return result
}

package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/pgfederation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ManagedWorker represents a duckdb-service worker process.
type ManagedWorker struct {
	ID                  int
	podName             string
	nodeName            string        //nolint:unused // only set in kubernetes remote backend; drives cache-locality-aware scheduling
	image               string        //nolint:unused // only set in kubernetes remote backend; carried through runtime store records
	profile             WorkerProfile //nolint:unused // only set in kubernetes remote backend; pod-shape this worker was spawned with (zero = default exclusive)
	cmd                 *exec.Cmd
	socketPath          string
	bearerToken         string
	client              *flightsql.Client
	queryLogLimiterOnce sync.Once
	queryLogLimiter     *flightclient.QueryLogLimiter
	parentListener      net.Listener    // CP-side listener; lifecycle managed by releaseSocket
	prebound            *preboundSocket // non-nil if using a pre-bound socket slot
	releaseOnce         sync.Once       // ensures releaseWorkerSocket body runs exactly once
	done                chan struct{}   // closed when process exits
	exitErr             error
	activeSessions      int       // Number of sessions currently assigned to this worker
	lastUsed            time.Time // Last time a session was destroyed on this worker
	sharedState         SharedWorkerState
	reservedAt          time.Time //nolint:unused // only set in kubernetes remote backend reservation path
	peakSessions        int       // High-water mark of concurrent sessions (for retirement metrics)
	// ownerEpoch is guarded by epochMu so cred-refresh's
	// "RefreshLease then SetOwnerEpoch" sequence appears atomic to
	// concurrent readers (notably ShutdownAll's lease minting).
	// Without the mutex, ShutdownAll could read the in-memory epoch
	// between the DB bump and the in-memory set, build a stale lease,
	// and CAS-miss against the now-advanced durable row.
	ownerEpoch              int64
	epochMu                 sync.Mutex
	ownerCPInstanceID       string
	hotIdleReclaimed        bool //nolint:unused // only set in kubernetes hot-idle reclaim path
	cachedActivationPayload any  //nolint:unused // *TenantActivationPayload, cached in kubernetes activation path
}

func (w *ManagedWorker) workerQueryLogLimiter() *flightclient.QueryLogLimiter {
	w.queryLogLimiterOnce.Do(func() {
		w.queryLogLimiter = flightclient.NewQueryLogLimiter()
	})
	return w.queryLogLimiter
}

// Profile returns the pod-shape profile this worker was spawned with (zero =
// default exclusive profile). Exposes the unexported field for the admin API.
func (w *ManagedWorker) Profile() WorkerProfile {
	return w.profile
}

// SharedState returns the additive shared worker lifecycle metadata for
// this worker. The zero value normalizes to an idle, unassigned worker.
func (w *ManagedWorker) SharedState() SharedWorkerState {
	return cloneSharedWorkerState(w.sharedState)
}

// SetSharedState updates the additive shared worker lifecycle metadata
// without changing existing session scheduling behavior.
func (w *ManagedWorker) SetSharedState(state SharedWorkerState) error {
	if err := state.Validate(); err != nil {
		return err
	}
	w.sharedState = cloneSharedWorkerState(state)
	return nil
}

func (w *ManagedWorker) OwnerEpoch() int64 {
	w.epochMu.Lock()
	defer w.epochMu.Unlock()
	return w.ownerEpoch
}

func (w *ManagedWorker) SetOwnerEpoch(epoch int64) {
	w.epochMu.Lock()
	defer w.epochMu.Unlock()
	w.ownerEpoch = epoch
}

func (w *ManagedWorker) IncrementOwnerEpoch() int64 {
	w.epochMu.Lock()
	defer w.epochMu.Unlock()
	w.ownerEpoch++
	return w.ownerEpoch
}

// RefreshOwnerEpochAtomic holds the per-worker epoch lock across the
// callback so the durable bump and the in-memory update appear atomic
// to concurrent readers. Used by the credential-refresh path: the
// callback performs the lifecycle.RefreshLease CAS and returns the new
// epoch; readers blocked on OwnerEpoch() during the callback see the
// new value the moment it lands.
//
// This closes the race where ShutdownAll could read the in-memory
// epoch between the durable bump and the in-memory set, build a stale
// lease, and CAS-miss against the now-advanced row.
//
// Latency note: the callback runs under the lock, and the
// credential-refresh callback does a single DB round-trip
// (BumpWorkerEpoch). Worst-case stall for any concurrent
// OwnerEpoch() reader on the same worker is one round-trip
// (~10ms in practice). Because the lock is per-worker, refreshing
// worker A does not block reads on worker B — but readers that
// hold the pool-wide K8sWorkerPool.mu (e.g. iterations in
// cleanDeadWorkersLocked) will serialize behind any in-flight
// refresh on the worker they're inspecting. If this latency budget
// ever becomes a problem, the path forward is to bound cred-refresh
// concurrency or move to a "refresh-in-progress" sentinel rather
// than a held mutex. Keep callback work tightly scoped to the
// durable round-trip. If the callback returns an error the
// in-memory epoch is left unchanged.
func (w *ManagedWorker) RefreshOwnerEpochAtomic(fn func(current int64) (int64, error)) error {
	w.epochMu.Lock()
	defer w.epochMu.Unlock()
	newEpoch, err := fn(w.ownerEpoch)
	if err != nil {
		return err
	}
	w.ownerEpoch = newEpoch
	return nil
}

func (w *ManagedWorker) OwnerCPInstanceID() string {
	return w.ownerCPInstanceID
}

func (w *ManagedWorker) SetOwnerCPInstanceID(cpInstanceID string) {
	w.ownerCPInstanceID = cpInstanceID
}

func (w *ManagedWorker) PodName() string {
	return w.podName
}

// claimSessionLocked records one newly-assigned session on the worker: it
// increments the active session count and advances the peak-sessions
// high-water mark. The caller must hold the owning pool's lock (this is the
// shared session-claim bookkeeping used identically by both
// FlightWorkerPool.AcquireWorker and K8sWorkerPool.AcquireWorker after a
// worker is selected). It does not make any scheduling decision — callers
// remain responsible for choosing which worker to claim.
func (w *ManagedWorker) claimSessionLocked() {
	w.activeSessions++
	if w.activeSessions > w.peakSessions {
		w.peakSessions = w.activeSessions
	}
}

// preboundSocket is a Unix socket pre-bound at startup while the socket
// directory is verified writable. This avoids EROFS errors that can occur
// later under systemd's ProtectSystem=strict when the RuntimeDirectory
// bind mount goes read-only.
type preboundSocket struct {
	socketPath string
	listener   net.Listener
}

type FlightWorkerPool struct {
	mu                 sync.RWMutex
	workers            map[int]*ManagedWorker
	nextWorkerID       int // auto-incrementing worker ID
	spawning           int // number of workers currently being spawned (not yet in workers map)
	socketDir          string
	fallbackSocketDir  string // set lazily when socketDir is EROFS; empty means use primary
	configPath         string
	binaryPath         string
	maxWorkers         int           // 0 = unlimited; caps the number of live worker processes
	minWorkers         int           // minimum number of workers to keep alive
	idleTimeout        time.Duration // how long to keep an idle worker alive
	retireOnSessionEnd bool          // when true, retire a worker as soon as its last session ends
	shuttingDown       bool
	shutdownCh         chan struct{} // closed by ShutdownAll to stop idle reaper

	preboundMu sync.Mutex
	prebound   []*preboundSocket // available pre-bound socket slots

	ducklakeMigrateMu sync.Mutex // serializes worker spawns during migration
	ducklakeMigrate   bool       // when true, pass DUCKGRES_DUCKLAKE_MIGRATE=true to workers
}

// NewFlightWorkerPool creates a new worker pool.
func NewFlightWorkerPool(socketDir, configPath string, minWorkers, maxWorkers int) *FlightWorkerPool {
	binaryPath, _ := os.Executable()
	pool := &FlightWorkerPool{
		workers:    make(map[int]*ManagedWorker),
		socketDir:  socketDir,
		configPath: configPath,
		binaryPath: binaryPath,
		minWorkers: minWorkers,
		maxWorkers: maxWorkers,
		shutdownCh: make(chan struct{}),
	}
	observeControlPlaneWorkers(0)
	go pool.idleReaper()
	return pool
}

// PreBindSockets eagerly binds count Unix sockets at startup while the socket
// directory is verified writable. Under systemd's ProtectSystem=strict, the
// RuntimeDirectory bind mount can go read-only after the service finishes
// starting (e.g., after an upgrade or namespace event). Pre-binding ensures
// sockets are available regardless of later filesystem state.
func (p *FlightWorkerPool) PreBindSockets(count int) error {
	p.preboundMu.Lock()
	defer p.preboundMu.Unlock()

	for i := 0; i < count; i++ {
		socketPath := fmt.Sprintf("%s/worker-%d.sock", p.socketDir, i)
		_ = os.Remove(socketPath)
		ln, err := net.Listen("unix", socketPath)
		if err != nil {
			// Clean up already-bound sockets on failure.
			// SetUnlinkOnClose(false) means Close() won't remove the files,
			// so we must remove them explicitly.
			for _, ps := range p.prebound {
				_ = ps.listener.Close()
				_ = os.Remove(ps.socketPath)
			}
			p.prebound = nil
			return fmt.Errorf("pre-bind worker socket %s: %w", socketPath, err)
		}
		// Prevent Close() from removing the socket file. During upgrade,
		// the old CP's Close() would otherwise delete socket files that the
		// new CP has already replaced with its own pre-bound sockets.
		// Socket files are cleaned up by os.Remove in PreBindSockets at next startup.
		ln.(*net.UnixListener).SetUnlinkOnClose(false)
		if err := os.Chmod(socketPath, 0700); err != nil {
			slog.Warn("Failed to set pre-bound socket permissions.", "error", err)
		}
		p.prebound = append(p.prebound, &preboundSocket{socketPath: socketPath, listener: ln})
	}
	slog.Info("Pre-bound worker sockets.", "count", count)
	return nil
}

func (p *FlightWorkerPool) takePrebound() *preboundSocket {
	p.preboundMu.Lock()
	if len(p.prebound) == 0 {
		p.preboundMu.Unlock()
		return nil
	}
	n := len(p.prebound) - 1
	ps := p.prebound[n]
	p.prebound = p.prebound[:n]
	p.preboundMu.Unlock()

	// Validate the socket file still exists on disk. After an upgrade,
	// systemd may tear down the writable bind mount for /run/duckgres when
	// the old CP exits, causing all pre-bound socket files to disappear.
	// Workers can still LISTEN on inherited FDs, but the CP can't CONNECT
	// because the Unix socket paths don't exist on disk.
	if _, err := os.Stat(ps.socketPath); err != nil {
		slog.Warn("Pre-bound socket file disappeared, discarding all pre-bound sockets.", "path", ps.socketPath, "error", err)
		_ = ps.listener.Close()
		p.closeAllPrebound() // if one is gone, all are gone (same mount)
		return nil
	}
	return ps
}

func (p *FlightWorkerPool) returnPrebound(ps *preboundSocket) {
	p.preboundMu.Lock()
	defer p.preboundMu.Unlock()
	p.prebound = append(p.prebound, ps)
}

// releaseWorkerSocket returns a pre-bound socket to the pool for reuse, or
// closes the listener and removes the socket file for non-pre-bound sockets.
// Safe to call multiple times; only the first call takes effect. This prevents
// a race between ShutdownAll and HealthCheckLoop both calling this on the same
// worker, which could otherwise return a pre-bound socket to the pool twice.
func (p *FlightWorkerPool) releaseWorkerSocket(w *ManagedWorker) {
	w.releaseOnce.Do(func() {
		if w.prebound != nil {
			// Verify the socket file still exists before returning to the pool.
			// After an upgrade, the bind mount may be gone and the file missing.
			if _, err := os.Stat(w.prebound.socketPath); err != nil {
				_ = w.prebound.listener.Close()
			} else {
				p.returnPrebound(w.prebound)
			}
			w.prebound = nil
		} else {
			if w.parentListener != nil {
				_ = w.parentListener.Close()
			}
			_ = os.Remove(w.socketPath)
		}
	})
}

// closeAllPrebound permanently closes all remaining pre-bound sockets.
// Called during ShutdownAll. Does NOT remove socket files — during upgrade,
// the new CP may have already replaced them. Stale files are cleaned up by
// the next startup's PreBindSockets.
func (p *FlightWorkerPool) closeAllPrebound() {
	p.preboundMu.Lock()
	defer p.preboundMu.Unlock()
	for _, ps := range p.prebound {
		_ = ps.listener.Close()
	}
	p.prebound = nil
}

// effectiveSocketDir returns a writable directory for dynamic worker sockets.
// It tries the primary socketDir first, falling back to /tmp/duckgres if
// the primary is read-only (e.g., after systemd tears down the RuntimeDirectory
// bind mount following an upgrade).
func (p *FlightWorkerPool) effectiveSocketDir() (string, error) {
	p.preboundMu.Lock()
	cached := p.fallbackSocketDir
	p.preboundMu.Unlock()
	if cached != "" {
		return cached, nil
	}
	if err := checkSocketDirWritable(p.socketDir); err == nil {
		return p.socketDir, nil
	}
	const fallback = "/tmp/duckgres"
	if err := os.MkdirAll(fallback, 0700); err != nil {
		return "", fmt.Errorf("create fallback socket dir %s: %w", fallback, err)
	}
	slog.Warn("Primary socket directory is read-only, falling back.", "primary", p.socketDir, "fallback", fallback)
	p.preboundMu.Lock()
	p.fallbackSocketDir = fallback
	p.preboundMu.Unlock()
	return fallback, nil
}

// SpawnWorker starts a new duckdb-service worker process.
// It uses a pre-bound socket from the pool if available, falling back to
// binding a new socket (which may fail with EROFS under systemd's
// ProtectSystem=strict after startup).
func (p *FlightWorkerPool) SpawnWorker(id int) error {
	spawnStart := time.Now()
	defer func() {
		observeControlPlaneWorkerSpawn(time.Since(spawnStart))
	}()

	token := generateToken()

	// Try to use a pre-bound socket first. These are bound eagerly at startup
	// while the socket directory is verified writable, avoiding EROFS errors
	// that can occur later under systemd ProtectSystem=strict.
	ps := p.takePrebound()

	var ln net.Listener
	var socketPath string
	if ps != nil {
		ln = ps.listener
		socketPath = ps.socketPath
	} else {
		// Fallback: bind a new socket. This can happen when workers are being
		// retired asynchronously and their pre-bound sockets haven't been
		// returned to the pool yet. Uses effectiveSocketDir() to fall back
		// to /tmp/duckgres if the primary dir went read-only (EROFS).
		dir, err := p.effectiveSocketDir()
		if err != nil {
			return fmt.Errorf("no writable socket directory: %w", err)
		}
		socketPath = fmt.Sprintf("%s/worker-dyn-%d.sock", dir, id)
		_ = os.Remove(socketPath)
		var listenErr error
		ln, listenErr = net.Listen("unix", socketPath)
		if listenErr != nil {
			return fmt.Errorf("bind worker socket %s: %w", socketPath, listenErr)
		}
		if err := os.Chmod(socketPath, 0700); err != nil {
			slog.Warn("Failed to set worker socket permissions.", "error", err)
		}
	}

	// Get a dup'd FD to pass to the child. ExtraFiles[0] becomes FD 3.
	file, err := ln.(*net.UnixListener).File()
	if err != nil {
		if ps != nil {
			p.returnPrebound(ps)
		} else {
			_ = ln.Close()
		}
		return fmt.Errorf("get listener fd for worker %d: %w", id, err)
	}

	args := []string{
		"--mode", "duckdb-service",
		"--duckdb-listen-fd", "3",
		"--duckdb-token", token,
	}
	if p.configPath != "" {
		args = append(args, "--config", p.configPath)
	}

	cmd := exec.Command(p.binaryPath, args...)
	cmd.ExtraFiles = []*os.File{file}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	// Build env with DUCKGRES_MODE=duckdb-service, filtering any existing
	// value to avoid duplicates (glibc getenv returns the first match).
	migrating := p.ducklakeMigrate
	cmd.Env = appendOrReplaceEnv(os.Environ(), "DUCKGRES_MODE=duckdb-service")
	if migrating {
		cmd.Env = appendOrReplaceEnv(cmd.Env, "DUCKGRES_DUCKLAKE_MIGRATE=true")
	}

	// Serialize worker spawns during DuckLake migration. Without this, multiple
	// workers race to ALTER the same PG metadata tables, causing duplicate-key
	// errors. The first worker performs the schema upgrade; subsequent workers
	// see the already-migrated schema and start instantly.
	if migrating {
		p.ducklakeMigrateMu.Lock()
		// Re-check: another goroutine may have completed the migration while
		// we were waiting on the mutex.
		migrating = p.ducklakeMigrate
		if !migrating {
			p.ducklakeMigrateMu.Unlock()
			// Migration completed while we waited — remove the env var so this
			// worker doesn't attempt AUTOMATIC_MIGRATION unnecessarily.
			cmd.Env = appendOrReplaceEnv(cmd.Env, "DUCKGRES_DUCKLAKE_MIGRATE=false")
		}
	}

	if err := cmd.Start(); err != nil {
		if migrating {
			p.ducklakeMigrateMu.Unlock()
		}
		_ = file.Close()
		if ps != nil {
			p.returnPrebound(ps)
		} else {
			_ = ln.Close()
		}
		return fmt.Errorf("spawn worker %d: %w", id, err)
	}

	// Close our copy of the dup'd FD; the child has its own.
	_ = file.Close()

	done := make(chan struct{})
	w := &ManagedWorker{
		ID:             id,
		cmd:            cmd,
		socketPath:     socketPath,
		bearerToken:    token,
		parentListener: ln,
		prebound:       ps,
		done:           done,
	}

	// Wait for process exit in background
	go func() {
		w.exitErr = cmd.Wait()
		close(done)
	}()

	// Wait for the worker's gRPC server to become healthy.
	// The socket file already exists (we created it above), so waitForWorker
	// will immediately try connecting and rely on the health check.
	// Use a longer timeout when DuckLake migration is pending, since the first
	// worker to ATTACH with AUTOMATIC_MIGRATION performs the actual schema
	// upgrade against the PostgreSQL metadata store, which can take minutes.
	spawnTimeout := 20 * time.Second
	if migrating {
		spawnTimeout = 20 * time.Minute
	}
	client, err := waitForWorker(socketPath, token, spawnTimeout)

	if migrating {
		if err == nil {
			// Migration succeeded — clear the flag so future workers use the
			// normal 20s timeout and don't set AUTOMATIC_MIGRATION.
			p.ducklakeMigrate = false
			slog.Info("DuckLake migration completed, subsequent workers will use normal startup.")
		}
		p.ducklakeMigrateMu.Unlock()
	}

	if err != nil {
		// Kill the process if we can't connect
		_ = cmd.Process.Kill()
		<-done
		if ps != nil {
			p.returnPrebound(ps)
		} else {
			_ = ln.Close()
		}
		return fmt.Errorf("worker %d failed to start: %w", id, err)
	}
	w.client = client

	p.mu.Lock()
	p.workers[id] = w
	workerCount := len(p.workers)
	p.mu.Unlock()
	observeControlPlaneWorkers(workerCount)

	slog.Info("Worker spawned.", "id", id, "pid", cmd.Process.Pid, "socket", socketPath)
	return nil
}

// waitForWorker polls for the worker socket and creates a Flight SQL client.
func waitForWorker(socketPath, bearerToken string, timeout time.Duration) (*flightsql.Client, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	attempts := 0

	for time.Now().Before(deadline) {
		if _, err := os.Stat(socketPath); err == nil {
			// Socket exists, try to connect
			addr := "unix://" + socketPath
			var dialOpts []grpc.DialOption
			dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
			dialOpts = append(dialOpts, grpc.WithDefaultCallOptions(
				grpc.MaxCallRecvMsgSize(flightclient.MaxGRPCMessageSize),
				grpc.MaxCallSendMsgSize(flightclient.MaxGRPCMessageSize),
			))

			if bearerToken != "" {
				dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(&workerBearerCreds{token: bearerToken}))
			}

			client, err := flightsql.NewClient(addr, nil, nil, dialOpts...)
			if err == nil {
				// Verify with a health check
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err = doHealthCheck(ctx, client)
				cancel()
				if err == nil {
					return client, nil
				}
				lastErr = err
				_ = client.Close()
			} else {
				lastErr = fmt.Errorf("grpc dial: %w", err)
			}
			attempts++
			if attempts <= 3 || attempts%10 == 0 {
				slog.Debug("waitForWorker health check attempt failed.", "socket", socketPath, "attempt", attempts, "error", lastErr)
			}
		} else {
			lastErr = err
		}
		time.Sleep(100 * time.Millisecond)
	}

	return nil, fmt.Errorf("timeout waiting for worker socket %s (last error: %v, attempts: %d)", socketPath, lastErr, attempts)
}

// sessionProgressJSON is the wire format for per-session progress in health check responses.
type sessionProgressJSON struct {
	Pct     float64 `json:"pct"`
	Rows    uint64  `json:"rows"`
	Total   uint64  `json:"total"`
	Stalled bool    `json:"stalled,omitempty"`
}

// healthCheckResult is the parsed health check response from a worker.
type healthCheckResult struct {
	Healthy       bool `json:"healthy"`
	Draining      bool `json:"draining"`
	ActiveQueries int  `json:"active_queries"`
	// InstanceInvalidated reports that the worker's DuckDB instance was killed
	// by an Internal/Fatal engine error (a DuckLake commit fatal is the known
	// source). The process is still up and answering RPCs, so this is NOT a
	// health-check failure and the consecutive-failure counter would never
	// catch it — but every statement on that instance, including one from a
	// brand new session, now fails with "database has been invalidated". The
	// worker must be retired on the FIRST report, never reused.
	InstanceInvalidated bool `json:"instance_invalidated"`
	// InstanceInvalidReason carries the originating engine error so the retire
	// log names the bug instead of just reporting "unhealthy".
	InstanceInvalidReason string                          `json:"instance_invalid_reason"`
	SessionProgress       map[string]*sessionProgressJSON `json:"session_progress"`
	// OTLPExportEnabled / OTLPExportFailures are optional (old workers omit
	// them). Failures is process-lifetime monotonic. Pointers so omit ≠ 0.
	OTLPExportEnabled  *bool  `json:"otlp_export_enabled"`
	OTLPExportFailures *int64 `json:"otlp_export_failures"`
}

// toSessionProgress converts wire-format progress data to SessionProgress values.
func (r *healthCheckResult) toSessionProgress() map[string]*SessionProgress {
	if len(r.SessionProgress) == 0 {
		return nil
	}
	out := make(map[string]*SessionProgress, len(r.SessionProgress))
	for token, sp := range r.SessionProgress {
		out[token] = &SessionProgress{
			Percentage: sp.Pct,
			Rows:       sp.Rows,
			TotalRows:  sp.Total,
			Stalled:    sp.Stalled,
		}
	}
	return out
}

// doHealthCheck performs a HealthCheck action on the worker.
// The server sends exactly one Result message with {"healthy": true, ...}.
// Returns the parsed result (including per-session progress) and an error if
// the worker is unreachable.
func doHealthCheck(ctx context.Context, client *flightsql.Client) (*healthCheckResult, error) {
	return doHealthCheckWithMetadata(ctx, client, server.WorkerHealthCheckPayload{})
}

var doHealthCheckWithMetadata = doHealthCheckWithMetadataImpl

func doHealthCheckWithMetadataImpl(ctx context.Context, client *flightsql.Client, payload server.WorkerHealthCheckPayload) (*healthCheckResult, error) {
	body, _ := json.Marshal(payload)

	// Use the underlying flight client for custom actions.
	// flightsql.Client.Client is a flight.Client interface which embeds
	// FlightServiceClient, giving us access to DoAction directly.
	stream, err := client.Client.DoAction(ctx, &flight.Action{Type: "HealthCheck", Body: body})
	if err != nil {
		return nil, fmt.Errorf("health check action: %w", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		return nil, fmt.Errorf("health check recv: %w", err)
	}

	var result healthCheckResult
	if err := json.Unmarshal(msg.Body, &result); err != nil {
		return nil, fmt.Errorf("health check unmarshal: %w", err)
	}
	return &result, nil
}

// Worker returns a worker by ID.
func (p *FlightWorkerPool) Worker(id int) (*ManagedWorker, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	w, ok := p.workers[id]
	return w, ok
}

// SpawnAll spawns the specified number of workers in parallel.
func (p *FlightWorkerPool) SpawnAll(count int) error {
	var wg sync.WaitGroup
	errs := make(chan error, count)

	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if err := p.SpawnWorker(id); err != nil {
				errs <- err
			}
		}(i)
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			return err // Return first error encountered
		}
	}

	// Update nextWorkerID past the pre-spawned range
	p.mu.Lock()
	if count > p.nextWorkerID {
		p.nextWorkerID = count
	}
	p.mu.Unlock()
	return nil
}

// SpawnMinWorkers pre-warms the pool with the given number of workers.
// This is used at startup for the elastic 1:1 model.
func (p *FlightWorkerPool) SpawnMinWorkers(count int) error {
	return p.SpawnAll(count)
}

// AcquireWorker returns a worker for a new session.
//
// Strategy:
//  1. Reuse an idle worker (0 active sessions) if available.
//  2. If the pool has fewer live workers than maxWorkers (or maxWorkers is 0),
//     spawn a new worker process.
//  3. If the pool is at capacity, assign to the least-loaded live worker.
//
// This ensures the number of worker processes never exceeds maxWorkers while
// allowing unlimited concurrent sessions across the fixed pool.
func (p *FlightWorkerPool) AcquireWorker(ctx context.Context, _ *WorkerProfile) (*ManagedWorker, error) {
	// Process-backed single-tenant pool; worker-profile selection does not apply.
	acquireStart := time.Now()
	defer func() {
		observeControlPlaneWorkerAcquire(time.Since(acquireStart))
	}()

	p.mu.Lock()
	if p.shuttingDown {
		p.mu.Unlock()
		return nil, fmt.Errorf("pool is shutting down")
	}

	// Remove dead worker entries so they don't inflate the count.
	p.cleanDeadWorkersLocked()

	// 1. Try to claim an idle worker before spawning a new one.
	idle := p.findIdleWorkerLocked()
	if idle != nil {
		idle.claimSessionLocked()
		p.mu.Unlock()
		return idle, nil
	}

	// 2. If below the process cap (or unlimited), spawn a new worker.
	liveCount := p.liveWorkerCountLocked()
	if p.maxWorkers == 0 || liveCount < p.maxWorkers {
		id := p.nextWorkerID
		p.nextWorkerID++
		p.spawning++
		p.mu.Unlock()

		err := p.SpawnWorker(id)

		p.mu.Lock()
		p.spawning--
		p.mu.Unlock()

		if err != nil {
			return nil, err
		}

		w, ok := p.Worker(id)
		if !ok {
			return nil, fmt.Errorf("worker %d not found after spawn", id)
		}

		p.mu.Lock()
		w.claimSessionLocked()
		p.mu.Unlock()
		return w, nil
	}

	// 3. At capacity — assign to the least-loaded live worker.
	w := p.leastLoadedWorkerLocked()
	if w != nil {
		w.claimSessionLocked()
		p.mu.Unlock()
		return w, nil
	}

	// All workers are dead (already cleaned above). Spawn a replacement.
	// Still respect maxWorkers — another goroutine may already be spawning.
	liveCount = p.liveWorkerCountLocked()
	if p.maxWorkers > 0 && liveCount >= p.maxWorkers {
		// A spawn is already in progress; wait for it to finish and use that worker.
		p.mu.Unlock()
		// Brief backoff then retry — the in-progress spawn will add a worker shortly.
		time.Sleep(100 * time.Millisecond)
		return p.AcquireWorker(ctx, nil)
	}
	id := p.nextWorkerID
	p.nextWorkerID++
	p.spawning++
	p.mu.Unlock()

	err := p.SpawnWorker(id)

	p.mu.Lock()
	p.spawning--
	p.mu.Unlock()

	if err != nil {
		return nil, err
	}

	w, ok := p.Worker(id)
	if !ok {
		return nil, fmt.Errorf("worker %d not found after spawn", id)
	}

	p.mu.Lock()
	w.claimSessionLocked()
	p.mu.Unlock()
	return w, nil
}

// ReleaseWorker decrements the active session count for a worker and updates its lastUsed time.
func (p *FlightWorkerPool) ReleaseWorker(id int) {
	p.mu.Lock()
	w, ok := p.workers[id]
	if !ok {
		p.mu.Unlock()
		return
	}
	if w.activeSessions > 0 {
		w.activeSessions--
	}
	if p.retireOnSessionEnd && w.activeSessions == 0 {
		delete(p.workers, id)
		workerCount := len(p.workers)
		p.mu.Unlock()
		observeControlPlaneWorkers(workerCount)
		go p.retireWorkerProcess(w)
		return
	}
	w.lastUsed = time.Now()
	p.mu.Unlock()
}

// idleReaper periodically retires workers that have been idle for longer than idleTimeout.
func (p *FlightWorkerPool) idleReaper() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-p.shutdownCh:
			return
		case <-ticker.C:
			p.reapIdleWorkers()
		}
	}
}

func (p *FlightWorkerPool) reapIdleWorkers() {
	p.mu.Lock()
	var toRetire []*ManagedWorker
	now := time.Now()
	idleCount := 0
	for _, w := range p.workers {
		select {
		case <-w.done:
			continue
		default:
		}
		if w.activeSessions == 0 {
			idleCount++
		}
	}

	// Keep at least minWorkers idle workers as a warm pool.
	// Map iteration is random, but that's fine for simple reaping.
	// If we wanted to be smart, we'd sort by lastUsed.

	for id, w := range p.workers {
		if idleCount <= p.minWorkers {
			break
		}
		if w.activeSessions == 0 && !w.lastUsed.IsZero() && now.Sub(w.lastUsed) > p.idleTimeout {
			toRetire = append(toRetire, w)
			delete(p.workers, id)
			idleCount--
		}
	}
	workerCount := len(p.workers)
	p.mu.Unlock()

	if len(toRetire) > 0 {
		slog.Info("Reaping idle workers.", "count", len(toRetire), "remaining", workerCount, "min", p.minWorkers)
		observeControlPlaneWorkers(workerCount)
		for _, w := range toRetire {
			go p.retireWorkerProcess(w)
		}
	}
}

// findIdleWorkerLocked returns a live worker with no active sessions, or nil.
// Caller must hold p.mu (read or write lock).
func (p *FlightWorkerPool) findIdleWorkerLocked() *ManagedWorker {
	for _, w := range p.workers {
		select {
		case <-w.done:
			continue // dead
		default:
		}
		if w.activeSessions == 0 {
			return w
		}
	}
	return nil
}

// leastLoadedWorkerLocked returns the live worker with the fewest active
// sessions, or nil if all workers are dead. Caller must hold p.mu.
func (p *FlightWorkerPool) leastLoadedWorkerLocked() *ManagedWorker {
	var best *ManagedWorker
	for _, w := range p.workers {
		select {
		case <-w.done:
			continue // dead
		default:
		}
		if best == nil || w.activeSessions < best.activeSessions {
			best = w
		}
	}
	return best
}

// liveWorkerCountLocked returns the number of workers whose process is still
// running (done channel not closed) plus workers currently being spawned.
// Including spawning prevents a TOCTOU race where concurrent AcquireWorker
// calls all see the same stale count and exceed maxWorkers.
// Caller must hold p.mu.
func (p *FlightWorkerPool) liveWorkerCountLocked() int {
	count := p.spawning
	for _, w := range p.workers {
		select {
		case <-w.done:
			continue
		default:
			count++
		}
	}
	return count
}

// cleanDeadWorkersLocked removes all dead worker entries from the map and
// schedules resource cleanup (client, parent listener, socket file) in the
// background. Caller must hold p.mu for writing.
func (p *FlightWorkerPool) cleanDeadWorkersLocked() {
	for id, w := range p.workers {
		select {
		case <-w.done:
			delete(p.workers, id)
			go p.cleanupDeadWorker(w)
		default:
		}
	}
}

// cleanupDeadWorker releases resources for a worker whose process has already
// exited. Called from cleanDeadWorkersLocked when a dead worker is discovered
// before the HealthCheckLoop gets to it.
func (p *FlightWorkerPool) cleanupDeadWorker(w *ManagedWorker) {
	if w.client != nil {
		_ = w.client.Close()
	}
	p.releaseWorkerSocket(w)
}

// RetireWorker stops a worker process and cleans up its resources.
// Sends SIGINT, waits up to 3s, then SIGKILL. Runs asynchronously
// to avoid blocking the calling goroutine (e.g., connection handler).
func (p *FlightWorkerPool) RetireWorker(id int) {
	p.mu.Lock()
	w, ok := p.workers[id]
	if !ok {
		p.mu.Unlock()
		return
	}
	delete(p.workers, id)
	workerCount := len(p.workers)
	p.mu.Unlock()
	observeControlPlaneWorkers(workerCount)
	forgetWorkerOTLPExport(id)

	// Run the actual process cleanup asynchronously so DestroySession
	// doesn't block the connection handler goroutine for up to 3s+.
	go p.retireWorkerProcess(w)
}

// RetireWorkerIfNoSessions retires a worker only if it has no active sessions
// after releasing our claim. Used to clean up on session creation failure
// without retiring shared workers that have other active sessions.
func (p *FlightWorkerPool) RetireWorkerIfNoSessions(id int) bool {
	p.mu.Lock()
	w, ok := p.workers[id]
	if !ok {
		p.mu.Unlock()
		return false
	}

	// Decrement the acquisition claim we just made.
	if w.activeSessions > 0 {
		w.activeSessions--
	}

	// If it has NO other active sessions, kill it to be safe (it might be broken).
	if w.activeSessions == 0 {
		delete(p.workers, id)
		workerCount := len(p.workers)
		p.mu.Unlock()
		observeControlPlaneWorkers(workerCount)
		forgetWorkerOTLPExport(id)
		go p.retireWorkerProcess(w)
		return true
	}
	p.mu.Unlock()
	return false
}

// retireWorkerProcess handles the actual process shutdown and socket cleanup.
func (p *FlightWorkerPool) retireWorkerProcess(w *ManagedWorker) {
	// Check if the process already exited before we try to retire it.
	// This happens when a worker crashes and the client disconnect triggers
	// RetireWorker before the health check loop detects the crash.
	alreadyDead := false
	select {
	case <-w.done:
		alreadyDead = true
	default:
	}

	if alreadyDead {
		exitCode := -1
		if w.cmd != nil && w.cmd.ProcessState != nil {
			exitCode = w.cmd.ProcessState.ExitCode()
		}
		slog.Warn("Retiring worker that already exited unexpectedly.", "id", w.ID, "exit_code", exitCode, "error", w.exitErr)
	} else {
		slog.Info("Retiring worker.", "id", w.ID)

		// Send SIGINT first so the worker can drain in-flight requests
		if w.cmd != nil && w.cmd.Process != nil {
			_ = w.cmd.Process.Signal(os.Interrupt)
		}

		// Wait up to 3s for graceful exit. The worker just had its session
		// destroyed and should exit almost immediately.
		select {
		case <-w.done:
		case <-time.After(3 * time.Second):
			slog.Warn("Worker did not exit in time, killing.", "id", w.ID)
			if w.cmd != nil && w.cmd.Process != nil {
				_ = w.cmd.Process.Kill()
			}
			if w.done != nil {
				<-w.done
			}
		}
	}

	// Close gRPC client after the process has exited
	if w.client != nil {
		_ = w.client.Close()
	}

	// Return pre-bound socket to pool for reuse, or close non-pre-bound listener.
	p.releaseWorkerSocket(w)
}

// SetMaxWorkers updates the maximum number of workers. 0 means unlimited.
func (p *FlightWorkerPool) SetMaxWorkers(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxWorkers = n
}

// ShutdownAll stops all workers gracefully.
func (p *FlightWorkerPool) ShutdownAll() {
	p.mu.Lock()
	if p.shuttingDown {
		p.mu.Unlock()
		return
	}
	p.shuttingDown = true
	workers := make([]*ManagedWorker, 0, len(p.workers))
	for _, w := range p.workers {
		workers = append(workers, w)
	}
	p.mu.Unlock()

	close(p.shutdownCh)

	for _, w := range workers {
		if w.cmd.Process != nil {
			slog.Info("Shutting down worker.", "id", w.ID, "pid", w.cmd.Process.Pid)
			_ = w.cmd.Process.Signal(os.Interrupt)
		}
	}

	// Wait up to 10s for workers to exit
	for _, w := range workers {
		select {
		case <-w.done:
		case <-time.After(10 * time.Second):
			slog.Warn("Worker did not exit in time, killing.", "id", w.ID)
			if w.cmd.Process != nil {
				_ = w.cmd.Process.Kill()
			}
			<-w.done
		}
		if w.client != nil {
			_ = w.client.Close()
		}
		// Return pre-bound sockets to the pool (consistent with retire/crash paths).
		// Non-pre-bound sockets are closed and removed directly.
		p.releaseWorkerSocket(w)
	}

	p.mu.Lock()
	p.workers = make(map[int]*ManagedWorker)
	p.mu.Unlock()
	observeControlPlaneWorkers(0)

	// Close all pre-bound sockets: both those returned above and any that
	// were never assigned to workers. Socket files are not removed — during
	// upgrade the new CP may have already replaced them via PreBindSockets.
	// Stale files are cleaned up by the next startup's PreBindSockets.
	p.closeAllPrebound()
}

// WorkerCrashHandler is called when a worker crash is detected, before respawning.
type WorkerCrashHandler func(workerID int)

// ProgressHandler is called after a successful health check with per-session
// progress data parsed from the worker's health check response.
type ProgressHandler func(workerID int, progress map[string]*SessionProgress)

// maxConsecutiveHealthFailures is the number of consecutive health check failures
// before a worker is force-killed. With a typical 2s health check interval,
// this means ~6s of unresponsiveness triggers retirement.
const maxConsecutiveHealthFailures = 3

// HealthCheckLoop periodically checks worker health and handles crashed workers.
// In the elastic 1:1 model, crashed workers with active sessions trigger crash
// notification (so sessions see errors), and the dead worker is cleaned up.
// Workers without sessions are simply retired.
// Workers that fail maxConsecutiveHealthFailures health checks in a row are
// force-killed and their sessions notified.
func (p *FlightWorkerPool) HealthCheckLoop(ctx context.Context, interval time.Duration, onCrash WorkerCrashHandler, onProgress ProgressHandler) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// consecutive failures per workerID.
	// mu protects access to the failures map across concurrent health check goroutines.
	var mu sync.Mutex
	failures := make(map[int]int)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.mu.RLock()
			if p.shuttingDown {
				p.mu.RUnlock()
				return
			}
			workers := make([]*ManagedWorker, 0, len(p.workers))
			for _, w := range p.workers {
				workers = append(workers, w)
			}
			p.mu.RUnlock()

			var wg sync.WaitGroup
			for _, w := range workers {
				wg.Add(1)
				go func(w *ManagedWorker) {
					defer wg.Done()

					select {
					case <-ctx.Done():
						return
					case <-w.done:
						mu.Lock()
						delete(failures, w.ID)
						mu.Unlock()

						// Check if already cleaned up by RetireWorker (intentional shutdown).
						// If so, skip — this is not a crash.
						p.mu.Lock()
						_, stillInPool := p.workers[w.ID]
						if stillInPool {
							delete(p.workers, w.ID)
						}
						workerCount := len(p.workers)
						p.mu.Unlock()
						observeControlPlaneWorkers(workerCount)
						if !stillInPool {
							return
						}
						// Worker crashed — notify sessions, clean up
						slog.Warn("Worker crashed.", "id", w.ID, "error", w.exitErr)
						if onCrash != nil {
							onCrash(w.ID)
						}
						if w.client != nil {
							_ = w.client.Close()
						}
						p.releaseWorkerSocket(w)
					default:
						// Worker is alive, do a health check.
						// Recover nil-pointer panics: w.client.Close() (from a
						// concurrent crash/retire) nils out FlightServiceClient,
						// racing with the DoAction call inside doHealthCheck.
						var healthErr error
						var hcResult *healthCheckResult
						func() {
							defer recoverWorkerPanic(&healthErr)
							hctx, cancel := context.WithTimeout(ctx, 3*time.Second)
							hcResult, healthErr = doHealthCheck(hctx, w.client)
							cancel()
						}()
						if hcResult != nil {
							observeWorkerOTLPExportFromHealth(w.ID, hcResult)
						}
						err := healthErr

						if err != nil {
							mu.Lock()
							failures[w.ID]++
							count := failures[w.ID]
							mu.Unlock()

							slog.Warn("Worker health check failed.", "id", w.ID, "error", err, "consecutive_failures", count)

							if count >= maxConsecutiveHealthFailures {
								slog.Error("Worker unresponsive, force-killing.", "id", w.ID, "consecutive_failures", count)
								mu.Lock()
								delete(failures, w.ID)
								mu.Unlock()

								p.mu.Lock()
								_, stillInPool := p.workers[w.ID]
								if stillInPool {
									delete(p.workers, w.ID)
								}
								workerCount := len(p.workers)
								p.mu.Unlock()
								observeControlPlaneWorkers(workerCount)

								if stillInPool {
									if onCrash != nil {
										onCrash(w.ID)
									}
									// Skip SIGINT (unlike retireWorkerProcess) since the worker
									// has already proven unresponsive. Go straight to SIGKILL.
									if w.cmd.Process != nil {
										_ = w.cmd.Process.Kill()
									}
									<-w.done
									slog.Warn("Force-killed worker exited.", "id", w.ID, "error", w.exitErr)
									if w.client != nil {
										_ = w.client.Close()
									}
									p.releaseWorkerSocket(w)
								}
							}
						} else if hcResult != nil && hcResult.InstanceInvalidated {
							// The process answers RPCs but its DuckDB instance
							// is poisoned by an Internal/Fatal engine error, so
							// no failure counter will ever fire. Retire it now:
							// every statement on that instance fails until the
							// process restarts, including one from a fresh
							// session on this (reusable) worker.
							mu.Lock()
							delete(failures, w.ID)
							mu.Unlock()

							workerInstanceInvalidatedTotal.Inc()
							slog.Error("Worker DuckDB instance invalidated by a fatal engine error; retiring worker.",
								"id", w.ID, "reason", hcResult.InstanceInvalidReason)

							p.mu.Lock()
							_, stillInPool := p.workers[w.ID]
							if stillInPool {
								delete(p.workers, w.ID)
							}
							workerCount := len(p.workers)
							p.mu.Unlock()
							observeControlPlaneWorkers(workerCount)

							if stillInPool {
								if onCrash != nil {
									onCrash(w.ID)
								}
								if w.cmd.Process != nil {
									_ = w.cmd.Process.Kill()
								}
								<-w.done
								if w.client != nil {
									_ = w.client.Close()
								}
								p.releaseWorkerSocket(w)
							}
						} else {
							mu.Lock()
							delete(failures, w.ID)
							mu.Unlock()

							// Forward progress data to the control plane.
							if onProgress != nil && hcResult != nil {
								if sp := hcResult.toSessionProgress(); len(sp) > 0 {
									onProgress(w.ID, sp)
								}
							}
						}
					}
				}(w)
			}
			wg.Wait()
		}
	}
}

// recoverWorkerPanic converts a nil-pointer panic from a closed Flight SQL
// client into an error. Same race as FlightExecutor: arrow-go Close() nils out
// FlightServiceClient, and concurrent DoAction calls on the shared client panic.
func recoverWorkerPanic(err *error) {
	if r := recover(); r != nil {
		if re, ok := r.(runtime.Error); ok && strings.Contains(re.Error(), "nil pointer") {
			*err = fmt.Errorf("worker client panic (worker likely crashed): %v", r)
			return
		}
		panic(r)
	}
}

// CreateSession creates a new session on the given worker. secretStatements
// are the user's persistent secrets to replay on the worker before the
// session serves queries; secretWarnings reports any that failed to apply.
func (w *ManagedWorker) CreateSession(ctx context.Context, username, memoryLimit string, threads int, secretStatements []string, pid int32) (token string, secretWarnings []string, err error) {
	return w.CreateSessionWithFederation(ctx, username, memoryLimit, threads, secretStatements, nil, pid)
}

// CreateSessionWithFederation is CreateSession plus the federated Postgres
// catalogs the user expects on the worker; the worker refuses the session
// (pgfederation.ErrStaleWorker) when its own catalogs do not match.
func (w *ManagedWorker) CreateSessionWithFederation(ctx context.Context, username, memoryLimit string, threads int, secretStatements []string, expectedFederation []pgfederation.Expected, pid int32) (token string, secretWarnings []string, err error) {
	defer recoverWorkerPanic(&err)

	body, _ := json.Marshal(server.WorkerCreateSessionPayload{
		WorkerControlMetadata: server.WorkerControlMetadata{
			WorkerID:     w.ID,
			OwnerEpoch:   w.OwnerEpoch(),
			CPInstanceID: w.OwnerCPInstanceID(),
		},
		Username:           username,
		MemoryLimit:        memoryLimit,
		Threads:            threads,
		SecretStatements:   secretStatements,
		ExpectedFederation: expectedFederation,
		PID:                pid,
	})

	stream, err := w.client.Client.DoAction(ctx, &flight.Action{
		Type: "CreateSession",
		Body: body,
	})
	if err != nil {
		return "", nil, fmt.Errorf("create session: %w", err)
	}

	msg, err := stream.Recv()
	if err != nil {
		return "", nil, fmt.Errorf("create session recv: %w", err)
	}

	var resp struct {
		SessionToken string `json:"session_token"`
		// Pointer so an old-image worker that omits the field entirely is
		// distinguishable from a new worker reporting zero warnings.
		SecretWarnings *[]string `json:"secret_warnings"`
	}
	if err := json.Unmarshal(msg.Body, &resp); err != nil {
		return "", nil, fmt.Errorf("create session unmarshal: %w", err)
	}

	if resp.SecretWarnings == nil {
		if len(secretStatements) > 0 {
			// Per-org image pinning means a worker can run an arbitrarily old
			// image: one that predates secret replay ignores the payload
			// field (no replay, no create-time wipe) without erroring.
			// Surface it as a replay warning so it is logged per-session and
			// can't silently masquerade as "secrets restored".
			slog.Error("Worker did not acknowledge persistent secret replay; it likely runs an image without user-secret support.",
				"worker", w.ID, "secrets", len(secretStatements))
			return resp.SessionToken, []string{"persistent secrets were NOT restored: the assigned worker runs an image without user-secret support"}, nil
		}
		return resp.SessionToken, nil, nil
	}
	return resp.SessionToken, *resp.SecretWarnings, nil
}

// ActivateTenant delivers tenant runtime to a shared warm worker before it may serve sessions.
func (w *ManagedWorker) ActivateTenant(ctx context.Context, payload server.WorkerActivationPayload) (err error) {
	defer recoverWorkerPanic(&err)

	body, _ := json.Marshal(payload)
	stream, err := w.client.Client.DoAction(ctx, &flight.Action{
		Type: "ActivateTenant",
		Body: body,
	})
	if err != nil {
		return fmt.Errorf("activate tenant: %w", err)
	}

	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("activate tenant recv: %w", err)
		}
	}
}

// DestroySession destroys a session on the worker.
func (w *ManagedWorker) DestroySession(ctx context.Context, sessionToken string) (err error) {
	defer recoverWorkerPanic(&err)

	body, _ := json.Marshal(server.WorkerDestroySessionPayload{
		WorkerControlMetadata: server.WorkerControlMetadata{
			WorkerID:     w.ID,
			OwnerEpoch:   w.OwnerEpoch(),
			CPInstanceID: w.OwnerCPInstanceID(),
		},
		SessionToken: sessionToken,
	})

	stream, err := w.client.Client.DoAction(ctx, &flight.Action{
		Type: "DestroySession",
		Body: body,
	})
	if err != nil {
		return fmt.Errorf("destroy session: %w", err)
	}

	// Drain the stream
	for {
		if _, err := stream.Recv(); err != nil {
			if err == io.EOF {
				return nil
			}
			return fmt.Errorf("destroy session recv: %w", err)
		}
	}
}

// workerBearerCreds implements grpc.PerRPCCredentials for worker auth.
type workerBearerCreds struct {
	token string
}

func (c *workerBearerCreds) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + c.token,
	}, nil
}

func (c *workerBearerCreds) RequireTransportSecurity() bool {
	return false
}

// appendOrReplaceEnv appends entry (in KEY=VALUE form) to env, removing any
// existing entry with the same key. This prevents duplicate environment
// variables which can confuse glibc's getenv (returns first match).
func appendOrReplaceEnv(env []string, entry string) []string {
	idx := strings.Index(entry, "=")
	if idx < 0 {
		return append(env, entry)
	}
	key := entry[:idx+1] // e.g. "DUCKGRES_MODE="
	filtered := make([]string, 0, len(env)+1)
	for _, e := range env {
		if !strings.HasPrefix(e, key) {
			filtered = append(filtered, e)
		}
	}
	return append(filtered, entry)
}

func generateToken() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic("failed to generate token: " + err.Error())
	}
	return hex.EncodeToString(b)
}

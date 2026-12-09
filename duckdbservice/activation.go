package duckdbservice

import (
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync"

	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/pgfederation"
	"github.com/posthog/duckgres/transpiler/transform"
)

// ActivationPayload carries the tenant-specific runtime that is delivered to a
// neutral shared warm worker over the control-plane RPC channel.
type ActivationPayload struct {
	server.WorkerControlMetadata
	OrgID    string                `json:"org_id"`
	DuckLake server.DuckLakeConfig `json:"ducklake"`
	// PostgresFederation lists the read-only Postgres catalogs to attach
	// before the runtime lockdown (see server/pgfederation). Only the first
	// activation carries it. Holds credentials: never log it.
	PostgresFederation []pgfederation.Catalog `json:"postgres_federation,omitempty"`
}

type activatedTenantRuntime struct {
	payload ActivationPayload
	db      *sql.DB
}

func (p *SessionPool) currentActivation() *activatedTenantRuntime {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.activation == nil {
		return nil
	}
	current := *p.activation
	return &current
}

func (p *SessionPool) activateTenant(payload ActivationPayload) error {
	if !p.sharedWarmMode {
		return fmt.Errorf("tenant activation is not enabled for this worker")
	}
	if strings.TrimSpace(payload.OrgID) == "" {
		return fmt.Errorf("org_id is required")
	}
	if payload.OwnerEpoch < 0 {
		return fmt.Errorf("owner_epoch must be non-negative")
	}

	p.mu.RLock()
	current := p.activation
	currentOwnerEpoch := p.ownerEpoch
	currentOwnerCPInstanceID := p.ownerCPInstanceID
	currentWorkerID := p.workerID
	p.mu.RUnlock()
	if currentWorkerID > 0 && payload.WorkerID != currentWorkerID {
		return fmt.Errorf("stale worker_id %d (current %d)", payload.WorkerID, currentWorkerID)
	}
	if current != nil {
		if !sameTenantActivationRuntime(current.payload, payload) {
			return fmt.Errorf("worker already activated for org %q", current.payload.OrgID)
		}
		if reflect.DeepEqual(current.payload, payload) {
			return nil
		}
		if payload.OwnerEpoch <= currentOwnerEpoch && !sameOwnerActivationAttempt(current.payload, payload) {
			return fmt.Errorf("same-tenant takeover requires newer owner epoch %d (current %d)", payload.OwnerEpoch, currentOwnerEpoch)
		}
		if p.reuseExistingActivation(payload) {
			return nil
		}
		return fmt.Errorf("worker already activated for org %q", current.payload.OrgID)
	}
	if currentOwnerCPInstanceID == "" {
		if payload.OwnerEpoch <= currentOwnerEpoch {
			return fmt.Errorf("stale owner epoch %d (current %d)", payload.OwnerEpoch, currentOwnerEpoch)
		}
	} else if payload.OwnerEpoch <= currentOwnerEpoch {
		return fmt.Errorf("stale owner epoch %d (current %d)", payload.OwnerEpoch, currentOwnerEpoch)
	}

	cfg := p.cfg
	cfg.DuckLake = payload.DuckLake
	cfg.PostgresFederation = payload.PostgresFederation
	p.overrideS3EndpointForCacheProxy(&cfg.DuckLake)
	// Tag postgres_scanner libpq connections with an application_name that
	// includes the org so Aurora's pg_stat_activity / Performance Insights
	// can attribute metadata-DB load back to a duckgres tenant. Skipped if
	// the payload already carries one (control-plane override path).
	if cfg.DuckLake.ApplicationName == "" {
		cfg.DuckLake.ApplicationName = "duckgres/" + payload.OrgID
	}

	<-p.warmupDone

	p.mu.Lock()
	db := p.warmupDB
	if db == nil {
		if p.fallbackDB == nil {
			pair, err := p.createDBPair(p.sharedWarmupConfig(), p.duckLakeSem, "duckgres", p.startTime, server.ProcessVersion())
			if err != nil {
				p.mu.Unlock()
				return fmt.Errorf("create activation-ready runtime: %w", err)
			}
			p.sizeMainForSessions(pair)
			p.fallbackDB = pair.Main
			p.activePair = pair
			p.controlDB = pair.Control
		}
		db = p.fallbackDB
		p.warmupDB = db
	}
	p.mu.Unlock()

	if err := p.activateDBConnection(db, cfg, p.duckLakeSem, "duckgres"); err != nil {
		return fmt.Errorf("activate tenant runtime: %w", err)
	}
	federation := newFederationState(payload.PostgresFederation, db)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.workerID > 0 && payload.WorkerID != p.workerID {
		return fmt.Errorf("stale worker_id %d (current %d)", payload.WorkerID, p.workerID)
	}
	// Idempotent same-payload check FIRST, before the epoch guard. This is
	// the dup-call race: two concurrent ActivateTenant goroutines can both
	// pass Phase 1 (currentOwnerEpoch=0), both run Phase 2 (the slow
	// activateDBConnection), then race Phase 3. Whichever lands second
	// observes p.ownerEpoch already bumped to its own payload value and,
	// without this early-return, would fall through to the epoch guard
	// below and return "stale owner epoch N (current N)" — even though
	// the activation it intended to commit is *byte-identical* to the one
	// already committed. The CP would then treat the failure as fatal and
	// retire a perfectly-good worker (rollout-race incident on dev
	// 2026-05-05).
	//
	// Genuine takeover races (different cp_instance_ids / different
	// payloads) still fall through to the epoch guard and are arbitrated
	// by "highest epoch wins" as before.
	if p.activation != nil &&
		sameTenantActivationRuntime(p.activation.payload, payload) &&
		reflect.DeepEqual(p.activation.payload, payload) {
		return nil
	}
	if payload.OwnerEpoch <= p.ownerEpoch {
		return fmt.Errorf("stale owner epoch %d (current %d)", payload.OwnerEpoch, p.ownerEpoch)
	}
	if p.activation != nil {
		return fmt.Errorf("worker already activated for org %q", p.activation.payload.OrgID)
	}

	p.activation = &activatedTenantRuntime{
		payload: payload,
		db:      db,
	}
	p.federation = federation
	// A fresh activation always attaches with the cache-proxy transport
	// (overrideS3EndpointForCacheProxy above), so the bypass flag starts clean.
	p.s3CacheMode = transform.S3CacheOn
	if p.cacheRouter != nil {
		p.cacheRouter.setPassthrough(false)
	}
	p.ownerEpoch = payload.OwnerEpoch
	p.ownerCPInstanceID = payload.CPInstanceID
	p.workerID = payload.WorkerID
	stampWorkerLogIdentity(payload.OrgID, payload.WorkerID)
	return nil
}

// SetS3CacheEnabled applies the `duckgres.s3_cache` session GUC on the worker:
// enabled=true keeps/restores the default cache-proxy transport on the tenant
// ducklake_s3 secret; enabled=false rebuilds the secret with the org's native
// HTTPS transport instead, so every S3 request CONNECT-tunnels through the
// node-local proxy as opaque TLS — no cache reads, no cache fills. Secrets are
// consulted per request, so the swap takes effect immediately post-attach, and
// they are instance-global — which is session-scoped in practice because
// remote workers serve exactly one session at a time (the same contract the
// user-secret wipe relies on).
//
// The swap runs on controlDB so it never queues behind a long-running client
// query, and under secretSwapMu so it cannot interleave with a concurrent
// credential refresh rebuilding the same secret (reuseExistingActivation).
// No-op when this node has no cache proxy (nothing to bypass) or the worker is
// not a shared-warm tenant worker (the proxy transport is applied only by
// tenant activation).
func (p *SessionPool) SetS3CacheEnabled(enabled bool) error {
	mode := "off"
	if enabled {
		mode = "on"
	}
	return p.SetS3CacheMode(mode)
}

// SetS3CacheMode applies the cache mode for the active session. Passthrough
// retains the cache-proxy transport while instructing the worker-local router
// to forward each request without cache reads or fills.
func (p *SessionPool) SetS3CacheMode(mode string) error {
	requested := transform.S3CacheMode(mode)
	if requested != transform.S3CacheOn && requested != transform.S3CacheOff && requested != transform.S3CachePassthrough {
		return fmt.Errorf("invalid s3 cache mode %q", mode)
	}
	if !p.sharedWarmMode || !cacheEnabled() {
		return nil
	}

	p.secretSwapMu.Lock()
	defer p.secretSwapMu.Unlock()

	// Copy the activation payload fields while holding p.mu — never retain the
	// *activatedTenantRuntime pointer past the unlock: reuseExistingActivation
	// commits metadata-only re-activations (needsRefresh=false, e.g. an
	// epoch-bump takeover with unchanged creds) by overwriting
	// p.activation.payload in place WITHOUT taking secretSwapMu, so an
	// unlocked read through a retained pointer is a data race.
	p.mu.RLock()
	activated := p.activation != nil
	var cfg server.DuckLakeConfig
	var orgID string
	var actDB *sql.DB
	if activated {
		cfg = p.activation.payload.DuckLake
		orgID = p.activation.payload.OrgID
		actDB = p.activation.db
	}
	currentMode := p.currentS3CacheModeLocked()
	refreshDB := p.controlDB
	refreshFn := p.refreshS3Secret
	sem := p.duckLakeSem
	p.mu.RUnlock()

	if !activated {
		return fmt.Errorf("worker is not activated")
	}
	if currentMode == requested {
		return nil
	}
	if cfg.ObjectStore == "" {
		// No S3-backed catalog — no secret to swap.
		return nil
	}
	if refreshDB == nil {
		refreshDB = actDB
	}
	if refreshFn == nil {
		refreshFn = server.RefreshS3Secret
	}
	if requested != transform.S3CacheOff {
		p.overrideS3EndpointForCacheProxy(&cfg)
	}
	if err := refreshFn(refreshDB, cfg, sem); err != nil {
		return fmt.Errorf("swap S3 secret transport (s3_cache=%s): %w", mode, err)
	}

	p.mu.Lock()
	p.s3CacheMode = requested
	if p.cacheRouter != nil {
		p.cacheRouter.setPassthrough(requested == transform.S3CachePassthrough)
	}
	p.mu.Unlock()
	slog.Info("Swapped tenant S3 secret transport.", "org", orgID, "s3_cache_mode", requested)
	return nil
}

// workerLogIdentityOnce guards the one-time default-logger stamp: takeovers
// and credential refreshes re-activate with the same identity, and stamping
// again would duplicate the attrs on every line.
var workerLogIdentityOnce sync.Once

// stampWorkerLogIdentity attaches the worker's tenant identity to the default
// logger, so EVERY worker log line — session create/destroy, query execution,
// drain — carries org= and worker= alongside the pod=/node= stamps, matching
// the control plane's per-connection identity attrs.
func workerIdentityAttrs(orgID string, workerID int) []any {
	attrs := make([]any, 0, 4)
	if orgID != "" {
		attrs = append(attrs, "org", orgID)
	}
	if workerID > 0 {
		attrs = append(attrs, "worker", workerID)
	}
	return attrs
}

func stampWorkerLogIdentity(orgID string, workerID int) {
	workerLogIdentityOnce.Do(func() {
		attrs := workerIdentityAttrs(orgID, workerID)
		if len(attrs) > 0 {
			slog.SetDefault(slog.Default().With(attrs...))
		}
	})
}

func (p *SessionPool) reuseExistingActivation(payload ActivationPayload) bool {
	// Phase 1 (locked): inspect current activation, decide whether to refresh,
	// and capture everything we need to perform the refresh outside the lock.
	p.mu.Lock()
	if p.activation == nil {
		p.mu.Unlock()
		return false
	}
	current := p.activation.payload
	if !sameTenantActivationRuntime(current, payload) {
		p.mu.Unlock()
		return false
	}
	if !reflect.DeepEqual(current, payload) && payload.OwnerEpoch <= current.OwnerEpoch {
		if !sameOwnerActivationAttempt(current, payload) {
			p.mu.Unlock()
			return false
		}
	}

	// needsRefresh is keyed on DuckLake creds because the activator
	// populates DuckLake.S3* with the STS-minted credentials for the
	// per-tenant IAM role.
	needsRefresh := false
	if p.activation.db != nil &&
		payload.DuckLake.ObjectStore != "" &&
		!reflect.DeepEqual(current.DuckLake, payload.DuckLake) {
		needsRefresh = s3CredentialsChanged(current.DuckLake, payload.DuckLake)
		if !needsRefresh {
			// For aws_sdk/credential_chain, the underlying IAM credentials
			// may have expired even though the payload fields haven't changed.
			provider := server.S3ProviderForConfig(payload.DuckLake)
			needsRefresh = provider == "aws_sdk" || provider == "credential_chain"
		}
	}

	// Pick the connection used to swap the secret. controlDB is a side
	// connection sharing the same DuckDB instance via *duckdb.Connector, with
	// its own independent pool — so the CREATE OR REPLACE SECRET below never
	// queues behind a long-running client query on the main DB. Fall back to
	// the activation DB only when controlDB hasn't been wired (older/test
	// paths that bypass createDBPair).
	refreshDB := p.controlDB
	if refreshDB == nil {
		refreshDB = p.activation.db
	}
	refreshFn := p.refreshS3Secret
	sem := p.duckLakeSem
	p.mu.Unlock()

	// Phase 2 (unlocked): perform the slow I/O. Holding p.mu across this is a
	// bug — RefreshS3Secret runs a CREATE OR REPLACE SECRET which can block
	// indefinitely if the active client query is monopolising a single-conn
	// *sql.DB, and any concurrent health check needs p.mu.RLock to snapshot
	// sessions for stall detection. Releasing the lock here keeps the gRPC
	// health check responsive even when the secret rotation has to wait.
	if needsRefresh {
		if refreshFn == nil {
			refreshFn = server.RefreshS3Secret
		}
		if payload.DuckLake.ObjectStore != "" {
			// The refresh rebuilds the ducklake_s3 secret from this config, so
			// it must carry the same cache-proxy transport (HTTPProxy +
			// USE_SSL=false + pinned endpoint) the attach path applies —
			// otherwise the first CP-driven credential rotation replaces the
			// path-style plain-HTTP secret with a vhost/HTTPS one and every S3
			// read CONNECT-tunnels past the NVMe cache for the rest of the
			// worker's life (mw-prod-us 2026-07-17).
			//
			// UNLESS the live session bypassed the cache (`duckgres.s3_cache =
			// off`): then the rebuild must keep the native HTTPS transport, or
			// a mid-session credential rotation would silently re-route the
			// session through the cache. secretSwapMu serializes this rebuild
			// against SetS3CacheMode so the secret always matches s3CacheMode —
			// and it is held (via defer) all the way through
			// the Phase 3 payload commit below: released any earlier, a toggle
			// could sneak in, read the not-yet-committed OLD payload, and
			// last-write the secret with the OLD (soon-to-expire) STS creds
			// while Phase 3 records the new expiry — the scheduler would then
			// skip the worker until the NEW expiry and the session dies with
			// ExpiredToken mid-flight. Health checks only need p.mu.RLock and
			// never touch secretSwapMu, so their responsiveness (the reason
			// this phase runs without p.mu) is unaffected.
			p.secretSwapMu.Lock()
			defer p.secretSwapMu.Unlock()
			p.mu.RLock()
			cacheMode := p.currentS3CacheModeLocked()
			p.mu.RUnlock()
			refreshCfg := payload.DuckLake
			if cacheMode != transform.S3CacheOff {
				p.overrideS3EndpointForCacheProxy(&refreshCfg)
			}
			if err := refreshFn(refreshDB, refreshCfg, sem); err != nil {
				slog.Warn("Failed to refresh S3 credentials on hot-idle reuse.", "org", payload.OrgID, "error", err)
				return false
			}
		}
	}

	// Phase 3 (locked): re-validate state and commit. The activation may have
	// been concurrently reset, taken over by a higher epoch, or migrated away
	// while we were running RefreshS3Secret without the lock — re-check before
	// stamping the new payload over it.
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.activation == nil {
		return false
	}
	live := p.activation.payload
	if !sameTenantActivationRuntime(live, payload) {
		return false
	}
	if !reflect.DeepEqual(live, payload) && payload.OwnerEpoch <= live.OwnerEpoch {
		if !sameOwnerActivationAttempt(live, payload) {
			return false
		}
	}

	p.activation.payload = payload
	p.ownerEpoch = payload.OwnerEpoch
	p.ownerCPInstanceID = payload.CPInstanceID
	p.workerID = payload.WorkerID
	return true
}

// s3CredentialsChanged returns true if S3 credentials differ between configs.
func s3CredentialsChanged(a, b server.DuckLakeConfig) bool {
	return a.S3AccessKey != b.S3AccessKey ||
		a.S3SecretKey != b.S3SecretKey ||
		a.S3SessionToken != b.S3SessionToken
}

func sameOwnerActivationAttempt(current, next ActivationPayload) bool {
	return current.WorkerID == next.WorkerID &&
		current.CPInstanceID == next.CPInstanceID &&
		current.OwnerEpoch == next.OwnerEpoch
}

// sameTenantActivationRuntime compares all structural DuckLake fields except
// short-lived credentials (S3AccessKey, S3SecretKey, S3SessionToken) which
// rotate on every STS AssumeRole call. This allows hot-idle reclaim to match
// even when credentials have been refreshed, while still catching actual
// config changes (endpoint, region, object store, etc.).
func sameTenantActivationRuntime(current, next ActivationPayload) bool {
	if current.OrgID != next.OrgID {
		return false
	}
	a, b := current.DuckLake, next.DuckLake
	return a.MetadataStore == b.MetadataStore &&
		a.ObjectStore == b.ObjectStore &&
		a.DataPath == b.DataPath &&
		a.DeltaCatalogEnabled == b.DeltaCatalogEnabled &&
		a.DeltaCatalogPath == b.DeltaCatalogPath &&
		a.S3Provider == b.S3Provider &&
		a.S3Endpoint == b.S3Endpoint &&
		a.S3Region == b.S3Region &&
		a.S3UseSSL == b.S3UseSSL &&
		a.S3URLStyle == b.S3URLStyle &&
		a.S3Chain == b.S3Chain &&
		a.S3Profile == b.S3Profile &&
		a.Migrate == b.Migrate &&
		reflect.DeepEqual(a.DataInliningRowLimit, b.DataInliningRowLimit) &&
		a.CheckpointInterval == b.CheckpointInterval
}

func (p *SessionPool) validateControlMetadata(meta server.WorkerControlMetadata) error {
	// Epoch and CP instance ID checks are intentionally omitted here.
	// Worker ownership is already serialized by the config store's transactional
	// ClaimIdleWorker / ClaimHotIdleWorker operations, and a
	// worker's org assignment never changes after activation (hot → hot-idle
	// stays on the same org until TTL expiry). Validating epoch/cpInstanceID
	// on every health check caused cascading worker kills during CP rolling
	// updates: the fresh CP starts with epoch 0 while workers remember a
	// higher epoch from the previous CP, so all health checks fail and all
	// workers get deleted.
	if !p.sharedWarmMode {
		return nil
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.workerID > 0 && meta.WorkerID != 0 && meta.WorkerID != p.workerID {
		return fmt.Errorf("stale worker_id %d (current %d)", meta.WorkerID, p.workerID)
	}
	return nil
}

func (p *SessionPool) currentSessionConfig() (server.Config, error) {
	if !p.sharedWarmMode {
		return p.cfg, nil
	}

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.activation == nil {
		return server.Config{}, fmt.Errorf("worker is not activated")
	}

	cfg := p.cfg
	cfg.DuckLake = p.activation.payload.DuckLake
	p.overrideS3EndpointForCacheProxy(&cfg.DuckLake)
	return cfg, nil
}

func (p *SessionPool) sharedWarmupConfig() server.Config {
	cfg := p.cfg
	if p.sharedWarmMode {
		cfg.DuckLake = server.DuckLakeConfig{}
		// Defer the runtime DuckDB lockdown (enable_external_access = false,
		// disabled_filesystems, lock_configuration = true) until
		// ActivateDBConnection finishes attaching the tenant's DuckLake catalog
		// and applying its post-attach settings. Sessions cannot be created on
		// a shared-warm worker until activation completes.
		cfg.DeferLockdownUntilActivate = true
	}
	return cfg
}

func (p *SessionPool) activeSharedDB() *sql.DB {
	if !p.sharedWarmMode {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.activation == nil {
		return nil
	}
	return p.activation.db
}

func sharedWarmWorkerEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(getenv("DUCKGRES_SHARED_WARM_WORKER"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

var getenv = func(key string) string {
	return ""
}

func init() {
	getenv = lookupEnv
}

func lookupEnv(key string) string {
	return os.Getenv(key)
}

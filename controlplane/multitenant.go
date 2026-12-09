//go:build kubernetes

package controlplane

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/posthog/duckgres/controlplane/admin"
	"github.com/posthog/duckgres/controlplane/configstore"
	"github.com/posthog/duckgres/controlplane/provisioner"
	"github.com/posthog/duckgres/controlplane/provisioning"
	"github.com/posthog/duckgres/internal/netlisten"
	"github.com/posthog/duckgres/server"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// catalogCopierProber adapts provisioner.PGCatalogCopier's SELECT-1 probe to
// the admin.ExternalTargetProber seam so the reshard start handler can
// fail-fast a doomed cnpg→external target (unreachable endpoint / wrong
// credentials / missing DB) BEFORE the destructive flip. It parses the
// admin-supplied endpoint as host[:port] (default 5432), mirroring how the
// reshard runner builds the external target CatalogEndpoint.
type catalogCopierProber struct {
	cluster kubernetes.Interface
	probe   func(context.Context, provisioner.CatalogEndpoint) error
}

func (p catalogCopierProber) Probe(ctx context.Context, endpoint, user, database, password, sslMode string) error {
	host, port := endpoint, 5432
	if h, p, err := net.SplitHostPort(endpoint); err == nil {
		host = h
		if n, convErr := strconv.Atoi(p); convErr == nil {
			port = n
		}
	}
	target := provisioner.CatalogEndpoint{
		Host:     host,
		Port:     port,
		User:     user,
		Database: database,
		Password: password,
		SSLMode:  sslMode,
	}
	if p.probe != nil {
		return p.probe(ctx, target)
	}
	return provisioner.PGCatalogCopier{}.Probe(ctx, target)
}

func (p catalogCopierProber) ProbeCNPG(ctx context.Context, shard string) error {
	if p.cluster == nil {
		return fmt.Errorf("kubernetes client unavailable")
	}
	secretName := "cnpg-" + shard + "-provisioner"
	secret, err := p.cluster.CoreV1().Secrets("ducklings").Get(ctx, secretName, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read shard provisioner credential %s: %w", secretName, err)
	}
	endpoint := string(secret.Data["endpoint"])
	user := string(secret.Data["username"])
	password := string(secret.Data["password"])
	port := string(secret.Data["port"])
	if endpoint == "" || user == "" || password == "" {
		return fmt.Errorf("shard provisioner credential %s is missing endpoint, username, or password", secretName)
	}
	if port != "" {
		endpoint = net.JoinHostPort(endpoint, port)
	}
	return p.Probe(ctx, endpoint, user, "postgres", password, "require")
}

// orgRouterAdapter wraps OrgRouter to implement both OrgRouterInterface
// (for the control plane) and admin.OrgStackInfo (for the admin API).
type orgRouterAdapter struct {
	router              *OrgRouter
	metadataPostgresURL func(context.Context, string) (string, error)
	metadataSessions    *metadataProxySessionRegistry
}

func (a *orgRouterAdapter) MetadataPostgresURL(ctx context.Context, orgID string) (string, error) {
	if a.metadataPostgresURL == nil {
		return "", fmt.Errorf("metadata Postgres resolver is not configured")
	}
	return a.metadataPostgresURL(ctx, orgID)
}

func (a *orgRouterAdapter) MetadataProxySessions() *metadataProxySessionRegistry {
	return a.metadataSessions
}

// effectiveDefaultWorkerTTL moved to worker_profile.go (untagged) so the
// duckgres.worker_ttl session-GUC hook can resolve the same default in every
// build flavor.

func (a *orgRouterAdapter) StackForOrg(orgID string) (WorkerPool, *SessionManager, *MemoryRebalancer, bool) {
	stack, ok := a.router.StackForOrg(orgID)
	if !ok {
		return nil, nil, nil, false
	}
	return stack.Pool, stack.Sessions, stack.Rebalancer, true
}

func (a *orgRouterAdapter) IsMigratingForOrg(orgID string) bool {
	return a.router.IsMigrating(orgID)
}

func (a *orgRouterAdapter) BeginDrain() {
	a.metadataSessions.KillAll()
	a.router.BeginDrain()
}

func (a *orgRouterAdapter) ShutdownAll() {
	a.metadataSessions.KillAll()
	a.router.ShutdownAll()
}

func (a *orgRouterAdapter) ReleaseIdleHotWorkers() int {
	return a.router.ReleaseIdleHotWorkers()
}

func (a *orgRouterAdapter) AllOrgStats() []admin.OrgStatus {
	stacks := a.router.AllStacks()
	stats := make([]admin.OrgStatus, 0, len(stacks))
	for name, stack := range stacks {
		sessionCount := stack.Sessions.SessionCount()
		st := admin.OrgStatus{
			Name:           name,
			ActiveSessions: sessionCount,
			MaxWorkers:     stack.Config.MaxWorkers,
		}
		// Workers this CP has assigned to the org (cap-counting; excludes
		// hot-idle). Per-CP local view — the admin /status fan-out sums it
		// across replicas (mergeOrgStats) for a cluster-wide per-org count.
		if rp, ok := stack.Pool.(*OrgReservedPool); ok {
			st.Workers = rp.WorkerCount()
		}
		stats = append(stats, st)
		// Emit per-org Prometheus metrics
		observeOrgSessionsActive(name, sessionCount)
	}
	return stats
}

func (a *orgRouterAdapter) AllWorkerStatuses() []admin.WorkerStatus {
	stacks := a.router.AllStacks()
	var result []admin.WorkerStatus
	for name, stack := range stacks {
		sessions := stack.Sessions.AllSessions()
		sessionsByWorker := make(map[int]int)
		for _, s := range sessions {
			sessionsByWorker[s.WorkerID]++
		}
		for wID, count := range sessionsByWorker {
			status := "active"
			if count == 0 {
				status = "idle"
			}
			ws := admin.WorkerStatus{
				ID:             wID,
				Org:            name,
				ActiveSessions: count,
				Status:         status,
			}
			// Pod-shape (cpu/memory/ttl) of the session-holding worker; empty/zero
			// for the default profile or a worker no longer in the pool.
			if profile, ok := stack.Sessions.WorkerProfile(wID); ok {
				ws.CPU = profile.CPU
				ws.Memory = profile.Memory
				ws.TTLSeconds = int(profile.TTL.Seconds())
			}
			result = append(result, ws)
		}
	}
	return result
}

func (a *orgRouterAdapter) AllSessionStatuses() []admin.SessionStatus {
	stacks := a.router.AllStacks()
	var result []admin.SessionStatus
	for name, stack := range stacks {
		for _, s := range stack.Sessions.AllSessions() {
			result = append(result, admin.SessionStatus{
				PID:      s.PID,
				WorkerID: s.WorkerID,
				Org:      name,
				User:     s.Username,
				Protocol: s.Protocol,
			})
		}
	}
	return result
}

// Compile-time checks.
var _ OrgRouterInterface = (*orgRouterAdapter)(nil)
var _ admin.OrgStackInfo = (*orgRouterAdapter)(nil)

// SetupMultiTenant initializes the config store, org router, and API server.
// Called from RunControlPlane when --config-store is set with remote backend.
// Returns the API server for graceful shutdown.
func SetupMultiTenant(
	cfg ControlPlaneConfig,
	srv *server.Server,
	memBudget uint64,
	isHealthy func() bool,
) (ConfigStoreInterface, OrgRouterInterface, *http.Server, *ControlPlaneRuntimeTracker, *JanitorLeaderManager, *computeMeter, error) {
	pollInterval := cfg.ConfigPollInterval
	if pollInterval <= 0 {
		pollInterval = 30 * time.Second
	}

	store, err := configstore.NewConfigStore(cfg.ConfigStoreConn, pollInterval)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	// Before any Trino or provisioning wiring reads its gates: a recorded
	// hand-over turns duckgres' writers of that state off for this process.
	handoverOwner, err := applyControlHandover(store.DB())
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	// Identity info-metric for dashboards (org ↔ team ↔ duckling). Reads the
	// snapshot at scrape time — registered here where the concrete store is
	// in hand (the interface returned upward deliberately hides Snapshot).
	registerOrgTeamsInfoMetric(store)

	// Per-user persistent secret manager (CREATE PERSISTENT SECRET). With no
	// key configured the manager still loads so DROP can clean up stale rows,
	// but persistence is disabled with a clear client-facing error.
	userSecrets, err := NewCPUserSecretManager(store, cfg.UserSecretKey)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	server.SetUserSecretManager(srv, userSecrets)
	if cfg.UserSecretKey == "" {
		slog.Info("User persistent secrets disabled (DUCKGRES_USER_SECRET_KEY not set).")
	} else {
		slog.Info("User persistent secrets enabled.")
	}

	namespace, err := resolveK8sNamespace(cfg.K8s.WorkerNamespace)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}

	cpID := cfg.K8s.ControlPlaneID
	if cpID == "" {
		cpID = os.Getenv("POD_NAME")
	}
	if cpID == "" {
		cpID, _ = os.Hostname()
	}
	podUID := os.Getenv("POD_UID")
	if podUID == "" {
		podUID = cpID
	}
	bootID := make([]byte, 16)
	if _, err := rand.Read(bootID); err != nil {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("generate control plane boot id: %w", err)
	}
	bootIDHex := hex.EncodeToString(bootID)
	cpInstanceID := makeControlPlaneInstanceID(podUID, bootIDHex)

	baseCfg := K8sWorkerPoolConfig{
		Namespace:                    namespace,
		CPID:                         cpID,
		CPInstanceID:                 cpInstanceID,
		WorkerImage:                  cfg.K8s.WorkerImage,
		WorkerPort:                   cfg.K8s.WorkerPort,
		SecretName:                   cfg.K8s.WorkerSecret,
		ConfigMap:                    cfg.K8s.WorkerConfigMap,
		IdleTimeout:                  cfg.WorkerIdleTimeout,
		ConfigPath:                   cfg.ConfigPath,
		ImagePullPolicy:              cfg.K8s.ImagePullPolicy,
		ServiceAccount:               cfg.K8s.ServiceAccount,
		WorkerCPURequest:             cfg.K8s.WorkerCPURequest,
		WorkerMemoryRequest:          cfg.K8s.WorkerMemoryRequest,
		WorkerNodeSelector:           parseNodeSelector(cfg.K8s.WorkerNodeSelector),
		WorkerTolerationKey:          cfg.K8s.WorkerTolerationKey,
		WorkerTolerationValue:        cfg.K8s.WorkerTolerationValue,
		WorkerPriorityClassName:      cfg.K8s.WorkerPriorityClassName,
		PlaceholderImage:             cfg.K8s.PlaceholderImage,
		PlaceholderPriorityClassName: cfg.K8s.PlaceholderPriorityClassName,
		ResolveOrgConfig: func(orgID string) (*configstore.OrgConfig, error) {
			snap := store.Snapshot()
			if snap == nil {
				return nil, fmt.Errorf("config snapshot unavailable")
			}
			org, ok := snap.Orgs[orgID]
			if !ok {
				return nil, fmt.Errorf("org %s not found in snapshot", orgID)
			}
			return org, nil
		},
	}

	// Initialize STS broker for credential brokering (best-effort)
	var stsBroker *STSBroker
	if cfg.K8s.AWSRegion != "" {
		var err error
		stsBroker, err = NewSTSBroker(context.Background(), cfg.K8s.AWSRegion)
		if err != nil {
			slog.Warn("STS broker unavailable, workers will use pod identity for S3.", "error", err)
		}
	}

	// Initialize Duckling CR resolver for reading infrastructure details from Crossplane CRs (best-effort)
	var resolveDucklingStatus func(context.Context, string) (*provisioner.DucklingStatus, error)
	var resolveHoglakeStorageStatus provisioner.TrinoDucklingResolver
	dc, dcErr := provisioner.NewDucklingClient()
	if dcErr != nil {
		slog.Warn("Duckling client unavailable, will use config store for infrastructure details.", "error", dcErr)
	} else {
		resolveDucklingStatus = func(ctx context.Context, orgID string) (*provisioner.DucklingStatus, error) {
			// The CR name is the warehouse row's duckling_name (authoritative,
			// never derived). The column is NOT NULL and backfilled; the org-ID
			// fallback only covers legacy in-flight rows with an empty value.
			warehouse, err := store.GetManagedWarehouse(orgID)
			if err != nil {
				return nil, fmt.Errorf("resolve duckling name for org %q: %w", orgID, err)
			}
			name := warehouse.DucklingName
			if name == "" {
				name = orgID
			}
			return dc.Get(ctx, name)
		}
	}

	if dcErr == nil {
		resolveHoglakeStorageStatus = func(ctx context.Context, orgID string) (*provisioner.DucklingStatus, error) {
			warehouse, err := store.GetManagedWarehouse(orgID)
			if err != nil {
				return nil, err
			}
			if warehouse == nil || warehouse.DucklingName == "" {
				return nil, nil
			}
			return dc.GetStorageStatus(ctx, warehouse.DucklingName)
		}
	}

	// Operator-enabled Postgres federation (DUCKGRES_POSTGRES_FEDERATION).
	postgresFederation, err := NewPostgresFederationFromEnv(userSecrets)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	if postgresFederation != nil {
		server.SetPostgresFederationManager(srv, postgresFederation)
	}

	router, err := NewOrgRouter(store, baseCfg, cfg, srv, stsBroker, userSecrets, resolveDucklingStatus)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	router.SetPostgresFederation(postgresFederation)

	metadataSessions := newMetadataProxySessionRegistry(cfg.MetadataProxyMaxConns)
	adpt := &orgRouterAdapter{router: router, metadataSessions: metadataSessions}
	runtimeTracker := NewControlPlaneRuntimeTracker(
		store,
		cpInstanceID,
		cpID,
		5*time.Second,
	)
	janitor := NewControlPlaneJanitor(store, 5*time.Second, 20*time.Second)
	janitor.maxDrainTimeout = cfg.HandoverDrainTimeout
	janitor.hotIdleTTL = effectiveDefaultWorkerTTL(cfg.K8s.WorkerDefaultTTL)
	// Per-worker transitions (orphan retire, stuck reaper, hot-idle TTL)
	// all flow through this lifecycle service. The legacy retireWorker /
	// retireOrphanWorker / retireLocalWorker / deleteRetiredWorker
	// lambda chain is gone — the snapshot/lease-typed API is the only
	// path now.
	janitor.lifecycle = router.sharedPool.lifecycle
	// Reset leader-owned cluster-wide gauges when this janitor stops
	// being the leader, so stale per-image counts from this CP don't
	// linger in Prometheus while a peer takes over.
	janitor.onStop = resetLeaderOwnedClusterMetrics
	var lastWorkerLifecycleStats []configstore.WorkerLifecycleStats
	// Refresh the per-image worker lifecycle gauges (Hot / HotIdle / Draining /
	// … counts). Workers are spawned on demand and reused while hot-idle until
	// their TTL — there is no warm pool to reconcile, so this is pure
	// observability, leader-only.
	janitor.observeWorkerLifecycle = func() {
		stats, err := listWorkerLifecycleStats(store, firstNonEmpty(cfg.K8s.WorkerCPURequest, defaultWorkerCPU), firstNonEmpty(cfg.K8s.WorkerMemoryRequest, defaultWorkerMemory))
		if err != nil {
			slog.Warn("Janitor failed to read worker lifecycle stats.", "error", err)
			return
		}
		observeWorkerLifecycleStats(stats, lastWorkerLifecycleStats)
		lastWorkerLifecycleStats = cloneWorkerLifecycleStats(stats)
	}
	janitor.retireMismatchedVersionWorker = func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		router.sharedPool.RetireOneMismatchedVersionWorker(ctx)
	}
	// Leader-only backstop for durable `draining` rows whose pod is gone
	// (adopted workers get no informer event on their owning CP; see
	// reapOrphanedDrainingWorkers). Verification goes through the shared
	// pool's clientset.
	janitor.workerPodGone = router.sharedPool.workerPodGone
	janitor.cleanupOrphanedWorkerPods = func() {
		// Pods and secrets each get their own 30s deadline so a slow
		// pod-list (large namespace) can't starve the secret reaper
		// behind it, and vice versa.
		podCtx, podCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if n := router.sharedPool.cleanupOrphanedWorkerPods(podCtx, 2*time.Minute); n > 0 {
			slog.Info("Stranded worker pods reconciled.", "count", n)
		}
		podCancel()

		// Sibling reconciler that catches a secret created without a
		// pod (spawn crashed between createSecret and createPod). The
		// pod-cleanup loop above only iterates pods, so this is the
		// only place that reclaims those orphans.
		secretCtx, secretCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if n := router.sharedPool.cleanupOrphanedWorkerSecrets(secretCtx, 2*time.Minute); n > 0 {
			slog.Info("Stranded worker RPC secrets reconciled.", "count", n)
		}
		secretCancel()
	}
	janitor.hotIdleFloor = func(snap configstore.WorkerSnapshot) int {
		snapshot := store.Snapshot()
		if snapshot == nil {
			return 0
		}
		org, ok := snapshot.Orgs[snap.OrgID()]
		if !ok || org == nil {
			return 0
		}
		if snap.Image() != workerImageForOrg(org, baseCfg.WorkerImage) {
			return 0
		}
		profile, _, err := resolveOrgDefaultWorkerProfile(cfg.K8s, org)
		if err != nil {
			return 0
		}
		profileCPU, profileMemory := profile.Parts()
		if snap.ProfileCPU() != profileCPU || snap.ProfileMemory() != profileMemory {
			return 0
		}
		return org.DefaultWorkerMinHotIdle
	}
	// Hot-idle pool caps (max_hot_idle_*): the sweep reads the same config
	// snapshot as the floor, so an admin-console cap edit takes effect on the
	// next tick after the config poll reloads. Shape fallback resolves to the
	// CP-global default worker shape (orgHotIdleLimitsFromSnapshot).
	janitor.hotIdleCaps = func() map[string]orgHotIdleLimit {
		return orgHotIdleLimitsFromSnapshot(store.Snapshot(),
			firstNonEmpty(cfg.K8s.WorkerCPURequest, defaultWorkerCPU),
			firstNonEmpty(cfg.K8s.WorkerMemoryRequest, defaultWorkerMemory))
	}
	// Node-headroom controller: keep low-priority placeholder pods as warm,
	// preemptible spare capacity so worker spawns schedule immediately.
	// Leader-only (runs on the janitor tick). Always wired — reconcileHeadroom
	// itself decides the target (dynamic, from the worker spawn log; disabled
	// when no placeholder PriorityClass is configured). It must run even when
	// disabled so a pool that had headroom turned off converges its
	// placeholders to zero instead of stranding them.
	janitor.reconcileHeadroom = func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		router.sharedPool.reconcileHeadroom(ctx)
	}

	// Per-CP fallback hot-idle reaper: runs on EVERY replica, independent of the
	// janitor leader lease, retiring this replica's own expired hot-idle workers.
	// Backstops the leader-only janitor reaper above so a wedged/absent leader
	// can no longer let idle worker pods (and their r6gd nodes) accumulate
	// fleet-wide. Reuses the same TTL, floor, lifecycle and store as the janitor;
	// the fenced CAS makes concurrent leader/fallback retires safe.
	fallbackReaper := &perCPHotIdleReaper{
		store:        store,
		lifecycle:    router.sharedPool.lifecycle,
		cpInstanceID: cpInstanceID,
		hotIdleTTL:   janitor.hotIdleTTL,
		hotIdleFloor: janitor.hotIdleFloor,
		orphanGrace:  janitor.orphanGrace, // same cutoff as the leader orphan sweep
		interval:     time.Minute,
	}
	go fallbackReaper.Run(context.Background())

	// Scheduler-side activator: a single SharedWorkerActivator instance
	// that the credential-refresh tick uses to re-broker STS sessions for
	// any worker we own. It's distinct from the per-org activators created
	// inside createOrgStack (those are wired into the worker-claim path);
	// this one operates across all orgs by looking each up in the snapshot.
	refreshActivator := NewSharedWorkerActivator(
		router.sharedPool,
		stsBroker,
		cfg.DuckLakeDefaultSpecVersion,
		func(orgID string) (*configstore.OrgConfig, error) {
			snap := store.Snapshot()
			if snap == nil {
				return nil, fmt.Errorf("config snapshot unavailable for org %s", orgID)
			}
			org, ok := snap.Orgs[orgID]
			if !ok {
				return nil, fmt.Errorf("org %s not found in config snapshot", orgID)
			}
			return org, nil
		},
	)
	if refreshActivator != nil {
		adpt.metadataPostgresURL = refreshActivator.MetadataPostgresURL
		refreshActivator.resolveDucklingStatus = resolveDucklingStatus
	}

	// Per-CP scheduler — runs on every CP regardless of leader status, since
	// each CP refreshes only the workers it owns (filtered by cpInstanceID in
	// the SQL). Running this on the janitor leader only would leave workers
	// owned by non-leader CPs to expire naturally, breaking long-running
	// queries.
	if refreshActivator != nil {
		scheduler := &credentialRefreshScheduler{
			interval:     5 * time.Second,
			lookahead:    credentialRefreshLookahead,
			cpInstanceID: cpInstanceID,
			store:        store,
			workerByID:   router.sharedPool.Worker,
			refresh:      refreshActivator.RefreshCredentials,
		}
		go scheduler.Run(context.Background())
	}
	janitorLeader, err := NewJanitorLeaderManager(namespace, cpInstanceID, janitor)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}

	// Start provisioning controller (best-effort — K8s API may not be available locally)
	var trinoCells trinoFleet
	var trinoDefaultCell string
	provCtrl, err := provisioner.NewController(store, 10*time.Second)
	if err != nil {
		// Without the controller, the Trino reconcile loop cannot run.
		// If the operator configured Trino, that's a
		// fatal startup failure — same "Trino is binary" stance as the
		// wiring-failure branch below. Without this check, the Trino
		// branch would be silently skipped (it's nested in the else)
		// and password/group/tenant/bundle projections would stop updating.
		if trinoProvisionerEnabled() {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("trino provisioner configured but provisioning controller unavailable: %w", err)
		}
		slog.Warn("Provisioning controller unavailable.", "error", err)
	} else {
		// Env suffix for CP-owned s3bucket naming: drives the backfill of
		// spec.dataStore.bucketName onto existing ready ducklings. Empty leaves
		// it disabled (composition keeps deriving).
		provCtrl.WithBucketSuffix(cfg.DucklingBucketSuffix)
		// Trino cell provisioner branch. Enablement is signaled by setting
		// a legacy coordinator URL or explicit registry configuration.
		// When enabled, wiring failure is fatal:
		// silently skipping would leave the cell's OPA sidecar serving the
		// last-good bundle while password/group-file and tenant-password
		// changes never propagate, which is worse than failing the rollout.
		// Trino is binary: if you asked for it, you need it.
		if trinoProvisionerEnabled() {
			kc, tkErr := newTrinoKubeClient()
			if tkErr != nil {
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("trino provisioner configured but K8s client unavailable: %w", tkErr)
			}
			// Same Duckling CR read the worker activation path uses; nil
			// when the Duckling client couldn't be built, which
			// buildTrinoWiring rejects rather than half-wiring.
			trinoWire, defaultCell, twErr := buildTrinoFleetWiring(store, kc, resolveDucklingStatus, resolveHoglakeStorageStatus)
			if twErr != nil {
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("trino provisioner wiring failed: %w", twErr)
			}
			if trinoWire == nil {
				// buildTrinoWiring returns (nil, nil) only when the
				// env gate is off — and the outer if guarded against
				// that. So a nil here is a wiring bug.
				return nil, nil, nil, nil, nil, nil, fmt.Errorf("trino provisioner enabled but buildTrinoWiring returned no wiring; this should be unreachable")
			}
			provCtrl.WithTrinoReconciler(trinoWire)
			trinoCells = trinoWire
			trinoDefaultCell = defaultCell
			for _, wire := range trinoWire {
				slog.Info("Trino provisioner enabled.", "cell", wire.Cell.consoleCell().ID)
			}
		}
		// SIGTERM stops the reconcile loop immediately, rather than letting a
		// replaced replica ride out the drain.
		//
		// The control plane's terminationGracePeriodSeconds is 24h so live
		// pgwire sessions finish, and the pod keeps running that whole time.
		// The provisioner, though, writes CLUSTER-WIDE state — password.db,
		// group.db, resource-groups.json, and CREATE/DROP CATALOG against the
		// coordinator — so a draining replica is a second writer, and during
		// a rollout it is a second writer running the OLD binary.
		//
		// That is not hypothetical: after a change to how catalogs are named,
		// draining replicas repeatedly DROPped the catalog the new replicas
		// had just created, because the old code computed a different name
		// and treated the new one as stale. The tenant's catalog flapped
		// every ~20s until the old pods were force-deleted.
		//
		// Only the reconcile loop stops here; the pgwire drain is untouched.
		provCtx, _ := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		if provisionerControllerEnabled() {
			go provCtrl.Run(provCtx)
		} else {
			// The wiring above still runs, so the admin console's Trino views
			// and the OPA bundle route stay registered; only the loop that
			// WRITES (Duckling CRs, warehouse state, Trino projections) is off.
			slog.Warn("Provisioning controller disabled (" + envProvisionerEnabled + "=false): Duckling lifecycle and Trino projections are owned by another control plane.")
		}
	}

	// Reshard operations execute in DEDICATED per-op pods, never inside a CP
	// process (a catalog pg_dump must not compete with live traffic for CP
	// memory — a 20k-table dump OOM-killed a 512Mi CP pod). The CP's part is
	// (a) the spawner (admin start handler creates the op + pod) and (b) the
	// leader-only reconciler (respawn dead runner pods, reap finished ones).
	var reshardSpawner *ReshardPodSpawner
	if router.sharedPool != nil && router.sharedPool.clientset != nil {
		selfPod := os.Getenv("POD_NAME")
		if selfPod == "" {
			selfPod = cpID
		}
		reshardSpawner = NewReshardPodSpawner(
			router.sharedPool.clientset, namespace, selfPod,
			cfg.K8s.ReshardPodCPU, cfg.K8s.ReshardPodMemory,
		)
		if janitorLeader != nil {
			janitorLeader.AttachLeaderLoop(newReshardReconciler(store, reshardSpawner).Run)
		}
	}

	// Register config change handler
	store.OnChange(router.HandleConfigChange)

	// Start polling
	store.Start(context.Background())

	// Resolve admin bearer token
	internalSecret := cfg.InternalSecret
	if internalSecret == "" {
		tokenBytes := make([]byte, 32)
		if _, err := rand.Read(tokenBytes); err != nil {
			return nil, nil, nil, nil, nil, nil, fmt.Errorf("generate internal secret: %w", err)
		}
		internalSecret = hex.EncodeToString(tokenBytes)
		slog.Info("Generated internal secret; set --internal-secret or DUCKGRES_INTERNAL_SECRET explicitly to avoid rotation on restart.")
	}
	adminTokens := admin.NewTokenSet(internalSecret, cfg.InternalSecretFallbacks)
	if n := len(cfg.InternalSecretFallbacks); n > 0 {
		// Count only — never log the secret values.
		slog.Info("Internal secret rotation fallbacks active.", "fallback_count", n)
	}
	// Scoped read-only token for the discovery endpoints. Empty secret ⇒
	// empty TokenSet ⇒ never validates; discovery then accepts only the
	// internal secret (pre-rollout behavior). A discovery value colliding
	// with the internal set would silently un-scope the credential, so
	// that's a startup failure, not a warning.
	if err := validateDistinctReadOnlySecret(cfg.ReadOnlySecret, cfg.ReadOnlySecretFallbacks, internalSecret, cfg.InternalSecretFallbacks); err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	readOnlyTokens := admin.NewTokenSet(cfg.ReadOnlySecret, cfg.ReadOnlySecretFallbacks)
	trinoServiceAuthCells, err := trinoCells.loadTrinoServiceAuthCells(adminTokens, readOnlyTokens)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	if readOnlyTokens.Count() == 0 {
		// Keyed off the TokenSet, not just cfg.ReadOnlySecret: fallbacks
		// alone (mid-rotation) still validate, and saying otherwise here
		// would mislead an operator debugging exactly that state.
		slog.Info("Read-only secret not set; discovery endpoints accept only the internal secret. Set --read-only-secret or DUCKGRES_READ_ONLY_SECRET to give external writers a scoped credential.")
	} else if n := len(cfg.ReadOnlySecretFallbacks); n > 0 {
		// Count only — never log the secret values.
		slog.Info("Discovery secret rotation fallbacks active.", "fallback_count", n)
	}

	// Set up API server (admin + provisioning + dashboard on :8080).
	// The existing metrics server on :9090 stays running separately.
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery())
	provisioning.RegisterTrinoServiceCredentialAuth(engine, store, trinoServiceAuthCells)

	// Health endpoint (unauthenticated, used by K8s probes)
	engine.GET("/health", newHealthHandler(isHealthy))

	// Admin UI dependencies. Prometheus URL is an env-only K8s knob (set by the
	// chart); see config_resolution.go / CLAUDE.md. The admin role for an SSO
	// caller is resolved per-request from the operators table (managed under
	// Admin → Operators); the break-glass internal-secret path is independent.
	//
	// There is no bootstrap seed. The first SSO login auto-provisions a
	// create-only VIEWER row for the caller (so an operator appears in the
	// config store just by logging in), and the role is then read back. To make
	// the first admin: log in over break-glass (internal-secret → admin) and
	// patch your auto-provisioned row to admin under Admin → Operators.
	resolve := func(email string) admin.Role {
		role, err := store.OperatorRole(email)
		if err != nil {
			slog.Warn("admin: operator role lookup failed", "email", email, "error", err)
		}
		if role == "" {
			// Auto-provision (create-only, never clobbers an existing role) so the
			// caller has a row to be promoted from. Best-effort: a failure here
			// must not block authentication — the caller simply stays viewer.
			if err := store.SeedOperator(email, string(admin.RoleViewer)); err != nil {
				slog.Warn("admin: operator auto-provision failed", "email", email, "error", err)
			}
		}
		if role == "admin" {
			return admin.RoleAdmin
		}
		return admin.RoleViewer
	}
	auditStore, err := admin.NewAuditStore(store.DB())
	if err != nil {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("init admin audit store: %w", err)
	}

	// Admin SSO verifier. The admin API trusts the ALB-injected OIDC JWT only
	// when its ES256 signature verifies against the ALB's regional AWS public
	// key. Without this check, any caller that reaches the pod directly
	// (same-namespace pod, kubectl port-forward) can forge the header and
	// claim any operator's identity.
	//
	// Configuration is env-only, matching the other K8s admin knobs:
	//   DUCKGRES_ADMIN_SSO_ISSUER    — expected iss claim (the Cognito user
	//                                  pool URL). Set it to enable SSO.
	//   DUCKGRES_ADMIN_SSO_CLIENT_ID — expected client claim (the Cognito app
	//                                  client ID). Recommended.
	//   DUCKGRES_ADMIN_SSO_REGION    — ALB region. Falls back to
	//                                  DUCKGRES_AWS_REGION (cfg.K8s.AWSRegion).
	//
	// When the issuer is unset, the SSO path is off and only bearer tokens
	// authenticate. That state is deliberate for local runs, so it logs a
	// warning instead of failing startup.
	ssoVerifier, err := adminSSOVerifierFromEnv(cfg.K8s.AWSRegion)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}
	metricsProxy := admin.NewMetricsProxy(os.Getenv("DUCKGRES_PROMETHEUS_URL"))
	clusterInfo := &clusterInfoProvider{
		router:              router,
		store:               store,
		srv:                 srv,
		selfCPID:            cpInstanceID,
		metadataSessions:    metadataSessions,
		defaultWorkerCPU:    firstNonEmpty(cfg.K8s.WorkerCPURequest, defaultWorkerCPU),
		defaultWorkerMemory: firstNonEmpty(cfg.K8s.WorkerMemoryRequest, defaultWorkerMemory),
	}
	imp := &impersonator{router: router}
	// Cross-CP live-state aggregation: live sessions/queries are per-CP in
	// memory, so a single replica only sees its own slice. The fetcher fans the
	// read out to peer CP pods so the dashboard shows cluster-wide numbers.
	var liveFetcher admin.PeerFetcher
	if router.sharedPool != nil && router.sharedPool.clientset != nil {
		liveFetcher = newClusterPeerFetcher(
			router.sharedPool.clientset, router.sharedPool.namespace,
			router.sharedPool.cpID, internalSecret, 8080,
		)
	}

	// Authenticated API. AuthMiddleware resolves the caller (internal-secret →
	// admin, else ALB/Cognito SSO → viewer/admin). AuditMiddleware records every
	// mutation. RoleGate enforces viewer/admin (mutations + the audit log read
	// require admin).
	// RoleGate blocks viewer mutations (method-based); the audit-log read
	// self-gates via RequireAdmin at its route (no brittle path coupling here).
	// The management write gate then answers 409 to management writes once
	// provisioning is handed over (see management_read_only.go); it sits
	// after the audit middleware so refused attempts are still recorded.
	api := engine.Group("/api/v1",
		admin.AuthMiddleware(adminTokens, resolve, ssoVerifier),
		admin.AuditMiddleware(auditStore),
		admin.RoleGate(),
		newManagementWriteGate(store.DB(), handoverOwner).Middleware(),
	)
	admin.RegisterAPI(api, store, adpt, liveFetcher, cfg.K8s.AWSRegion)
	// gormStore implements both provisioning.Store (HTTP-shape operations) and
	// provisioning.TenantStore (service-credential mint + snapshot reload), so a
	// single wrapper serves both RegisterAPI arguments. liveFetcher doubles as
	// the mint's peer-reload fan-out (same aggregation plumbing, same nil-when-
	// single-CP semantics).
	gormStore := provisioning.NewGormStore(store)
	// Wire the service-credential connect block's ingress host to the same
	// managed hostname suffix the pgwire TLS server_name pins (the CP's first
	// configured ManagedHostnameSuffixes entry), so the mint response tells the
	// caller the exact ingress the credential authenticates against. When the
	// CP has no managed suffix configured, provisioning falls back to its
	// DefaultManagedIngressSuffix.
	var ingressSuffix string
	if len(cfg.ManagedHostnameSuffixes) > 0 {
		ingressSuffix = cfg.ManagedHostnameSuffixes[0]
	}
	provisioningOptions := []provisioning.Option{provisioning.WithTrinoBackendValidator(validateTrinoBackendAvailability), provisioning.WithTrinoDefaultCell(trinoDefaultCell)}
	if len(trinoServiceAuthCells) > 0 {
		provisioningOptions = append(provisioningOptions, provisioning.WithTrinoServiceCredentialConnect(trinoCells.serviceCredentialConnect(gormStore, trinoServiceAuthCells)))
	}
	provisioning.RegisterAPIWithTrinoAdmission(api, gormStore, gormStore, cfg.DucklingBucketSuffix, liveFetcher, ingressSuffix, trinoCells.enablementCheck(store, trinoDefaultCell), provisioningOptions...)
	// Discovery endpoints live in their OWN group (see discovery_group.go
	// for the security rationale and the topology tripwire test).
	registerReadOnlyGroup(engine, readOnlyTokens, adminTokens, provisioning.NewGormStore(store))
	// Pull-based compute-billing API (GET /billing/usage + POST /billing/ack).
	// The billing service authenticates with the internal secret (→ admin);
	// RequireAdmin keeps SSO viewers away from raw usage + the ack mutation.
	registerBillingAPI(api, store, admin.RequireAdmin())
	// Node-overview topology reads reuse the shared K8s pool's in-cluster
	// clientset (nil when there's no shared pool — leaves those routes off).
	var clusterClient kubernetes.Interface
	if router.sharedPool != nil {
		clusterClient = router.sharedPool.clientset
	}
	admin.RegisterExtras(api, admin.Extras{
		Store:      store,
		Monitoring: store,
		MonitoringWorkerDefaults: admin.MonitoringWorkerDefaults{
			CPU:    firstNonEmpty(cfg.K8s.WorkerCPURequest, defaultWorkerCPU),
			Memory: firstNonEmpty(cfg.K8s.WorkerMemoryRequest, defaultWorkerMemory),
			TTL:    effectiveDefaultWorkerTTL(cfg.K8s.WorkerDefaultTTL),
		},
		Live:          clusterInfo,
		Users:         store,
		Fetcher:       liveFetcher,
		Impersonator:  imp,
		Audit:         auditStore,
		Metrics:       metricsProxy,
		ClusterClient: clusterClient,
		Trino:         trinoCells.adminAPI(store, auditStore),
	})
	if janitorLeader != nil {
		// The coordinator owns the authoritative runtime view of Trino query
		// usage. Keep its collector under the existing leader lease so one CP
		// emits each terminal query, independent of admin-console traffic.
		for _, wire := range trinoCells {
			for _, observer := range wire.Observers {
				janitorLeader.AttachLeaderLoop(newTrinoUsageCollector(observer, store, store.OrgUsageTeamID).Run)
			}
		}
	}

	// Shared Trino compute pools. Constructed unconditionally so the wiring
	// cannot rot while the feature is off: with no pooled cell in the registry
	// this returns nothing and changes nothing. A wiring failure is fatal for
	// the same reason the rest of the Trino branch is - an operator who
	// configured a pool must not be left with a control plane that silently
	// reconciles nothing.
	poolOperators, poolErr := buildTrinoPoolOperators(store, trinoCells, cpInstanceID)
	if poolErr != nil {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("shared Trino pool wiring failed: %w", poolErr)
	}
	attachTrinoPoolOperators(janitorLeader, poolOperators)

	// Trino OPA bundle endpoint. Mounted OUTSIDE the /api/v1 admin group on
	// purpose — it does its own bearer-token auth (the bundle exposes the
	// customer roster; a separate shared secret between provisioner and the
	// OPA sidecar). The fleet is empty when provisioning is disabled.
	for _, wire := range trinoCells {
		engine.Any(wire.bundlePath(), gin.WrapH(wire.BundleHandler))
	}

	// Live Duckling drift finder. Reuse the in-cluster Duckling client built
	// above (dc); pass nil when it's unavailable so the endpoint degrades to
	// {"available": false} rather than 500ing. A typed-nil *DucklingClient must
	// not be boxed into the interface, so only assign when dc is usable.
	var ducklingChecker admin.DucklingChecker
	if dcErr == nil && dc != nil {
		ducklingChecker = dc
	}
	admin.RegisterDucklingsDrift(api, store, ducklingChecker)

	// Live per-Duckling metadata-store assignment (which cnpg shard each
	// tenant landed on) for the org overview/detail pages. Same nil-degrade
	// contract as the drift finder.
	var ducklingMetadata admin.DucklingMetadataLister
	if dcErr == nil && dc != nil {
		ducklingMetadata = ducklingMetadataAdapter{dc: dc}
	}
	admin.RegisterDucklingsMetadata(api, ducklingMetadata)

	// Reshard operations (metadata-store migrations). The spawner may be nil
	// (no k8s API) — reads still work, starts fail with a clear error.
	var reshardSpawnerHandle admin.ReshardPodSpawner
	if reshardSpawner != nil {
		reshardSpawnerHandle = reshardSpawner
	}
	// Pre-flight prober for cnpg→external targets: reuses the catalog copier's
	// SELECT-1 probe to fail-fast an unreachable/bad-credential target before
	// the destructive flip. Always available in the k8s CP build; nil-degrades
	// in tests / non-k8s (the runner's copy still catches a bad credential).
	targetProber := catalogCopierProber{cluster: clusterClient}
	admin.RegisterReshardAPI(api, store, ducklingMetadata, reshardSpawnerHandle, clusterClient, targetProber, targetProber)

	// Break-glass internal-secret login (the SPA owns "/" and app routes).
	admin.RegisterLogin(engine, adminTokens)

	// Embedded React SPA (served unauthenticated; all data is under /api/v1).
	if err := admin.RegisterUI(engine); err != nil {
		return nil, nil, nil, nil, nil, nil, fmt.Errorf("register admin UI: %w", err)
	}

	apiServer := &http.Server{
		Handler: engine,
	}
	apiListenAddr := ":8080"
	apiListener, err := netlisten.Listen("tcp", apiListenAddr)
	if err != nil {
		slog.Error("Failed to bind API server.", "addr", apiListenAddr, "error", err)
		os.Exit(1)
	}
	apiServer.RegisterOnShutdown(trinoPoolMetrics.configurePools(poolOperators))
	go func() {
		slog.Info("Starting API server.", "addr", apiListenAddr)
		if err := apiServer.Serve(apiListener); err != nil && err != http.ErrServerClosed {
			slog.Warn("API server error.", "error", err)
		}
	}()

	// Compute-usage metering (managed-warehouse billing, pull model — see
	// docs/design/billing-pull-api.md). Always on for the remote backend: every
	// CP pod meters connection-end usage and flushes it into the config-store
	// buffer (cross-pod UPSERT-increment); billing pulls it via the
	// GET/ack API registered above. Best-effort throughout — queries are NEVER
	// failed on its account. The 30-day safety GC is leader-only, co-located
	// under the janitor lease so exactly one CP pod sweeps.
	meter := newComputeMeter(store, store.OrgUsageTeamID)
	go meter.Run(context.Background())
	if janitorLeader != nil {
		janitorLeader.AttachLeaderLoop(func(ctx context.Context) { runComputeUsageGC(ctx, store) })
	}
	slog.Info("Managed-warehouse compute-usage metering enabled (pull API).")

	// Storage-billing sampler (leader-only, so exactly one CP credits each
	// interval): every ~30min it reads each Ready warehouse's tracked DuckLake
	// footprint straight from the org's metadata Postgres (via the same
	// cross-org resolution the credential refresher uses) and credits
	// bytes × interval into the storage buffer; billing pulls it alongside
	// compute. Best-effort — a failed sample under-bills one interval, never
	// affects anything user-facing.
	storageSamplerLoop := newStorageSampler(store, storageSampleIntervalFromEnv(),
		func() []storageOrg {
			snap := store.Snapshot()
			if snap == nil {
				return nil
			}
			var orgs []storageOrg
			for _, org := range snap.Orgs {
				if org.Warehouse != nil && org.Warehouse.State == configstore.ManagedWarehouseStateReady {
					orgs = append(orgs, storageOrg{OrgID: org.Name, TeamID: org.OldestTeamID()})
				}
			}
			return orgs
		},
		refreshActivator.MetadataPostgresURL,
	)
	if janitorLeader != nil {
		janitorLeader.AttachLeaderLoop(storageSamplerLoop.Run)
	}
	slog.Info("Managed-warehouse storage-usage sampling enabled.", "interval", storageSamplerLoop.interval.String())

	return store, adpt, apiServer, runtimeTracker, janitorLeader, meter, nil
}

// ducklingMetadataAdapter converts provisioner.CRMetadataStore into the
// admin package's DucklingMetadataStore so admin does not import provisioner
// (same decoupling as DucklingChecker, which needs no adapter only because
// its method signatures carry no provisioner types).
type ducklingMetadataAdapter struct {
	dc *provisioner.DucklingClient
}

func (a ducklingMetadataAdapter) CRMetadataStores(ctx context.Context) (map[string]admin.DucklingMetadataStore, error) {
	stores, err := a.dc.CRMetadataStores(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]admin.DucklingMetadataStore, len(stores))
	for name, ms := range stores {
		out[name] = admin.DucklingMetadataStore{Kind: ms.Type, Endpoint: ms.Endpoint}
	}
	return out, nil
}

type workerLifecycleStatsLister interface {
	ListWorkerLifecycleStats(defaultCPU, defaultMemory string) ([]configstore.WorkerLifecycleStats, error)
}

func listWorkerLifecycleStats(lister workerLifecycleStatsLister, defaultCPU, defaultMemory string) ([]configstore.WorkerLifecycleStats, error) {
	if lister == nil {
		return nil, nil
	}
	return lister.ListWorkerLifecycleStats(defaultCPU, defaultMemory)
}

func cloneWorkerLifecycleStats(stats []configstore.WorkerLifecycleStats) []configstore.WorkerLifecycleStats {
	if len(stats) == 0 {
		return nil
	}
	out := make([]configstore.WorkerLifecycleStats, len(stats))
	copy(out, stats)
	return out
}

func resolveK8sNamespace(namespace string) (string, error) {
	if namespace != "" {
		return namespace, nil
	}
	ns, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return "", fmt.Errorf("k8s namespace not set and auto-detection failed: %w", err)
	}
	return string(ns), nil
}

func newHealthHandler(isHealthy func() bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if isHealthy != nil && !isHealthy() {
			c.String(http.StatusServiceUnavailable, "unhealthy")
			return
		}
		c.String(http.StatusOK, "ok")
	}
}

// parseNodeSelector parses a JSON string into a map[string]string.
// Returns nil if the input is empty or invalid.
func parseNodeSelector(s string) map[string]string {
	if s == "" {
		return nil
	}
	var m map[string]string
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		slog.Warn("Invalid DUCKGRES_K8S_WORKER_NODE_SELECTOR JSON, ignoring.", "error", err)
		return nil
	}
	return m
}

func makeControlPlaneInstanceID(podUID, bootIDHex string) string {
	if podUID == "" {
		podUID = "cp"
	}
	if len(bootIDHex) > 16 {
		bootIDHex = bootIDHex[:16]
	}
	return controlPlaneIDLabelValue(podUID + "-" + bootIDHex)
}

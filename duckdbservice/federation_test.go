package duckdbservice

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/pgfederation"
)

func federationTestCatalog(t *testing.T) pgfederation.Catalog {
	t.Helper()
	parts := strings.Fields(os.Getenv("DUCKGRES_TEST_FEDERATION_PG"))
	if len(parts) != 5 {
		t.Skip("DUCKGRES_TEST_FEDERATION_PG (\"host port database user password\") not set")
	}
	port, err := strconv.Atoi(parts[1])
	if err != nil {
		t.Fatalf("bad port in DUCKGRES_TEST_FEDERATION_PG: %v", err)
	}
	params := pgfederation.Params{Host: parts[0], Port: port, Database: parts[2], User: parts[3], Password: parts[4]}
	return pgfederation.Catalog{Name: "db", Fingerprint: params.Fingerprint(), Params: params, HostAddr: parts[0]}
}

// A name on the keep list protects only a Postgres catalog. Anything else a
// client parks under that name is a client catalog and is detached, so the
// keep list cannot be used to carry a catalog from one user's session into
// the next user's.
func TestDetachUserCatalogsKeepsOnlyPostgresTypedFederatedCatalog(t *testing.T) {
	db := openSecretTestDB(t)
	mustExecDB(t, db, "ATTACH ':memory:' AS db")
	mustExecDB(t, db, "ATTACH ':memory:' AS other")

	detached, err := detachUserCatalogs(context.Background(), db, []string{"DB"})
	if err != nil {
		t.Fatalf("detachUserCatalogs: %v", err)
	}
	if len(detached) != 2 {
		t.Fatalf("detached %v, want both db and other (db is not a postgres catalog)", detached)
	}
}

func TestDetachUserCatalogsKeepsFederatedPostgresCatalog(t *testing.T) {
	catalog := federationTestCatalog(t)
	db := openSecretTestDB(t)
	if attached := server.AttachPostgresFederation(db, []pgfederation.Catalog{catalog}); len(attached) != 1 {
		t.Fatalf("attach failed: %v", attached)
	}
	mustExecDB(t, db, "ATTACH ':memory:' AS scratch")

	detached, err := detachUserCatalogs(context.Background(), db, []string{"db"})
	if err != nil {
		t.Fatalf("detachUserCatalogs: %v", err)
	}
	if len(detached) != 1 || detached[0] != "scratch" {
		t.Fatalf("detached %v, want [scratch]", detached)
	}
	// Without the keep list the same catalog is a client catalog.
	detached, err = detachUserCatalogs(context.Background(), db, nil)
	if err != nil || len(detached) != 1 || detached[0] != "db" {
		t.Fatalf("detached %v (err %v), want [db]", detached, err)
	}
}

func TestCheckExpectedFederation(t *testing.T) {
	stale := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), pgfederation.ErrStaleWorker)
	}
	want := []pgfederation.Expected{{Name: "DB", Fingerprint: "fp1"}}

	// No expectation: any worker will do.
	if err := (&SessionPool{}).checkExpectedFederation(nil); err != nil {
		t.Fatalf("no expectation: %v", err)
	}
	// The worker was activated before the secret existed.
	if err := (&SessionPool{}).checkExpectedFederation(want); !stale(err) {
		t.Fatalf("worker without federation: got %v, want stale", err)
	}
	// The secret changed after the worker was activated.
	old := &SessionPool{federation: &federationState{
		fingerprints: map[string]string{"db": "fp0"}, attached: map[string]struct{}{},
	}}
	if err := old.checkExpectedFederation(want); !stale(err) {
		t.Fatalf("worker with an older fingerprint: got %v, want stale", err)
	}
	// Same fingerprint, but the attach failed at activation (destination
	// down). A new worker would fail the same way, so this is not stale.
	failed := &SessionPool{federation: &federationState{
		fingerprints: map[string]string{"db": "fp1"}, attached: map[string]struct{}{},
	}}
	if err := failed.checkExpectedFederation(want); err != nil {
		t.Fatalf("worker whose attach failed: got %v, want nil", err)
	}
}

func TestCheckExpectedFederationDetectsDetachedCatalog(t *testing.T) {
	catalog := federationTestCatalog(t)
	db := openSecretTestDB(t)
	if attached := server.AttachPostgresFederation(db, []pgfederation.Catalog{catalog}); len(attached) != 1 {
		t.Fatalf("attach failed: %v", attached)
	}
	pool := &SessionPool{controlDB: db, federation: newFederationState([]pgfederation.Catalog{catalog}, db)}
	want := []pgfederation.Expected{{Name: "db", Fingerprint: catalog.Fingerprint}}
	if err := pool.checkExpectedFederation(want); err != nil {
		t.Fatalf("attached catalog: %v", err)
	}
	if names := pool.federatedCatalogNames(); len(names) != 1 || names[0] != "db" {
		t.Fatalf("federatedCatalogNames = %v", names)
	}
	// A previous session detached it; the lockdown stops a re-attach.
	mustExecDB(t, db, "DETACH db")
	err := pool.checkExpectedFederation(want)
	if err == nil || !strings.Contains(err.Error(), pgfederation.ErrStaleWorker) {
		t.Fatalf("detached catalog: got %v, want stale", err)
	}
}

// The control plane sends the catalogs as JSON in the activation action. They
// must reach the activation config (which attaches them before the lockdown)
// and the pool's record (which session creation checks).
func TestActivateTenantCarriesPostgresFederation(t *testing.T) {
	wireJSON := `{"worker_id":17,"owner_epoch":1,"cp_instance_id":"cp:a","org_id":"analytics",
		"ducklake":{"metadata_store":"postgres:host=m port=5432 dbname=d","object_store":"s3://b/w/"},
		"postgres_federation":[{"name":"db","fingerprint":"fp1","host":"pg.example.com","port":5432,
			"database":"app","user":"reader","password":"pw","hostaddr":"52.1.2.3"}]}`
	var payload ActivationPayload
	if err := json.Unmarshal([]byte(wireJSON), &payload); err != nil {
		t.Fatalf("decode activation payload: %v", err)
	}

	pool := &SessionPool{
		sessions:       make(map[string]*Session),
		stopRefresh:    make(map[string]func()),
		duckLakeSem:    make(chan struct{}, 1),
		cfg:            server.Config{},
		startTime:      time.Now(),
		warmupDone:     make(chan struct{}),
		sharedWarmMode: true,
	}
	close(pool.warmupDone)
	var opened *sql.DB
	pool.createDBPair = func(server.Config, chan struct{}, string, time.Time, string) (*DuckDBPair, error) {
		db, err := sql.Open("duckdb", "")
		if err != nil {
			return nil, err
		}
		opened = db
		return PairFromMain(db), nil
	}
	var captured server.Config
	pool.activateDBConnection = func(_ *sql.DB, cfg server.Config, _ chan struct{}, _ string) error {
		captured = cfg
		return nil
	}
	defer func() {
		if opened != nil {
			_ = opened.Close()
		}
	}()

	if err := pool.activateTenant(payload); err != nil {
		t.Fatalf("activateTenant: %v", err)
	}
	if len(captured.PostgresFederation) != 1 || captured.PostgresFederation[0].HostAddr != "52.1.2.3" ||
		captured.PostgresFederation[0].Password != "pw" {
		t.Fatalf("activation config federation = %+v", captured.PostgresFederation)
	}
	if names := pool.federatedCatalogNames(); len(names) != 1 || names[0] != "db" {
		t.Fatalf("federatedCatalogNames = %v", names)
	}
	// The stub attached nothing, so the catalog counts as a failed attach:
	// the matching fingerprint is accepted, a different one is stale.
	if err := pool.checkExpectedFederation([]pgfederation.Expected{{Name: "db", Fingerprint: "fp1"}}); err != nil {
		t.Fatalf("matching fingerprint: %v", err)
	}
	if err := pool.checkExpectedFederation([]pgfederation.Expected{{Name: "db", Fingerprint: "fp2"}}); err == nil {
		t.Fatal("a different fingerprint must be stale")
	}
	// A failed attach is not a catalog postgres_query may name.
	if names := pool.queryableFederatedCatalogNames(); len(names) != 0 {
		t.Fatalf("queryableFederatedCatalogNames = %v, want none", names)
	}
}

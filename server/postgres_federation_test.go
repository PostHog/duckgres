package server

import (
	"database/sql"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/posthog/duckgres/server/pgfederation"
)

func TestCheckBlockedFunctionsAllowingFederatedQuery(t *testing.T) {
	allowed := []string{"db"}
	for _, q := range []string{
		`select * from postgres_query('db', 'select 1')`,
		`SELECT count(*) FROM POSTGRES_QUERY ( 'DB' , $q$ select 1 $q$ )`,
		`select * from postgres_query(/* c */ 'db' /* c */, 'select 1') a join postgres_query('db', 'select 2') b on true`,
		`select * from "postgres_query"('db', 'select 1')`,
		`select * from system.main.postgres_query('db', 'select 1')`,
	} {
		if err := CheckBlockedFunctionsAllowing(q, allowed); err != nil {
			t.Errorf("federated call refused: %s: %v", q, err)
		}
		if err := CheckBlockedFunctions(q); err == nil {
			t.Errorf("call allowed with no federated catalog: %s", q)
		}
	}
	for _, q := range []string{
		`select * from postgres_query('other', 'select 1')`,
		`select * from postgres_query('host=10.0.0.1 user=x', 'select 1')`,
		`select * from postgres_query('d' || 'b', 'select 1')`,
		`select * from postgres_query('db' 'x', 'select 1')`,
		`select * from postgres_query(E'db', 'select 1')`,
		`select * from postgres_query($$db$$, 'select 1')`,
		`select * from postgres_query(getvariable('x'), 'select 1')`,
		`select * from postgres_query('db')`,
		`select * from postgres_query(db, 'select 1')`,
		`select * from postgres_scan('db', 'public', 't')`,
		`select * from postgres_scan('host=10.0.0.1', 'public', 't')`,
		`call postgres_execute('db', 'drop table t')`,
		`select * from postgres_query('db', 'select 1'), postgres_scan('host=x', 'public', 't')`,
		`select * from postgres_query('db', 'select 1'), read_text('/etc/passwd')`,
		`select * from query('select 1')`,
		`select postgres_configure_pool()`,
		// The engine ends a line comment at a carriage return, so it reads
		// 'other' as the first argument here.
		"FROM postgres_query(--\r'other', 'select 1' /*\n'db', */)",
		"FROM postgres_query('db'--\r||'x', 'select 1')",
		"FROM postgres_query('db'/*, */ || 'other', 'select 1')",
		"FROM postgres_query('d\u200bb', 'select 1')",
		"FROM postgres_scan\u00a0('db', 'public', 't')",
	} {
		if err := CheckBlockedFunctionsAllowing(q, allowed); err == nil {
			t.Errorf("blocked call allowed: %s", q)
		}
	}
}

// federationTestCatalog builds a catalog from DUCKGRES_TEST_FEDERATION_PG
// ("host port database user password"), a Postgres the test may connect to.
// The test is skipped without it: it needs a live server.
func federationTestCatalog(t *testing.T) pgfederation.Catalog {
	t.Helper()
	raw := os.Getenv("DUCKGRES_TEST_FEDERATION_PG")
	parts := strings.Fields(raw)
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

// The whole point of the feature: a catalog attached before the lockdown keeps
// serving the statements a federation client sends, while the lockdown still
// refuses a new attach.
func TestPostgresFederationSurvivesRuntimeLockdown(t *testing.T) {
	catalog := federationTestCatalog(t)
	cfg := Config{DataDir: t.TempDir(), PostgresFederation: []pgfederation.Catalog{catalog}}

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if attached := AttachPostgresFederation(db, cfg.PostgresFederation); len(attached) != 1 || attached[0] != "db" {
		t.Fatalf("AttachPostgresFederation attached %v, want [db]", attached)
	}
	var leftover int
	if err := db.QueryRow("SELECT count(*) FROM duckdb_secrets() WHERE name LIKE 'duckgres_federation_%'").Scan(&leftover); err != nil || leftover != 0 {
		t.Fatalf("attach left %d secret(s) behind (err %v)", leftover, err)
	}
	if err := applyRuntimeLockdown(db, cfg); err != nil {
		t.Fatalf("applyRuntimeLockdown: %v", err)
	}

	mustExec := func(q string) {
		t.Helper()
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// What the client sends on every session.
	mustExec(`CREATE OR REPLACE SECRET app_db (TYPE postgres, HOST 'unused.example.com', PORT '5432', DATABASE 'd', USER 'u', PASSWORD 'p')`)
	mustExec(`ATTACH IF NOT EXISTS '' AS "db" (TYPE "postgres", SECRET "app_db", READ_ONLY)`)
	mustExec(`SET pg_pool_max_connections = 1`)
	mustExec(`SET pg_connection_limit = 1`)
	var one int
	if err := db.QueryRow(`SELECT x FROM postgres_query('db', 'select 1 as x')`).Scan(&one); err != nil || one != 1 {
		t.Fatalf("postgres_query on the federated catalog: %d, %v", one, err)
	}
	var dbType string
	var readOnly bool
	if err := db.QueryRow(`SELECT type, readonly FROM duckdb_databases() WHERE database_name = 'db'`).Scan(&dbType, &readOnly); err != nil {
		t.Fatalf("read duckdb_databases(): %v", err)
	}
	if dbType != "postgres" || !readOnly {
		t.Fatalf("catalog db is type %q readonly %v, want postgres true", dbType, readOnly)
	}

	// What the lockdown must still refuse.
	for _, q := range []string{
		`ATTACH '' AS other (TYPE postgres, SECRET app_db)`,
		`SET enable_external_access = true`,
		`SET pg_debug_show_queries = true`,
		`CREATE TABLE db.public.duckgres_federation_probe (x INT)`,
	} {
		if _, err := db.Exec(q); err == nil {
			t.Errorf("lockdown allowed: %s", q)
		}
	}
}

func TestRuntimeLockdownKeepsPostgresPoolSettingsLockedWithoutFederation(t *testing.T) {
	db := openRuntimeLockedDB(t, Config{})
	for _, q := range []string{`SET pg_pool_max_connections = 1`, `SET pg_connection_limit = 1`} {
		if _, err := db.Exec(q); err == nil {
			t.Errorf("lockdown allowed %s on a worker with no federated catalog", q)
		}
	}
}

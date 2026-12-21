package server

import (
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestClientStatementPolicyRefusesLocalOutput(t *testing.T) {
	for _, query := range []string{
		`COPY (SELECT 1) TO '/tmp/out.csv'`,
		`COPY t TO 'out.parquet' (FORMAT parquet)`,
		`copy t to 'out.csv'`,
		`/* leading comment */ COPY (SELECT 1) TO '/tmp/out.csv'`,
		`COPY t (a, b) TO '/tmp/out.csv'`,
		`COPY BINARY t TO '/tmp/out.bin'`,
		`COPY binary TO '/tmp/out.csv'`,
		`COPY main.t TO '/tmp/out.csv'`,
		// A bare word or a dotted name is a relative file name to DuckDB.
		`COPY (SELECT 1) TO out_file`,
		`COPY (SELECT 1) TO out.csv`,
		// Expressions and parameters are not checked, so they are refused.
		`COPY (SELECT 1) TO ('/tmp/' || 'out.csv')`,
		`COPY (SELECT 1) TO $1`,
		`COPY (SELECT 1) TO ?`,
		// Only a plain literal naming an allowed scheme is accepted.
		`COPY (SELECT 1) TO E's3://bucket/out.csv'`,
		`COPY (SELECT 1) TO $$s3://bucket/out.csv$$`,
		"COPY (SELECT 1) TO 's3://bucket/'\n'../out.csv'",
		`COPY (SELECT 1) TO 'S3://bucket/out.csv'`,
		`COPY (SELECT 1) TO 's3://'`,
		`COPY (SELECT 1) TO 'file:///tmp/out.csv'`,
		`COPY (SELECT 1) TO 'http://example.com/out.csv'`,
		// Wrappers that run the COPY.
		`EXPLAIN ANALYZE COPY (SELECT 1) TO '/tmp/out.csv'`,
		`EXPLAIN ANALYSE VERBOSE COPY (SELECT 1) TO '/tmp/out.csv'`,
		`EXPLAIN (ANALYZE, FORMAT json) COPY (SELECT 1) TO '/tmp/out.csv'`,
		`PREPARE p AS COPY (SELECT 1) TO '/tmp/out.csv'`,
		`PREPARE p (INTEGER) AS COPY (SELECT $1) TO '/tmp/out.csv'`,
		// Batches.
		`SELECT 1; COPY (SELECT 1) TO '/tmp/out.csv'`,
		`COPY t TO STDOUT; COPY t TO '/tmp/out.csv'`,
		// A COPY the policy cannot parse.
		`COPY`,
		`COPY t`,
		`COPY (SELECT 1`,
		// EXPORT DATABASE.
		`EXPORT DATABASE '/tmp/export'`,
		`EXPORT DATABASE 'export_dir'`,
		`EXPORT DATABASE db TO '/tmp/export'`,
		`EXPORT DATABASE '/tmp/export' (FORMAT parquet)`,
		`EXPORT DATABASE export_dir`,
		`EXPLAIN EXPORT DATABASE '/tmp/export'`,
		`SELECT 1; EXPORT DATABASE '/tmp/export'`,
	} {
		err := CheckBlockedFunctions(query)
		if !errors.Is(err, errClientLocalOutput) {
			t.Errorf("CheckBlockedFunctions(%q) = %v, want the local output error", query, err)
		}
	}
}

func TestClientStatementPolicyRefusesImportDatabase(t *testing.T) {
	for _, query := range []string{
		`IMPORT DATABASE '/tmp/export'`,
		`IMPORT DATABASE 's3://bucket/export'`,
		`import database 'x'`,
		`/* c */ IMPORT DATABASE 'x'`,
		`SELECT 1; IMPORT DATABASE 'x'`,
		`EXPLAIN IMPORT DATABASE 'x'`,
	} {
		err := CheckBlockedFunctions(query)
		if !errors.Is(err, errClientImportDatabase) {
			t.Errorf("CheckBlockedFunctions(%q) = %v, want the IMPORT DATABASE error", query, err)
		}
	}
	for _, query := range []string{
		`PRAGMA import_database('/tmp/export')`,
		`PRAGMA import_database = '/tmp/export'`,
		`SELECT 1; PRAGMA IMPORT_DATABASE('x')`,
		`CALL import_database('x')`,
		`SELECT * FROM import_database('x')`,
	} {
		var blocked *BlockedFunctionError
		if err := CheckBlockedFunctions(query); !errors.As(err, &blocked) || blocked.Function != "import_database" {
			t.Errorf("CheckBlockedFunctions(%q) = %v, want import_database blocked", query, err)
		}
	}
}

func TestClientStatementPolicyAllowsRemoteAndStreamedOutput(t *testing.T) {
	queries := []string{
		`COPY (SELECT 1) TO STDOUT`,
		`COPY t TO STDOUT (FORMAT csv, HEADER)`,
		`COPY t (a, b) TO STDOUT`,
		`COPY binary TO STDOUT`,
		`COPY t FROM STDIN`,
		`COPY t FROM STDIN (FORMAT binary)`,
		// Reads are governed by the engine's file allowlist, not this policy.
		`COPY t FROM '/data/in.csv'`,
		`COPY t FROM 's3://bucket/in.csv' (FORMAT csv)`,
		`COPY FROM DATABASE a TO b`,
		`EXPLAIN COPY (SELECT 1) TO STDOUT`,
		// Statement text inside literals and comments is not a statement.
		`SELECT 'COPY (SELECT 1) TO ''/tmp/out.csv''' AS s`,
		`SELECT 1 -- COPY t TO '/tmp/out.csv'`,
		`SELECT 1 /* EXPORT DATABASE '/tmp/export' */`,
		`SELECT $$IMPORT DATABASE 'x'$$`,
		`SELECT 1 AS import, 2 AS copy, 3 AS export`,
		`CREATE TABLE export (copy INTEGER)`,
	}
	for _, prefix := range runtimeAllowedCloudPrefixes {
		queries = append(queries,
			`COPY (SELECT 1) TO '`+prefix+`bucket/out.parquet' (FORMAT parquet)`,
			`COPY t TO '`+prefix+`bucket/out.csv'`,
			`EXPLAIN ANALYZE COPY t TO '`+prefix+`bucket/out.csv'`,
			`EXPORT DATABASE '`+prefix+`bucket/export'`,
			`EXPORT DATABASE db TO '`+prefix+`bucket/export' (FORMAT parquet)`,
		)
	}
	for _, query := range queries {
		if err := CheckBlockedFunctions(query); err != nil {
			t.Errorf("CheckBlockedFunctions(%q) = %v, want nil", query, err)
		}
	}
}

func TestClientLocalOutputErrorIsPermissionDenied(t *testing.T) {
	msg := errClientLocalOutput.Error()
	if !strings.HasPrefix(msg, "permission denied: ") || !strings.Contains(msg, "s3://") {
		t.Fatalf("errClientLocalOutput = %q", msg)
	}
}

// The policy reads statement starts. DuckDB accepts COPY only as a statement
// (or under EXPLAIN / PREPARE, which the policy unwraps), not as a CTE body.
// If the engine ever runs one, this test fails and the policy must look
// inside CTE bodies too.
func TestEngineRefusesCopyInsideCTE(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("CREATE TABLE t (a INTEGER)"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for i, tmpl := range []string{
		"WITH x AS (COPY (SELECT 1) TO '%P') SELECT 1",
		"WITH x AS MATERIALIZED (COPY (SELECT 1) TO '%P') SELECT * FROM x",
		"EXPLAIN ANALYZE WITH x AS (COPY (SELECT 1) TO '%P') SELECT 1",
		"INSERT INTO t WITH x AS (COPY (SELECT 1) TO '%P') SELECT 1",
		"SELECT * FROM (WITH x AS (COPY (SELECT 1) TO '%P') SELECT 1)",
		"WITH x AS (EXPORT DATABASE '%P') SELECT 1",
	} {
		target := filepath.Join(dir, fmt.Sprintf("out%d", i))
		query := strings.ReplaceAll(tmpl, "%P", target)
		if _, err := db.Exec(query); err == nil {
			t.Errorf("engine ran %q", query)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Errorf("engine wrote %s for %q", target, query)
		}
	}
}

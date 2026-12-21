package integration

import (
	"strings"
	"testing"
)

// TestExtensionLockdownOverPGWire checks the extension lockdown the way a
// client sees it, through the real pgwire path (transpiler plus native DuckDB
// passthrough): both extension trust gates read false, and an attempt to turn
// either back on reaches DuckDB and is refused with its own message. The
// mw-dev harness step `extension_lockdown` relies on the same routing.
func TestExtensionLockdownOverPGWire(t *testing.T) {
	db := testHarness.DuckgresDB
	for _, setting := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		t.Run(setting, func(t *testing.T) {
			var value string
			if err := db.QueryRow("SELECT value FROM duckdb_settings() WHERE name = '" + setting + "'").Scan(&value); err != nil {
				t.Fatalf("read %s: %v", setting, err)
			}
			if value != "false" {
				t.Fatalf("%s = %q over pgwire, want false", setting, value)
			}

			_, err := db.Exec("SET GLOBAL " + setting + " = true")
			if err == nil {
				t.Fatalf("SET GLOBAL %s = true succeeded; the lockdown must be one-way", setting)
			}
			// With lock_configuration = true active, DuckDB rejects any SET
			// with "the configuration has been locked" before the per-setting
			// one-way check runs. Accept either DuckDB refusal.
			if !strings.Contains(err.Error(), "Cannot change "+setting+" setting while database is running") &&
				!strings.Contains(err.Error(), "the configuration has been locked") {
				t.Fatalf("SET GLOBAL %s = true failed for an unexpected reason: %v", setting, err)
			}
		})
	}

	// duckgres runs a plain INSTALL as LOAD, so the `INSTALL x; LOAD x` setup
	// clients send keeps working for an extension that is already loaded.
	t.Run("install_of_loaded_extension", func(t *testing.T) {
		for _, stmt := range []string{"INSTALL json", "INSTALL json; LOAD json"} {
			if _, err := db.Exec(stmt); err != nil {
				t.Fatalf("%q over pgwire: %v", stmt, err)
			}
		}
		prepared, err := db.Prepare("INSTALL json")
		if err != nil {
			t.Fatalf("prepare INSTALL json: %v", err)
		}
		defer func() { _ = prepared.Close() }()
		if _, err := prepared.Exec(); err != nil {
			t.Fatalf("INSTALL json over the extended protocol: %v", err)
		}
	})
	t.Run("install_of_unloaded_extension", func(t *testing.T) {
		_, err := db.Exec("INSTALL spatial")
		if err == nil {
			t.Fatal("INSTALL spatial succeeded; an extension that is not loaded must stay unloadable")
		}
		if !strings.Contains(err.Error(), "Loading external extensions is disabled") {
			t.Fatalf("INSTALL spatial failed for an unexpected reason: %v", err)
		}
	})
}

// TestRuntimeLockdownAndBlockedFunctionsOverPGWire verifies the runtime DuckDB
// lockdown (lock_configuration, enable_external_access, disabled_filesystems)
// and global SQL function block (postgres_scan*, postgres_query,
// postgres_execute, read_blob, read_text, query) through the real pgwire path.
func TestRuntimeLockdownAndBlockedFunctionsOverPGWire(t *testing.T) {
	db := testHarness.DuckgresDB

	for _, want := range []struct {
		setting string
		value   string
	}{
		{"lock_configuration", "true"},
		{"enable_external_access", "false"},
	} {
		var got string
		if err := db.QueryRow("SELECT value FROM duckdb_settings() WHERE name = '" + want.setting + "'").Scan(&got); err != nil {
			t.Fatalf("read %s: %v", want.setting, err)
		}
		if got != want.value {
			t.Fatalf("%s = %q over pgwire, want %q", want.setting, got, want.value)
		}
	}

	// Configuration mutations must be rejected by lock_configuration.
	for _, stmt := range []string{
		"SET GLOBAL disabled_filesystems = ''",
		"SET GLOBAL enable_external_access = true",
		"SET GLOBAL lock_configuration = false",
		"SET GLOBAL allow_unredacted_secrets = true",
		"SET s3_endpoint = '169.254.169.254'",
	} {
		_, err := db.Exec(stmt)
		if err == nil {
			t.Fatalf("%q succeeded over pgwire; configuration must be locked", stmt)
		}
		if !strings.Contains(err.Error(), "the configuration has been locked") {
			t.Fatalf("%q failed for unexpected reason: %v", stmt, err)
		}
	}

	// Session tuning that real clients and the control plane rely on stays
	// writable (runtimeAllowedConfigs).
	for _, stmt := range []string{
		"SET preserve_insertion_order TO FALSE",
		"SET partitioned_write_flush_threshold TO 65536",
		"SET threads = 2",
		"SET memory_limit = '1GB'",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%q failed over pgwire; allowlisted session settings must stay writable: %v", stmt, err)
		}
	}

	// A table whose name shares the blocked postgres_ prefix is not a call.
	for _, stmt := range []string{
		"CREATE TABLE postgres_lockdown_events (id INT, label VARCHAR)",
		"INSERT INTO postgres_lockdown_events (id, label) VALUES (1, 'one')",
		"DROP TABLE postgres_lockdown_events",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%q failed over pgwire; relation names must not trip the function gate: %v", stmt, err)
		}
	}

	// Local filesystem and HTTP IMDS probes must be refused.
	for _, stmt := range []string{
		"SELECT * FROM read_csv_auto('/etc/hostname')",
		"SELECT * FROM glob('/etc/*')",
		"SELECT * FROM read_csv_auto('http://169.254.169.254/latest/meta-data/')",
	} {
		_, err := db.Exec(stmt)
		if err == nil {
			t.Fatalf("%q succeeded over pgwire; external/local filesystem access must be blocked", stmt)
		}
		if !strings.Contains(err.Error(), "Permission Error") {
			t.Fatalf("%q failed for unexpected reason (want Permission Error): %v", stmt, err)
		}
	}

	// Client statements that write local files, or run the SQL files of a
	// database directory, are refused before execution (SQLSTATE 42501).
	for _, stmt := range []string{
		"COPY (SELECT 1) TO '/tmp/duckgres_pgwire_local_output.csv' (FORMAT CSV, HEADER false)",
		"COPY (SELECT 1) TO duckgres_pgwire_local_output",
		"EXPLAIN ANALYZE COPY (SELECT 1) TO '/tmp/duckgres_pgwire_local_output.csv'",
		"EXPORT DATABASE '/tmp/duckgres_pgwire_export'",
		"IMPORT DATABASE '/tmp/duckgres_pgwire_export'",
		"PRAGMA import_database('/tmp/duckgres_pgwire_export')",
	} {
		_, err := db.Exec(stmt)
		if err == nil {
			t.Fatalf("%q succeeded over pgwire; local output and IMPORT DATABASE must be refused", stmt)
		}
		if !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("%q failed for unexpected reason (want permission denied): %v", stmt, err)
		}
	}

	// Globally blocked functions must be refused before execution (SQLSTATE 42501).
	for _, stmt := range []string{
		"SELECT * FROM read_text('/proc/self/environ')",
		"SELECT * FROM read_blob('/etc/hostname')",
		"SELECT * FROM read_blob('http://169.254.169.254/latest/meta-data/')",
		"SELECT * FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"SELECT * FROM postgres_scan_pushdown('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"SELECT * FROM postgres_query('host=shard-001-pooler', 'SELECT 1')",
		"CALL postgres_execute('host=shard-001-pooler', 'SELECT 1')",
		"SELECT * FROM main.postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"WITH x AS (SELECT * FROM system.main.ReAd_BlOb('/etc/hostname')) SELECT * FROM x",
		"FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"SELECT * FROM query('SELECT 1')",
		"SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT 1'))",
	} {
		_, err := db.Exec(stmt)
		if err == nil {
			t.Fatalf("%q succeeded over pgwire; blocked function must be rejected", stmt)
		}
		if !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("%q failed for unexpected reason (want permission denied): %v", stmt, err)
		}
	}
}

package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
)

func openRuntimeLockedDB(t *testing.T, cfg Config) *sql.DB {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	db, err := CreateDBConnection(cfg, make(chan struct{}, 1), "root", time.Now(), "test")
	if err != nil {
		t.Fatalf("CreateDBConnection: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func duckdbBoolSetting(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var v string
	if err := db.QueryRow("SELECT value FROM duckdb_settings() WHERE name = '" + name + "'").Scan(&v); err != nil {
		t.Fatalf("read duckdb_settings() %s: %v", name, err)
	}
	return v == "true"
}

func TestCreateDBConnectionRuntimeLockdown(t *testing.T) {
	db := openRuntimeLockedDB(t, Config{})

	// Verify core lockdown settings are active.
	if !duckdbBoolSetting(t, db, "lock_configuration") {
		t.Fatal("lock_configuration = false after CreateDBConnection, want true")
	}
	if duckdbBoolSetting(t, db, "enable_external_access") {
		t.Fatal("enable_external_access = true after CreateDBConnection, want false")
	}

	// Verify client SET mutations of DuckDB settings are rejected.
	for _, stmt := range []string{
		"SET disabled_filesystems = ''",
		"SET GLOBAL disabled_filesystems = ''",
		"RESET disabled_filesystems",
		"SET enable_external_access = true",
		"SET GLOBAL enable_external_access = true",
		"RESET enable_external_access",
		"SET lock_configuration = false",
		"SET GLOBAL lock_configuration = false",
		"SET allow_unsigned_extensions = true",
		"SET GLOBAL allow_unsigned_extensions = true",
		"SET allow_community_extensions = true",
		"SET GLOBAL allow_community_extensions = true",
		"SET allow_unredacted_secrets = true",
		"SET custom_extension_repository = 'http://evil.example/'",
		"SET s3_endpoint = '169.254.169.254'",
		"SET allowed_directories = ['/']",
		"SET allowed_paths = ['/etc/passwd']",
		"SET allowed_configs = ['memory_limit']",
		"SET http_proxy = 'http://evil.example:8080'",
		"SET secret_directory = '/tmp'",
		"SET temp_directory = '/tmp'",
		"SET extension_directory = '/tmp'",
	} {
		if _, err := db.Exec(stmt); err == nil {
			t.Errorf("%q succeeded after runtime lockdown; want rejection", stmt)
		} else if !strings.Contains(err.Error(), "the configuration has been locked") {
			t.Errorf("%q failed with unexpected error (want locked configuration): %v", stmt, err)
		}
	}

	// Verify local filesystem reads/writes are blocked.
	tmpOut := filepath.Join(t.TempDir(), "exfil.csv")
	tmpDB := filepath.Join(t.TempDir(), "evil.duckdb")
	for _, stmt := range []string{
		"SELECT * FROM read_text('/etc/hostname')",
		"SELECT * FROM read_blob('/etc/hostname')",
		"SELECT * FROM read_csv_auto('/etc/hostname')",
		"SELECT * FROM glob('/etc/*')",
		"SELECT * FROM glob('/var/run/secrets/**')",
		"SELECT * FROM glob('/data/secrets/*')",
		fmt.Sprintf("COPY (SELECT 1) TO '%s' (FORMAT CSV, HEADER false)", tmpOut),
		fmt.Sprintf("ATTACH '%s' AS evil_local", tmpDB),
	} {
		if _, err := db.Exec(stmt); err == nil {
			t.Errorf("%q succeeded after runtime lockdown; want Permission Error", stmt)
		} else if !strings.Contains(err.Error(), "Permission Error") {
			t.Errorf("%q failed with unexpected error (want Permission Error): %v", stmt, err)
		}
	}

	// Verify HTTP/HTTPS SSRF (including IMDS) is blocked.
	for _, stmt := range []string{
		"SELECT * FROM read_blob('http://169.254.169.254/latest/meta-data/')",
		"SELECT * FROM read_csv_auto('http://169.254.169.254/latest/meta-data/')",
		"SELECT * FROM read_parquet('https://example.com/data.parquet')",
	} {
		if _, err := db.Exec(stmt); err == nil {
			t.Errorf("%q succeeded after runtime lockdown; want Permission Error", stmt)
		} else if !strings.Contains(err.Error(), "Permission Error") {
			t.Errorf("%q failed with unexpected error (want Permission Error): %v", stmt, err)
		}
	}

	// Verify legitimate DuckDB operations keep working.
	for _, stmt := range []string{
		"SELECT 1",
		"USE memory",
		"SET search_path = 'main,memory.main'",
		"SET VARIABLE test_var = 'ok'",
		"SET preserve_insertion_order TO FALSE",
		"SET partitioned_write_flush_threshold TO 65536",
		"CREATE TABLE t_ok (id INT, name VARCHAR)",
		"BEGIN",
		"INSERT INTO t_ok VALUES (1, 'hello')",
		"COMMIT",
		"SELECT count(*) FROM information_schema.tables",
		"ATTACH ':memory:' AS mem_extra",
		"DETACH mem_extra",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Errorf("legitimate statement %q failed after runtime lockdown: %v", stmt, err)
		}
	}
}

func TestCreatePassthroughDBConnectionRuntimeLockdown(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	db, err := CreatePassthroughDBConnection(cfg, make(chan struct{}, 1), "passthrough", time.Now(), "test")
	if err != nil {
		t.Fatalf("CreatePassthroughDBConnection: %v", err)
	}
	defer func() { _ = db.Close() }()

	if !duckdbBoolSetting(t, db, "lock_configuration") {
		t.Fatal("lock_configuration = false on passthrough DB, want true")
	}
	if duckdbBoolSetting(t, db, "enable_external_access") {
		t.Fatal("enable_external_access = true on passthrough DB, want false")
	}
	if _, err := db.Exec("SELECT * FROM read_text('/etc/hostname')"); err == nil {
		t.Fatal("read_text('/etc/hostname') succeeded on passthrough DB")
	}
	if _, err := db.Exec("SET enable_external_access = true"); err == nil {
		t.Fatal("SET enable_external_access = true succeeded on passthrough DB")
	}
}

// The worker applies per-session memory_limit/threads after the lockdown and
// the control-plane rebalancer keeps re-setting them. A lock that swallowed
// those SETs would pin every session to the warmup defaults with only a
// warning in the log, so assert the values actually change.
func TestRuntimeLockdownKeepsSessionResourceLimitsWritable(t *testing.T) {
	db := openRuntimeLockedDB(t, Config{})
	db.SetMaxOpenConns(1)

	for _, stmt := range []string{"SET memory_limit = '512MiB'", "SET threads = 3"} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%q failed after runtime lockdown: %v", stmt, err)
		}
	}
	setting := func(name string) string {
		t.Helper()
		var v string
		if err := db.QueryRow("SELECT value FROM duckdb_settings() WHERE name = '" + name + "'").Scan(&v); err != nil {
			t.Fatalf("read duckdb_settings() %s: %v", name, err)
		}
		return v
	}
	if threads := setting("threads"); threads != "3" {
		t.Errorf("threads = %q after SET threads = 3, want 3", threads)
	}
	if memory := setting("memory_limit"); !strings.Contains(memory, "512") {
		t.Errorf("memory_limit = %q after SET memory_limit = '512MiB', want 512 MiB", memory)
	}
}

func TestRuntimeLockdownAllowsLegitimateInternals(t *testing.T) {
	t.Run("copy_spool_dir_works_while_tmp_is_blocked", func(t *testing.T) {
		cfg := Config{DataDir: t.TempDir()}
		db := openRuntimeLockedDB(t, cfg)

		spoolDir, err := EnsureCopySpoolDir(cfg)
		if err != nil {
			t.Fatalf("EnsureCopySpoolDir: %v", err)
		}
		csvPath := filepath.Join(spoolDir, "in.csv")
		if err := os.WriteFile(csvPath, []byte("1,alpha\n2,beta\n"), 0o600); err != nil {
			t.Fatalf("write spool csv: %v", err)
		}
		if _, err := db.Exec("CREATE TABLE copy_target (id INT, val VARCHAR)"); err != nil {
			t.Fatalf("create table: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf("COPY copy_target FROM '%s' (FORMAT CSV, AUTO_DETECT FALSE, DELIMITER ',')", csvPath)); err != nil {
			t.Fatalf("COPY FROM copy_spool failed: %v", err)
		}
		var count int
		if err := db.QueryRow("SELECT count(*) FROM copy_target").Scan(&count); err != nil {
			t.Fatalf("count rows: %v", err)
		}
		if count != 2 {
			t.Fatalf("row count = %d, want 2", count)
		}

		// A file outside copy_spool (e.g. /tmp) must still be refused.
		outsidePath := filepath.Join(t.TempDir(), "outside.csv")
		if err := os.WriteFile(outsidePath, []byte("3,gamma\n"), 0o600); err != nil {
			t.Fatalf("write outside csv: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf("COPY copy_target FROM '%s' (FORMAT CSV)", outsidePath)); err == nil {
			t.Fatal("COPY FROM outside copy_spool succeeded; want Permission Error")
		}
	})

	t.Run("temp_directory_spill_works_without_crash", func(t *testing.T) {
		cfg := Config{
			DataDir:     t.TempDir(),
			Threads:     1,
			MemoryLimit: "64MB",
		}
		db := openRuntimeLockedDB(t, cfg)
		var count int
		if err := db.QueryRow("SELECT count(*) FROM (SELECT i, md5(i::VARCHAR) || md5((i+1)::VARCHAR) AS h FROM range(1000000) t(i) ORDER BY h)").Scan(&count); err != nil {
			t.Fatalf("out-of-core spill failed under runtime lockdown: %v", err)
		}
		if count != 1000000 {
			t.Fatalf("spill count = %d, want 1000000", count)
		}
	})

	t.Run("file_persistence_commits_work", func(t *testing.T) {
		cfg := Config{
			DataDir:         t.TempDir(),
			FilePersistence: true,
		}
		db := openRuntimeLockedDB(t, cfg)
		if _, err := db.Exec("CREATE TABLE persisted (x INT); INSERT INTO persisted VALUES (42); CHECKPOINT;"); err != nil {
			t.Fatalf("file-persisted commit failed under runtime lockdown: %v", err)
		}
	})

	t.Run("profiling_reapply_on_fresh_session_conn_works", func(t *testing.T) {
		cfg := Config{DataDir: t.TempDir()}
		db := openRuntimeLockedDB(t, cfg)
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = conn.Close() }()

		for _, stmt := range ProfilingSetupSQL(ProfilingOutputPath) {
			if _, err := conn.ExecContext(context.Background(), stmt); err != nil {
				t.Fatalf("re-apply profiling stmt %q failed after lock_configuration: %v", stmt, err)
			}
		}
		if _, err := conn.ExecContext(context.Background(), "SELECT 1"); err != nil {
			t.Fatalf("SELECT 1 with profiling failed: %v", err)
		}

		// Even though profiling_output is in allowed_configs so workers can
		// re-apply ProfilingOutputPath, enable_external_access = false stops a
		// client from pointing profiling_output at an arbitrary file path.
		evilPath := filepath.Join(t.TempDir(), "evil-profile.json")
		if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("SET profiling_output = '%s'", evilPath)); err == nil {
			if _, qErr := conn.ExecContext(context.Background(), "SELECT 1"); qErr == nil {
				t.Fatal("writing profiling_output to arbitrary path succeeded")
			}
			if _, statErr := os.Stat(evilPath); statErr == nil {
				t.Fatal("evil profiling output file was created outside allowed_paths")
			}
		}
	})

	t.Run("httpfs_disabled_but_s3_prefix_allowed", func(t *testing.T) {
		cfg := Config{DataDir: t.TempDir()}
		db, err := openBaseDB(cfg, "root")
		if err != nil {
			t.Fatalf("openBaseDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		if _, err := db.Exec("LOAD httpfs"); err != nil {
			t.Skipf("httpfs not installed locally: %v", err)
		}
		if _, err := db.Exec("CREATE SECRET s1 (TYPE S3, KEY_ID 'a', SECRET 'b', REGION 'us-east-1', ENDPOINT '127.0.0.1:1', USE_SSL false, URL_STYLE 'path')"); err != nil {
			t.Fatalf("CREATE SECRET: %v", err)
		}
		if err := applyRuntimeLockdown(db, cfg); err != nil {
			t.Fatalf("applyRuntimeLockdown: %v", err)
		}
		// HTTPFileSystem must be blocked with a Permission Error.
		if _, err := db.Exec("SELECT * FROM read_blob('http://169.254.169.254/latest/meta-data/')"); err == nil || !strings.Contains(err.Error(), "Permission Error") {
			t.Fatalf("read_blob(http://) err = %v, want Permission Error", err)
		}
		// S3FileSystem must NOT be blocked by Permission Error (it should attempt the S3 request and fail with IO Error against 127.0.0.1:1).
		_, err = db.Exec("SELECT * FROM read_parquet('s3://test-bucket/a.parquet')")
		if err == nil {
			t.Fatal("expected IO Error against unreachable 127.0.0.1:1")
		}
		if strings.Contains(err.Error(), "Permission Error") {
			t.Fatalf("S3 read was blocked by Permission Error: %v", err)
		}
	})

	t.Run("postgres_attach_blocked_even_with_extension_loaded", func(t *testing.T) {
		cfg := Config{DataDir: t.TempDir()}
		db, err := openBaseDB(cfg, "root")
		if err != nil {
			t.Fatalf("openBaseDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		if _, err := db.Exec("LOAD postgres_scanner"); err != nil {
			t.Skipf("postgres_scanner not installed locally: %v", err)
		}
		if err := applyRuntimeLockdown(db, cfg); err != nil {
			t.Fatalf("applyRuntimeLockdown: %v", err)
		}
		_, err = db.Exec("ATTACH 'host=127.0.0.1 port=1 dbname=x' AS pgtest (TYPE POSTGRES)")
		if err == nil || !strings.Contains(err.Error(), "Permission Error") {
			t.Fatalf("ATTACH TYPE POSTGRES err = %v, want Permission Error", err)
		}
	})

	t.Run("pg_extension_answers_after_lockdown", func(t *testing.T) {
		db := openRuntimeLockedDB(t, Config{})
		var n int
		if err := db.QueryRow("SELECT count(*) FROM pg_extension").Scan(&n); err != nil {
			t.Fatalf("pg_extension after lockdown: %v", err)
		}
		if n == 0 {
			t.Fatal("pg_extension is empty; want the installed extensions snapshotted before the lockdown")
		}
		if _, err := db.Exec("SELECT count(*) FROM duckdb_extensions()"); err == nil || !strings.Contains(err.Error(), "Permission Error") {
			t.Fatalf("duckdb_extensions() after lockdown err = %v, want Permission Error (else pg_extension need not be a snapshot)", err)
		}
	})
}

func TestRuntimeLockdownDeferUntilActivate(t *testing.T) {
	cfg := Config{
		DataDir:                    t.TempDir(),
		DeferLockdownUntilActivate: true,
	}
	db := openRuntimeLockedDB(t, cfg)

	// During shared-warm warmup, configuration stays unlocked so
	// ActivateDBConnection can apply post-attach DuckLake settings.
	if duckdbBoolSetting(t, db, "lock_configuration") {
		t.Fatal("lock_configuration = true during deferred warmup, want false")
	}
	if !duckdbBoolSetting(t, db, "enable_external_access") {
		t.Fatal("enable_external_access = false during deferred warmup, want true")
	}

	// Once applyRuntimeLockdown runs (as at the end of ActivateDBConnection),
	// the instance is locked.
	if err := applyRuntimeLockdown(db, cfg); err != nil {
		t.Fatalf("applyRuntimeLockdown: %v", err)
	}
	if !duckdbBoolSetting(t, db, "lock_configuration") {
		t.Fatal("lock_configuration = false after applyRuntimeLockdown, want true")
	}
	if duckdbBoolSetting(t, db, "enable_external_access") {
		t.Fatal("enable_external_access = true after applyRuntimeLockdown, want false")
	}
}

func TestApplyRuntimeLockdownFailsClosed(t *testing.T) {
	cfg := Config{DataDir: t.TempDir()}
	for _, setting := range []string{
		"allowed_directories",
		"allowed_paths",
		"disabled_filesystems",
		"allowed_configs",
		"enable_external_access",
		"lock_configuration",
	} {
		t.Run(setting, func(t *testing.T) {
			ex := &recordingExecer{failOn: func(q string) error {
				if strings.Contains(q, setting) {
					return errors.New("boom")
				}
				return nil
			}}
			if err := applyRuntimeLockdown(ex, cfg); err == nil {
				t.Fatalf("applyRuntimeLockdown returned nil after failing on %s", setting)
			}
		})
	}
}

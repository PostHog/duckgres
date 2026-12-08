package server

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

// openLockdownTestDB opens DuckDB with the same DSN option production uses
// (allow_unsigned_extensions=true, needed to load the bundled fork extensions)
// and runs ConfigureMainDB with an isolated data dir.
func openLockdownTestDB(t *testing.T, cfg Config) *sql.DB {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	dsn, err := DuckDBDSN(cfg, "lockdown")
	if err != nil {
		t.Fatalf("DuckDBDSN: %v", err)
	}
	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := ConfigureMainDB(db, cfg, "lockdown"); err != nil {
		t.Fatalf("ConfigureMainDB: %v", err)
	}
	return db
}

func boolSetting(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var v bool
	if err := db.QueryRow("SELECT current_setting('" + name + "')::BOOLEAN").Scan(&v); err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return v
}

// After ConfigureMainDB, a client must not be able to load community or
// unsigned extensions, and must not be able to switch either gate back on.
func TestConfigureMainDBLocksDownExtensionLoading(t *testing.T) {
	db := openLockdownTestDB(t, Config{})

	for _, name := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		if boolSetting(t, db, name) {
			t.Fatalf("%s = true after ConfigureMainDB, want false", name)
		}
	}

	for _, stmt := range []string{
		"SET allow_unsigned_extensions = true",
		"SET GLOBAL allow_unsigned_extensions = true",
		"SET allow_community_extensions = true",
		"SET GLOBAL allow_community_extensions = true",
		// RESET restores the default, which is true for community extensions.
		"RESET allow_community_extensions",
		"RESET GLOBAL allow_community_extensions",
	} {
		if _, err := db.Exec(stmt); err == nil {
			t.Errorf("%q succeeded after lockdown; want it rejected", stmt)
		}
	}
	// RESET of the unsigned gate is allowed (its default is false) and must
	// leave it closed.
	if _, err := db.Exec("RESET allow_unsigned_extensions"); err != nil {
		t.Fatalf("RESET allow_unsigned_extensions: %v", err)
	}
	for _, name := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		if boolSetting(t, db, name) {
			t.Fatalf("%s re-enabled by a client statement", name)
		}
	}
}

// unsignedExtensionBinary returns a file DuckDB accepts as a well-formed
// extension for this engine (valid 512-byte metadata footer: magic, platform,
// version, CPP ABI) whose signature block is junk — i.e. exactly what an
// unsigned or community-signed binary looks like once community keys are not
// trusted. DuckDB only ever reads the footer at INSTALL time.
func unsignedExtensionBinary(duckdbVersion, platform string) []byte {
	const fieldSize = 32
	field := func(s string) []byte {
		b := make([]byte, fieldSize)
		copy(b, s)
		return b
	}
	// The metadata half of the footer holds 8 fields, read in reverse order:
	// [7] magic, [6] platform, [5] DuckDB version, [4] extension version,
	// [3] ABI type; [0..2] are unused.
	var metadata []byte
	for _, f := range []string{"", "", "", "CPP", "v0.0.1", duckdbVersion, platform, "4"} {
		metadata = append(metadata, field(f)...)
	}
	body := bytes.Repeat([]byte{0x5a}, 4096)
	signature := bytes.Repeat([]byte{0x00}, 256)
	return append(append(body, metadata...), signature...)
}

// engineVersionAndPlatform returns the DuckDB version directory name and
// platform string the engine uses to resolve extensions.
func engineVersionAndPlatform(t *testing.T) (string, string) {
	t.Helper()
	probe, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open probe: %v", err)
	}
	defer func() { _ = probe.Close() }()
	var version, platform string
	if err := probe.QueryRow("SELECT library_version, platform FROM pragma_version(), pragma_platform()").Scan(&version, &platform); err != nil {
		t.Fatalf("read version/platform: %v", err)
	}
	return version, platform
}

// End to end without network: an INSTALL of an unsigned binary from a
// repository (what `INSTALL x FROM community` or a custom repository does)
// succeeds on an unlocked instance and is refused once locked down.
//
// The community gate cannot be exercised the same way offline: that needs a
// binary carrying a real community signature. It is covered by the setting
// assertions in TestConfigureMainDBLocksDownExtensionLoading, since DuckDB
// only trusts community keys while allow_community_extensions is true.
func TestConfigureMainDBRejectsInstallOfUnsignedExtension(t *testing.T) {
	version, platform := engineVersionAndPlatform(t)
	repo := t.TempDir()
	extDir := filepath.Join(repo, version, platform)
	if err := os.MkdirAll(extDir, 0o755); err != nil {
		t.Fatalf("mkdir repo: %v", err)
	}
	if err := os.WriteFile(filepath.Join(extDir, "untrusted_probe.duckdb_extension"), unsignedExtensionBinary(version, platform), 0o644); err != nil {
		t.Fatalf("write fake extension: %v", err)
	}
	install := "INSTALL untrusted_probe FROM '" + repo + "'"

	unlocked := openLockdownTestDB(t, Config{DisableExtensionLockdown: true})
	if _, err := unlocked.Exec(install); err != nil {
		t.Fatalf("control: INSTALL on unlocked instance failed (test premise broken): %v", err)
	}

	locked := openLockdownTestDB(t, Config{})
	_, err := locked.Exec(install)
	if err == nil {
		t.Fatal("INSTALL of unsigned extension succeeded after lockdown")
	}
	if !strings.Contains(err.Error(), "signature") {
		t.Fatalf("INSTALL failed for an unexpected reason: %v", err)
	}
}

// A full-path LOAD of an unsigned binary is refused at the signature check.
// There is deliberately no unlocked control here: on an unlocked instance
// DuckDB would hand the junk file to dlopen.
func TestConfigureMainDBRejectsLoadOfUnsignedExtension(t *testing.T) {
	version, platform := engineVersionAndPlatform(t)
	path := filepath.Join(t.TempDir(), "untrusted_probe.duckdb_extension")
	if err := os.WriteFile(path, unsignedExtensionBinary(version, platform), 0o644); err != nil {
		t.Fatalf("write fake extension: %v", err)
	}

	locked := openLockdownTestDB(t, Config{})
	_, err := locked.Exec("LOAD '" + path + "'")
	if err == nil {
		t.Fatal("LOAD of unsigned extension succeeded after lockdown")
	}
	if !strings.Contains(err.Error(), "signature") {
		t.Fatalf("LOAD failed for an unexpected reason: %v", err)
	}
}

func TestConfigureMainDBLocksDownFilePersistedDatabase(t *testing.T) {
	db := openLockdownTestDB(t, Config{FilePersistence: true})
	for _, name := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		if boolSetting(t, db, name) {
			t.Fatalf("%s = true on a file-persisted database, want false", name)
		}
	}
}

func TestConfigureMainDBExtensionLockdownCanBeDisabled(t *testing.T) {
	db := openLockdownTestDB(t, Config{DisableExtensionLockdown: true})
	for _, name := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		if !boolSetting(t, db, name) {
			t.Fatalf("%s = false with DisableExtensionLockdown, want unchanged (true)", name)
		}
	}
}

type recordingExecer struct {
	stmts  []string
	failOn func(string) error
}

func (r *recordingExecer) Exec(query string, _ ...any) (sql.Result, error) {
	r.stmts = append(r.stmts, query)
	if r.failOn != nil {
		if err := r.failOn(query); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func withBundledExtensions(t *testing.T, files ...string) {
	t.Helper()
	root := t.TempDir()
	for _, rel := range files {
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	prev := bundledDuckDBExtensionsDir
	bundledDuckDBExtensionsDir = root
	t.Cleanup(func() { bundledDuckDBExtensionsDir = prev })
}

func TestBundledExtensions(t *testing.T) {
	withBundledExtensions(t,
		"v1.5.5/linux_arm64/postgres_scanner.duckdb_extension",
		"v1.5.5/linux_arm64/httpfs.duckdb_extension",
		"v1.5.5/linux_arm64/httpfs.duckdb_extension.info",
		"v1.5.5/linux_amd64/httpfs.duckdb_extension",
		"v1.5.5/linux_arm64/Bad-Name.duckdb_extension",
	)
	want := []bundledExtension{
		{name: "httpfs", versionDir: "v1.5.5", platform: "linux_amd64"},
		{name: "httpfs", versionDir: "v1.5.5", platform: "linux_arm64"},
		{name: "postgres_scanner", versionDir: "v1.5.5", platform: "linux_arm64"},
	}
	if got := bundledExtensions(); !reflect.DeepEqual(got, want) {
		t.Fatalf("bundledExtensions() = %+v, want %+v", got, want)
	}
}

// Only bundled extensions built for this engine (one of its version
// directories, its platform) are preloaded. A name bundled only for another
// version or platform is reported, not loaded: LOAD would otherwise try a
// network autoinstall.
func TestPlanBundledPreload(t *testing.T) {
	bundled := []bundledExtension{
		{name: "httpfs", versionDir: "v1.5.5", platform: "linux_amd64"},
		{name: "httpfs", versionDir: "v1.5.5", platform: "linux_arm64"},
		{name: "postgres_scanner", versionDir: "v1.5.5", platform: "linux_arm64"},
		{name: "ducklake", versionDir: "697fa6fb44", platform: "linux_arm64"}, // dev build: source-id dir
		{name: "stale", versionDir: "v1.5.4", platform: "linux_arm64"},
		{name: "other_arch", versionDir: "v1.5.5", platform: "linux_amd64"},
	}
	toLoad, missing := planBundledPreload(bundled, []string{"v1.5.5", "697fa6fb44"}, "linux_arm64")
	if want := []string{"ducklake", "httpfs", "postgres_scanner"}; !reflect.DeepEqual(toLoad, want) {
		t.Fatalf("toLoad = %q, want %q", toLoad, want)
	}
	if want := []string{"other_arch", "stale"}; !reflect.DeepEqual(missing, want) {
		t.Fatalf("missing = %q, want %q", missing, want)
	}
}

// The bundled PostHog-fork binaries are unsigned, so they must be loaded
// before the gates close; later LOADs/autoloads of an already-loaded
// extension are no-ops in DuckDB and never re-check the signature.
func TestLockDownExtensionsLoadsBeforeRatchet(t *testing.T) {
	ex := &recordingExecer{}
	if err := lockDownExtensions(ex, []string{"httpfs", "postgres_scanner"}); err != nil {
		t.Fatalf("lockDownExtensions: %v", err)
	}
	want := []string{
		"LOAD httpfs",
		"LOAD postgres_scanner",
		"SET GLOBAL allow_unsigned_extensions = false",
		"SET GLOBAL allow_community_extensions = false",
	}
	if !reflect.DeepEqual(ex.stmts, want) {
		t.Fatalf("statements = %q, want %q", ex.stmts, want)
	}
}

// A preload failure must not keep the instance unlocked.
func TestLockDownExtensionsStillRatchetsWhenPreloadFails(t *testing.T) {
	ex := &recordingExecer{failOn: func(q string) error {
		if strings.HasPrefix(q, "LOAD ") {
			return errors.New("boom")
		}
		return nil
	}}
	if err := lockDownExtensions(ex, []string{"httpfs"}); err != nil {
		t.Fatalf("lockDownExtensions: %v", err)
	}
	if got := ex.stmts[len(ex.stmts)-1]; got != "SET GLOBAL allow_community_extensions = false" {
		t.Fatalf("last statement = %q, want the community ratchet", got)
	}
}

// Failing to close either gate must fail the DB open rather than serve clients
// from an instance that can still load untrusted native code.
func TestLockDownExtensionsFailsClosed(t *testing.T) {
	for _, setting := range []string{"allow_unsigned_extensions", "allow_community_extensions"} {
		t.Run(setting, func(t *testing.T) {
			ex := &recordingExecer{failOn: func(q string) error {
				if strings.Contains(q, setting) {
					return errors.New("boom")
				}
				return nil
			}}
			if err := lockDownExtensions(ex, nil); err == nil {
				t.Fatalf("lockDownExtensions returned nil after failing to set %s", setting)
			}
		})
	}
}

// Regression: the lockdown must not scan the shared extension directory.
// Another process mid-INSTALL holds a lock on its temp .info file there, and a
// directory scan (duckdb_extensions()) fails on it, which failed DB open for
// concurrent first connections. An unreadable .info file stands in for that
// lock here.
func TestConfigureMainDBIgnoresUnreadableFilesInExtensionDirectory(t *testing.T) {
	version, platform := engineVersionAndPlatform(t)
	// json is statically linked, so the preload LOAD is a no-op and the bundled
	// file's contents never matter.
	withBundledExtensions(t, filepath.Join(version, platform, "json.duckdb_extension"))

	dataDir := t.TempDir()
	extDir := filepath.Join(dataDir, "extensions", version, platform)
	if err := os.MkdirAll(extDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	tmp := filepath.Join(extDir, "ducklake.duckdb_extension.tmp-0000.duckdb_extension")
	if err := os.WriteFile(tmp, unsignedExtensionBinary(version, platform), 0o644); err != nil {
		t.Fatalf("write temp extension: %v", err)
	}
	if err := os.WriteFile(tmp+".info", []byte("x"), 0o000); err != nil {
		t.Fatalf("write unreadable info: %v", err)
	}
	if f, err := os.Open(tmp + ".info"); err == nil {
		_ = f.Close()
		t.Skip("running with privileges that ignore file modes; cannot make the .info unreadable")
	}

	db := openLockdownTestDB(t, Config{DataDir: dataDir})
	if boolSetting(t, db, "allow_unsigned_extensions") {
		t.Fatal("allow_unsigned_extensions = true, want false")
	}
}

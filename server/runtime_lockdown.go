package server

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// runtimeAllowedCloudPrefixes are the remote object-store URI schemes that
// remain reachable once enable_external_access is turned off. Plain HTTP/HTTPS
// are intentionally excluded (and HTTPFileSystem is separately disabled via
// disabled_filesystems) so client SQL cannot probe AWS IMDS
// (http://169.254.169.254/...) or in-cluster HTTP services.
var runtimeAllowedCloudPrefixes = []string{
	"s3://",
	"s3a://",
	"s3n://",
	"r2://",
	"gcs://",
	"gs://",
	"az://",
	"abfss://",
}

// runtimeAllowedConfigs are the only DuckDB configuration options that remain
// writable after lock_configuration = true.
//
// The profiling keys are session-scoped in DuckDB (SET GLOBAL is rejected), so
// shared-warm workers must re-apply them on fresh session connections after
// evictConnFromPool (see server.ApplyProfilingSettings). Leaving
// profiling_output here cannot be abused to write arbitrary files because
// enable_external_access = false restricts file access to allowed_paths and
// allowed_directories.
//
// memory_limit and threads MUST stay writable: the worker applies the
// per-session limits the control plane hands it AFTER the lockdown
// (SessionPool.CreateSession), and the control-plane MemoryRebalancer re-sets
// them over the session connection for the life of the worker. Locking them
// would silently pin every session to the warmup defaults. A client that
// raises them can only starve or OOM its own worker, which is bounded by the
// pod's cgroup, exactly as before the lockdown.
//
// preserve_insertion_order and partitioned_write_flush_threshold are write
// tuning knobs that production clients set per session before bulk loads. They
// change execution strategy only; neither touches the filesystem, the network,
// extensions or credentials.
//
// Everything else stays locked. Add a key here only if it cannot widen file,
// network, extension, secret or configuration access.
var runtimeAllowedConfigs = []string{
	"enable_profiling",
	"profiling_mode",
	"profiling_coverage",
	"profiling_output",
	"memory_limit",
	"threads",
	"preserve_insertion_order",
	"partitioned_write_flush_threshold",
}

// CopySpoolDir returns the dedicated directory where COPY FROM STDIN spools
// temporary files before handing them to DuckDB. Keeping COPY spool files in a
// private subdirectory instead of /tmp lets us allowlist only that directory
// without opening /tmp to client SQL.
func CopySpoolDir(cfg Config) string {
	if cfg.DataDir != "" {
		return filepath.Join(cfg.DataDir, "copy_spool")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("duckgres-copy-spool-%d", os.Getpid()))
}

// EnsureCopySpoolDir creates CopySpoolDir with owner-only permissions (0700)
// and returns its canonical (symlink-resolved) path so it matches DuckDB's
// allowed_directories canonicalization on platforms where /tmp or /var is a
// symlink (e.g. macOS).
func EnsureCopySpoolDir(cfg Config) (string, error) {
	dir := CopySpoolDir(cfg)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create copy spool directory %q: %w", dir, err)
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil && resolved != "" {
		return resolved, nil
	}
	return filepath.Clean(dir), nil
}

func runtimeAllowedDirectories(copySpoolDir string) []string {
	dirs := make([]string, 0, len(runtimeAllowedCloudPrefixes)+2)
	dirs = append(dirs, runtimeAllowedCloudPrefixes...)
	if copySpoolDir != "" {
		dirs = appendUniqueString(dirs, copySpoolDir)
		if resolved, err := filepath.EvalSymlinks(copySpoolDir); err == nil && resolved != "" {
			dirs = appendUniqueString(dirs, resolved)
		}
	}
	return dirs
}

func runtimeAllowedPaths() []string {
	paths := []string{ProfilingOutputPath}
	if resolvedParent, err := filepath.EvalSymlinks(filepath.Dir(ProfilingOutputPath)); err == nil && resolvedParent != "" {
		paths = appendUniqueString(paths, filepath.Join(resolvedParent, filepath.Base(ProfilingOutputPath)))
	}
	return paths
}

func appendUniqueString(slice []string, item string) []string {
	for _, existing := range slice {
		if existing == item {
			return slice
		}
	}
	return append(slice, item)
}

func formatSQLStringList(items []string) string {
	quoted := make([]string, len(items))
	for i, item := range items {
		quoted[i] = "'" + strings.ReplaceAll(item, "'", "''") + "'"
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// runtimeLockdownStatements returns the ordered SQL statements that lock down
// DuckDB's external/filesystem access and configuration for the remainder of
// the database's lifetime.
//
// Why enable_external_access = false + disabled_filesystems = 'HTTPFileSystem'
// rather than disabled_filesystems = 'LocalFileSystem':
//
// In DuckDB 1.5.x, adding LocalFileSystem to disabled_filesystems disables
// LocalFileSystem inside VirtualFileSystem for internal engine subsystems too:
// out-of-core spilling to temp_directory fails with PermissionException (and
// ~TemporaryDirectoryHandle throws an uncaught PermissionException in
// duckdb_close, crashing the worker with SIGABRT), FilePersistence commits
// fail, profiling_output fails every statement, and COPY FROM STDIN fails.
//
// By contrast, enable_external_access = false:
//   - blocks all user local file reads/writes (/etc/*, /proc/*, /tmp/*,
//     /var/run/secrets/*, /data/secrets/*, COPY TO '/tmp/...', ATTACH local),
//   - blocks ATTACH ... (TYPE POSTGRES) and further extension installs,
//   - preserves internal temp_directory spilling and FilePersistence,
//   - permits only explicitly allowlisted cloud object-store prefixes (s3://,
//     gcs://, ...) plus the private copy_spool dir and ProfilingOutputPath.
//
// Disabling HTTPFileSystem via disabled_filesystems adds a VFS-layer block on
// all http:// and https:// requests (blocking IMDS/SSRF) while keeping
// S3FileSystem working for DuckLake and user S3 buckets.
//
// Finally, lock_configuration = true makes every DuckDB setting (except
// runtimeAllowedConfigs, search_path, USE, and SET VARIABLE) immutable for the
// lifetime of the database so clients cannot undo any lockdown setting.
func runtimeLockdownStatements(copySpoolDir string, extraAllowedConfigs ...string) []string {
	allowedConfigs := runtimeAllowedConfigs
	if len(extraAllowedConfigs) > 0 {
		allowedConfigs = append(append([]string{}, runtimeAllowedConfigs...), extraAllowedConfigs...)
	}
	return []string{
		// Initialize DuckDB's SecretManager (which registers local_file storage
		// against secret_directory) BEFORE enable_external_access = false so
		// subsequent in-memory CREATE TEMPORARY SECRET / duckdb_secrets() calls
		// work even on instances that did not create an S3 secret during startup.
		// Catalog-qualified to avoid touching the default DuckLake catalog.
		"SELECT count(*) FROM system.main.duckdb_secrets()",
		"SET GLOBAL allowed_directories = " + formatSQLStringList(runtimeAllowedDirectories(copySpoolDir)),
		"SET GLOBAL allowed_paths = " + formatSQLStringList(runtimeAllowedPaths()),
		"SET GLOBAL disabled_filesystems = 'HTTPFileSystem'",
		"SET GLOBAL allowed_configs = " + formatSQLStringList(allowedConfigs),
		"SET GLOBAL enable_external_access = false",
		"SET GLOBAL lock_configuration = true",
	}
}

// applyRuntimeLockdown applies the DuckDB filesystem, external-access, and
// configuration lockdown. It MUST run after all internal server initialization
// (extensions, DuckLake/Delta ATTACH, http_proxy, pg_pool_*, http_retries,
// parquet prefetch policy) and before any client SQL can execute.
//
// Fails closed: any statement error fails DB open/activation so an unlocked
// instance is never served to clients.
func applyRuntimeLockdown(db duckLakeSQLExecer, cfg Config) error {
	copySpoolDir, err := EnsureCopySpoolDir(cfg)
	if err != nil {
		return fmt.Errorf("runtime lockdown: %w", err)
	}
	var extraAllowedConfigs []string
	if len(cfg.PostgresFederation) > 0 {
		extraAllowedConfigs = postgresFederationAllowedConfigs
	}
	for _, stmt := range runtimeLockdownStatements(copySpoolDir, extraAllowedConfigs...) {
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("runtime lockdown: %s: %w", stmt, err)
		}
	}
	return nil
}

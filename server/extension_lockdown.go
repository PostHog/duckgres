package server

import (
	"database/sql"
	"fmt"
	"log/slog"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// extensionLockdownStatements close DuckDB's two extension trust gates. With
// both off, INSTALL and LOAD only accept binaries signed with DuckDB's core
// keys: community extensions (e.g. shellfs, which runs shell commands) and
// unsigned binaries from a path, URL, or custom repository are refused.
//
// Both settings are one-way while the database is running: DuckDB rejects
// setting either back to true, and RESET of allow_community_extensions fails
// too (its default is true). A client therefore cannot reopen them, and no
// SQL-level filtering is needed to keep them closed.
var extensionLockdownStatements = []string{
	"SET GLOBAL allow_unsigned_extensions = false",
	"SET GLOBAL allow_community_extensions = false",
}

var bundledExtensionNamePattern = regexp.MustCompile(`^[a-z0-9_]+$`)

// extensionState is what duckdb_extensions() reports for one extension.
// installed means LOAD-by-name can find it in this engine's extension
// directory (its own version/platform); loaded means it is already in memory.
type extensionState struct {
	installed bool
	loaded    bool
}

// applyExtensionLockdown preloads the bundled extensions this engine can
// resolve, then closes the extension trust gates for the rest of the
// database's lifetime.
//
// The DSN opens DuckDB with allow_unsigned_extensions=true because the bundled
// PostHog-fork binaries (httpfs, ducklake, postgres_scanner) are not signed by
// DuckDB, so they must be loaded while the gate is still open. Several are
// otherwise loaded lazily (httpfs on DuckLake's first S3 access,
// postgres_scanner on ATTACH); once loaded, DuckDB treats a later LOAD or
// autoload as a no-op and never re-checks the signature, so those paths keep
// working.
//
// What to preload is asked of the engine rather than derived from the bundled
// directory layout, so a version or platform naming mismatch cannot make the
// preload silently skip everything, and LOAD is never issued for a name the
// engine would have to download.
func applyExtensionLockdown(db *sql.DB) error {
	state, err := queryExtensionStates(db)
	if err != nil {
		return fmt.Errorf("extension lockdown: read duckdb_extensions(): %w", err)
	}
	toLoad, missing := planBundledPreload(bundledExtensionNames(), state)
	for _, name := range missing {
		slog.Error("Bundled extension is not installed for this DuckDB engine; it cannot be loaded once extensions are locked down.",
			"extension", name, "bundled_dir", bundledDuckDBExtensionsDir)
	}
	return lockDownExtensions(db, toLoad)
}

func queryExtensionStates(db *sql.DB) (map[string]extensionState, error) {
	rows, err := db.Query("SELECT extension_name, installed, loaded FROM duckdb_extensions()")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	state := make(map[string]extensionState)
	for rows.Next() {
		var name string
		var s extensionState
		if err := rows.Scan(&name, &s.installed, &s.loaded); err != nil {
			return nil, err
		}
		state[name] = s
	}
	return state, rows.Err()
}

// planBundledPreload picks the bundled extensions to LOAD before the lockdown:
// those the engine reports installed but not yet loaded. Bundled names the
// engine does not see at all are returned as missing.
func planBundledPreload(bundled []string, state map[string]extensionState) (toLoad, missing []string) {
	for _, name := range bundled {
		s, known := state[name]
		switch {
		case known && s.loaded:
			// Already loaded (statically linked or a configured extension).
		case known && s.installed:
			toLoad = append(toLoad, name)
		default:
			missing = append(missing, name)
		}
	}
	return toLoad, missing
}

// lockDownExtensions loads preload, then closes the extension trust gates.
//
// A preload failure is logged at error level but does not keep the gates open:
// the extension cannot be loaded later in this database's lifetime, which the
// log says, but leaving the instance able to load untrusted native code would
// be worse. Failing to close a gate is returned as an error so the database is
// never served in that state.
func lockDownExtensions(db duckLakeSQLExecer, preload []string) error {
	for _, name := range preload {
		if _, err := db.Exec("LOAD " + name); err != nil {
			slog.Error("Failed to preload bundled extension; it cannot be loaded later because extensions are locked down.",
				"extension", name, "error", err)
		}
	}
	for _, stmt := range extensionLockdownStatements {
		if _, err := db.Exec(stmt); err != nil {
			return fmt.Errorf("extension lockdown: %s: %w", stmt, err)
		}
	}
	return nil
}

// bundledExtensionNames returns the sorted, de-duplicated names of the
// extension binaries baked into the image under bundledDuckDBExtensionsDir
// (<version>/<platform>/<name>.duckdb_extension). It is empty outside the
// container image, where extensions come from DuckDB's signed repository.
func bundledExtensionNames() []string {
	matches, err := filepath.Glob(filepath.Join(bundledDuckDBExtensionsDir, "*", "*", "*.duckdb_extension"))
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{}, len(matches))
	names := make([]string, 0, len(matches))
	for _, match := range matches {
		name := strings.TrimSuffix(filepath.Base(match), ".duckdb_extension")
		if !bundledExtensionNamePattern.MatchString(name) {
			slog.Warn("Skipping bundled extension with unexpected file name.", "path", match)
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

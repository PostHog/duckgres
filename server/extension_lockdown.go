package server

import (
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

// lockDownExtensions loads every bundled extension, then closes the extension
// trust gates for the rest of the database's lifetime.
//
// The DSN opens DuckDB with allow_unsigned_extensions=true because the bundled
// PostHog-fork binaries (httpfs, ducklake, postgres_scanner) are not signed by
// DuckDB. They must therefore be loaded while the gate is still open. Several
// are otherwise loaded lazily (httpfs by DuckLake's first S3 access,
// postgres_scanner on ATTACH); once loaded, DuckDB treats a later LOAD or
// autoload as a no-op and never re-checks the signature, so those paths keep
// working.
//
// A preload failure is only logged: the same binary would fail the same way
// when loaded lazily, so it is no reason to keep the gates open. Failing to
// close a gate is returned as an error so the database is never served while
// it can still load arbitrary native code.
func lockDownExtensions(db duckLakeSQLExecer) error {
	for _, name := range bundledExtensionNames() {
		if _, err := db.Exec("LOAD " + name); err != nil {
			slog.Warn("Failed to preload bundled extension before extension lockdown.", "extension", name, "error", err)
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

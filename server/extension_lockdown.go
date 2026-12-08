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

// bundledExtension is one binary baked into the image at
// <bundledDuckDBExtensionsDir>/<versionDir>/<platform>/<name>.duckdb_extension.
type bundledExtension struct {
	name       string
	versionDir string
	platform   string
}

// applyExtensionLockdown preloads the bundled extensions built for this
// engine, then closes the extension trust gates for the rest of the database's
// lifetime.
//
// The DSN opens DuckDB with allow_unsigned_extensions=true because the bundled
// PostHog-fork binaries (httpfs, ducklake, postgres_scanner) are not signed by
// DuckDB, so they must be loaded while the gate is still open. Several are
// otherwise loaded lazily (httpfs on DuckLake's first S3 access,
// postgres_scanner on ATTACH); once loaded, DuckDB treats a later LOAD or
// autoload as a no-op and never re-checks the signature, so those paths keep
// working.
//
// The preload set is the bundled files under the engine's own version
// directory and platform, which is exactly where LOAD-by-name resolves them
// once bootstrapBundledExtensions has seeded the extension directory. It is
// deliberately NOT read from duckdb_extensions(): that scans the extension
// directory shared with other processes and fails on another process's
// in-progress INSTALL temp files (which are locked), failing the DB open.
func applyExtensionLockdown(db *sql.DB) error {
	var toLoad []string
	if bundled := bundledExtensions(); len(bundled) > 0 {
		versionDirs, platform, err := engineExtensionDirs(db)
		if err != nil {
			return fmt.Errorf("extension lockdown: read engine version/platform: %w", err)
		}
		var missing []string
		toLoad, missing = planBundledPreload(bundled, versionDirs, platform)
		for _, name := range missing {
			slog.Error("Bundled extension is not built for this DuckDB engine; it cannot be loaded once extensions are locked down.",
				"extension", name, "engine_version_dirs", versionDirs, "platform", platform, "bundled_dir", bundledDuckDBExtensionsDir)
		}
	}
	return lockDownExtensions(db, toLoad)
}

// engineExtensionDirs returns the directory names DuckDB resolves extensions
// under for this engine (a release build uses its version tag, a dev build its
// source id; both are returned) and its platform. Neither query touches the
// filesystem.
func engineExtensionDirs(db *sql.DB) ([]string, string, error) {
	var libraryVersion, sourceID, platform string
	if err := db.QueryRow("SELECT library_version, source_id, platform FROM pragma_version(), pragma_platform()").
		Scan(&libraryVersion, &sourceID, &platform); err != nil {
		return nil, "", err
	}
	if libraryVersion != "" && !strings.HasPrefix(libraryVersion, "v") {
		libraryVersion = "v" + libraryVersion
	}
	var dirs []string
	for _, d := range []string{libraryVersion, sourceID} {
		if d != "" && (len(dirs) == 0 || dirs[0] != d) {
			dirs = append(dirs, d)
		}
	}
	return dirs, platform, nil
}

// planBundledPreload picks the bundled extensions to LOAD before the lockdown:
// those with a binary for one of the engine's version directories and its
// platform. Names bundled only for some other version or platform are returned
// as missing; LOADing them by name would trigger a network autoinstall.
// LOAD of an already-loaded extension (statically linked, or loaded from
// cfg.Extensions) is a no-op, so loaded state does not need checking.
func planBundledPreload(bundled []bundledExtension, versionDirs []string, platform string) (toLoad, missing []string) {
	dirs := make(map[string]struct{}, len(versionDirs))
	for _, d := range versionDirs {
		dirs[d] = struct{}{}
	}
	usable := make(map[string]bool)
	for _, b := range bundled {
		_, versionOK := dirs[b.versionDir]
		usable[b.name] = usable[b.name] || (versionOK && b.platform == platform)
	}
	for name, ok := range usable {
		if ok {
			toLoad = append(toLoad, name)
		} else {
			missing = append(missing, name)
		}
	}
	sort.Strings(toLoad)
	sort.Strings(missing)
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

// bundledExtensions lists the extension binaries baked into the image under
// bundledDuckDBExtensionsDir. It is empty outside the container image, where
// extensions come from DuckDB's signed repository.
func bundledExtensions() []bundledExtension {
	matches, err := filepath.Glob(filepath.Join(bundledDuckDBExtensionsDir, "*", "*", "*.duckdb_extension"))
	if err != nil {
		return nil
	}
	sort.Strings(matches)
	out := make([]bundledExtension, 0, len(matches))
	for _, match := range matches {
		name := strings.TrimSuffix(filepath.Base(match), ".duckdb_extension")
		if !bundledExtensionNamePattern.MatchString(name) {
			slog.Warn("Skipping bundled extension with unexpected file name.", "path", match)
			continue
		}
		platformDir := filepath.Dir(match)
		out = append(out, bundledExtension{
			name:       name,
			versionDir: filepath.Base(filepath.Dir(platformDir)),
			platform:   filepath.Base(platformDir),
		})
	}
	return out
}

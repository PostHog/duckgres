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
			if want := "Cannot change " + setting + " setting while database is running"; !strings.Contains(err.Error(), want) {
				t.Fatalf("SET GLOBAL %s = true failed for an unexpected reason: %v", setting, err)
			}
		})
	}
}

package transpiler

import (
	"strings"
	"testing"
)

// The pre-parse routes (SHOW CREATE, CREATE OR REPLACE TABLE, the classifier's
// prefix checks) must look at the statement the parsers look at, wherever the
// comments before it end.
func TestTranspileRoutesTheStatementAfterComments(t *testing.T) {
	const hidden = " -- */ SELECT 1 AS visible"
	for _, stmt := range []string{
		"CREATE OR REPLACE TABLE hidden AS SELECT 1 AS a",
		"SHOW CREATE TABLE hidden",
	} {
		query := "/* /* */ " + stmt + hidden
		for _, cfg := range []Config{{}, {DuckLakeMode: true}, {RequirePostgresSyntax: true}} {
			res, err := New(cfg).Transpile(query)
			if err != nil {
				t.Errorf("cfg %+v: Transpile(%q): %v", cfg, query, err)
				continue
			}
			if res.FallbackToNative || strings.Contains(strings.SplitN(res.SQL, "SELECT 1 AS visible", 2)[0], "duckdb_tables") {
				t.Errorf("cfg %+v: Transpile(%q) = %+v; the commented statement was routed", cfg, query, res)
			}
			if !strings.HasSuffix(strings.TrimSpace(res.SQL), "SELECT 1 AS visible") ||
				strings.HasPrefix(strings.TrimSpace(res.SQL), "CREATE") {
				t.Errorf("cfg %+v: Transpile(%q) = %q; want the visible statement", cfg, query, res.SQL)
			}
		}
	}

	for _, comment := range []string{"-- c\r", "-- c\r\n", "/* a /* b */ c */ ", "\v", "\u00a0"} {
		res, err := New(Config{}).Transpile(comment + "CREATE OR REPLACE TABLE t AS SELECT 1 AS a")
		if err != nil || res.FallbackToNative || !strings.HasPrefix(res.SQL, "CREATE OR REPLACE TABLE") {
			t.Errorf("CREATE OR REPLACE TABLE behind %q = %+v, %v", comment, res, err)
		}
		res, err = New(Config{}).Transpile(comment + "SHOW CREATE TABLE t")
		if err != nil || !strings.Contains(res.SQL, "duckdb_tables()") {
			t.Errorf("SHOW CREATE TABLE behind %q = %+v, %v", comment, res, err)
		}
		if Classify(comment+"SET x = 1", Config{}).Direct {
			t.Errorf("SET behind %q is classified as direct", comment)
		}
	}
}

// With RequirePostgresSyntax nothing the PostgreSQL parser rejects comes out of
// the transpiler as SQL to run.
func TestRequirePostgresSyntaxHasNoNativeRoute(t *testing.T) {
	for _, query := range []string{
		"SHOW CREATE TABLE t",
		"CREATE OR REPLACE TABLE t AS SELECT 1 AS a",
		"PIVOT t ON a USING sum(b)",
		"SELECT * EXCLUDE (a) FROM t",
	} {
		if res, err := New(Config{}).Transpile(query); err != nil {
			t.Errorf("default config: Transpile(%q) = %+v, %v; want it to keep working", query, res, err)
		}
		if _, err := New(Config{RequirePostgresSyntax: true}).TranspileAll(query); err == nil {
			t.Errorf("TranspileAll(%q) succeeded with RequirePostgresSyntax", query)
		}
	}
}

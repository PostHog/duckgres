package transpiler

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/posthog/duckgres/internal/pgparse"
)

const deepChain = 30000

func TestTranspileRejectsDeepNestingInsteadOfFallingBack(t *testing.T) {
	for name, sql := range map[string]string{
		"in_chain":     "SELECT oid FROM pg_catalog.pg_class WHERE 1" + strings.Repeat(" IN (1)", deepChain),
		"union_all":    "SELECT 1 FROM pg_catalog.pg_class" + strings.Repeat(" UNION ALL SELECT 1", deepChain),
		"parentheses":  "SELECT " + strings.Repeat("(", deepChain) + "1" + strings.Repeat(")", deepChain) + " FROM pg_catalog.pg_class",
		"tier_all_ops": "SELECT 1" + strings.Repeat(" + 1", deepChain),
	} {
		t.Run(name, func(t *testing.T) {
			for _, cfg := range []Config{{}, {DuckLakeMode: true}, {ConvertPlaceholders: true}} {
				tr := New(cfg)
				transpile := tr.Transpile
				if name == "tier_all_ops" {
					transpile = tr.TranspileAll
				}
				res, err := transpile(sql)
				if !errors.Is(err, pgparse.ErrQueryTooComplex) {
					t.Fatalf("cfg %+v: err = %v, result %+v; want the 54001 rejection", cfg, err, summarize(res))
				}
				if res != nil {
					t.Fatalf("cfg %+v: a rejected statement must not produce a result (fallback=%v)", cfg, res.FallbackToNative)
				}
			}
		})
	}
}

func summarize(r *Result) string {
	if r == nil {
		return "<nil>"
	}
	return fmt.Sprintf("{fallback:%v sql:%.60q}", r.FallbackToNative, r.SQL)
}

func TestTranspileRejectsEmptyRequiredValues(t *testing.T) {
	for _, stmt := range []string{
		"ALTER SUBSCRIPTION s CONNECTION ''",
		"PREPARE TRANSACTION ''",
		"COMMIT PREPARED ''",
		"ROLLBACK PREPARED ''",
		"LOAD ''",
		"ALTER TYPE e ADD VALUE ''",
		"CREATE CONVERSION c FOR '' TO 'UTF8' FROM f",
		"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; PREPARE TRANSACTION ''; END",
	} {
		// The comment makes the classifier parse a statement it would
		// otherwise pass through (it matches text, comments included).
		sql := "/* pg_catalog */ " + stmt
		res, err := New(Config{}).Transpile(sql)
		if !errors.Is(err, pgparse.ErrInvalidDeparse) {
			t.Fatalf("Transpile(%q) = %s, %v; want the 42601 rejection", sql, summarize(res), err)
		}
		res, err = New(Config{}).TranspileAll(stmt)
		if !errors.Is(err, pgparse.ErrInvalidDeparse) {
			t.Fatalf("TranspileAll(%q) = %s, %v; want the 42601 rejection", stmt, summarize(res), err)
		}
	}
}

func TestTranspileKeepsLegitimateStatements(t *testing.T) {
	for _, sql := range []string{
		"ALTER TYPE e ADD VALUE 'foo'",
		"ALTER SUBSCRIPTION s ENABLE",
		"BEGIN",
		"COMMIT",
		"ROLLBACK",
		"SELECT 1",
	} {
		if _, err := New(Config{}).TranspileAll(sql); err != nil {
			t.Fatalf("TranspileAll(%q): %v", sql, err)
		}
	}
	// DuckDB-only spellings still go to DuckDB.
	res, err := New(Config{}).Transpile("PRAGMA show_tables /* pg_catalog */")
	if err != nil || !res.FallbackToNative {
		t.Fatalf("DuckDB-only syntax: %s, %v; want FallbackToNative", summarize(res), err)
	}
}

// Multi-row upserts on DuckLake are rewritten into a nested UNION ALL tree,
// one level per row; ordinary batch sizes must stay well inside the limits.
func TestDuckLakeMultiRowUpsertStillTranspiles(t *testing.T) {
	rows := make([]string, 1500)
	for i := range rows {
		rows[i] = fmt.Sprintf("(%d, 'name %d')", i, i)
	}
	sql := "INSERT INTO users (id, name) VALUES " + strings.Join(rows, ", ") +
		" ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name"
	res, err := New(Config{DuckLakeMode: true}).Transpile(sql)
	if err != nil {
		t.Fatalf("Transpile: %v", err)
	}
	if !strings.Contains(res.SQL, "MERGE INTO") {
		t.Fatalf("upsert was not rewritten: %.200q", res.SQL)
	}
}

func TestHelpersPropagateParserRejections(t *testing.T) {
	deepAlter := "ALTER TABLE t ALTER COLUMN a SET DEFAULT 1" + strings.Repeat(" + 1", deepChain)
	if _, ok, err := ConvertAlterTableToAlterView(deepAlter); ok || !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("ConvertAlterTableToAlterView = %v, %v; want the 54001 rejection", ok, err)
	}
	deepDrop := "DROP TABLE t; SELECT 1" + strings.Repeat(" + 1", deepChain)
	if _, ok, err := ConvertDropTableToDropView(deepDrop); ok || !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("ConvertDropTableToDropView = %v, %v; want the 54001 rejection", ok, err)
	}
	if _, err := CountParameters("SELECT $1" + strings.Repeat(" + 1", deepChain)); !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("CountParameters err = %v; want the 54001 rejection", err)
	}
	if _, _, err := RewriteBooleanPredicates("SELECT a = true" + strings.Repeat(" + 1", deepChain)); !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("RewriteBooleanPredicates err = %v; want the 54001 rejection", err)
	}
}

// Parameter counting never falls back to the lexer for a statement the
// parser refuses: the rejection is returned instead of a count.
func TestParamCountingReturnsParserRejection(t *testing.T) {
	sql := "SELECT $1" + strings.Repeat(" + 1", deepChain)
	if _, err := countParamsRaw(sql); !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("countParamsRaw: err = %v, want the 54001 rejection", err)
	}
	if _, err := CountParameters(sql); !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("CountParameters: err = %v, want the 54001 rejection", err)
	}
	res, err := New(Config{ConvertPlaceholders: true}).Transpile(sql)
	if !errors.Is(err, pgparse.ErrQueryTooComplex) || res != nil {
		t.Fatalf("Transpile: err = %v, result %s; want the 54001 rejection", err, summarize(res))
	}
}

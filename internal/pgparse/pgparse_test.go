package pgparse

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// nestedStatements are statements whose parse trees are far deeper than the
// parser accepts. Each shape reaches a different native limit, so the tests
// assert the outcome (a typed 54001 rejection), never which limit fired.
func nestedStatements() map[string]string {
	const n = 30000
	return map[string]string{
		"in_chain":     "SELECT 1" + strings.Repeat(" IN (1)", n),
		"plus_chain":   "SELECT 1" + strings.Repeat(" + 1", n),
		"concat_chain": "SELECT 'a'" + strings.Repeat(" || 'a'", n),
		"cast_chain":   "SELECT 1" + strings.Repeat("::int", n),
		"is_null":      "SELECT 1" + strings.Repeat(" IS NULL", n),
		"collate":      "SELECT 'a'" + strings.Repeat(` COLLATE "C"`, n),
		"at_time_zone": "SELECT now()" + strings.Repeat(" AT TIME ZONE 'UTC'", n),
		"between":      "SELECT 1" + strings.Repeat(" BETWEEN 1 AND 2 IS NULL", n),
		"union_all":    "SELECT 1" + strings.Repeat(" UNION ALL SELECT 1", n),
		"join":         "SELECT * FROM t0" + strings.Repeat(" JOIN t1 ON true", n),
		"parentheses":  "SELECT " + strings.Repeat("(", n) + "1" + strings.Repeat(")", n),
		"subqueries":   strings.Repeat("SELECT * FROM (", n) + "SELECT 1" + strings.Repeat(") s", n),
	}
}

func TestParseRejectsNestingBeyondParserLimits(t *testing.T) {
	for name, sql := range nestedStatements() {
		t.Run(name, func(t *testing.T) {
			tree, err := Parse(sql)
			if tree != nil {
				t.Fatalf("Parse returned a tree for a statement beyond the parser limits")
			}
			assertTooComplex(t, err)

			_, err = ParseToJSON(sql)
			assertTooComplex(t, err)
		})
	}
}

func assertTooComplex(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrQueryTooComplex) {
		t.Fatalf("err = %v (%T), want ErrQueryTooComplex", err, err)
	}
	if !IsTerminal(err) {
		t.Fatalf("IsTerminal(%v) = false", err)
	}
	if code, ok := SQLState(err); !ok || code != "54001" {
		t.Fatalf("SQLState(%v) = %q, %v; want 54001", err, code, ok)
	}
	var coded interface{ SQLState() string }
	if !errors.As(err, &coded) || coded.SQLState() != "54001" {
		t.Fatalf("error does not expose SQLState() = 54001: %v", err)
	}
	if err.Error() != ErrQueryTooComplex.Error() {
		t.Fatalf("message = %q, want the fixed %q", err.Error(), ErrQueryTooComplex.Error())
	}
}

// Ordinary syntax errors keep their native error: they are not complexity
// rejections and stay non-terminal, so callers can still hand DuckDB-only
// spellings to DuckDB.
func TestParseKeepsOrdinarySyntaxErrors(t *testing.T) {
	for _, sql := range []string{
		"SELEC 1",
		"SELECT 'memory exhausted at or near' FROM",
		"SELECT 'stack depth limit exceeded' FROM",
		"PRAGMA show_tables",
		"FROM t SELECT a",
		"SELECT (1",
	} {
		_, err := Parse(sql)
		if err == nil {
			t.Fatalf("Parse(%q) succeeded, want a syntax error", sql)
		}
		if IsTerminal(err) {
			t.Fatalf("Parse(%q) error %v classified as terminal", sql, err)
		}
		if _, ok := SQLState(err); ok {
			t.Fatalf("Parse(%q) error %v carries a SQLSTATE", sql, err)
		}
	}
}

func TestParseAcceptsWideLegitimateStatements(t *testing.T) {
	for name, sql := range wideStatements() {
		t.Run(name, func(t *testing.T) {
			tree, err := Parse(sql)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if _, err := Deparse(tree); err != nil {
				t.Fatalf("Deparse: %v", err)
			}
		})
	}
}

func wideStatements() map[string]string {
	in := make([]string, 10000)
	for i := range in {
		in[i] = fmt.Sprint(i)
	}
	ors := make([]string, 5000)
	for i := range ors {
		ors[i] = fmt.Sprintf("x = %d", i)
	}
	whens := make([]string, 2000)
	for i := range whens {
		whens[i] = fmt.Sprintf("WHEN x = %d THEN 'v%d'", i, i)
	}
	rows := make([]string, 5000)
	for i := range rows {
		rows[i] = fmt.Sprintf("(%d, 'name %d', %d.5, now())", i, i, i)
	}
	return map[string]string{
		"in_list_10k":       "SELECT * FROM t WHERE x IN (" + strings.Join(in, ",") + ")",
		"or_5k":             "SELECT * FROM t WHERE " + strings.Join(ors, " OR "),
		"case_2k":           "SELECT CASE " + strings.Join(whens, " ") + " ELSE 'other' END FROM t",
		"insert_values_5k":  "INSERT INTO t (a, b, c, d) VALUES " + strings.Join(rows, ","),
		"moderate_nesting":  "SELECT 1" + strings.Repeat(" + 1", 500),
		"moderate_unions":   "SELECT 1" + strings.Repeat(" UNION ALL SELECT 1", 500),
		"moderate_subquery": strings.Repeat("SELECT * FROM (", 100) + "SELECT 1" + strings.Repeat(") s", 100),
	}
}

func TestParseToJSONAndSplit(t *testing.T) {
	js, err := ParseToJSON("SELECT 1")
	if err != nil || !strings.Contains(js, "SelectStmt") {
		t.Fatalf("ParseToJSON = %q, %v", js, err)
	}
	parts, err := SplitWithScanner("SELECT ';'; SELECT 2 ;", true)
	if err != nil {
		t.Fatalf("SplitWithScanner: %v", err)
	}
	if len(parts) != 2 || parts[0] != "SELECT ';'" || parts[1] != "SELECT 2" {
		t.Fatalf("SplitWithScanner = %q", parts)
	}
}

func TestRejectionFromMessage(t *testing.T) {
	err := RejectionFromMessage(ErrQueryTooComplex.Error())
	assertTooComplex(t, err)

	for _, msg := range []string{"", "syntax error at or near \"x\"", ErrQueryTooComplex.Error() + " ", "permission denied"} {
		if got := RejectionFromMessage(msg); got != nil {
			t.Fatalf("RejectionFromMessage(%q) = %v, want nil", msg, got)
		}
	}
}

func TestNonParserErrorsAreNotTerminal(t *testing.T) {
	plain := errors.New("boom")
	if IsTerminal(plain) || IsTerminal(nil) {
		t.Fatal("plain/nil errors must not be terminal")
	}
	if _, ok := SQLState(plain); ok {
		t.Fatal("plain errors carry no SQLSTATE")
	}
	wrapped := fmt.Errorf("context: %w", ErrQueryTooComplex)
	if !IsTerminal(wrapped) {
		t.Fatal("wrapped rejection must stay terminal")
	}
	if code, ok := SQLState(wrapped); !ok || code != "54001" {
		t.Fatalf("SQLState(wrapped) = %q, %v", code, ok)
	}
}

package main

import (
	"fmt"
	"go/ast"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// Every call into the PostgreSQL parser must go through internal/pgparse.
// That package bounds what reaches the C library (complexity limits become a
// typed 54001 error, trees are validated before deparsing) and holds the
// parser options in one place. A direct call skips those checks, so it is
// refused here for all production code; tests may still call pg_query to
// build or inspect fixtures.
const (
	pgQueryImportPath = "github.com/pganalyze/pg_query_go/v18"
	pgparseDir        = "internal/pgparse/"
)

// pgQueryEntryPoints are the pg_query functions that run the C parser,
// scanner or deparser.
var pgQueryEntryPoints = map[string]bool{
	"Parse":               true,
	"ParseToJSON":         true,
	"Deparse":             true,
	"SplitWithParser":     true,
	"SplitWithScanner":    true,
	"Scan":                true,
	"Normalize":           true,
	"NormalizeUtility":    true,
	"Fingerprint":         true,
	"FingerprintToUInt64": true,
	"ParsePlPgSqlToJSON":  true,
	"IsUtilityStmt":       true,
	"Summary":             true,
}

func TestParserCallsGoThroughPgparse(t *testing.T) {
	var violations []string
	for _, path := range goFiles(t) {
		if strings.HasSuffix(path, "_test.go") || strings.HasPrefix(path, pgparseDir) {
			continue
		}
		f := parseFile(t, path, readFile(t, path))
		for _, v := range parserHygieneViolations(f) {
			violations = append(violations, fmt.Sprintf("%s: %s", path, v))
		}
	}
	if len(violations) > 0 {
		t.Fatalf("call the PostgreSQL parser through internal/pgparse, not pg_query directly:\n  %s", strings.Join(violations, "\n  "))
	}
}

// parserHygieneViolations resolves the pg_query import by path, so an alias
// does not hide it, and reports calls to its entry points, dot imports, and
// imports of its cgo subpackages.
func parserHygieneViolations(f *ast.File) []string {
	var violations []string
	names := map[string]bool{}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		switch {
		case path == pgQueryImportPath:
			name := "pg_query"
			if imp.Name != nil {
				name = imp.Name.Name
			}
			switch name {
			case ".":
				violations = append(violations, "dot import of "+path)
			case "_":
			default:
				names[name] = true
			}
		case strings.HasPrefix(path, pgQueryImportPath+"/"):
			violations = append(violations, "import of "+path)
		}
	}
	if len(names) == 0 {
		return violations
	}
	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		pkg, ok := sel.X.(*ast.Ident)
		if !ok || !names[pkg.Name] {
			return true
		}
		if pgQueryEntryPoints[sel.Sel.Name] {
			violations = append(violations, fmt.Sprintf("%s.%s", pkg.Name, sel.Sel.Name))
		}
		return true
	})
	sort.Strings(violations)
	return violations
}

// The detector itself, on shapes a direct call can take.
func TestParserHygieneDetector(t *testing.T) {
	cases := map[string][]string{
		`package p
import pg_query "github.com/pganalyze/pg_query_go/v18"
func f() { _, _ = pg_query.Parse("", 0); _, _ = pg_query.Deparse(nil) }`: {"pg_query.Deparse", "pg_query.Parse"},
		`package p
import pq "github.com/pganalyze/pg_query_go/v18"
var split = pq.SplitWithScanner`: {"pq.SplitWithScanner"},
		`package p
import "github.com/pganalyze/pg_query_go/v18"
func f() { _, _ = pg_query.Scan("") }`: {"pg_query.Scan"},
		`package p
import . "github.com/pganalyze/pg_query_go/v18"`: {"dot import of " + pgQueryImportPath},
		`package p
import "github.com/pganalyze/pg_query_go/v18/parser"`: {"import of " + pgQueryImportPath + "/parser"},
		`package p
import pg_query "github.com/pganalyze/pg_query_go/v18"
var _ *pg_query.ParseResult
func f(n *pg_query.Node) bool { return n.GetSelectStmt() != nil }`: nil,
		`package p
import "github.com/posthog/duckgres/internal/pgparse"
func f() { _, _ = pgparse.Parse("") }`: nil,
	}
	for src, want := range cases {
		f := parseFile(t, "case.go", []byte(src))
		got := parserHygieneViolations(f)
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("violations = %q, want %q for:\n%s", got, want, src)
		}
	}
}

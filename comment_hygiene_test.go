package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// SQL comments are skipped in one place, server/sqlcore (StripLeadingComments,
// SkipSpaceAndComments, SkipComment). A private copy that ends a comment
// somewhere else than the engine does reads a statement the engine never runs,
// or misses one it does, and the access policy, the blocked-function gate and
// the transpiler then decide about different statements. So code that looks for
// comment delimiters itself is refused here for all production code.
//
// commentDelimiterFiles are the exceptions, each with its reason.
var commentDelimiterFiles = map[string]string{
	"server/sqlcore/query.go":      "the shared skippers",
	"server/sqlcore/sqllex.go":     "the lexer behind the shared skippers",
	"server/sql_tokens.go":         "port of DuckDB's Unicode-space pass, and adjacent-literal continuation, where a comment is part of the literal's grammar",
	"server/startup_options.go":    "command-line options, not SQL",
	"cmd/cache-proxy/blocks.go":    "HTTP Content-Range, not SQL",
	"cmd/cache-proxy/proxy.go":     "HTTP Content-Range, not SQL",
	"tests/integration/harness.go": "splits the suite's own fixture files",
}

func TestSQLCommentsAreSkippedBySqlcore(t *testing.T) {
	var violations []string
	for _, path := range goFiles(t) {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		found := commentHygieneViolations(parseFile(t, path, readFile(t, path)))
		_, excepted := commentDelimiterFiles[path]
		switch {
		case excepted && len(found) == 0:
			t.Errorf("%s no longer looks for comment delimiters; remove its exception", path)
		case !excepted && len(found) > 0:
			violations = append(violations, fmt.Sprintf("%s: %s", path, strings.Join(found, ", ")))
		}
	}
	if len(violations) > 0 {
		t.Errorf("skip SQL comments with server/sqlcore, not by hand:\n  %s", strings.Join(violations, "\n  "))
	}
}

// commentHygieneViolations reports the shapes a hand-written comment scanner
// takes: a delimiter as a string literal, a delimiter inside a regular
// expression, and its two bytes compared one after the other in one condition,
// or in a condition nested in the branch for the first byte.
func commentHygieneViolations(f *ast.File) []string {
	found := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.BasicLit:
			if s, ok := unquotedLiteral(n); ok && (s == "--" || s == "/*" || s == "*/") {
				found[strconv.Quote(s)] = true
			}
		case *ast.CallExpr:
			sel, ok := n.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "regexp" {
				return true
			}
			for _, arg := range n.Args {
				lit, ok := arg.(*ast.BasicLit)
				if !ok {
					continue
				}
				if s, ok := unquotedLiteral(lit); ok && (strings.Contains(s, "--") || strings.Contains(s, `/\*`)) {
					found["regexp"] = true
				}
			}
		case *ast.BinaryExpr:
			if n.Op == token.LAND {
				noteDelimiterPair(found, comparedBytes(n))
			}
		case *ast.IfStmt:
			for _, first := range comparedBytes(n.Cond) {
				noteNestedDelimiter(found, first, n.Body.List)
			}
		case *ast.CaseClause:
			for _, expr := range n.List {
				if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.CHAR {
					noteNestedDelimiter(found, lit.Value, n.Body)
				}
			}
		}
		return true
	})
	out := make([]string, 0, len(found))
	for v := range found {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func unquotedLiteral(lit *ast.BasicLit) (string, bool) {
	if lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

// comparedBytes lists the character literals an expression compares with ==,
// in source order.
func comparedBytes(expr ast.Expr) []string {
	var out []string
	ast.Inspect(expr, func(n ast.Node) bool {
		cmp, ok := n.(*ast.BinaryExpr)
		if !ok || cmp.Op != token.EQL {
			return true
		}
		for _, side := range []ast.Expr{cmp.X, cmp.Y} {
			if lit, ok := side.(*ast.BasicLit); ok && lit.Kind == token.CHAR {
				out = append(out, lit.Value)
			}
		}
		return true
	})
	return out
}

func noteDelimiterPair(found map[string]bool, chars []string) {
	for i := 1; i < len(chars); i++ {
		switch chars[i-1] + chars[i] {
		case "'-''-'", "'/''*'", "'*''/'":
			found[chars[i-1]+chars[i]] = true
		}
	}
}

// noteNestedDelimiter looks at the conditions directly inside the branch taken
// for the first byte.
func noteNestedDelimiter(found map[string]bool, first string, body []ast.Stmt) {
	for _, stmt := range body {
		if ifStmt, ok := stmt.(*ast.IfStmt); ok {
			for _, second := range comparedBytes(ifStmt.Cond) {
				noteDelimiterPair(found, []string{first, second})
			}
		}
	}
}

// The detector itself, on the shapes the private strippers had and on code that
// must not be flagged.
func TestCommentHygieneDetector(t *testing.T) {
	cases := map[string]string{
		`if strings.HasPrefix(s, "--") { s = s[strings.IndexByte(s, '\n'):] }`: `"--"`,
		`end := strings.Index(s, "*/"); _ = end`:                               `"*/"`,
		`if s[i:i+2] == "/*" { i += 2 }`:                                       `"/*"`,
		"_ = regexp.MustCompile(`^(--[^\\n]*\\n|\\s)*`)":                       `regexp`,
		"_ = regexp.MustCompile(`/\\*.*?\\*/`)":                                `regexp`,
		`if s[i] == '-' && i+1 < len(s) && s[i+1] == '-' { i++ }`:              `'-''-'`,
		`for s[i] == '*' && s[i+1] == '/' { i++ }`:                             `'*''/'`,
		`switch s[i] { case '/': if i+1 < len(s) && s[i+1] == '*' { i++ } }`:   `'/''*'`,
		`if s[i] == '-' { if s[i+1] == '-' { i++ } }`:                          `'-''-'`,
		`_ = "a -- b"; _ = "SELECT 1 /* x */"`:                                 ``,
		`if s[i] == '-' || s[i] == '+' { i++ }`:                                ``,
		`switch s[i] { case '-', '/', '*': i++ }`:                              ``,
		`if s[i] == '/' && s[i+1] == '/' { i++ }`:                              ``,
	}
	for body, want := range cases {
		src := "package p\nfunc f(s string, i int) {\n" + body + "\n}\n"
		got := commentHygieneViolations(parseFile(t, "case.go", []byte(src)))
		if strings.Join(got, ",") != want {
			t.Errorf("violations = %q, want %q for:\n%s", got, want, body)
		}
	}
}

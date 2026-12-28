package server

import (
	"database/sql"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/sqlcore"
)

// stripProbePieces are combined into statements whose only interesting feature
// is where comments start and end. None has a side effect.
var stripProbePieces = []string{
	"--", "/*", "*/", "/", "*", "-", "\n", "\r", "\r\n", " ", "\t", "\f", "\v",
	"'", `"`, ";", "$$", "x", "USE", "SELECT 1 AS a", "SELECT 2 AS b", ", 3 AS c",
}

func stripProbe(seed []byte) string {
	var sb strings.Builder
	for _, b := range seed {
		sb.WriteString(stripProbePieces[int(b)%len(stripProbePieces)])
	}
	return sb.String()
}

// checkStripAgreesWithParsers asserts the stripper's contract: removing the
// leading comments never changes which statement DuckDB or PostgreSQL reads.
func checkStripAgreesWithParsers(t testing.TB, db *sql.DB, query string) {
	t.Helper()
	stripped := sqlcore.StripLeadingComments(query)

	pg, pgStripped := pgReading(query), pgReading(stripped)
	if pg != pgStripped {
		t.Errorf("pg_query reads %q as %q, but its stripped form %q as %q", query, pg, stripped, pgStripped)
	}
	if sqlcore.IsEmptyQuery(query) && pg != "" {
		t.Errorf("IsEmptyQuery(%q) is true, but pg_query reads %q", query, pg)
	}
	duck, duckStripped := duckReading(db, query), duckReading(db, stripped)
	if duck == "error" && strings.Contains(query, "\v") {
		return // DuckDB skips a vertical tab before a statement, but not after a comment.
	}
	if duck != duckStripped {
		t.Errorf("DuckDB reads %q as %q, but its stripped form %q as %q", query, duck, stripped, duckStripped)
	}
}

func pgReading(query string) string {
	tree, err := pgparse.Parse(query)
	if err != nil {
		return "error"
	}
	out, err := pgparse.Deparse(tree)
	if err != nil {
		return "error"
	}
	return out
}

func duckReading(db *sql.DB, query string) string {
	rows, err := db.Query(query)
	if err != nil {
		return "error"
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	out := fmt.Sprint(cols)
	for rows.Next() {
		values, ptrs := make([]any, len(cols)), make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		_ = rows.Scan(ptrs...)
		out += fmt.Sprint(values)
	}
	return out
}

func openStripProbeDB(t testing.TB) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestStripLeadingCommentsAgreesWithParsers(t *testing.T) {
	db := openStripProbeDB(t)
	for _, query := range []string{
		"/* /* */ SELECT 1 AS a -- */ SELECT 2 AS b",
		"--\rSELECT 1 AS a --\nSELECT 2 AS b",
		"/* /* */ */ SELECT 1 AS a",
		"/* /* */ SELECT 1 AS a",
		"-- a\r\n/**/SELECT 1 AS a",
	} {
		checkStripAgreesWithParsers(t, db, query)
	}
	rng := rand.New(rand.NewSource(1))
	accepted := 0
	for i := 0; i < 20000; i++ {
		seed := make([]byte, 1+rng.Intn(9))
		_, _ = rng.Read(seed)
		query := stripProbe(seed)
		if pgReading(query) != "error" {
			accepted++
		}
		checkStripAgreesWithParsers(t, db, query)
		if t.Failed() {
			return
		}
	}
	if accepted < 500 {
		t.Fatalf("only %d probes parsed; the comparison proves too little", accepted)
	}
}

// Run it with: go test -run '^$' -fuzz FuzzStripLeadingComments ./server
func FuzzStripLeadingComments(f *testing.F) {
	db := openStripProbeDB(f)
	f.Add([]byte{1, 1, 2, 19, 0, 2, 20})
	f.Add([]byte{0, 7, 19, 0, 6, 20})
	f.Fuzz(func(t *testing.T, seed []byte) {
		if len(seed) > 64 {
			return
		}
		checkStripAgreesWithParsers(t, db, stripProbe(seed))
	})
}

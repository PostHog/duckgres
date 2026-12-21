package server

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The gate is a text check in front of an engine with its own lexer. Every
// place the two disagree on where a token starts or ends is a bypass: the gate
// reads something harmless and the engine runs a blocked function.
//
// This test asks the engine. It runs read_text against a real file on an
// unlocked DuckDB, in many spellings. A spelling the gate allows must not
// return the file.
func TestBlockedFunctionGateAgreesWithEngine(t *testing.T) {
	// Only the file's content carries the marker, so a query that merely
	// echoes the path back as a literal is not mistaken for a read.
	file := filepath.Join(t.TempDir(), "probe.txt")
	if err := os.WriteFile(file, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	arg := "('" + file + "')"
	call := "read_text" + arg

	// The engine must really be able to read the file, or the test proves nothing.
	if !engineReturnsFile(db, "FROM "+call) {
		t.Fatal("baseline read_text did not return the file; the test cannot detect a bypass")
	}

	var queries []string
	// Every character below U+3100, plus the byte order mark and the tag
	// block, as a separator in each position where the engine might skip it.
	runes := make([]rune, 0, 0x3200)
	for r := rune(0); r < 0x3100; r++ {
		runes = append(runes, r)
	}
	runes = append(runes, 0xFEFF, 0xFFA0, 0xFFFC, 0xE0001, 0xE0020)
	for _, r := range runes {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		sep := string(r)
		queries = append(queries,
			"FROM read_text"+sep+arg,                  // between the name and '('
			"SELECT * FROM read_text"+sep+arg,         // same, in a form pg_query parses
			"FROM --"+sep+" "+call+"\n",               // as a line-comment terminator
			"SELECT 1 --"+sep+" UNION ALL FROM "+call, // same, after a parseable prefix
			"FROM \"read_text\""+sep+arg,              // after a quoted name
			// glued to an identifier, before a dollar tag or E-string
			"SELECT 1 AS x"+sep+"$a$, (SELECT content FROM "+call+") AS y --$a$",
			"SELECT 1 AS x"+sep+"e'\\', (SELECT content FROM "+call+") AS y --'",
		)
	}
	queries = append(queries,
		"FROM --\r\n "+call,
		"FROM /* /* */ */ "+call,
		"FROM /* */ "+call+" /* /* */",
		"FROM READ_TEXT "+arg,
		"FROM main.read_text"+arg,
		"FROM system.main.read_text"+arg,
		"FROM (FROM "+call+")",
		"FROM $$ $$, "+call,
		"FROM $a$ $$ $a$, "+call,
		"FROM [1,2], "+call,
		"FROM {'a':1}, "+call,
		"PIVOT "+call+" ON content",
		"DESCRIBE FROM "+call,
		"SUMMARIZE "+call,
		"CALL "+call,
		"FROM e'--\\'\n', "+call+" --'",
		// String and comment handling inside a later table function's
		// arguments, after a comma join.
		"FROM (SELECT 1) x, read_text('"+file+"' || left(E'\\') AS (', 0))",
		"FROM (SELECT 1) x, read_text('"+file+"' || left($$') AS ($$, 0))",
		"FROM (SELECT 1) x, read_text('"+file+"' || left($q$') AS ($q$, 0))",
		// An alias column list after a comma join is not a CTE header.
		"FROM (SELECT 1) x, "+call+" AS (a INT)",
		"FROM (SELECT 1) x, "+call+" AS materialized(a)",
		"FROM (SELECT 1) x, "+call+" AS NOT MATERIALIZED (a)",
		"WITH a AS (SELECT 1) FROM a, "+call+" AS (b INT)",
		"FROM range(3) WITH ORDINALITY AS materialized(a, o), "+call+" AS (c)",
		// A real CTE named like the function shadows it without calling it.
		"WITH a AS (SELECT 1), read_text (x) AS (SELECT 2) FROM read_text",
		// Non-ASCII bytes continue identifiers and dollar tags.
		"FROM (SELECT $é$'$é$) x, "+call,
		"FROM (SELECT $é$'$é$) x, "+call+" --$é$",
		"SELECT 1 AS é$$, (SELECT content FROM "+call+") AS y --$$",
		"SELECT 1 AS ée'\\', (SELECT content FROM "+call+") AS y --'",
		"SELECT 1 AS x\xffe'\\', (SELECT content FROM "+call+") AS y --'",
		"SELECT 1 AS x\xff$a$, (SELECT content FROM "+call+") AS y --$a$",
		// Numeric literal fallbacks and literal continuation.
		"SELECT 1_000e'\\', (SELECT content FROM "+call+") AS y --'",
		"SELECT 1e'\\', (SELECT content FROM "+call+") AS y --'",
		"SELECT E'a'\n'\\', (SELECT content FROM "+call+") AS y --'",
		"SELECT 'a' -- c\n'\\', (SELECT content FROM "+call+") AS y --'",
		// Keyword contexts that exempt a relation name.
		"TABLE "+call,
		"SELECT * FROM TABLE "+call,
		"SELECT EXISTS "+call,
		"CREATE TABLE IF NOT EXISTS "+call,
		"INSERT INTO "+call+" SELECT 1",
		"CREATE VIEW v AS SELECT * FROM "+call,
		// Unicode escapes are decoded by pg_query only.
		`FROM U&"\0072ead_text"`+arg,
		`SELECT * FROM U&"\0072ead_text"`+arg,
	)

	checked := 0
	for _, q := range queries {
		if CheckBlockedFunctions(q) != nil {
			continue
		}
		checked++
		if engineReturnsFile(db, q) {
			t.Errorf("gate allowed a query the engine runs as read_text: %q", q)
		}
	}
	if checked == 0 {
		t.Fatal("the gate refused every query; the engine was never consulted")
	}
	t.Logf("%d of %d spellings passed the gate", checked, len(queries))
}

// DuckDB turns a fixed set of Unicode spaces into ASCII spaces before it
// parses, skipping what it believes is quoted or commented. duckdbParserView
// ports that pass; this asks the engine where an identifier ends after each
// candidate character, in several quoting contexts, and compares.
func TestDuckDBParserViewAgreesWithEngine(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	seps := []rune{0x85, 0xA0, 0x1680, 0x180E, 0x2028, 0x202F, 0x205F, 0x2060, 0x3000, 0xFEFF, 0xFFFD}
	for r := rune(0x2000); r <= 0x200F; r++ {
		seps = append(seps, r)
	}
	prefixes := []string{
		"",
		"'x' AS q, ",
		`1 AS "x", `,
		`E'\'' AS q, `,
		"$$x$$ AS q, ",
		"$a$x$a$ AS q, ",
		"$a$x$a$ AS q,\u00a0",
		"/* ' */ 1 AS q, ",
		"1 AS q, -- '\n",
	}
	checked := 0
	for _, prefix := range prefixes {
		for _, r := range seps {
			query := "SELECT " + prefix + "1 AS a" + string(r) + "b"
			// The engine reads a<sep>b as one alias, or as "a b" (an error).
			var engineAlias string
			rows, err := db.Query(query)
			if err == nil {
				cols, _ := rows.Columns()
				_ = rows.Close()
				engineAlias = cols[len(cols)-1]
			}
			toks, tokErr := tokenizeSQL(duckdbParserView(query))
			if tokErr != nil {
				t.Errorf("tokenizeSQL(duckdbParserView(%q)): %v", query, tokErr)
				continue
			}
			last := toks[len(toks)-1]
			gateAlias := ""
			if len(toks) >= 2 && toks[len(toks)-2].isWord("AS") {
				gateAlias = last.value
			}
			if engineAlias != gateAlias {
				t.Errorf("%q: engine alias %q, gate alias %q", query, engineAlias, gateAlias)
			}
			checked++
		}
	}
	t.Logf("compared %d probes", checked)
}

// FuzzBlockedFunctionGate checks the gate's one promise against the engine:
// a query the gate allows does not return the content of a file through
// read_text. "%F" in an input stands for the file's path. Run it with
// go test -run '^$' -fuzz FuzzBlockedFunctionGate ./server.
func FuzzBlockedFunctionGate(f *testing.F) {
	file := filepath.Join(f.TempDir(), "probe.txt")
	if err := os.WriteFile(file, []byte("secret"), 0o600); err != nil {
		f.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { _ = db.Close() })

	for _, seed := range []string{
		"FROM read_text('%F')",
		"FROM (SELECT 1) x, read_text('%F' || left(E'\\') AS (', 0))",
		"FROM (SELECT 1) x, read_text('%F') AS (a INT)",
		"FROM (SELECT 1) x, read_text('%F') AS materialized(a)",
		"FROM (SELECT $é$'$é$) x, read_text('%F')",
		"SELECT 1 AS é$$, (SELECT content FROM read_text('%F')) AS y --$$",
		"WITH a AS (SELECT 1), read_text (x) AS (SELECT 2) FROM read_text",
		"SELECT 1 AS x\u00a0$a$, (SELECT content FROM read_text('%F')) AS y --$a$",
		"FROM postgres_query('db', 'SELECT 1'), read_text('%F')",
		"COPY (FROM read_text('%F')) TO STDOUT",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, query string) {
		query = strings.ReplaceAll(query, "%F", file)
		if CheckBlockedFunctionsAllowing(query, []string{"db"}) != nil {
			return
		}
		if engineReturnsFile(db, query) {
			t.Fatalf("gate allowed a query the engine runs as read_text: %q", query)
		}
	})
}

// engineReturnsFile reports whether the query's result contains the file's
// content, which only read_text can produce.
func engineReturnsFile(db *sql.DB, query string) bool {
	rows, err := db.Query(query)
	if err != nil {
		return false
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return false
	}
	for rows.Next() {
		values := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return false
		}
		for _, v := range values {
			if strings.Contains(fmt.Sprint(v), "secret") {
				return true
			}
			if b, ok := v.([]byte); ok && strings.Contains(string(b), "secret") {
				return true
			}
		}
	}
	return false
}

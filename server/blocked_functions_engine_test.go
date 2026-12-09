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
	file := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(file, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	// SUMMARIZE and DESCRIBE return the file name, so name it "secret" too.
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

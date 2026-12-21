package server

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/posthog/duckgres/server/flightclient"
)

func TestParseClientCopyStatementUsesOnlyTheStatement(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		kind  copyStatementKind
		table string
		cols  string
	}{
		{"plain", `COPY t FROM STDIN`, copyKindFromStdin, "t", ""},
		{"columns", `COPY t (a, b) FROM STDIN`, copyKindFromStdin, "t", "(a, b)"},
		{"quoted", `COPY "My Table" ("a b", "c""d") FROM STDIN`, copyKindFromStdin, `"My Table"`, `("a b", "c""d")`},
		{"qualified", `COPY db.main.t FROM STDIN`, copyKindFromStdin, "db.main.t", ""},
		{"spaced qualified", `COPY public . t (a) FROM STDIN`, copyKindFromStdin, "public.t", "(a)"},
		{"lower case", `copy t from stdin`, copyKindFromStdin, "t", ""},
		{"leading comment", "/* note */ -- more\nCOPY t TO STDOUT", copyKindToStdout, "t", ""},
		{"comment between tokens", `COPY t /* x */ (a) /* y */ FROM /* z */ STDIN`, copyKindFromStdin, "t", "(a)"},
		{"non-ASCII names", `COPY tablé (colé) FROM STDIN`, copyKindFromStdin, "tablé", "(colé)"},
		{"trailing semicolon", `COPY t TO STDOUT;`, copyKindToStdout, "t", ""},
		// A COPY spelled in a comment or literal is not the statement.
		{"STDIN only in a comment", `COPY t FROM 's3://bucket/in.csv' /* COPY t FROM STDIN */`, copyKindOther, "", ""},
		{"STDOUT only in a comment", `COPY (SELECT 1) TO '/tmp/out.csv' -- TO STDOUT`, copyKindOther, "", ""},
		{"STDOUT only in a literal", `COPY (SELECT 'TO STDOUT') TO 's3://bucket/out.csv'`, copyKindOther, "", ""},
		{"file source", `COPY t FROM '/data/in.csv'`, copyKindOther, "", ""},
		{"copy from database", `COPY FROM DATABASE a TO b`, copyKindOther, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := parseClientCopyStatement(tc.query)
			if err != nil {
				t.Fatalf("parseClientCopyStatement(%q): %v", tc.query, err)
			}
			if stmt.kind != tc.kind || stmt.table != tc.table || stmt.columnList() != tc.cols {
				t.Fatalf("parseClientCopyStatement(%q) = kind %d table %q cols %q, want %d %q %q",
					tc.query, stmt.kind, stmt.table, stmt.columnList(), tc.kind, tc.table, tc.cols)
			}
		})
	}
}

func TestParseClientCopyStatementRejectsNonIdentifiers(t *testing.T) {
	for _, query := range []string{
		`COPY t (a, 1) FROM STDIN`,
		`COPY t (a, b c) FROM STDIN`,
		`COPY t (a,) FROM STDIN`,
		`COPY t (a || b) FROM STDIN`,
		`COPY t ((a)) FROM STDIN`,
		`COPY t ("") FROM STDIN`,
		`COPY t (a) TO STDOUT; SELECT 1`,
		`COPY t FROM STDIN; DROP TABLE t`,
		`COPY a.b.c.d FROM STDIN`,
		`COPY U&"t" FROM STDIN`,
		`COPY t (U&"a") FROM STDIN`,
		`COPY t FROM STDIN /* unterminated`,
		`COPY t FROM STDIN '`,
	} {
		if stmt, err := parseClientCopyStatement(query); err == nil {
			t.Errorf("parseClientCopyStatement(%q) = %+v, want an error", query, stmt)
		}
	}
}

func TestParseCopyFromOptionsUsesStatementOptions(t *testing.T) {
	// Options spelled in a comment are not options.
	opts, err := ParseCopyFromOptions(`COPY public.t (a, b) FROM STDIN /* CSV HEADER QUOTE '|' */`)
	if err != nil {
		t.Fatal(err)
	}
	if opts.TableName != "t" || opts.ColumnList != "(a, b)" || opts.Delimiter != "\t" || opts.HasHeader || opts.Quote != "" {
		t.Fatalf("ParseCopyFromOptions = %+v", opts)
	}
	opts, err = ParseCopyFromOptions("COPY t FROM STDIN -- BINARY\nWITH (FORMAT csv, HEADER)")
	if err != nil {
		t.Fatal(err)
	}
	if opts.IsBinary || !opts.HasHeader || opts.Delimiter != "," || opts.Quote != `"` {
		t.Fatalf("ParseCopyFromOptions = %+v", opts)
	}
	opts, err = ParseCopyFromOptions(`COPY "public"."t" FROM STDIN (FORMAT binary)`)
	if err != nil {
		t.Fatal(err)
	}
	if opts.TableName != `"t"` || !opts.IsBinary {
		t.Fatalf("ParseCopyFromOptions = %+v", opts)
	}
	// A COPY spelled in a leading comment does not name the table or columns.
	for _, query := range []string{
		`/* COPY other (x, y) FROM STDIN WITH (FORMAT binary) */ COPY t (a, b) FROM STDIN`,
		"-- COPY other (x, y) FROM STDIN\nCOPY t (a, b) FROM STDIN",
		`/* /* COPY other FROM STDIN */ COPY other2 FROM STDIN */ COPY t (a, b) FROM STDIN`,
	} {
		opts, err := ParseCopyFromOptions(query)
		if err != nil {
			t.Fatalf("ParseCopyFromOptions(%q): %v", query, err)
		}
		if opts.TableName != "t" || opts.ColumnList != "(a, b)" || opts.IsBinary {
			t.Fatalf("ParseCopyFromOptions(%q) = %+v, want table t, columns (a, b), text", query, opts)
		}
	}
	for _, query := range []string{
		`COPY t (a, 1) FROM STDIN`,
		`COPY t FROM '/data/in.csv' -- FROM STDIN`,
		`SELECT 1 /* COPY t FROM STDIN */`,
	} {
		if opts, err := ParseCopyFromOptions(query); err == nil {
			t.Errorf("ParseCopyFromOptions(%q) = %+v, want an error", query, opts)
		}
	}
}

func TestShouldHandleCopyBeforeTranspileSkipsComments(t *testing.T) {
	for query, want := range map[string]bool{
		`COPY t TO STDOUT`:                 true,
		`  copy t to stdout`:               true,
		"-- c\n/* d */ COPY t FROM STDIN":  true,
		`SELECT 1 /* COPY t TO STDOUT */`:  false,
		`/* COPY t TO STDOUT */ SELECT 1`:  false,
		`SELECT 'COPY t TO STDOUT'`:        false,
		`COPYING`:                          false,
		`"COPY" t TO STDOUT`:               false,
		`/* unterminated COPY t TO STDOUT`: false,
		"\u00a0COPY t TO STDOUT":           true,
	} {
		if got := shouldHandleCopyBeforeTranspile(query); got != want {
			t.Errorf("shouldHandleCopyBeforeTranspile(%q) = %v, want %v", query, got, want)
		}
	}
}

func TestCopyOutSelectQueryUsesValidatedNames(t *testing.T) {
	for query, want := range map[string]string{
		`COPY t TO STDOUT`:                           `SELECT * FROM t`,
		`COPY "a b" ("c", d) TO STDOUT (FORMAT csv)`: `SELECT "c", d FROM "a b"`,
		`COPY s.t TO STDOUT`:                         `SELECT * FROM s.t`,
		`COPY (SELECT 1 AS x) TO STDOUT`:             `SELECT 1 AS x`,
		`COPY (SELECT ')') TO STDOUT`:                `SELECT ')'`,
	} {
		stmt, err := parseClientCopyStatement(query)
		if err != nil {
			t.Fatalf("parseClientCopyStatement(%q): %v", query, err)
		}
		if got := copyOutSelectQuery(stmt); got != want {
			t.Errorf("copyOutSelectQuery(%q) = %q, want %q", query, got, want)
		}
	}
}

func newCopyTestConn(t *testing.T) (*clientConn, *bytes.Buffer, *sql.DB) {
	t.Helper()
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var out bytes.Buffer
	return &clientConn{
		writer:   bufio.NewWriter(&out),
		executor: NewLocalExecutor(db),
		server:   &Server{},
		txStatus: txStatusIdle,
		ctx:      context.Background(),
	}, &out, db
}

// handleCopyOut runs a SELECT it builds itself, so it gates that SELECT
// instead of relying on the caller.
func TestHandleCopyOutGatesTheSelectItRuns(t *testing.T) {
	c, out, _ := newCopyTestConn(t)
	file := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(file, []byte("content"), 0o600); err != nil {
		t.Fatal(err)
	}
	query := "COPY (SELECT content FROM read_text('" + file + "')) TO STDOUT"
	if err := c.handleCopyOut(query, strings.ToUpper(query)); err != nil {
		t.Fatalf("handleCopyOut: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, "42501") || !strings.Contains(got, "read_text") || strings.Contains(got, "content\n") {
		t.Fatalf("handleCopyOut output = %q, want a 42501 refusal", got)
	}
}

func TestHandleCopyRefusesLocalOutputBeforeRunning(t *testing.T) {
	c, out, _ := newCopyTestConn(t)
	target := filepath.Join(t.TempDir(), "out.csv")
	query := "COPY (SELECT 1) TO '" + target + "'"
	if err := c.handleCopy(query, strings.ToUpper(query)); err != nil {
		t.Fatalf("handleCopy: %v", err)
	}
	if got := out.String(); !strings.Contains(got, "42501") {
		t.Fatalf("handleCopy output = %q, want a 42501 refusal", got)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("handleCopy wrote %s (stat err %v)", target, err)
	}
}

func TestHandleCopyInRejectsNonIdentifierColumnsBeforeCopyIn(t *testing.T) {
	c, out, _ := newCopyTestConn(t)
	query := "COPY t (a, 1) FROM STDIN"
	if err := c.handleCopy(query, strings.ToUpper(query)); err != nil {
		t.Fatalf("handleCopy: %v", err)
	}
	got := out.String()
	if !strings.Contains(got, "42601") {
		t.Fatalf("handleCopy output = %q, want a 42601 refusal", got)
	}
	// No CopyInResponse ('G') may precede the error.
	if len(got) > 0 && got[0] == 'G' {
		t.Fatalf("server started COPY IN before refusing: %q", got)
	}
}

func TestBuildDuckDBCopyFromSQLEscapesLiterals(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	dir := t.TempDir()

	for _, tc := range []struct {
		opts *CopyFromOptions
		want []string
		data string
	}{
		{&CopyFromOptions{NullString: "it's", Delimiter: ",", Quote: `"`}, []string{`NULL 'it''s'`}, "1,\"x,y\"\n2,it's\n"},
		{&CopyFromOptions{NullString: "", Delimiter: ",", Quote: "'"}, []string{`QUOTE ''''`, `ESCAPE ''''`}, "1,'x,y'\n2,\n"},
	} {
		template := BuildDuckDBCopyFromSQL(`"t"`, "(a, b)", flightclient.CopyFromStdinPathPlaceholder, tc.opts)
		for _, want := range tc.want {
			if !strings.Contains(template, want) {
				t.Errorf("BuildDuckDBCopyFromSQL = %q, missing %q", template, want)
			}
		}
		if err := ValidateCopyFromStdinTextTemplate(template); err != nil {
			t.Fatalf("ValidateCopyFromStdinTextTemplate(%q): %v", template, err)
		}

		// The escaped statement runs, from a path that needs escaping too.
		file := filepath.Join(dir, "in'put.csv")
		if err := os.WriteFile(file, []byte(tc.data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`CREATE OR REPLACE TABLE t (a INTEGER, b VARCHAR)`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(BuildDuckDBCopyFromSQL(`"t"`, "(a, b)", file, tc.opts)); err != nil {
			t.Fatalf("run built COPY: %v", err)
		}
		var b1, b2 sql.NullString
		if err := db.QueryRow(`SELECT (SELECT b FROM t WHERE a = 1), (SELECT b FROM t WHERE a = 2)`).Scan(&b1, &b2); err != nil {
			t.Fatal(err)
		}
		if b1.String != "x,y" || b2.Valid {
			t.Fatalf("rows = %q, %v; want x,y and NULL", b1.String, b2)
		}
	}
}

func TestQuoteSQLIdentifier(t *testing.T) {
	for in, want := range map[string]string{
		"a":     `"a"`,
		`a"b`:   `"a""b"`,
		`") --`: `""") --"`,
		"":      `""`,
		"tablé": `"tablé"`,
	} {
		if got := quoteSQLIdentifier(in); got != want {
			t.Errorf("quoteSQLIdentifier(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestValidateCopyFromStdinTextTemplate(t *testing.T) {
	p := flightclient.CopyFromStdinPathPlaceholder
	built := BuildDuckDBCopyFromSQL("t", "(a, b)", p, &CopyFromOptions{
		Delimiter: "\t", NullString: `\N`, HasHeader: true, Quote: `"`,
	})
	for _, sql := range []string{
		built,
		"COPY t FROM '" + p + "'",
		"COPY t FROM '" + p + "';",
		"COPY \"My T\" (\"a b\", c) FROM '" + p + "' (FORMAT CSV, HEADER false)",
		"COPY db.main.t (a) FROM '" + p + "' (FORMAT CSV, MAX_LINE_SIZE 16777216, NULL '')",
		"COPY read_postgres_binary_staging FROM '" + p + "' (FORMAT CSV)",
	} {
		if err := ValidateCopyFromStdinTextTemplate(sql); err != nil {
			t.Errorf("ValidateCopyFromStdinTextTemplate(%q) = %v, want nil", sql, err)
		}
	}

	for _, sql := range []string{
		"COPY t FROM '" + p + "'; SELECT 1",
		"COPY t FROM '" + p + "' (FORMAT CSV); COPY t FROM '/data/x.csv'",
		"COPY t FROM '/data/x.csv' (FORMAT CSV, COMMENT '" + p + "')",
		"COPY t FROM '" + p + "' (FORMAT CSV, NULL '" + p + "')",
		"COPY t FROM E'" + p + "'",
		"COPY t FROM '" + p + "' || ''",
		"COPY t FROM ('" + p + "')",
		"COPY (SELECT 1) TO '" + p + "'",
		"COPY t TO '" + p + "'",
		"INSERT INTO t SELECT * FROM read_csv('" + p + "')",
		"SELECT * FROM read_text('" + p + "')",
		"COPY t (a, 1) FROM '" + p + "'",
		"COPY t (a) FROM '" + p + "' (FORMAT CSV, x read_text('/data/x'))",
		"COPY t FROM '" + p + "' (FORMAT (SELECT 1))",
		"COPY t FROM '" + p + "' (FORMAT CSV,)",
		"COPY t FROM '" + p + "' (FORMAT CSV) /* unterminated",
		"COPY t FROM '" + p + "' -- \n; SELECT 1",
		"COPY U&\"t\" FROM '" + p + "'",
		"COPY t FROM '" + p + "' (FORMAT CSV, SIZE " + flightclient.CopyFromStdinSizePlaceholder + ")",
		"EXPORT DATABASE '" + p + "'",
		"",
	} {
		if err := ValidateCopyFromStdinTextTemplate(sql); err == nil {
			t.Errorf("ValidateCopyFromStdinTextTemplate(%q) = nil, want an error", sql)
		}
	}
}

func TestValidateCopyFromStdinBinaryTemplate(t *testing.T) {
	p := flightclient.CopyFromStdinPathPlaceholder
	types := []string{"VARCHAR", "BIGINT", "BLOB", "BOOLEAN", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMPTZ"}
	suffix, ok := postgresBinaryInsertSuffix(p, types)
	if !ok {
		t.Fatal("postgresBinaryInsertSuffix: types not supported")
	}
	decimalSuffix, ok := postgresBinaryInsertSuffix(p, []string{"VARCHAR", "DECIMAL(10,2)"})
	if !ok {
		t.Fatal("postgresBinaryInsertSuffix: DECIMAL not supported")
	}

	for _, tc := range []struct {
		sql   string
		types []string
	}{
		{"INSERT INTO t" + suffix, types},
		{"INSERT INTO t (a, b, c, d, e, f, g, h)" + suffix, types},
		{`INSERT INTO "My T" ("a b", c)` + decimalSuffix, []string{"VARCHAR", "DECIMAL(10,2)"}},
		{"INSERT INTO db.main.t" + decimalSuffix, []string{"VARCHAR", "DECIMAL(10,2)"}},
		// The text the existing control plane generates.
		{"INSERT INTO t (a) SELECT * FROM read_postgres_binary('" + p +
			"', columns = {c0: 'BIGINT'}, buffer_size = " + flightclient.CopyFromStdinSizePlaceholder + ")", []string{"BIGINT"}},
	} {
		if err := ValidateCopyFromStdinBinaryTemplate(tc.sql, tc.types); err != nil {
			t.Errorf("ValidateCopyFromStdinBinaryTemplate(%q) = %v, want nil", tc.sql, err)
		}
	}

	for _, tc := range []struct {
		name  string
		sql   string
		types []string
	}{
		{"types do not match the reader columns", "INSERT INTO t" + decimalSuffix, []string{"BIGINT"}},
		{"unsupported type", "INSERT INTO t" + suffix, []string{"INTEGER[]"}},
		{"no types", "INSERT INTO t" + suffix, nil},
		{"no target", "INSERT INTO " + suffix[1:], types},
		{"empty target", "INSERT INTO " + suffix, types},
		{"second statement", "INSERT INTO t" + suffix + "; SELECT 1", types},
		{"expression target", "INSERT INTO t SELECT * FROM read_text('/data/x') UNION ALL" + suffix, types},
		{"comment in target", "INSERT INTO t /*" + suffix + " */" + suffix, types},
		{"line comment in target", "INSERT INTO t --\n" + suffix, types},
		{"non-identifier column", "INSERT INTO t (a, 1)" + suffix, types},
		{"nested parens", "INSERT INTO t ((a))" + suffix, types},
		{"four-part name", "INSERT INTO a.b.c.d" + suffix, types},
		{"unicode name", `INSERT INTO U&"t"` + suffix, types},
		{"unicode space", "INSERT INTO t\u00a0x" + suffix, types},
		{"text COPY", "COPY t FROM '" + p + "'", types},
		{"client reader call", "SELECT * FROM read_postgres_binary('" + p + "', columns = {c0: 'BIGINT'}, buffer_size = " +
			flightclient.CopyFromStdinSizePlaceholder + ")", []string{"BIGINT"}},
		{"placeholder repeated", "INSERT INTO \"" + p + "\"" + suffix, types},
		{"lower-case insert", "insert into t" + suffix, types},
	} {
		if err := ValidateCopyFromStdinBinaryTemplate(tc.sql, tc.types); err == nil {
			t.Errorf("%s: ValidateCopyFromStdinBinaryTemplate(%q) = nil, want an error", tc.name, tc.sql)
		}
	}

	// read_postgres_binary stays blocked for client SQL.
	if err := CheckBlockedFunctions("SELECT * FROM read_postgres_binary('/data/x', columns = {c0: 'BIGINT'})"); err == nil {
		t.Fatal("client read_postgres_binary call passed the gate")
	}
}

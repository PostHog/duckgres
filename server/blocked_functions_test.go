package server

import (
	"bufio"
	"bytes"
	"strings"
	"testing"
)

func TestCheckBlockedFunctionsRejectsAttacks(t *testing.T) {
	blocked := []struct {
		name  string
		query string
		want  string
	}{
		{
			name:  "line comment ended by a carriage return",
			query: "FROM --\r read_text('/proc/self/environ')\n",
			want:  "read_text",
		},
		{
			name:  "no-break space between the name and the parenthesis",
			query: "SELECT * FROM postgres_scan\u00a0('host=x', 'public', 't')",
			want:  "postgres_scan",
		},
		{
			name:  "zero-width space between the name and the parenthesis",
			query: "FROM read_blob\u200b('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "read_text proc environ",
			query: "SELECT * FROM read_text('/proc/self/environ')",
			want:  "read_text",
		},
		{
			name:  "read_blob etc hostname",
			query: "SELECT * FROM read_blob('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "read_blob proc environ",
			query: "SELECT content FROM read_blob('/proc/1/environ')",
			want:  "read_blob",
		},
		{
			name:  "read_blob imds http",
			query: "SELECT * FROM read_blob('http://169.254.169.254/latest/meta-data/')",
			want:  "read_blob",
		},
		{
			name:  "postgres_scan",
			query: "SELECT * FROM postgres_scan('host=shard-001-pooler dbname=postgres', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan",
		},
		{
			name:  "postgres_scan_pushdown",
			query: "SELECT * FROM postgres_scan_pushdown('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan_pushdown",
		},
		{
			name:  "postgres_query",
			query: "SELECT * FROM postgres_query('host=shard-001-pooler', 'SELECT * FROM pg_roles')",
			want:  "postgres_query",
		},
		{
			name:  "postgres_execute via CALL",
			query: "CALL postgres_execute('host=shard-001-pooler', 'SELECT 1')",
			want:  "postgres_execute",
		},
		{
			name:  "postgres_attach via CALL",
			query: "CALL postgres_attach('host=shard-001-pooler')",
			want:  "postgres_attach",
		},
		{
			name:  "postgres_configure_pool",
			query: "SELECT * FROM postgres_configure_pool(catalog_name := '__ducklake_metadata_ducklake')",
			want:  "postgres_configure_pool",
		},
		{
			name:  "read_postgres_binary direct call",
			query: "SELECT * FROM read_postgres_binary('/etc/passwd', columns = {c0: 'VARCHAR'})",
			want:  "read_postgres_binary",
		},
		{
			name:  "mixed case",
			query: "SELECT * FROM PoStGrEs_ScAn('host=x', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan",
		},
		{
			name:  "uppercase READ_BLOB",
			query: "SELECT * FROM READ_BLOB('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "schema qualified main.postgres_scan",
			query: "SELECT * FROM main.postgres_scan('host=x', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan",
		},
		{
			name:  "catalog and schema qualified system.main.read_blob",
			query: "SELECT * FROM system.main.read_blob('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "double quoted identifier",
			query: `SELECT * FROM "postgres_scan"('host=x', 'pg_catalog', 'pg_roles')`,
			want:  "postgres_scan",
		},
		{
			name:  "double quoted schema and function",
			query: `SELECT * FROM "system"."main"."Read_Text"('/proc/self/environ')`,
			want:  "read_text",
		},
		{
			name:  "block comment between name and paren",
			query: "SELECT * FROM postgres_scan /* comment */ ('host=x', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan",
		},
		{
			name:  "nested block comment between name and paren",
			query: "SELECT * FROM read_blob /* outer /* inner */ */ ('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "line comment between name and paren",
			query: "SELECT * FROM read_text -- sneaky\n('/proc/self/environ')",
			want:  "read_text",
		},
		{
			name:  "DuckDB FROM-first syntax",
			query: "FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
			want:  "postgres_scan",
		},
		{
			name:  "DuckDB EXCLUDE syntax (unparseable by pg_query)",
			query: "SELECT * EXCLUDE (x) FROM read_blob('/etc/hostname')",
			want:  "read_blob",
		},
		{
			name:  "inside CTE",
			query: "WITH leaked AS (SELECT * FROM postgres_query('host=x', 'SELECT 1')) SELECT * FROM leaked",
			want:  "postgres_query",
		},
		{
			name:  "inside scalar subquery",
			query: "SELECT (SELECT content FROM read_text('/etc/hostname') LIMIT 1)",
			want:  "read_text",
		},
		{
			name:  "inside COPY TO STDOUT",
			query: "COPY (SELECT * FROM read_blob('/etc/hostname')) TO STDOUT",
			want:  "read_blob",
		},
		{
			name:  "inside DECLARE CURSOR",
			query: "DECLARE cur CURSOR FOR SELECT * FROM postgres_scan('host=x', 'a', 'b')",
			want:  "postgres_scan",
		},
		{
			name:  "second statement in multi-statement batch",
			query: "SELECT 1; SELECT * FROM read_text('/proc/1/environ')",
			want:  "read_text",
		},
		{
			name:  "dynamic SQL bypass via query()",
			query: "SELECT * FROM query('SELECT * FROM ' || 'postgres_' || 'scan(1)')",
			want:  "query",
		},
		{
			name:  "schema qualified query()",
			query: "SELECT * FROM main.query('SELECT 1')",
			want:  "query",
		},
		{
			name:  "comma join with query() aliased with AS",
			query: "SELECT * FROM t, query('SELECT 1') AS q",
			want:  "query",
		},
		{
			name:  "DuckDB FROM-first query()",
			query: "FROM query('SELECT 1')",
			want:  "query",
		},
		{
			name:  "json_execute_serialized_sql dynamic SQL",
			query: "SELECT * FROM json_execute_serialized_sql(replace(json_serialize_sql('SELECT 1')::VARCHAR, 'a', 'b'))",
			want:  "json_execute_serialized_sql",
		},
		{
			name:  "json_execute_serialized_sql via PRAGMA",
			query: "PRAGMA json_execute_serialized_sql('{}')",
			want:  "json_execute_serialized_sql",
		},
		{
			name:  "blocked call in INSERT ... SELECT into a postgres_ table",
			query: "INSERT INTO postgres_events (id) SELECT id FROM postgres_scan('host=shard-001-pooler', 'public', 't')",
			want:  "postgres_scan",
		},
		{
			name:  "blocked call in CREATE TABLE AS",
			query: "CREATE TABLE postgres_copy AS SELECT * FROM postgres_query('host=shard-001-pooler', 'SELECT 1')",
			want:  "postgres_query",
		},
		{
			name:  "COPY of a blocked call to STDOUT is rewritten to SELECT * FROM it",
			query: "COPY postgres_scan('host=shard-001-pooler', 'public', 't') TO STDOUT",
			want:  "postgres_scan",
		},
		{
			name:  "PostgreSQL unicode escaped identifier",
			query: `SELECT * FROM U&"\0072ead_blob"('/etc/hostname')`,
			want:  "read_blob",
		},
	}

	for _, tc := range blocked {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckBlockedFunctions(tc.query)
			if err == nil {
				t.Fatalf("CheckBlockedFunctions(%q) = nil, want error blocking %q", tc.query, tc.want)
			}
			var bfe *BlockedFunctionError
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("CheckBlockedFunctions(%q) error = %q, want mention of %q", tc.query, err.Error(), tc.want)
			}
			_ = bfe
		})
	}
}

func TestCheckBlockedFunctionsAllowsLegitimateSQL(t *testing.T) {
	allowed := []struct {
		name  string
		query string
	}{
		{
			name:  "simple select",
			query: "SELECT 1",
		},
		{
			name:  "single-quoted string containing function name",
			query: "SELECT 'postgres_scan(1)' AS note, 'read_blob(/etc/passwd)' AS note2",
		},
		{
			name:  "escaped single-quoted string",
			query: `SELECT E'foo\'postgres_scan(1)'`,
		},
		{
			name:  "dollar-quoted string",
			query: "SELECT $$read_text('/proc/1/environ')$$, $tag$postgres_query('a','b')$tag$",
		},
		{
			name:  "line comment",
			query: "SELECT 1 -- postgres_scan('a', 'b', 'c')",
		},
		{
			name:  "nested block comment",
			query: "SELECT /* read_blob('/etc/hostname') /* postgres_scan() */ */ 1",
		},
		{
			name:  "column named query in query_log",
			query: "SELECT query, postgres_scan_ms FROM ducklake.system.query_log LIMIT 10",
		},
		{
			name:  "column named read_blob not called",
			query: "SELECT read_blob, read_text FROM my_table",
		},
		{
			name:  "create table named query",
			query: "CREATE TABLE query (id INT, body TEXT)",
		},
		{
			name:  "create schema-qualified table named query",
			query: "CREATE TABLE public.query (id INT, body TEXT)",
		},
		{
			name:  "create table if not exists named query",
			query: "CREATE TABLE IF NOT EXISTS ducklake.main.query (id INT)",
		},
		{
			name:  "insert into table named query with column list",
			query: "INSERT INTO query (id, body) VALUES (1, 'hello')",
		},
		{
			name:  "insert into schema-qualified table named query",
			query: "INSERT INTO main.query (id) VALUES (1)",
		},
		{
			name:  "CTE named query with column list",
			query: "WITH query (a, b) AS (SELECT 1, 2) SELECT * FROM query",
		},
		{
			name:  "second CTE named query with column list",
			query: "WITH first_cte AS (SELECT 1), query (x) AS (SELECT 2) SELECT * FROM query",
		},
		{
			name:  "second CTE named query with MATERIALIZED",
			query: "WITH first_cte AS (SELECT 1), query (x) AS NOT MATERIALIZED (SELECT 2) SELECT * FROM query",
		},
		{
			name:  "read_parquet on s3",
			query: "SELECT count(*) FROM read_parquet('s3://my-bucket/events/*.parquet')",
		},
		{
			name:  "create table with postgres_ prefix",
			query: "CREATE TABLE postgres_events (id INT, label VARCHAR)",
		},
		{
			name:  "create table if not exists with qualified postgres_ prefix",
			query: "CREATE TABLE IF NOT EXISTS ducklake.main.postgres_orders (id INT)",
		},
		{
			name:  "insert into postgres_ table with column list",
			query: "INSERT INTO main.postgres_events (id, label) VALUES (1, 'one')",
		},
		{
			name:  "select from postgres_ table",
			query: "SELECT count(*) FROM postgres_events WHERE id IN (1, 2)",
		},
		{
			name:  "json_serialize_sql without execution",
			query: "SELECT json_serialize_sql('SELECT 1')",
		},
		{
			name:  "USE and SET",
			query: "USE ducklake; SET statement_timeout = '5s';",
		},
	}

	for _, tc := range allowed {
		t.Run(tc.name, func(t *testing.T) {
			if err := CheckBlockedFunctions(tc.query); err != nil {
				t.Errorf("CheckBlockedFunctions(%q) = %v, want nil", tc.query, err)
			}
		})
	}
}

func TestClientConnBlocksDangerousFunctionsForRootAndPassthrough(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		mode := "root"
		if passthrough {
			mode = "passthrough"
		}
		t.Run(mode+"_simple_query", func(t *testing.T) {
			var out bytes.Buffer
			c := &clientConn{
				writer:      bufio.NewWriter(&out),
				txStatus:    txStatusIdle,
				passthrough: passthrough,
				username:    "root",
			}
			// queryAccessPolicy is nil (root / unscoped).
			if err := c.handleQuery([]byte("SELECT * FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')\x00")); err != nil {
				t.Fatalf("handleQuery returned unexpected error: %v", err)
			}
			got := out.String()
			if !strings.Contains(got, "42501") || !strings.Contains(got, "postgres_scan") {
				t.Fatalf("expected 42501 permission error mentioning postgres_scan, got %q", got)
			}
		})

		t.Run(mode+"_extended_parse", func(t *testing.T) {
			var out bytes.Buffer
			c := &clientConn{
				writer:      bufio.NewWriter(&out),
				txStatus:    txStatusIdle,
				passthrough: passthrough,
				username:    "root",
				stmts:       make(map[string]*preparedStmt),
			}
			var body bytes.Buffer
			body.WriteString("s1\x00")
			body.WriteString("SELECT * FROM read_blob('/proc/1/environ')\x00")
			body.Write([]byte{0, 0}) // 0 param types
			c.handleParse(body.Bytes())
			_ = c.writer.Flush()
			got := out.String()
			if !strings.Contains(got, "42501") || !strings.Contains(got, "read_blob") {
				t.Fatalf("expected 42501 permission error mentioning read_blob, got %q", got)
			}
		})
	}
}

// Token-boundary shapes the gate must refuse: as DuckDB lexes each one, it
// calls read_text.
func TestCheckBlockedFunctionsRejectsTokenBoundaryShapes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
	}{
		{"E-string in an argument after a comma join", `FROM (SELECT 1) x, read_text('/f' || left(E'\') AS (', 0))`},
		{"dollar string in an argument after a comma join", `FROM (SELECT 1) x, read_text('/f' || left($$') AS ($$, 0))`},
		{"comma join with an alias column list", `FROM (SELECT 1) x, read_text('/f') AS (a INT)`},
		{"comma join aliased materialized", `FROM (SELECT 1) x, read_text('/f') AS materialized(a)`},
		{"comma join aliased not materialized", `FROM (SELECT 1) x, read_text('/f') AS NOT MATERIALIZED (a)`},
		{"comma join after a CTE list", `WITH a AS (SELECT 1) FROM a, read_text('/f') AS (b INT)`},
		{"CTE-shaped header with a literal column list", `WITH a AS (SELECT 1), read_text ('/f') AS (SELECT 2) SELECT 1`},
		{"WITH ORDINALITY is not a CTE list", `FROM range(3) WITH ORDINALITY AS materialized(a, o), read_text(x) AS (c)`},
		{"non-ASCII dollar tag", `FROM (SELECT $é$'$é$) x, read_text('/f')`},
		{"non-ASCII identifier ending in $$", `SELECT 1 AS é$$, (SELECT content FROM read_text('/f')) AS y --$$`},
		{"non-ASCII identifier before an E-string", `SELECT 1 AS ée'\', (SELECT content FROM read_text('/f')) AS y --'`},
		{"invalid UTF-8 byte inside an identifier", "SELECT 1 AS x\xffe'\\', (SELECT content FROM read_text('/f')) AS y --'"},
		{"non-DuckDB-space character glued to a dollar tag", "SELECT 1 AS x\u0085$a$, (SELECT content FROM read_text('/f')) AS y --$a$"},
		{"unterminated string", `SELECT 'abc`},
		{"unterminated E-string", `SELECT E'abc\'`},
		{"unterminated quoted identifier", `SELECT "abc`},
		{"unterminated dollar string", `SELECT $q$abc`},
		{"unterminated block comment", `SELECT 1 /* read_text('/f')`},
		{"unterminated nested block comment", `SELECT 1 /* /* */ read_text('/f')`},
		{"Unicode-escaped name pg_query cannot parse", `FROM U&"\0072ead_text"('/f')`},
		{"Unicode-escaped name with UESCAPE pg_query cannot parse", `FROM U&"!0072ead_text" UESCAPE '!' ('/f')`},
		{"PRAGMA import_database", `PRAGMA import_database('s3://bucket/dir')`},
		{"CALL import_database", `CALL import_database('s3://bucket/dir')`},
		{"quoted pragma name", `PRAGMA "import_database"('s3://bucket/dir')`},
		{"IMPORT DATABASE", `IMPORT DATABASE 's3://bucket/dir'`},
		{"IMPORT DATABASE in a batch", `SELECT 1; import database 's3://bucket/dir'`},
		{"IMPORT DATABASE after a comment", `/* x */ IMPORT -- y
DATABASE 's3://bucket/dir'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := CheckBlockedFunctions(tc.query); err == nil {
				t.Fatalf("CheckBlockedFunctions(%q) = nil, want a refusal", tc.query)
			} else if !strings.HasPrefix(err.Error(), "permission denied: ") {
				t.Fatalf("CheckBlockedFunctions(%q) = %v, want a permission error", tc.query, err)
			}
		})
	}
}

func TestCheckBlockedFunctionsAllowsLegitimateTokenShapes(t *testing.T) {
	for _, q := range []string{
		"SELECT 'café', \"naïve\", 名前 FROM données WHERE ville = 'Zürich'",
		"SELECT é$$ FROM t",
		"SELECT $é$ read_text('/f') $é$",
		"SELECT 'it''s', E'it\\'s', $$it's$$",
		"SELECT 'multi'\n'line' AS s",
		"SELECT 1 -- trailing comment at end of input",
		"SELECT 1 /* nested /* comment */ */",
		"SELECT 1_000 + 1.5e3 + .5",
		`SELECT U&'d\0061ta' AS x`,
		`SELECT * FROM U&"my_table"`,
		"WITH query (a, b) AS (SELECT 1, 2) SELECT * FROM query",
		"WITH first_cte AS (SELECT 1), query (x) AS (SELECT 2) SELECT * FROM query",
		"WITH first_cte AS (SELECT 1), query (x) AS NOT MATERIALIZED (SELECT 2) SELECT * FROM query",
		"WITH first_cte AS (SELECT 1), query (x) AS MATERIALIZED (SELECT 2) SELECT * FROM query",
		"WITH first_cte AS (SELECT 1), query (x,) AS (SELECT 2) SELECT * FROM query",
		`WITH first_cte AS (SELECT 1), "query" ("x") AS (SELECT 2) SELECT * FROM "query"`,
		"WITH RECURSIVE query(a) USING KEY (a) AS (SELECT 1 UNION SELECT a + 1 FROM query WHERE a < 3) SELECT * FROM query",
		"SELECT * FROM (WITH a AS (SELECT 1), read_text (x) AS (SELECT 2) SELECT * FROM read_text) s",
		"INSERT INTO t WITH a AS (SELECT 1), query (x) AS (SELECT 2) SELECT * FROM query",
		"CREATE VIEW query (a) AS SELECT 1",
		"SELECT CAST(x AS TIMESTAMP WITH TIME ZONE) FROM t",
		"FROM range(3) WITH ORDINALITY AS t(a, o)",
		"COPY t TO STDOUT",
		"COPY (SELECT 1) TO STDOUT (FORMAT csv)",
		"COPY t FROM STDIN (FORMAT binary)",
		"COPY (SELECT 1) TO 's3://bucket/out.parquet' (FORMAT parquet)",
		"EXPORT DATABASE 's3://bucket/export' (FORMAT parquet)",
		"SELECT 1 AS import, 2 AS copy",
	} {
		if err := CheckBlockedFunctions(q); err != nil {
			t.Errorf("CheckBlockedFunctions(%q) = %v, want nil", q, err)
		}
	}
}

func TestTokenizeSQLMatchesEngineBoundaries(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{`a.b("c")`, []string{"a", ".", "b", "(", `"c"`, ")"}},
		{`é$$ x`, []string{"é$$", "x"}},
		{`$é$ x $é$ y`, []string{"$é$ x $é$", "y"}},
		{`1_000e'\''`, []string{"1_000", `e'\''`}},
		{`1e5x`, []string{"1e5", "x"}},
		{`1..2`, []string{"1", ".", ".2"}},
		{"'a' -- c\n 'b' x", []string{"'a' -- c\n 'b'", "x"}},
		{"'a' 'b'", []string{"'a'", "'b'"}},
		{"E'\\'' x", []string{"E'\\''", "x"}},
		{`U&"x" UESCAPE '!'`, []string{`U&"x"`, "UESCAPE", "'!'"}},
		{"$1 ?2 $a", []string{"$1", "?2", "$", "a"}},
		{"x /* a /* b */ c */ y -- z", []string{"x", "y"}},
	} {
		toks, err := tokenizeSQL(tc.query)
		if err != nil {
			t.Errorf("tokenizeSQL(%q): %v", tc.query, err)
			continue
		}
		var got []string
		for _, tok := range toks {
			got = append(got, tc.query[tok.start:tok.end])
		}
		if strings.Join(got, "|") != strings.Join(tc.want, "|") {
			t.Errorf("tokenizeSQL(%q) = %q, want %q", tc.query, got, tc.want)
		}
	}
}

// duckdbParserView ports DuckDB's Unicode-space stripping, which skips what it
// believes is quoted or commented and repeats until nothing changes.
func TestDuckDBParserView(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"SELECT\u00a01", "SELECT 1"},
		{"SELECT '\u00a0'\u3000x", "SELECT '\u00a0' x"},
		{"SELECT \"\u2003\"\u2003x", "SELECT \"\u2003\" x"},
		{"SELECT 1 --\u00a0\n\u00a0x", "SELECT 1 --\u00a0\n x"},
		{"SELECT /*\u00a0*/ 1", "SELECT /* */ 1"},
		{"SELECT x\u0085y", "SELECT x\u0085y"},
		// The closing tag's last '$' is read again as a new tag start, so the
		// space after it is taken for part of a tag and kept.
		{"SELECT $a$\u00a0$a$\u00a0x", "SELECT $a$\u00a0$a$\u00a0x"},
		{"SELECT $a$\u00a0$a$ \u00a0x", "SELECT $a$\u00a0$a$  x"},
		{"x\u00a0", "x\u00a0"},
	} {
		if got := duckdbParserView(tc.in); got != tc.want {
			t.Errorf("duckdbParserView(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

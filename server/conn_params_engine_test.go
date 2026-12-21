package server

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/posthog/duckgres/server/sqlcore"
)

// substitutingExecutor runs statements on a real DuckDB the way the Flight
// executor does: arguments are substituted into the statement text
// (sqlcore.SubstituteArgs) and the result runs without bind parameters.
type substitutingExecutor struct {
	*LocalExecutor
	executed []string
}

func (e *substitutingExecutor) substitute(q string, args []any) (string, error) {
	if len(args) > 0 {
		s, err := sqlcore.SubstituteArgs(q, args)
		if err != nil {
			return "", err
		}
		q = s
	}
	e.executed = append(e.executed, q)
	return q, nil
}

func (e *substitutingExecutor) QueryContext(ctx context.Context, q string, args ...any) (RowSet, error) {
	q, err := e.substitute(q, args)
	if err != nil {
		return nil, err
	}
	return e.LocalExecutor.QueryContext(ctx, q)
}

func (e *substitutingExecutor) ExecContext(ctx context.Context, q string, args ...any) (ExecResult, error) {
	q, err := e.substitute(q, args)
	if err != nil {
		return nil, err
	}
	return e.LocalExecutor.ExecContext(ctx, q)
}

func (e *substitutingExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}

func (e *substitutingExecutor) Exec(q string, args ...any) (ExecResult, error) {
	return e.ExecContext(context.Background(), q, args...)
}

// A read-only session limited to one schema can only run statements its
// policy approved at Parse: bound values stay data (they never add a
// statement, a relation or a write), surplus values are refused, and a table
// in another schema is never read.
func TestReadOnlySessionBoundValuesStayData(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"CREATE SCHEMA allowed",
		"CREATE TABLE allowed.probe(value VARCHAR)",
		"INSERT INTO allowed.probe VALUES ('own row')",
		"CREATE SCHEMA other",
		"CREATE TABLE other.probe(value VARCHAR)",
		"INSERT INTO other.probe VALUES ('other schema row')",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	c, out, cleanup := newPortalSuspConn(t)
	t.Cleanup(cleanup)
	ex := &substitutingExecutor{LocalExecutor: NewLocalExecutor(db)}
	c.executor = ex
	c.queryAccessPolicy = &QueryAccessPolicy{ReadOnly: true, AllowedSchemas: []string{"allowed"}}

	var seen []paramWireMsg
	run := func(query string, values ...[]byte) ([]paramWireMsg, string) {
		t.Helper()
		c.ignoreTillSync = false
		c.txStatus = txStatusIdle
		_ = c.runExtendedQueryMessage(c.handleParse, parseMsgBody("s", query))
		_ = c.runExtendedQueryMessage(c.handleBind, bindMsgBody("p", "s", values...))
		_ = c.runExtendedQueryMessage(c.handleExecute, portalExecBody("p", 0))
		msgs := readWire(t, c, out)
		seen = append(seen, msgs...)
		return msgs, wireErrorCode(msgs)
	}
	dataRows := func(msgs []paramWireMsg) []string {
		var rows []string
		for _, m := range msgs {
			if m.typ == 'D' {
				rows = append(rows, string(m.payload))
			}
		}
		return rows
	}

	// The policy itself still applies at Parse.
	if _, code := run("SELECT value FROM other.probe"); code != "42501" {
		t.Fatalf("direct read of another schema: error %q, want 42501", code)
	}

	// Values containing SQL syntax characters: quotes, comment markers,
	// dollar quotes, placeholders, backslashes and statement separators.
	values := []string{
		"it's",
		"a'b'c",
		"-- dashes",
		"/* slash star */",
		"*/",
		"$2",
		"?",
		`\'`,
		"$$ dollars $$",
		"x; y",
	}
	for _, v := range values {
		msgs, code := run("SELECT value FROM allowed.probe WHERE value <> $1", []byte(v))
		if code != "" {
			t.Fatalf("bound value %q: error %s", v, code)
		}
		rows := dataRows(msgs)
		if len(rows) != 1 || !strings.Contains(rows[0], "own row") {
			t.Fatalf("bound value %q: rows %q, want exactly the allowed schema's own row", v, rows)
		}

		// The value comes back unchanged when selected directly.
		msgs, code = run("SELECT $1::VARCHAR AS v", []byte(v))
		if code != "" {
			t.Fatalf("echo %q: error %s", v, code)
		}
		if rows := dataRows(msgs); len(rows) != 1 || !strings.Contains(rows[0], v) {
			t.Fatalf("echo %q: rows %q", v, rows)
		}
	}

	// Surplus values for statements with no parameters are refused before
	// anything runs, including a placeholder that only appears in a string.
	before := len(ex.executed)
	for _, q := range []string{"SELECT 1 AS v", "SELECT '$1' AS v FROM allowed.probe"} {
		if _, code := run(q, []byte("5")); code != "08P01" {
			t.Fatalf("%q with a surplus value: error %q, want 08P01", q, code)
		}
	}
	if len(ex.executed) != before {
		t.Fatalf("refused Binds ran statements: %q", ex.executed[before:])
	}

	// Every executed statement references only the allowed schema outside
	// string literals, and the allowed schema's table is intact.
	for _, q := range ex.executed {
		toks, err := sqlcore.LexSQL(q)
		if err != nil {
			t.Fatalf("executed statement does not lex: %v", err)
		}
		for _, tok := range toks {
			if tok.Kind == sqlcore.TokIdent && strings.EqualFold(q[tok.Start:tok.End], "other") {
				t.Fatalf("executed statement references the other schema: %q", q)
			}
		}
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM allowed.probe").Scan(&n); err != nil || n != 1 {
		t.Fatalf("allowed.probe has %d rows (%v), want 1", n, err)
	}
	for _, m := range seen {
		if bytes.Contains(m.payload, []byte("other schema row")) {
			t.Fatalf("unexpected row returned from another schema: %c %q", m.typ, m.payload)
		}
	}
}

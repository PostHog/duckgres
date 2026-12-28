package server

import (
	"bytes"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/posthog/duckgres/server/wire"
)

// scopedSession is a client connection on a real DuckDB that holds the tables
// of two projects. The session may be limited to `team_42` by its policy.
type scopedSession struct {
	db   *sql.DB
	conn *clientConn
	out  *bytes.Buffer
	exec *substitutingExecutor
}

func newScopedSession(t *testing.T, policy *QueryAccessPolicy) *scopedSession {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	for _, stmt := range []string{
		"ATTACH ':memory:' AS ducklake",
		"USE ducklake.main",
		"CREATE SCHEMA team_42",
		"CREATE TABLE team_42.events AS SELECT 'own row' AS value",
		"CREATE SCHEMA team_7",
		"CREATE TABLE team_7.events AS SELECT 'other project row' AS value",
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	exec := &substitutingExecutor{LocalExecutor: NewLocalExecutor(db)}
	c, out := newPipelineConn(t, exec)
	c.queryAccessPolicy = policy
	return &scopedSession{db: db, conn: c, out: out, exec: exec}
}

// assertOtherProjectUntouched looks at the engine itself: a SQLSTATE alone does
// not prove that a statement had no effect.
func (s *scopedSession) assertOtherProjectUntouched(t *testing.T) {
	t.Helper()
	var tables, value string
	if err := s.db.QueryRow(`SELECT string_agg(table_name, ',' ORDER BY table_name)
		FROM information_schema.tables WHERE table_schema = 'team_7'`).Scan(&tables); err != nil || tables != "events" {
		t.Errorf("tables of the other project = %q, %v; want only events", tables, err)
	}
	if err := s.db.QueryRow("SELECT string_agg(value, ',') FROM team_7.events").Scan(&value); err != nil || value != "other project row" {
		t.Errorf("rows of the other project = %q, %v", value, err)
	}
	if bytes.Contains(s.out.Bytes(), []byte("other project row")) {
		t.Error("the client received a row of the other project")
	}
}

// clientProtocols sends one query the ways a client can.
var clientProtocols = map[string]func(query string) [][]byte{
	"simple": func(query string) [][]byte { return [][]byte{queryFrame(query)} },
	"extended": func(query string) [][]byte {
		return [][]byte{
			parseFrame("", query), bindFrame("", ""), describePortalFrame(""), executeFrame(""),
			pgFrame(wire.MsgSync, nil),
		}
	},
}

func scopedPolicies() map[string]*QueryAccessPolicy {
	return map[string]*QueryAccessPolicy{
		"reader": {ReadOnly: true, AllowedSchemas: []string{"team_42"}},
		"user":   {AllowedSchemas: []string{"team_42"}},
	}
}

// Statements hidden from one scanner by the way a comment ends. Each reaches
// another project's table if any routing step reads the query differently from
// the policy.
var hiddenStatements = map[string]string{
	"line comment ended by CR before USE":     "-- a\rDROP TABLE team_7.events; --\nUSE ducklake",
	"line comment ended by CR, create":        "-- a\rCREATE OR REPLACE TABLE team_7.clobber AS SELECT 1 AS a; --\nUSE ducklake",
	"line comment ended by CR, read":          "-- a\rSELECT value FROM team_7.events; --\nUSE ducklake",
	"statement after a CR inside USE":         "USE ducklake --\r;DROP/**/TABLE/**/team_7.events",
	"statement glued to USE":                  "USE ducklake;DROP/**/TABLE/**/team_7.events",
	"nested block comment before USE":         "/* /* */ */ DROP TABLE team_7.events; /* */ USE ducklake",
	"nested block comment, create or replace": "/* /* */ CREATE OR REPLACE TABLE team_7.clobber AS SELECT 1 AS a -- */ SELECT 1 AS b",
	"nested block comment, replace":           "/* /* */ CREATE OR REPLACE TABLE team_7.events AS SELECT 1 AS a -- */ SELECT 1 AS b",
	"nested block comment, show create":       "/* /* */ SHOW CREATE TABLE team_7.events -- */ SELECT 1 AS b",
	"unterminated block comment":              "/* /* */ CREATE OR REPLACE TABLE team_7.clobber AS SELECT 1 AS a",
	"create or replace after CR":              "--\rCREATE OR REPLACE TABLE team_7.clobber AS SELECT 1 AS a --\n",
}

func TestScopedSessionNeverRunsHiddenStatements(t *testing.T) {
	for policyName, policy := range scopedPolicies() {
		for protocol, frames := range clientProtocols {
			for name, query := range hiddenStatements {
				t.Run(fmt.Sprintf("%s/%s/%s", policyName, protocol, name), func(t *testing.T) {
					s := newScopedSession(t, policy)
					runPipeline(t, s.conn, s.out, frames(query)...)
					s.assertOtherProjectUntouched(t)
					for _, sql := range s.exec.executed {
						if strings.Contains(sql, "team_7") && !s.isComment(t, sql) {
							t.Errorf("the engine received %q", sql)
						}
					}
				})
			}
		}
	}
}

// isComment reports whether the engine's own lexer sees no mention of the other
// project outside comments.
func (s *scopedSession) isComment(t *testing.T, query string) bool {
	t.Helper()
	toks, err := tokenizeSQL(duckdbParserView(query))
	if err != nil {
		return false
	}
	for _, tok := range toks {
		if strings.Contains(tok.value, "team_7") {
			return false
		}
	}
	return true
}

// pg_query sees one column reference and no relation in these; DuckDB reads the
// other project's table.
func TestScopedSessionCannotHideRelationInUnicodeSpaces(t *testing.T) {
	for policyName, policy := range scopedPolicies() {
		for protocol, frames := range clientProtocols {
			for _, space := range []string{"\u00a0", "\u200b", "\u3000", "\ufeff"} {
				query := "SELECT events.value" + space + "FROM" + space + "team_7.events"
				t.Run(fmt.Sprintf("%s/%s/%+q", policyName, protocol, space), func(t *testing.T) {
					s := newScopedSession(t, policy)
					runPipeline(t, s.conn, s.out, frames(query)...)
					if codes := errorCodes(t, s.out.Bytes()); strings.Join(codes, ",") != "42501" {
						t.Errorf("errors = %v, want one 42501", codes)
					}
					if len(s.exec.executed) != 0 {
						t.Errorf("the engine received %q", s.exec.executed)
					}
					s.assertOtherProjectUntouched(t)
				})
			}
		}
		t.Run(policyName+"/own table", func(t *testing.T) {
			s := newScopedSession(t, policy)
			runPipeline(t, s.conn, s.out, queryFrame("SELECT events.value\u00a0FROM\u00a0team_42.events"))
			if !bytes.Contains(s.out.Bytes(), []byte("own row")) {
				t.Errorf("errors = %v; the session's own table must stay readable", errorCodes(t, s.out.Bytes()))
			}
		})
	}
}

// Whatever a scoped client's USE looks like, the engine gets the text the
// server built.
func TestScopedSessionUseIsServerBuilt(t *testing.T) {
	for policyName, policy := range scopedPolicies() {
		for protocol, frames := range clientProtocols {
			for _, query := range []string{
				"USE ducklake",
				"use \"ducklake\" ;",
				"USE --\rducklake",
				"/* /* */ */ USE ducklake -- x",
				"\vUSE\u00a0ducklake",
			} {
				t.Run(fmt.Sprintf("%s/%s/%q", policyName, protocol, query), func(t *testing.T) {
					s := newScopedSession(t, policy)
					runPipeline(t, s.conn, s.out, append(frames(query), queryFrame("SELECT value FROM team_42.events"))...)
					if codes := errorCodes(t, s.out.Bytes()); len(codes) != 0 {
						t.Fatalf("errors = %v, want none", codes)
					}
					uses := 0
					for _, sql := range s.exec.executed {
						if strings.Contains(strings.ToUpper(sql), "USE") {
							uses++
							if sql != "USE ducklake.main" && sql != "USE ducklake" {
								t.Errorf("the engine received %q, want the server-built USE", sql)
							}
						}
					}
					if uses == 0 {
						t.Error("USE never reached the engine")
					}
					if !bytes.Contains(s.out.Bytes(), []byte("own row")) {
						t.Error("the session cannot read its own table after USE")
					}
				})
			}
		}
	}
}

// DuckDB-only syntax cannot be checked against the policy, so a scoped session
// gets an error for it on every route, and stays usable.
func TestScopedSessionRunsNothingThePolicyCannotParse(t *testing.T) {
	for policyName, policy := range scopedPolicies() {
		for protocol, frames := range clientProtocols {
			for _, query := range []string{
				"SHOW CREATE TABLE team_42.events",
				"CREATE OR REPLACE TABLE team_42.events AS SELECT 1 AS a",
				"FROM team_42.events",
				"SELECT 1; CREATE OR REPLACE TABLE team_42.events AS SELECT 1 AS a",
			} {
				t.Run(fmt.Sprintf("%s/%s/%s", policyName, protocol, query), func(t *testing.T) {
					s := newScopedSession(t, policy)
					runPipeline(t, s.conn, s.out, append(frames(query), queryFrame("SELECT value FROM team_42.events"))...)
					if codes := errorCodes(t, s.out.Bytes()); strings.Join(codes, ",") != "42501" {
						t.Fatalf("errors = %v, want one 42501", codes)
					}
					if !bytes.Contains(s.out.Bytes(), []byte("own row")) {
						t.Error("the session is not usable after the refusal")
					}
				})
			}
		}
	}
}

// The policy is applied to each statement of a batch as it runs, not only to
// the batch as it arrived.
func TestBatchStatementsAreAuthorizedAgain(t *testing.T) {
	for policyName, policy := range scopedPolicies() {
		t.Run(policyName, func(t *testing.T) {
			s := newScopedSession(t, policy)
			errSent, fatalErr := s.conn.executeSingleStatement("SELECT value FROM team_7.events")
			if !errSent || fatalErr != nil {
				t.Fatalf("executeSingleStatement = %v, %v; want a refusal", errSent, fatalErr)
			}
			_ = s.conn.writer.Flush()
			requireError(t, s.out.Bytes(), "42501")
			if len(s.exec.executed) != 0 {
				t.Errorf("the engine received %q", s.exec.executed)
			}
			s.assertOtherProjectUntouched(t)
		})
	}
}

// The blocked-function gate covers every session, so an unscoped one must not
// reach a blocked function through a statement hidden from the gate either.
func TestUnscopedSessionCannotHideBlockedFunction(t *testing.T) {
	for protocol, frames := range clientProtocols {
		for name, query := range map[string]string{
			"nested block comment": "/* /* */ CREATE OR REPLACE TABLE stolen AS SELECT * FROM read_text('/etc/hosts') -- */ SELECT 1 AS a",
			"unterminated comment": "/* /* */ CREATE OR REPLACE TABLE stolen AS SELECT * FROM read_text('/etc/hosts')",
			"CR line comment":      "--\rCREATE OR REPLACE TABLE stolen AS SELECT * FROM read_text('/etc/hosts') --\n",
		} {
			t.Run(protocol+"/"+name, func(t *testing.T) {
				s := newScopedSession(t, nil)
				runPipeline(t, s.conn, s.out, frames(query)...)
				var stolen int
				if err := s.db.QueryRow("SELECT count(*) FROM information_schema.tables WHERE table_name = 'stolen'").Scan(&stolen); err != nil || stolen != 0 {
					t.Errorf("stolen tables = %d, %v; the hidden statement ran", stolen, err)
				}
			})
		}
	}
}

// An unscoped session keeps the DuckDB-only syntax.
func TestUnscopedSessionKeepsNativeSyntax(t *testing.T) {
	for protocol, frames := range clientProtocols {
		for _, query := range []string{
			"-- setup\rCREATE OR REPLACE TABLE team_7.events AS SELECT 'replaced' AS value",
			"/* a /* b */ c */ CREATE OR REPLACE TABLE team_7.events AS SELECT 'replaced' AS value",
		} {
			t.Run(fmt.Sprintf("%s/%q", protocol, query), func(t *testing.T) {
				s := newScopedSession(t, nil)
				runPipeline(t, s.conn, s.out, append(frames(query), queryFrame("SELECT value FROM team_7.events"))...)
				if codes := errorCodes(t, s.out.Bytes()); len(codes) != 0 {
					t.Fatalf("errors = %v, want none", codes)
				}
				if !bytes.Contains(s.out.Bytes(), []byte("replaced")) {
					t.Error("the table was not replaced")
				}
			})
		}
	}
}

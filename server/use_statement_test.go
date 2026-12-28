package server

import (
	"errors"
	"testing"
)

func TestParseUseStatement(t *testing.T) {
	for query, want := range map[string]struct {
		stmt  useStatement
		isUse bool
	}{
		"USE ducklake":              {useStatement{exact: true, target: "ducklake"}, true},
		"/**/use \"Duck\"\"Lake\";": {useStatement{exact: true, target: `Duck"Lake`, semicolon: true}, true},
		"--\rUSE\u00a0ducklake":     {useStatement{exact: true, target: "ducklake"}, true},
		"USE":                       {useStatement{}, true},
		"USE a.b":                   {useStatement{}, true},
		"USE a; SELECT 1":           {useStatement{}, true},
		"USE a;;":                   {useStatement{}, true},
		"USE 'a":                    {useStatement{}, true},
		"USE a\u200db":              {useStatement{}, true}, // the views disagree
		"USER":                      {useStatement{}, false},
		"USE\u00e9 a":               {useStatement{}, false},
		"SELECT 1 /* USE a */":      {useStatement{}, false},
		"/* USE a":                  {useStatement{}, false},
		"":                          {useStatement{}, false},
	} {
		if stmt, isUse := parseUseStatement(query); stmt != want.stmt || isUse != want.isUse {
			t.Errorf("parseUseStatement(%q) = %+v, %v; want %+v, %v", query, stmt, isUse, want.stmt, want.isUse)
		}
	}
}

// The gate runs again on what the transpiler returns, unless that is the text
// the gate already passed.
func TestTranspileClientSQLGatesItsOutput(t *testing.T) {
	c, _ := newPipelineConn(t, nil)
	const blocked = "SELECT * FROM read_text('/etc/hosts')"
	var refused *rewriteRefusedError

	// Deparsed text was never gated in this form.
	if _, err := c.transpileClientSQL(blocked, false, false); !errors.As(err, &refused) {
		t.Fatalf("ungated query: err = %v, want a refusal", err)
	}
	if code, _ := errorResponseFor(refused, "42601", "syntax error"); code != "42501" {
		t.Errorf("SQLSTATE = %s, want 42501", code)
	}
	// Gated, but the transpiler rewrites it.
	if _, err := c.transpileClientSQL(blocked+" WHERE 'a'::regclass IS NOT NULL", false, true); !errors.As(err, &refused) {
		t.Errorf("rewritten query: err = %v, want a refusal", err)
	}

	// SQL the server writes itself passes.
	for _, query := range []string{
		"SELECT 1",
		"SHOW CREATE TABLE t",
		"CREATE OR REPLACE TABLE t AS SELECT 1 AS a",
		"WITH d AS (DELETE FROM t WHERE a = 1 RETURNING *) INSERT INTO u SELECT * FROM d",
		"SELECT 'a'::regclass",
		"SELECT * FROM pg_catalog.pg_class",
	} {
		for _, gated := range []bool{false, true} {
			if _, err := c.transpileClientSQL(query, false, gated); err != nil {
				t.Errorf("transpileClientSQL(%q, gated=%v): %v", query, gated, err)
			}
		}
	}
}

func TestTranspileClientSQLForScopedSession(t *testing.T) {
	c, _ := newPipelineConn(t, nil)
	c.queryAccessPolicy = &QueryAccessPolicy{AllowedSchemas: []string{"team_42"}}

	res, err := c.transpileClientSQL(canonicalProjectUse, false, false)
	if err != nil || res.SQL != canonicalProjectUse || res.FallbackToNative {
		t.Fatalf("server-built USE = %+v, %v", res, err)
	}
	// No pre-parse rewrite, and a parse failure is an error, not a fallback.
	const showCreate = "SHOW CREATE TABLE team_42.events"
	if res, err := c.transpileClientSQL(showCreate, false, false); err == nil && res.SQL != showCreate {
		t.Errorf("SHOW CREATE TABLE was rewritten to %q", res.SQL)
	}
	if res, err := c.transpileClientSQL("SELECT * EXCLUDE (a) FROM pg_catalog.pg_class", false, false); err == nil {
		t.Errorf("DuckDB-only syntax = %+v; want the parse error", res)
	}
}

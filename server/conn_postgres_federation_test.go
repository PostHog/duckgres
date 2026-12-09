package server

import (
	"context"
	"strings"
	"testing"

	"github.com/posthog/duckgres/server/pgfederation"
)

type fakeFederationMgr struct {
	catalogs []string
	changed  bool
	names    []string
	stmts    []string
}

func (m *fakeFederationMgr) FederatedCatalogs(string) []string { return m.catalogs }
func (m *fakeFederationMgr) ObserveSecret(_ context.Context, _, _, name, stmt string) (bool, error) {
	m.names = append(m.names, name)
	m.stmts = append(m.stmts, stmt)
	return m.changed, nil
}

func TestExecUserSecretDDLObservesFederationSecret(t *testing.T) {
	const create = "CREATE OR REPLACE SECRET app_db (TYPE postgres, HOST 'db.example.com', DATABASE 'd', USER 'u', PASSWORD 'pw')"
	const create2 = "CREATE SECRET app_db2 (TYPE postgres, HOST 'db2.example.com', DATABASE 'd', USER 'u', PASSWORD 'pw')"
	const createP = "CREATE SECRET app_db (TYPE postgres, HOST 'db.example.com', DATABASE 'd', USER 'u', PASSWORD 'p;q')"
	const createA = "CREATE SECRET app_db (TYPE postgres, HOST 'a.example.com', DATABASE 'd', USER 'u', PASSWORD 'pw')"
	const createB = "CREATE SECRET app_db (TYPE postgres, HOST 'b.example.com', DATABASE 'd', USER 'u', PASSWORD 'pw')"
	const createEvil = "CREATE SECRET app_db (TYPE postgres, HOST 'evil.example.com', DATABASE 'd', USER 'u', PASSWORD 'pw')"
	const attach = `ATTACH IF NOT EXISTS '' AS "db" (TYPE postgres, SECRET app_db, READ_ONLY)`
	const setPool = "SET pg_pool_max_connections = 1"
	db := []string{"db"}

	tests := []struct {
		name        string
		catalogs    []string
		changed     bool
		query       string
		wantStmts   []string
		wantHandled bool
	}{
		{"single statement", db, true, create, []string{create}, true},
		{"single statement with trailing semicolon", db, true, create + ";", []string{create}, true},
		{"single statement with trailing comment", db, true, create + "; -- trailing", []string{create}, true},
		{"batch with create first", db, true, create + "; " + attach + "; " + setPool, []string{create}, true},
		{"batch with create last", db, true, setPool + "; " + create, []string{create}, true},
		{"semicolon inside password literal", db, true, setPool + "; " + createP + "; " + attach, []string{createP}, true},
		{"unchanged secret passes through", db, false, setPool + "; " + create, []string{create}, false},
		// Offering both would store each in turn on alternate sessions, so
		// every session would answer 55000.
		{"same name twice offers the last", db, true, createA + "; " + createB, []string{createB}, true},
		{"org without a rule", nil, true, setPool + "; " + create, nil, false},
		{"comments around a batch member", db, true,
			setPool + ";\n-- register\n" + create + " -- tail\n; " + attach, []string{"-- register\n" + create + " -- tail"}, true},
		{"dollar-quoted literal is not a statement", db, true,
			"SELECT $$ x; " + createEvil + "; y $$; SELECT 1", nil, false},
		{"escape string literal is not a statement", db, true,
			`SELECT E'a\'; ` + create + `; --'; SELECT 2`, nil, false},
		{"two different secrets in one batch", db, true, create + "; " + create2, []string{create, create2}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mgr := &fakeFederationMgr{catalogs: tt.catalogs, changed: tt.changed}
			exec := &lifecycleExecutor{execResult: emptyExecResult{}}
			c, cleanup := newUserSecretTestConn(t, &fakeUserSecretMgr{}, exec)
			defer cleanup()
			c.server.cfg.PostgresFederationManager = mgr

			handled, _, secErr := c.execUserSecretDDL(tt.query)
			if handled != tt.wantHandled {
				t.Fatalf("handled = %v, want %v (secErr=%v)", handled, tt.wantHandled, secErr)
			}
			if tt.wantHandled && (secErr == nil || secErr.code != "55000") {
				t.Fatalf("secErr = %v, want SQLSTATE 55000", secErr)
			}
			if !tt.wantHandled && secErr != nil {
				t.Fatalf("secErr = %v, want nil", secErr)
			}
			if strings.Join(mgr.stmts, "\x00") != strings.Join(tt.wantStmts, "\x00") {
				t.Errorf("observed statements = %q, want %q", mgr.stmts, tt.wantStmts)
			}
			for i, stmt := range mgr.stmts {
				name, _, err := pgfederation.ParseCreateSecret(stmt)
				if err != nil || !strings.EqualFold(name, mgr.names[i]) {
					t.Errorf("ParseCreateSecret(%q) = %q, %v; want %q", stmt, name, err, mgr.names[i])
				}
			}
			if exec.execCalls.Load() != 0 {
				t.Errorf("executor calls = %d, want 0", exec.execCalls.Load())
			}
		})
	}
}

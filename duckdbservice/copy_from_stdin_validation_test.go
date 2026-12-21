package duckdbservice

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/posthog/duckgres/server/flightclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The worker validates the COPY statement it receives before it spools a
// byte, whatever the control plane sent.
func TestDoCopyFromStdinRejectsUnvalidatedTextStatements(t *testing.T) {
	p := flightclient.CopyFromStdinPathPlaceholder
	for _, copySQL := range []string{
		"COPY t FROM '" + p + "' (FORMAT CSV); SELECT 1",
		"COPY t FROM '" + p + "' (FORMAT CSV); COPY (SELECT 1) TO '/tmp/out.csv'",
		"COPY t (a) FROM '" + p + "' (FORMAT CSV, x read_text('/data/x'))",
		"COPY t FROM '/data/in.csv' (FORMAT CSV, NULL '" + p + "')",
		"COPY (SELECT 1) TO '" + p + "'",
		"COPY t (a, 1) FROM '" + p + "'",
		"COPY t FROM '" + p + "' /* unterminated",
		"COPY t FROM E'" + p + "'",
	} {
		t.Run(copySQL, func(t *testing.T) {
			tmpDir := useIsolatedWorkerCopyTempDir(t)
			session, cleanup := newSessionWithInMemoryDuckDB(t)
			defer cleanup()
			handler := &FlightSQLHandler{pool: &SessionPool{sessions: map[string]*Session{session.ID: session}}}
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-duckgres-session", session.ID))
			first := &flight.FlightData{
				FlightDescriptor: &flight.FlightDescriptor{
					Type: flight.DescriptorPATH,
					Path: []string{flightclient.CopyFromStdinDescriptorPath},
					Cmd:  []byte(copySQL),
				},
			}
			stream := &fakeDoPutStream{ctx: ctx, inbound: []*flight.FlightData{{DataBody: []byte("1,one\n")}}}
			err := handler.doCopyFromStdin(ctx, first, stream)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "rejected COPY statement") {
				t.Fatalf("doCopyFromStdin() error = %v, want a rejected COPY statement", err)
			}
			if len(stream.outbound) != 0 {
				t.Fatalf("worker sent %d results for a rejected statement", len(stream.outbound))
			}
			var rows int
			if err := session.Conn.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if rows != 0 {
				t.Fatalf("rows inserted by a rejected statement = %d", rows)
			}
			assertNoWorkerCopyTempfiles(t, tmpDir)
		})
	}
}

func TestDoCopyFromStdinRejectsUnvalidatedBinaryStatements(t *testing.T) {
	p := flightclient.CopyFromStdinPathPlaceholder
	size := flightclient.CopyFromStdinSizePlaceholder
	reader := " SELECT * FROM read_postgres_binary('" + p + "', columns = {c0: 'BIGINT'}, buffer_size = " + size + ")"
	for _, tc := range []struct {
		name    string
		copySQL string
		types   []string
	}{
		{"types differ from the reader columns", "INSERT INTO t (a)" + reader, []string{"VARCHAR"}},
		{"query in the target", "INSERT INTO t (a) SELECT * FROM read_text('/data/x') UNION ALL" + reader, []string{"BIGINT"}},
		{"comment in the target", "INSERT INTO t /*" + reader + " */" + reader, []string{"BIGINT"}},
		{"second statement", "INSERT INTO t (a)" + reader + "; SELECT 1", []string{"BIGINT"}},
		{"different reader options", "INSERT INTO t (a) SELECT * FROM read_postgres_binary('" + p +
			"', columns = {c0: 'BIGINT'}, buffer_size = " + size + ", extra = 1)", []string{"BIGINT"}},
		{"text COPY sent as binary", "COPY t FROM '" + p + "' (FORMAT CSV)", []string{"BIGINT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := useIsolatedWorkerCopyTempDir(t)
			session, cleanup := newSessionWithInMemoryDuckDB(t)
			defer cleanup()
			handler := &FlightSQLHandler{pool: &SessionPool{sessions: map[string]*Session{session.ID: session}}}
			ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-duckgres-session", session.ID))
			first, stream := newPostgresBinaryCopyFixture(t, ctx, tc.copySQL, tc.types, []byte("PGCOPY"))
			err := handler.doCopyFromStdin(ctx, first, stream)
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "rejected COPY statement") {
				t.Fatalf("doCopyFromStdin() error = %v, want a rejected COPY statement", err)
			}
			if len(stream.outbound) != 0 {
				t.Fatalf("worker sent %d results for a rejected statement", len(stream.outbound))
			}
			assertNoWorkerCopyTempfiles(t, tmpDir)
		})
	}
}

func TestValidateCopyFromStdinSQLAcceptsGeneratedStatements(t *testing.T) {
	p := flightclient.CopyFromStdinPathPlaceholder
	size := flightclient.CopyFromStdinSizePlaceholder
	if err := validateCopyFromStdinSQL("COPY t (a, b) FROM '"+p+"' (FORMAT CSV, HEADER false)", nil); err != nil {
		t.Fatalf("text: %v", err)
	}
	// Every binary statement shape the native-reader fixtures in
	// copy_from_stdin_test.go send.
	for _, tc := range []struct {
		target  string
		columns string
		types   []string
	}{
		{"binary_canonical (label, id, payload, enabled, ratio, event_date, event_time, received_at)",
			"c0: 'VARCHAR', c1: 'BIGINT', c2: 'BLOB', c3: 'BOOLEAN', c4: 'DOUBLE', c5: 'DATE', c6: 'TIMESTAMP', c7: 'TIMESTAMPTZ'",
			[]string{"VARCHAR", "BIGINT", "BLOB", "BOOLEAN", "DOUBLE", "DATE", "TIMESTAMP", "TIMESTAMPTZ"}},
		{"binary_protocol_completed (id, label)", "c0: 'BIGINT', c1: 'VARCHAR'", []string{"BIGINT", "VARCHAR"}},
		{"binary_header", "c0: 'VARCHAR'", []string{"VARCHAR"}},
		{"binary_rewrite (label, amount)", "c0: 'VARCHAR', c1: 'DECIMAL(10,2)'", []string{"VARCHAR", "DECIMAL(10,2)"}},
		{"binary_empty", "c0: 'BIGINT'", []string{"BIGINT"}},
		{"binary_large_blob", "c0: 'BLOB'", []string{"BLOB"}},
		{"binary_transaction", "c0: 'BIGINT'", []string{"BIGINT"}},
		{"binary_atomic_failure", "c0: 'DECIMAL(10,2)'", []string{"DECIMAL(10,2)"}},
		{"t (a)", "c0: 'BIGINT'", []string{"BIGINT"}},
	} {
		binarySQL := "INSERT INTO " + tc.target + " SELECT * FROM read_postgres_binary('" + p +
			"', columns = {" + tc.columns + "}, buffer_size = " + size + ")"
		if err := validateCopyFromStdinSQL(binarySQL, tc.types); err != nil {
			t.Errorf("binary %q: %v", binarySQL, err)
		}
	}
}

// postgres_query may name only catalogs this worker attached. A catalog whose
// attach failed stays in the attempted list, which is for detach bookkeeping
// only.
func TestFlightGateAuthorizesOnlyAttachedFederatedCatalogs(t *testing.T) {
	session, cleanup := newSessionWithInMemoryDuckDB(t)
	defer cleanup()
	pool := &SessionPool{
		sessions: map[string]*Session{session.ID: session},
		federation: &federationState{
			names:    []string{"db", "Down"},
			attached: map[string]struct{}{"db": {}},
		},
	}
	if got := pool.queryableFederatedCatalogNames(); len(got) != 1 || got[0] != "db" {
		t.Fatalf("queryableFederatedCatalogNames = %v, want [db]", got)
	}
	if got := pool.federatedCatalogNames(); len(got) != 2 {
		t.Fatalf("federatedCatalogNames = %v, want both attempted catalogs", got)
	}
	if got := (&SessionPool{}).queryableFederatedCatalogNames(); got != nil {
		t.Fatalf("queryableFederatedCatalogNames without federation = %v", got)
	}

	handler := &FlightSQLHandler{pool: pool}
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-duckgres-session", session.ID))
	_, err := handler.GetFlightInfoStatement(ctx,
		testStatementQuery{query: "SELECT * FROM postgres_query('down', 'SELECT 1')"}, &flight.FlightDescriptor{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("postgres_query on a catalog that failed to attach: error = %v, want PermissionDenied", err)
	}
	// An attached catalog passes the gate; the query then fails because this
	// test database has no such catalog, which is not a permission error.
	_, err = handler.GetFlightInfoStatement(ctx,
		testStatementQuery{query: "SELECT * FROM postgres_query('db', 'SELECT 1')"}, &flight.FlightDescriptor{})
	if status.Code(err) == codes.PermissionDenied {
		t.Fatalf("postgres_query on an attached catalog was refused by the gate: %v", err)
	}
}

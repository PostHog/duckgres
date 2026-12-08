package duckdbservice

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/posthog/duckgres/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeStatementQuery struct {
	query string
	txnID []byte
}

func (f fakeStatementQuery) GetQuery() string         { return f.query }
func (f fakeStatementQuery) GetTransactionId() []byte { return f.txnID }

type fakeStatementUpdate struct {
	query string
	txnID []byte
}

func (f fakeStatementUpdate) GetQuery() string         { return f.query }
func (f fakeStatementUpdate) GetTransactionId() []byte { return f.txnID }

func TestFlightHandlerBlocksDangerousFunctionsAndEnforcesRuntimeLockdown(t *testing.T) {
	cfg := server.Config{
		DataDir: t.TempDir(),
		Users:   map[string]string{"root": "secret"},
	}
	pair, err := CreateWorkerDBPair(cfg, make(chan struct{}, 1), "root", time.Now(), "test")
	if err != nil {
		t.Fatalf("CreateWorkerDBPair: %v", err)
	}
	defer func() { _ = pair.Close() }()

	pool := &SessionPool{
		sessions:    make(map[string]*Session),
		stopRefresh: make(map[string]func()),
		duckLakeSem: make(chan struct{}, 1),
		cfg:         cfg,
		startTime:   time.Now(),
		maxSessions: 1,
		warmupDB:    pair.Main,
		activePair:  pair,
		controlDB:   pair.Control,
		warmupDone:  make(chan struct{}),
	}
	close(pool.warmupDone)

	sess, warnings, err := pool.CreateSession("root", "", 0, nil)
	if err != nil {
		t.Fatalf("CreateSession on locked worker DB: %v", err)
	}
	if len(warnings) != 0 {
		t.Fatalf("unexpected secret warnings: %v", warnings)
	}
	defer func() { _ = pool.DestroySession(sess.ID) }()

	handler := NewFlightSQLHandler(pool)
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-duckgres-session", sess.ID))

	// Blocked functions must be rejected on both query and update Flight SQL RPCs.
	for _, q := range []string{
		"SELECT * FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"SELECT * FROM postgres_scan_pushdown('host=shard-001-pooler', 'pg_catalog', 'pg_roles')",
		"SELECT * FROM postgres_query('host=shard-001-pooler', 'SELECT 1')",
		"CALL postgres_execute('host=shard-001-pooler', 'SELECT 1')",
		"SELECT * FROM read_blob('/etc/hostname')",
		"SELECT * FROM read_text('/proc/1/environ')",
		"SELECT * FROM query('SELECT 1')",
	} {
		_, err := handler.GetFlightInfoStatement(ctx, fakeStatementQuery{query: q}, &flight.FlightDescriptor{})
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("GetFlightInfoStatement(%q) code = %v (err=%v), want PermissionDenied", q, status.Code(err), err)
		}
		_, err = handler.DoPutCommandStatementUpdate(ctx, fakeStatementUpdate{query: q})
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("DoPutCommandStatementUpdate(%q) code = %v (err=%v), want PermissionDenied", q, status.Code(err), err)
		}
	}

	// Legitimate update + query must succeed on the locked worker DB.
	if _, err := handler.DoPutCommandStatementUpdate(ctx, fakeStatementUpdate{
		query: "CREATE TABLE ok_tbl (id INT); INSERT INTO ok_tbl VALUES (1)",
	}); err != nil {
		t.Fatalf("legitimate DDL/DML failed on locked worker: %v", err)
	}
	info, err := handler.GetFlightInfoStatement(ctx, fakeStatementQuery{
		query: "SELECT * FROM ok_tbl",
	}, &flight.FlightDescriptor{})
	if err != nil {
		t.Fatalf("legitimate SELECT failed on locked worker: %v", err)
	}
	// Release the handle from GetFlightInfoStatement so the session is idle for
	// subsequent RPC assertions.
	ticket, err := flightsql.GetStatementQueryTicket(info.Endpoint[0].Ticket)
	if err != nil {
		t.Fatalf("GetStatementQueryTicket: %v", err)
	}
	if handle, ok := popQueryHandle(sess, string(ticket.GetStatementHandle())); ok {
		releaseQueryHandleValue(handle)
	}

	// Attempting to mutate DuckDB configuration or read local files must fail at DuckDB.
	for _, q := range []string{
		"SET enable_external_access = true",
		"SET disabled_filesystems = ''",
		"SET lock_configuration = false",
		"COPY (SELECT 1) TO '/tmp/duckgres_flight_exfil.csv'",
	} {
		_, err := handler.DoPutCommandStatementUpdate(ctx, fakeStatementUpdate{query: q})
		if err == nil {
			t.Errorf("DoPutCommandStatementUpdate(%q) succeeded on locked worker", q)
		}
	}
	_, err = handler.GetFlightInfoStatement(ctx, fakeStatementQuery{
		query: "SELECT * FROM glob('/etc/*')",
	}, &flight.FlightDescriptor{})
	if err == nil || !strings.Contains(err.Error(), "Permission Error") {
		t.Errorf("glob('/etc/*') err = %v, want Permission Error", err)
	}

	// Verify that a stored PERSISTENT secret replays cleanly in-memory on a
	// locked worker DB without touching secret_directory on disk.
	var _ flightsql.StatementQuery = fakeStatementQuery{}
	replayWarnings := replayUserSecrets(context.Background(), sess.Conn, "root", []string{
		"CREATE PERSISTENT SECRET locked_replay_s3 (TYPE s3, KEY_ID 'k', SECRET 's', REGION 'us-east-1')",
	})
	if len(replayWarnings) != 0 {
		t.Fatalf("replayUserSecrets on locked worker returned warnings: %v", replayWarnings)
	}
}

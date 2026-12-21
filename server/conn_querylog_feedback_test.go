package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"net"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

type feedbackExecutor struct {
	noopProfiling
	queryFn func(query string, args ...any) (RowSet, error)
}

// Execution paths must run through the context-aware methods so the statement
// timeout and CancelRequest reach them, so route the fixture's queryFn here.
func (e *feedbackExecutor) QueryContext(_ context.Context, query string, args ...any) (RowSet, error) {
	if e.queryFn == nil {
		return nil, errors.New("not implemented")
	}
	return e.queryFn(query, args...)
}

func (e *feedbackExecutor) ExecContext(_ context.Context, _ string, _ ...any) (ExecResult, error) {
	return nil, errors.New("not implemented")
}

func (e *feedbackExecutor) Query(query string, args ...any) (RowSet, error) {
	if e.queryFn == nil {
		return nil, errors.New("not implemented")
	}
	return e.queryFn(query, args...)
}

func (e *feedbackExecutor) Exec(_ string, _ ...any) (ExecResult, error) {
	return nil, errors.New("not implemented")
}

func (e *feedbackExecutor) ConnContext(_ context.Context) (RawConn, error) {
	return nil, errors.New("not implemented")
}

func (e *feedbackExecutor) PingContext(_ context.Context) error {
	return errors.New("not implemented")
}

func (e *feedbackExecutor) Close() error {
	return nil
}

type feedbackErrRows struct {
	err error
}

func (r *feedbackErrRows) Columns() ([]string, error) {
	return []string{"c1"}, nil
}

func (r *feedbackErrRows) ColumnTypes() ([]ColumnTyper, error) {
	return []ColumnTyper{describeColumnType("INTEGER")}, nil
}

func (r *feedbackErrRows) Next() bool {
	return false
}

func (r *feedbackErrRows) Scan(_ ...any) error {
	return nil
}

func (r *feedbackErrRows) Close() error {
	return nil
}

func (r *feedbackErrRows) Err() error {
	return r.err
}

func newFeedbackClientConn(t *testing.T) (*clientConn, *QueryLogger, func()) {
	t.Helper()

	serverSide, clientSide := net.Pipe()
	out := &bytes.Buffer{}
	ql := &QueryLogger{ch: make(chan QueryLogEntry, 10)}
	srv := &Server{activeQueries: make(map[BackendKey]context.CancelFunc), queryLogger: ql}
	c := &clientConn{
		server:   srv,
		conn:     clientSide,
		writer:   bufio.NewWriter(out),
		txStatus: txStatusIdle,
		cursors:  map[string]*cursorState{},
		portals:  map[string]*portal{},
		ctx:      context.Background(),
	}

	cleanup := func() {
		_ = clientSide.Close()
		_ = serverSide.Close()
	}

	return c, ql, cleanup
}

func TestHandleFetchCursorLogsMissingCursorError(t *testing.T) {
	c, ql, cleanup := newFeedbackClientConn(t)
	defer cleanup()

	stmt := &pg_query.FetchStmt{
		Portalname: "missing_cursor",
		Direction:  pg_query.FetchDirection_FETCH_FORWARD,
		HowMany:    1,
	}

	if err := c.handleFetchCursor("FETCH 1 FROM missing_cursor", stmt); err != nil {
		t.Fatalf("handleFetchCursor returned error: %v", err)
	}

	select {
	case entry := <-ql.ch:
		if entry.ExceptionCode != "34000" {
			t.Fatalf("expected exception code 34000, got %q", entry.ExceptionCode)
		}
		if entry.Type != "ExceptionWhileProcessing" {
			t.Fatalf("expected exception entry type, got %q", entry.Type)
		}
	default:
		t.Fatal("expected query log entry for missing cursor error")
	}
}

func TestHandleCopyOutLogsSyntaxError(t *testing.T) {
	c, ql, cleanup := newFeedbackClientConn(t)
	defer cleanup()

	if err := c.handleCopyOut("COPY TO STDOUT", "COPY TO STDOUT"); err != nil {
		t.Fatalf("handleCopyOut returned error: %v", err)
	}

	select {
	case entry := <-ql.ch:
		if entry.ExceptionCode != "42601" {
			t.Fatalf("expected exception code 42601, got %q", entry.ExceptionCode)
		}
		if entry.Type != "ExceptionWhileProcessing" {
			t.Fatalf("expected exception entry type, got %q", entry.Type)
		}
	default:
		t.Fatal("expected query log entry for COPY syntax error")
	}
}

func TestHandleExecuteLogsRowsErr(t *testing.T) {
	c, ql, cleanup := newFeedbackClientConn(t)
	defer cleanup()

	c.executor = &feedbackExecutor{
		queryFn: func(_ string, _ ...any) (RowSet, error) {
			return &feedbackErrRows{err: errors.New("row iteration failed")}, nil
		},
	}

	c.portals[""] = &portal{
		stmt: &preparedStmt{
			query:          "SELECT 1",
			convertedQuery: "SELECT 1",
		},
	}

	// Execute body: empty portal name + maxRows=0
	c.handleExecute([]byte{0, 0, 0, 0, 0})

	// Extended Execute now acquires a statement context (so the timeout and
	// CancelRequest reach it), which also emits a QueryStart entry ahead of the
	// completion entry. Scan for the completion entry rather than assuming the
	// first one off the channel is it.
	var found bool
	for drained := 0; drained < 8 && !found; drained++ {
		select {
		case entry := <-ql.ch:
			if entry.ExceptionCode == "" && entry.Exception == "" {
				continue // QueryStart
			}
			if entry.ExceptionCode != "42000" {
				t.Fatalf("expected exception code 42000, got %q", entry.ExceptionCode)
			}
			if entry.Exception != "row iteration failed" {
				t.Fatalf("expected row iteration error, got %q", entry.Exception)
			}
			found = true
		default:
			t.Fatal("expected query log entry for rows.Err path")
		}
	}
	if !found {
		t.Fatal("no completion query log entry for rows.Err path")
	}
}

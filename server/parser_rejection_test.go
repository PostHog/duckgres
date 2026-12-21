package server

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/wire"
)

// Statements the parser refuses (nested beyond its limits, or carrying an
// empty value the deparser cannot render) must be answered with their own
// SQLSTATE at every entry point, must never run in any other form (native
// DuckDB, a partially rewritten statement), and must leave the connection
// usable.

const parserTestDepth = 30000

func deeplyNestedStatements() map[string]string {
	const n = parserTestDepth
	return map[string]string{
		"in_chain":     "SELECT 1" + strings.Repeat(" IN (1)", n),
		"plus_chain":   "SELECT 1" + strings.Repeat(" + 1", n),
		"concat_chain": "SELECT 'a'" + strings.Repeat(" || 'a'", n),
		"cast_chain":   "SELECT 1" + strings.Repeat("::int", n),
		"is_null":      "SELECT 1" + strings.Repeat(" IS NULL", n),
		"collate":      "SELECT 'a'" + strings.Repeat(` COLLATE "C"`, n),
		"at_time_zone": "SELECT now()" + strings.Repeat(" AT TIME ZONE 'UTC'", n),
		"between":      "SELECT 1" + strings.Repeat(" BETWEEN 1 AND 2 IS NULL", n),
		"union_all":    "SELECT 1" + strings.Repeat(" UNION ALL SELECT 1", n),
		"join_chain":   "SELECT * FROM t0" + strings.Repeat(" JOIN t1 ON true", n),
		"parentheses":  "SELECT " + strings.Repeat("(", n) + "1" + strings.Repeat(")", n),
		"subqueries":   strings.Repeat("SELECT * FROM (", n) + "SELECT 1" + strings.Repeat(") s", n),
	}
}

// emptyValueStatements each carry an empty string literal in a field the
// deparser requires to be non-empty.
func emptyValueStatements() map[string]string {
	return map[string]string{
		"alter_subscription": "ALTER SUBSCRIPTION s CONNECTION ''",
		"prepare_tx":         "PREPARE TRANSACTION ''",
		"commit_prepared":    "COMMIT PREPARED ''",
		"rollback_prepared":  "ROLLBACK PREPARED ''",
		"load":               "LOAD ''",
		"alter_enum":         "ALTER TYPE e ADD VALUE ''",
		"create_conversion":  "CREATE CONVERSION c FOR '' TO 'UTF8' FROM f",
	}
}

// tierOneMarker makes the transpiler parse and deparse a statement it would
// otherwise pass through untouched (Tier 0): its classifier matches text,
// comments included.
const tierOneMarker = "/* pg_catalog */ "

// recordingExecutor fails every statement and records what reached it, so a
// test can assert that a rejected statement never ran in any form.
type recordingExecutor struct {
	noopProfiling
	mu    sync.Mutex
	calls []string
}

func (e *recordingExecutor) record(query string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls = append(e.calls, query)
}

func (e *recordingExecutor) recorded() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.calls...)
}

var errRecordingExecutor = errors.New("recording executor runs nothing")

func (e *recordingExecutor) QueryContext(_ context.Context, q string, _ ...any) (RowSet, error) {
	e.record(q)
	return nil, errRecordingExecutor
}
func (e *recordingExecutor) ExecContext(_ context.Context, q string, _ ...any) (ExecResult, error) {
	e.record(q)
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "DELETE") {
		return &fakeExecResult{}, nil
	}
	return nil, errRecordingExecutor
}
func (e *recordingExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}
func (e *recordingExecutor) Exec(q string, args ...any) (ExecResult, error) {
	return e.ExecContext(context.Background(), q, args...)
}
func (e *recordingExecutor) ConnContext(context.Context) (RawConn, error) {
	return nil, errors.New("not implemented")
}
func (e *recordingExecutor) PingContext(context.Context) error { return nil }
func (e *recordingExecutor) Close() error                      { return nil }

func assertOnlyFollowUpRan(t *testing.T, e *recordingExecutor) {
	t.Helper()
	for _, q := range e.recorded() {
		if !strings.HasPrefix(q, "DELETE") {
			t.Fatalf("a rejected statement reached the executor: %.120q", q)
		}
	}
}

// errorCodes lists the SQLSTATE of every ErrorResponse in out, in order.
func errorCodes(t *testing.T, out []byte) []string {
	t.Helper()
	var codes []string
	for _, f := range scanWireFrames(t, out) {
		if f.msgType != 'E' {
			continue
		}
		code, _ := errorResponseField(pgFrame('E', f.body), 'C')
		codes = append(codes, code)
	}
	return codes
}

func requireError(t *testing.T, out []byte, wantCode string) {
	t.Helper()
	code, ok := errorResponseField(out, 'C')
	if !ok || code != wantCode {
		msg, _ := errorResponseField(out, 'M')
		t.Fatalf("ErrorResponse SQLSTATE = %q (ok=%v, message %.200q), want %s", code, ok, msg, wantCode)
	}
}

func TestSimpleQueryRejectsDeepNestingAndStaysUsable(t *testing.T) {
	for name, sql := range deeplyNestedStatements() {
		for _, readOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/read_only=%v", name, readOnly), func(t *testing.T) {
				exec := &recordingExecutor{}
				c, out := newPipelineConn(t, exec)
				if readOnly {
					c.queryAccessPolicy = &QueryAccessPolicy{ReadOnly: true, AllowedSchemas: []string{"main"}}
				}
				frames := runPipeline(t, c, out,
					queryFrame(sql),
					queryFrame("DELETE FROM t WHERE id = 1"),
				)
				// The follow-up runs normally: it completes, or under the
				// read-only policy is refused as a write (42501).
				want, wantCodes := "EZCZ", "54001"
				if readOnly {
					want, wantCodes = "EZEZ", "54001,42501"
				}
				if got := frameTypes(frames); got != want {
					t.Fatalf("frames = %q, want %q", got, want)
				}
				if got := strings.Join(errorCodes(t, out.Bytes()), ","); got != wantCodes {
					t.Fatalf("error codes = %s, want %s", got, wantCodes)
				}
				assertOnlyFollowUpRan(t, exec)
			})
		}
	}
}

func TestExtendedParseRejectsDeepNestingAndRecoversAtSync(t *testing.T) {
	for name, sql := range deeplyNestedStatements() {
		t.Run(name, func(t *testing.T) {
			exec := &recordingExecutor{}
			c, out := newPipelineConn(t, exec)
			frames := runPipeline(t, c, out,
				parseFrame("s_deep", sql),
				bindFrame("p", "s_deep"),
				executeFrame("p"),
				pgFrame(wire.MsgSync, nil),
				parseFrame("s_ok", "DELETE FROM t WHERE id = 1"),
				bindFrame("p", "s_ok"),
				executeFrame("p"),
				pgFrame(wire.MsgSync, nil),
			)
			if got, want := frameTypes(frames), "EZ12CZ"; got != want {
				t.Fatalf("frames = %q, want %q", got, want)
			}
			requireError(t, out.Bytes(), "54001")
			if _, ok := c.stmts["s_deep"]; ok {
				t.Fatal("rejected statement was registered")
			}
			assertOnlyFollowUpRan(t, exec)
		})
	}
}

func TestEmptyValueStatementsAreRejectedOnEveryPath(t *testing.T) {
	for name, stmt := range emptyValueStatements() {
		paths := map[string]struct {
			policy *QueryAccessPolicy
			frames [][]byte
			want   string
		}{
			"simple":         {frames: [][]byte{queryFrame(tierOneMarker + stmt)}, want: "EZ"},
			"batch_first":    {frames: [][]byte{queryFrame(stmt + "; DELETE FROM t WHERE id = 1")}, want: "EZ"},
			"batch_second":   {frames: [][]byte{queryFrame("DELETE FROM t WHERE id = 1; " + stmt)}, want: "CEZ"},
			"extended_parse": {frames: [][]byte{parseFrame("s", tierOneMarker+stmt), pgFrame(wire.MsgSync, nil)}, want: "EZ"},
			"begin_atomic": {frames: [][]byte{queryFrame(tierOneMarker +
				"CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; " + stmt + "; END")}, want: "EZ"},
			"read_only_policy_batch": {
				policy: &QueryAccessPolicy{ReadOnly: true, AllowedSchemas: []string{"main"}},
				frames: [][]byte{queryFrame(stmt + "; SELECT 1")}, want: "EZ"},
		}
		for pathName, p := range paths {
			if p.policy != nil && !strings.Contains(name, "_tx") && !strings.Contains(name, "prepared") {
				continue // the read-only policy admits transaction statements only
			}
			t.Run(name+"/"+pathName, func(t *testing.T) {
				exec := &recordingExecutor{}
				c, out := newPipelineConn(t, exec)
				c.queryAccessPolicy = p.policy
				frames := runPipeline(t, c, out, p.frames...)
				if got := frameTypes(frames); got != p.want {
					t.Fatalf("frames = %q, want %q", got, p.want)
				}
				requireError(t, out.Bytes(), "42601")
				if _, ok := c.stmts["s"]; ok {
					t.Fatal("rejected statement was registered")
				}
				assertOnlyFollowUpRan(t, exec)
			})
		}
	}
}

func deepSQL() string { return deeplyNestedStatements()["in_chain"] }

func requireTooComplex(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("err = %v (%T), want the 54001 parser rejection", err, err)
	}
}

func TestGateAndAuthorizationPropagateParserRejections(t *testing.T) {
	requireTooComplex(t, CheckBlockedFunctionsAllowing(deepSQL(), nil))

	err := (&QueryAccessPolicy{ReadOnly: true, AllowedSchemas: []string{"main"}}).Authorize(deepSQL())
	var accessErr *QueryAccessError
	if errors.As(err, &accessErr) {
		t.Fatalf("Authorize reported a generic access error instead of the parser rejection: %v", err)
	}
	requireTooComplex(t, err)

	// Ordinary unparseable SQL keeps its historical outcomes.
	if err := CheckBlockedFunctionsAllowing("PRAGMA show_tables", nil); err != nil {
		t.Fatalf("gate rejected DuckDB-only syntax: %v", err)
	}
	if err := (&QueryAccessPolicy{ReadOnly: true}).Authorize("PRAGMA show_tables"); !errors.As(err, &accessErr) {
		t.Fatalf("Authorize(unparseable) = %v, want a QueryAccessError", err)
	}
}

func TestHTTPProxyGuardKeepsParserRejection(t *testing.T) {
	sql := `SELECT U&"http\005Fproxy"` + strings.Repeat(" IN (1)", parserTestDepth)
	if !ReferencesHTTPProxySetting(sql) {
		t.Fatal("an escape the guard cannot verify must count as a reference")
	}
	var out bytes.Buffer
	c := newHTTPProxyGuardConn(&out)
	err := c.checkClientHTTPProxyOverride(sql)
	requireTooComplex(t, err)
}

func TestCursorDeparseReportsParserRejection(t *testing.T) {
	deep := pg_query.MakeAConstIntNode(1, 0)
	for i := 0; i < 10001; i++ {
		deep = pg_query.MakeAExprNode(pg_query.A_Expr_Kind_AEXPR_OP, []*pg_query.Node{pg_query.MakeStrNode("+")}, deep, pg_query.MakeAConstIntNode(1, 0), 0)
	}
	inner := &pg_query.Node{Node: &pg_query.Node_SelectStmt{SelectStmt: &pg_query.SelectStmt{
		TargetList: []*pg_query.Node{pg_query.MakeResTargetNodeWithVal(deep, 0)},
	}}}
	if _, err := deparseInnerQuery(inner); !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("deparseInnerQuery err = %v, want the 54001 rejection", err)
	}

	var out bytes.Buffer
	c := &clientConn{writer: bufio.NewWriter(&out), txStatus: txStatusIdle, cursors: map[string]*cursorState{}}
	if err := c.handleDeclareCursor("DECLARE c CURSOR FOR SELECT 1", &pg_query.DeclareCursorStmt{Portalname: "c", Query: inner}); err != nil {
		t.Fatalf("handleDeclareCursor: %v", err)
	}
	_ = c.writer.Flush()
	requireError(t, out.Bytes(), "54001")
	if _, ok := c.cursors["c"]; ok {
		t.Fatal("cursor registered despite the rejection")
	}
}

// COPY TO STDOUT transpiles its inner query separately; a rejection there
// must not fall back to running the inner query untranspiled. (The pg_catalog
// reference makes the transpiler parse it rather than pass it through.)
func TestCopyOutInnerQueryRejection(t *testing.T) {
	exec := &recordingExecutor{}
	c, out := newPipelineConn(t, exec)
	inner := "SELECT oid FROM pg_catalog.pg_class WHERE 1" + strings.Repeat(" IN (1)", parserTestDepth)
	query := "COPY (" + inner + ") TO STDOUT"
	if err := c.handleCopyOut(query, strings.ToUpper(query)); err != nil {
		t.Fatalf("handleCopyOut: %v", err)
	}
	_ = c.writer.Flush()
	requireError(t, out.Bytes(), "54001")
	if calls := exec.recorded(); len(calls) != 0 {
		t.Fatalf("the rejected inner query reached the executor: %d calls", len(calls))
	}
}

func TestCompatibilityRetryDoesNotSwallowParserRejection(t *testing.T) {
	c := &clientConn{}
	ran := false
	deepAlter := "ALTER TABLE t ALTER COLUMN a SET DEFAULT 1" + strings.Repeat(" + 1", parserTestDepth)
	notATable := errors.New("Catalog Error: Cannot use ALTER TABLE on t, it is not a table")
	if !isAlterTableNotTableError(notATable) {
		t.Fatal("fixture no longer matches the compatibility retry trigger")
	}
	_, handled, err := c.execCompatibilityFallback(deepAlter, notATable, func(string) (ExecResult, error) {
		ran = true
		return nil, nil
	})
	if ran {
		t.Fatal("compatibility retry executed a statement the parser rejected")
	}
	if !handled {
		t.Fatal("parser rejection must end the retry with that error")
	}
	requireTooComplex(t, err)
}

// Worker-side gate rejections cross Flight as InvalidArgument with the fixed
// rejection message; the control plane restores the SQLSTATE from exactly
// that shape and nothing looser.
func TestFlightParserRejectionKeepsSQLState(t *testing.T) {
	worker := status.Error(codes.InvalidArgument, pgparse.ErrQueryTooComplex.Error())
	for _, err := range []error{
		worker,
		fmt.Errorf("flight execute: %w", worker),
		fmt.Errorf("flight execute update: %w", worker),
		pgparse.ErrQueryTooComplex,
	} {
		if got := classifyErrorCode(err); got != "54001" {
			t.Fatalf("classifyErrorCode(%v) = %q, want 54001", err, got)
		}
	}
	for _, err := range []error{
		status.Error(codes.Unknown, pgparse.ErrQueryTooComplex.Error()),
		status.Error(codes.InvalidArgument, "failed to execute update: "+pgparse.ErrQueryTooComplex.Error()),
		status.Error(codes.InvalidArgument, "Invalid Input Error: "+pgparse.ErrQueryTooComplex.Error()),
		errors.New(pgparse.ErrQueryTooComplex.Error()),
	} {
		if got := classifyErrorCode(err); got == "54001" {
			t.Fatalf("classifyErrorCode(%v) = 54001 for a look-alike", err)
		}
	}
}

func TestStatementTooComplexIsAUserError(t *testing.T) {
	if !isUserQueryErrorCode("54001") {
		t.Fatal("54001 must count as a user error")
	}
	for _, code := range []string{"54000", "54011", "54023", "53200", "53100"} {
		if isUserQueryErrorCode(code) {
			t.Fatalf("%s must stay a system error", code)
		}
	}
	if status, reason := queryResultFromErrorCode("54001"); status != queryStatusFailure || reason != queryReasonUser {
		t.Fatalf("queryResultFromErrorCode(54001) = %v/%v, want failure/user", status, reason)
	}
}

// A COPY whose statement the parser refuses fails with the rejection itself,
// so the COPY handlers answer with its SQLSTATE instead of a generic 42601
// and never fall back to the token parse alone.
func TestParseClientCopyStatementReturnsParserRejection(t *testing.T) {
	nested := strings.Repeat("(", parserTestDepth) + "1" + strings.Repeat(")", parserTestDepth)
	for name, query := range map[string]string{
		"copy_query_to_stdout": "COPY (SELECT " + nested + ") TO STDOUT",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := parseClientCopyStatement(query)
			if !pgparse.IsTerminal(err) {
				t.Fatalf("parseClientCopyStatement error = %v, want a parser rejection", err)
			}
			code, _ := errorResponseFor(err, "42601", "fallback")
			if want, _ := pgparse.SQLState(err); code != want || code != "54001" {
				t.Fatalf("SQLSTATE = %q, want 54001", code)
			}
			if _, err := ParseCopyToOptions(query); !pgparse.IsTerminal(err) {
				t.Fatalf("ParseCopyToOptions error = %v, want a parser rejection", err)
			}
			if err := CheckBlockedFunctions(query); !pgparse.IsTerminal(err) {
				t.Fatalf("CheckBlockedFunctions error = %v, want a parser rejection", err)
			}
		})
	}
}

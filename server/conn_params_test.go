package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/sqlcore"
)

// parseMsgBody builds a Parse message body with optional declared type OIDs.
func parseMsgBody(stmt, query string, types ...int32) []byte {
	var buf bytes.Buffer
	buf.WriteString(stmt)
	buf.WriteByte(0)
	buf.WriteString(query)
	buf.WriteByte(0)
	_ = binary.Write(&buf, binary.BigEndian, int16(len(types)))
	for _, oid := range types {
		_ = binary.Write(&buf, binary.BigEndian, oid)
	}
	return buf.Bytes()
}

// bindMsgBody builds a Bind message body with text-format values (nil is
// NULL) and no result format codes.
func bindMsgBody(portal, stmt string, values ...[]byte) []byte {
	return bindParamMsgBody(portal, stmt, nil, values...)
}

func bindParamMsgBody(portal, stmt string, formats []int16, values ...[]byte) []byte {
	var buf bytes.Buffer
	buf.WriteString(portal)
	buf.WriteByte(0)
	buf.WriteString(stmt)
	buf.WriteByte(0)
	_ = binary.Write(&buf, binary.BigEndian, int16(len(formats)))
	for _, format := range formats {
		_ = binary.Write(&buf, binary.BigEndian, format)
	}
	_ = binary.Write(&buf, binary.BigEndian, int16(len(values)))
	for _, v := range values {
		if v == nil {
			_ = binary.Write(&buf, binary.BigEndian, int32(-1))
			continue
		}
		_ = binary.Write(&buf, binary.BigEndian, int32(len(v)))
		buf.Write(v)
	}
	_ = binary.Write(&buf, binary.BigEndian, int16(0))
	return buf.Bytes()
}

func binaryNumericOne(scale uint16) []byte {
	return binary.BigEndian.AppendUint16([]byte{0, 1, 0, 0, 0, 0, byte(scale >> 8), byte(scale)}, 1)
}

type paramWireMsg struct {
	typ     byte
	payload []byte
}

func readWire(t *testing.T, c *clientConn, out *bytes.Buffer) []paramWireMsg {
	t.Helper()
	if err := c.writer.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	data := out.Bytes()
	var msgs []paramWireMsg
	for len(data) > 0 {
		if len(data) < 5 {
			t.Fatalf("truncated wire message: % x", data)
		}
		n := binary.BigEndian.Uint32(data[1:5])
		msgs = append(msgs, paramWireMsg{typ: data[0], payload: append([]byte(nil), data[5:1+n]...)})
		data = data[1+n:]
	}
	out.Reset()
	return msgs
}

func wireErrorCode(msgs []paramWireMsg) string {
	for _, m := range msgs {
		if m.typ != 'E' {
			continue
		}
		for p := m.payload; len(p) > 1; {
			end := bytes.IndexByte(p[1:], 0)
			if end < 0 {
				break
			}
			if p[0] == 'C' {
				return string(p[1 : 1+end])
			}
			p = p[1+end+1:]
		}
	}
	return ""
}

func wireTypes(msgs []paramWireMsg) string {
	var sb strings.Builder
	for _, m := range msgs {
		sb.WriteByte(m.typ)
	}
	return sb.String()
}

func paramDescription(t *testing.T, msgs []paramWireMsg) []int32 {
	t.Helper()
	for _, m := range msgs {
		if m.typ != 't' {
			continue
		}
		n := int(binary.BigEndian.Uint16(m.payload[:2]))
		oids := make([]int32, n)
		for i := range oids {
			oids[i] = int32(binary.BigEndian.Uint32(m.payload[2+4*i:]))
		}
		return oids
	}
	t.Fatalf("no ParameterDescription in %q", wireTypes(msgs))
	return nil
}

// paramRecordingExecutor records every statement it is asked to run and answers
// with err (or an empty result).
type paramRecordingExecutor struct {
	calls   []string
	err     error
	onQuery func(context.Context, string, []any) error
}

func (e *paramRecordingExecutor) QueryContext(ctx context.Context, q string, args ...any) (RowSet, error) {
	e.calls = append(e.calls, q)
	if e.onQuery != nil {
		if err := e.onQuery(ctx, q, args); err != nil {
			return nil, err
		}
	}
	if e.err != nil {
		return nil, e.err
	}
	return &ctxErrRowSet{}, nil
}

func (e *paramRecordingExecutor) ExecContext(_ context.Context, q string, _ ...any) (ExecResult, error) {
	e.calls = append(e.calls, q)
	if e.err != nil {
		return nil, e.err
	}
	return nil, nil
}

func (e *paramRecordingExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}

func (e *paramRecordingExecutor) Exec(q string, args ...any) (ExecResult, error) {
	return e.ExecContext(context.Background(), q, args...)
}
func (e *paramRecordingExecutor) ConnContext(context.Context) (RawConn, error) { return nil, nil }
func (e *paramRecordingExecutor) PingContext(context.Context) error            { return nil }
func (e *paramRecordingExecutor) Close() error                                 { return nil }
func (e *paramRecordingExecutor) LastProfilingOutput() string                  { return "" }

func newParamTestConn(t *testing.T) (*clientConn, *bytes.Buffer, *paramRecordingExecutor) {
	t.Helper()
	c, out, cleanup := newPortalSuspConn(t)
	t.Cleanup(cleanup)
	ex := &paramRecordingExecutor{}
	c.executor = ex
	return c, out, ex
}

func TestParseParamSlots(t *testing.T) {
	tests := []struct {
		name  string
		query string
		types []int32
		slots int
	}{
		{"quoted placeholder is not a parameter", "SELECT '$1'", nil, 0},
		{"placeholder in comment", "SELECT 1 /* $3 */ -- $4", nil, 0},
		{"GREATEST", "SELECT GREATEST($1, $2)", nil, 2},
		{"ARRAY", "SELECT ARRAY[$1]", nil, 1},
		{"generate_series", "SELECT * FROM generate_series($1, $2)", nil, 2},
		{"FILTER", "SELECT count(*) FILTER (WHERE x > $1) FROM t", nil, 1},
		{"OVER", "SELECT sum(x) OVER (ORDER BY y ROWS BETWEEN $1 PRECEDING AND CURRENT ROW) FROM t", nil, 1},
		{"ON CONFLICT", "INSERT INTO t (a) VALUES ($1) ON CONFLICT (a) DO UPDATE SET b = $2", nil, 2},
		{"EXPLAIN", "EXPLAIN SELECT $1", nil, 1},
		{"CTAS", "CREATE TABLE t2 AS SELECT $1 AS a", nil, 1},
		{"writable CTE", "WITH u AS (UPDATE t SET a = $1 RETURNING *) SELECT * FROM u WHERE b = $2", nil, 2},
		{"PREPARE body is its own scope", "PREPARE p AS SELECT $1", nil, 0},
		{"EXECUTE arguments are their own scope", "EXECUTE p($1)", nil, 0},
		{"declared types beyond references", "SELECT $1", []int32{23, 20}, 2},
		{"references beyond declared types", "SELECT $3", []int32{23}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, out, _ := newParamTestConn(t)
			c.handleParse(parseMsgBody("s", tt.query, tt.types...))
			msgs := readWire(t, c, out)
			if wireTypes(msgs) != "1" {
				t.Fatalf("Parse(%q): wire %q (error %s), want ParseComplete", tt.query, wireTypes(msgs), wireErrorCode(msgs))
			}
			ps := c.stmts["s"]
			if ps.numParams != tt.slots || len(ps.paramTypes) != tt.slots {
				t.Fatalf("Parse(%q): numParams=%d paramTypes=%v, want %d slots", tt.query, ps.numParams, ps.paramTypes, tt.slots)
			}
		})
	}
}

func TestParseRejectsUnsupportedParameters(t *testing.T) {
	tests := []struct {
		name  string
		query string
		types []int32
		pass  bool
		code  string
	}{
		{"$0", "SELECT $0", nil, false, "42P02"},
		{"parameter number beyond protocol limit", "SELECT $40000", nil, false, "08P01"},
		// The parser refuses a number beyond int32; the lexer then counts it.
		{"parameter number beyond int32", "SELECT $99999999999", nil, false, "42P02"},
		{"bare question mark", "SELECT ?", nil, false, "42601"},
		{"numbered question mark", "SELECT ?1", nil, false, "42601"},
		{"named parameter", "SELECT $name", nil, false, "42601"},
		{"parameterized DECLARE", "DECLARE c CURSOR FOR SELECT $1", nil, false, "0A000"},
		{"DECLARE with declared type", "DECLARE c CURSOR FOR SELECT 1", []int32{23}, false, "0A000"},
		{"outer parameter next to PREPARE body", "SELECT $1; PREPARE p AS SELECT $2", nil, false, "0A000"},
		{"declared type with PREPARE body", "PREPARE p AS SELECT $1", []int32{23}, false, "0A000"},
		{"passthrough $0", "SELECT $0", nil, true, "42P02"},
		{"passthrough question mark", "SELECT ?", nil, true, "42601"},
		{"passthrough number beyond int32", "SELECT $4294967297", nil, true, "42P02"},
		// The function gate refuses unterminated input before parameters are counted.
		{"passthrough unterminated", "SELECT $1, 'x", nil, true, "42501"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, out, ex := newParamTestConn(t)
			c.passthrough = tt.pass
			c.handleParse(parseMsgBody("s", tt.query, tt.types...))
			msgs := readWire(t, c, out)
			if got := wireErrorCode(msgs); got != tt.code {
				t.Fatalf("Parse(%q): error %q (wire %q), want %s", tt.query, got, wireTypes(msgs), tt.code)
			}
			if _, ok := c.stmts["s"]; ok {
				t.Fatalf("Parse(%q) registered the statement despite rejecting it", tt.query)
			}
			if len(ex.calls) != 0 {
				t.Fatalf("Parse(%q) ran statements: %q", tt.query, ex.calls)
			}
		})
	}
}

// A statement the parser refuses keeps the parser's state even when its
// parameters would be refused too: the rejection comes first, and the
// statement is never counted another way.
func TestParseParserRejectionPrecedesParamErrors(t *testing.T) {
	deep := strings.Repeat(" + 1", 30000)
	for name, query := range map[string]string{
		"bound parameter": "SELECT $1" + deep,
		"$0":              "SELECT $0" + deep,
		"out of range":    "SELECT $40000" + deep,
	} {
		for _, pass := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/passthrough=%v", name, pass), func(t *testing.T) {
				c, out, ex := newParamTestConn(t)
				c.passthrough = pass
				c.handleParse(parseMsgBody("s", query))
				msgs := readWire(t, c, out)
				if got := wireErrorCode(msgs); got != "54001" {
					t.Fatalf("error %q (wire %q), want 54001", got, wireTypes(msgs))
				}
				if _, ok := c.stmts["s"]; ok {
					t.Fatal("the statement was registered despite the rejection")
				}
				if len(ex.calls) != 0 {
					t.Fatalf("ran statements: %.80q", ex.calls)
				}
			})
		}
	}
}

func TestResolveStmtParamsReturnsParserRejection(t *testing.T) {
	_, err := resolveStmtParams("SELECT $1", nil, pgparse.ErrQueryTooComplex, nil)
	if !errors.Is(err, pgparse.ErrQueryTooComplex) {
		t.Fatalf("err = %v, want the parser rejection", err)
	}
}

func TestPassthroughParamSlots(t *testing.T) {
	for query, want := range map[string]int{
		"SELECT '$1', $1":        1,
		"PREPARE p AS SELECT $1": 0,
		"SELECT\u00a0$2":         2, // PostgreSQL cannot parse this; the engine-aligned lexer counts
		"FROM t SELECT $1":       1,
	} {
		c, out, _ := newParamTestConn(t)
		c.passthrough = true
		c.handleParse(parseMsgBody("s", query))
		if msgs := readWire(t, c, out); wireTypes(msgs) != "1" {
			t.Fatalf("passthrough Parse(%q): wire %q (error %s)", query, wireTypes(msgs), wireErrorCode(msgs))
		}
		if got := c.stmts["s"].numParams; got != want {
			t.Fatalf("passthrough Parse(%q) numParams = %d, want %d", query, got, want)
		}
	}
}

func TestDescribeStatementReportsDeclaredParamTypes(t *testing.T) {
	c, out, _ := newParamTestConn(t)
	c.handleParse(parseMsgBody("s", "INSERT INTO t VALUES ($1, $2, $3)", 23, 0))
	readWire(t, c, out)
	c.handleDescribe(append([]byte{'S'}, "s\x00"...))
	got := paramDescription(t, readWire(t, c, out))
	want := []int32{23, 25, 25}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("ParameterDescription = %v, want %v", got, want)
	}
}

func TestBindArity(t *testing.T) {
	tests := []struct {
		name   string
		query  string
		values [][]byte
	}{
		{"missing value", "SELECT $1::int", nil},
		{"surplus value", "SELECT 1", [][]byte{[]byte("5")}},
		{"quoted placeholder takes no value", "SELECT '$1'", [][]byte{[]byte("5")}},
		{"two missing", "SELECT $2", [][]byte{[]byte("5")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, out, ex := newParamTestConn(t)
			c.txStatus = txStatusTransaction
			c.handleParse(parseMsgBody("s", tt.query))
			readWire(t, c, out)

			// An existing portal of the same name must survive the bad Bind.
			existing := &portal{stmt: c.stmts["s"]}
			c.portals["p"] = existing

			if err := c.runExtendedQueryMessage(c.handleBind, bindMsgBody("p", "s", tt.values...)); err != nil {
				t.Fatalf("runExtendedQueryMessage: %v", err)
			}
			msgs := readWire(t, c, out)
			if code := wireErrorCode(msgs); code != "08P01" {
				t.Fatalf("Bind: error %q (wire %q), want 08P01", code, wireTypes(msgs))
			}
			if bytes.Contains(msgs[0].payload, []byte("5")) && !strings.Contains(string(msgs[0].payload), "supplies") {
				t.Fatalf("error echoes a bound value: %q", msgs[0].payload)
			}
			if strings.ContainsRune(wireTypes(msgs), '2') {
				t.Fatal("BindComplete sent for a rejected Bind")
			}
			if c.portals["p"] != existing {
				t.Fatal("rejected Bind replaced the existing portal")
			}
			if c.txStatus != txStatusError {
				t.Fatalf("txStatus = %q, want %q", c.txStatus, txStatusError)
			}
			if !c.ignoreTillSync {
				t.Fatal("rejected Bind did not arm skip-until-Sync")
			}
			// Pipelined messages before Sync are discarded.
			if err := c.runExtendedQueryMessage(c.handleExecute, portalExecBody("p", 0)); err != nil {
				t.Fatalf("runExtendedQueryMessage: %v", err)
			}
			if msgs := readWire(t, c, out); len(msgs) != 0 || len(ex.calls) != 0 {
				t.Fatalf("message after the rejected Bind was processed: wire %q, executor calls %q", wireTypes(msgs), ex.calls)
			}
		})
	}
}

func TestBindArityRecoversAfterSync(t *testing.T) {
	c, out, _ := newParamTestConn(t)
	c.handleParse(parseMsgBody("s", "SELECT $1::int"))
	readWire(t, c, out)
	_ = c.runExtendedQueryMessage(c.handleBind, bindMsgBody("p", "s"))
	readWire(t, c, out)
	if !c.ignoreTillSync {
		t.Fatal("rejected Bind did not arm skip-until-Sync")
	}
	c.ignoreTillSync = false // what Sync does
	if err := c.runExtendedQueryMessage(c.handleBind, bindMsgBody("p", "s", []byte("7"))); err != nil {
		t.Fatalf("runExtendedQueryMessage: %v", err)
	}
	if msgs := readWire(t, c, out); wireTypes(msgs) != "2" {
		t.Fatalf("Bind after Sync: wire %q (error %s), want BindComplete", wireTypes(msgs), wireErrorCode(msgs))
	}
}

func TestBindRejectsFormatCountMismatch(t *testing.T) {
	c, out, _ := newParamTestConn(t)
	c.handleParse(parseMsgBody("s", "SELECT $1"))
	readWire(t, c, out)
	var buf bytes.Buffer
	buf.WriteString("p\x00s\x00")
	_ = binary.Write(&buf, binary.BigEndian, int16(2)) // two format codes ...
	_ = binary.Write(&buf, binary.BigEndian, int16(0))
	_ = binary.Write(&buf, binary.BigEndian, int16(0))
	_ = binary.Write(&buf, binary.BigEndian, int16(1)) // ... for one value
	_ = binary.Write(&buf, binary.BigEndian, int32(-1))
	_ = binary.Write(&buf, binary.BigEndian, int16(0))
	c.handleBind(buf.Bytes())
	if code := wireErrorCode(readWire(t, c, out)); code != "08P01" {
		t.Fatalf("error %q, want 08P01", code)
	}
	if _, ok := c.portals["p"]; ok {
		t.Fatal("portal created for a rejected Bind")
	}
}

// A refused argument substitution reaches the client as its own error from
// Describe, never as NoData.
func TestDescribeReportsRefusedSubstitution(t *testing.T) {
	refusal := &sqlcore.ParamError{Code: "22021", Msg: "invalid byte sequence"}

	c, out, ex := newParamTestConn(t)
	c.handleParse(parseMsgBody("s", "SELECT $1::text AS v"))
	readWire(t, c, out)
	ex.err = refusal
	c.handleDescribe(append([]byte{'S'}, "s\x00"...))
	msgs := readWire(t, c, out)
	if code := wireErrorCode(msgs); code != "22021" || strings.ContainsRune(wireTypes(msgs), 'n') {
		t.Fatalf("Describe(S): wire %q error %q, want ErrorResponse 22021 and no NoData", wireTypes(msgs), code)
	}

	ex.err = nil
	c.handleBind(bindMsgBody("p", "s", []byte("x")))
	readWire(t, c, out)
	ex.err = refusal
	c.handleDescribe(append([]byte{'P'}, "p\x00"...))
	msgs = readWire(t, c, out)
	if code := wireErrorCode(msgs); code != "22021" || strings.ContainsRune(wireTypes(msgs), 'n') {
		t.Fatalf("Describe(P): wire %q error %q, want ErrorResponse 22021 and no NoData", wireTypes(msgs), code)
	}
}

func TestExecuteReportsRefusedSubstitutionState(t *testing.T) {
	c, out, ex := newParamTestConn(t)
	c.handleParse(parseMsgBody("s", "SELECT $1::text AS v"))
	c.handleBind(bindMsgBody("p", "s", []byte("x")))
	readWire(t, c, out)
	ex.err = &sqlcore.ParamError{Code: "22021", Msg: "invalid byte sequence"}
	c.handleExecute(portalExecBody("p", 0))
	if code := wireErrorCode(readWire(t, c, out)); code != "22021" {
		t.Fatalf("Execute error %q, want 22021", code)
	}
}

func TestBinaryNumericArgumentsChargedDuringQueries(t *testing.T) {
	for _, describe := range []bool{true, false} {
		name := "Execute"
		if describe {
			name = "Describe"
		}
		t.Run(name, func(t *testing.T) {
			c, out, ex := newParamTestConn(t)
			c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
			c.bindProtocolBudget()
			t.Cleanup(c.releaseSessionState)
			c.handleParse(parseMsgBody("s", "SELECT $1::NUMERIC(10,2)", OidNumeric))
			c.handleBind(bindParamMsgBody("p", "s", []int16{1}, binaryNumericOne(80)))
			if got := wireTypes(readWire(t, c, out)); got != "12" {
				t.Fatalf("setup responses = %q, want 12", got)
			}
			used := c.server.protocolBudget.Used()
			want := "1." + strings.Repeat("0", 80)
			ex.onQuery = func(_ context.Context, _ string, args []any) error {
				if len(args) != 1 || args[0] != want {
					t.Fatalf("args = %v, want [%s]", args, want)
				}
				if got := c.server.protocolBudget.Used() - used; got < int64(len(want)) {
					t.Errorf("decoded argument charged %d bytes, want at least %d", got, len(want))
				}
				return nil
			}
			if describe {
				c.handleDescribe(extendedBody(describePortalFrame("p")))
			} else {
				c.handleExecute(portalExecBody("p", 0))
			}
			if code := wireErrorCode(readWire(t, c, out)); code != "" {
				t.Fatalf("unexpected SQLSTATE %s", code)
			}
			if len(ex.calls) != 1 || c.server.protocolBudget.Used() != used {
				t.Fatalf("queries = %v, usage = %d, want one query and usage %d", ex.calls, c.server.protocolBudget.Used(), used)
			}
		})
	}
}

func TestExtendedNumericRenderRefusalReturnsCharges(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message func(string) []byte
	}{
		{"Describe", describePortalFrame},
		{"Execute", executeFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, out, ex := newParamTestConn(t)
			c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
			c.server.cfg.MaxWireMessageSize = 256
			c.bindProtocolBudget()
			t.Cleanup(c.releaseSessionState)
			c.handleParse(parseMsgBody("s", "SELECT $1, $1, $1, $1, $1, $1, $1, $1", OidNumeric))
			c.handleBind(bindParamMsgBody("p", "s", []int16{1}, binaryNumericOne(80)))
			if got := wireTypes(readWire(t, c, out)); got != "12" {
				t.Fatalf("setup responses = %q, want 12", got)
			}
			retained := c.protoAcct.retained
			setLimit(t, &maxSessionRetainedBytes, retained+1900)
			c.txStatus = txStatusTransaction
			ex.onQuery = func(ctx context.Context, query string, args []any) error {
				// A single occurrence fits on this budget. The renderer sees the
				// repeated uses in the actual statement before building the SQL.
				if err := sqlcore.ValidateArgsContext(ctx, "SELECT $1", args); err != nil {
					t.Fatalf("single occurrence was refused: %v", err)
				}
				return sqlcore.ValidateArgsContext(ctx, query, args)
			}
			handler := c.handleExecute
			if tc.name == "Describe" {
				handler = c.handleDescribe
			}
			if err := c.runExtendedQueryMessage(handler, extendedBody(tc.message("p"))); err != nil {
				t.Fatal(err)
			}
			if code := wireErrorCode(readWire(t, c, out)); code != "54000" {
				t.Fatalf("SQLSTATE = %q, want 54000", code)
			}
			if len(ex.calls) != 1 || !c.ignoreTillSync || c.txStatus != txStatusError {
				t.Fatalf("calls = %v, skip until Sync = %v, transaction status = %c", ex.calls, c.ignoreTillSync, c.txStatus)
			}
			if got := c.server.protocolBudget.Used(); got != retained || c.protoAcct.retained != retained {
				t.Fatalf("session = %d, process = %d, want %d", c.protoAcct.retained, got, retained)
			}
		})
	}
}

// Every step of a multi-statement rewrite is checked before the first one
// runs: a refusal leaves the executor untouched (no BEGIN, no cleanup).
func TestMultiStatementRewriteValidatesBeforeRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []any
		code string
	}{
		{"later step references a missing argument", []any{"a"}, "42P02"},
		{"argument with a NUL byte", []any{"a\x00b", "c"}, "22021"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, out, ex := newParamTestConn(t)
			stmts := []string{"BEGIN", "CREATE TEMP TABLE w AS SELECT $1 AS a", "SELECT * FROM w WHERE a <> $2"}
			cleanup := []string{"DROP TABLE w", "COMMIT"}
			c.executeMultiStatementExtended(stmts, cleanup, tc.args, nil, false, context.Background())
			if code := wireErrorCode(readWire(t, c, out)); code != tc.code {
				t.Fatalf("error %q, want %s", code, tc.code)
			}
			if len(ex.calls) != 0 {
				t.Fatalf("executor ran %q before validation failed", ex.calls)
			}
		})
	}
}

package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/server/wire"
)

// sessionStateExecutor answers every query with a fresh n-row result set and
// every exec with an empty result, recording the result sets it handed out.
type sessionStateExecutor struct {
	pipelineRecordingExecutor
	rows       int
	queryCalls atomic.Int32
	rowSets    []*streamingRowSet
}

func (e *sessionStateExecutor) QueryContext(context.Context, string, ...any) (RowSet, error) {
	e.queryCalls.Add(1)
	rs := newSuspensionRowSet(e.rows)
	e.rowSets = append(e.rowSets, rs)
	return rs, nil
}

func (e *sessionStateExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}

func (*sessionStateExecutor) LastProfilingOutput() string { return "" }

func newSessionStateConn(t *testing.T, rows int) (*clientConn, *bytes.Buffer, *sessionStateExecutor) {
	t.Helper()
	executor := &sessionStateExecutor{rows: rows}
	c, out := newPipelineConn(t, executor)
	c.server.protocolBudget = NewProtocolMemoryBudget(DefaultProtocolMemoryBudget)
	c.server.queryLogger = &QueryLogger{ch: make(chan QueryLogEntry, 1000)}
	return c, out, executor
}

func setLimit[T any](t *testing.T, p *T, v T) {
	t.Helper()
	old := *p
	*p = v
	t.Cleanup(func() { *p = old })
}

func extendedBody(frame []byte) []byte { return frame[5:] }

func executeMaxRowsFrame(portal string, maxRows int32) []byte {
	return pgFrame(wire.MsgExecute, portalExecBody(portal, maxRows))
}

func closeFrame(kind byte, name string) []byte {
	return pgFrame(wire.MsgClose, append([]byte{kind}, append([]byte(name), 0)...))
}

func countFrames(frames []wireFrame, msgType byte) int {
	n := 0
	for _, f := range frames {
		if f.msgType == msgType {
			n++
		}
	}
	return n
}

func TestPreparedStatementCountLimit(t *testing.T) {
	setLimit(t, &maxSessionPreparedStatements, 3)
	c, out, _ := newSessionStateConn(t, 1)
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s1", "DELETE FROM t WHERE id = 1"),
		parseFrame("s2", "DELETE FROM t WHERE id = 2"),
		parseFrame("s3", "DELETE FROM t WHERE id = 3"),
		parseFrame("s4", "DELETE FROM t WHERE id = 4"), // refused
		pgFrame(wire.MsgSync, nil),
		parseFrame("", "DELETE FROM t WHERE id = 5"), // the unnamed slot is always available
		closeFrame('S', "s1"),
		parseFrame("s4", "DELETE FROM t WHERE id = 4"), // room again
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got, want := frameTypes(frames), "111EZ131Z"; got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 54000" {
		t.Fatalf("errors = %v, want [ERROR 54000]", got)
	}
}

func TestPortalAndCursorCountLimits(t *testing.T) {
	setLimit(t, &maxSessionPortals, 2)
	setLimit(t, &maxSessionCursors, 2)
	c, out, _ := newSessionStateConn(t, 1)
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s", "DELETE FROM t WHERE id = 1"),
		bindFrame("p1", "s"),
		bindFrame("p2", "s"),
		bindFrame("p1", "s"), // replacing a portal does not count twice
		bindFrame("p3", "s"), // refused
		pgFrame(wire.MsgSync, nil),
		bindFrame("", "s"), // unnamed portal always available
		pgFrame(wire.MsgSync, nil),
		queryFrame("DECLARE c1 CURSOR FOR SELECT 1"),
		queryFrame("DECLARE c2 CURSOR FOR SELECT 1"),
		queryFrame("DECLARE c3 CURSOR FOR SELECT 1"), // refused
		queryFrame("DECLARE c1 CURSOR FOR SELECT 2"), // replacement is fine
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 2 || got[0] != "ERROR 54000" || got[1] != "ERROR 54000" {
		t.Fatalf("errors = %v, want two ERROR 54000 (portal, cursor)", got)
	}
	if got, want := frameTypes(frames), "1222EZ2ZCZCZEZCZ"; got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
}

func TestSessionRetainedBytesLimit(t *testing.T) {
	setLimit(t, &maxSessionRetainedBytes, 64<<10)
	c, out, _ := newSessionStateConn(t, 1)
	c.server.cfg.MaxWireMessageSize = 64 << 10
	big := "DELETE FROM t WHERE x = '" + strings.Repeat("a", 24<<10) + "'"
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s1", big),
		parseFrame("s2", big),
		parseFrame("s3", big), // 3 × 24 KiB no longer fits in 64 KiB
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 54000" {
		t.Fatalf("errors = %v (frames %q), want one ERROR 54000", got, frameTypes(frames))
	}
}

// A portal keeps its statement's bytes charged after Close('S') and after
// the statement name is reused; the charge goes with the last reference.
func TestPreparedStatementBytesPinnedByPortal(t *testing.T) {
	c, _, _ := newSessionStateConn(t, 1)
	c.orgID = "org-pin"
	c.bindProtocolBudget()
	budget := c.server.protocolBudget
	big := "DELETE FROM t WHERE x = '" + strings.Repeat("a", 40<<10) + "'"

	c.handleParse(extendedBody(parseFrame("s1", big)))
	afterParse := c.protoAcct.retained
	if afterParse < 40<<10 {
		t.Fatalf("retained after Parse = %d, want at least the query size", afterParse)
	}
	c.handleBind(extendedBody(bindFrame("p1", "s1")))
	c.handleClose([]byte("Ss1\x00"))
	if c.protoAcct.retained < 40<<10 {
		t.Fatalf("retained after Close('S') = %d: the portal still pins the statement", c.protoAcct.retained)
	}
	// Reuse the name: the new statement is charged, the old stays pinned.
	c.handleParse(extendedBody(parseFrame("s1", big)))
	if c.protoAcct.retained < 80<<10 {
		t.Fatalf("retained with a pinned old statement and a new one = %d", c.protoAcct.retained)
	}
	c.handleClose([]byte("Pp1\x00"))
	c.handleClose([]byte("Ss1\x00"))
	if c.protoAcct.retained != 0 {
		t.Fatalf("retained after closing everything = %d, want 0", c.protoAcct.retained)
	}
	if budget.Used() != 0 || budget.OrgUsed("org-pin") != 0 {
		t.Fatalf("budget after closing everything: used=%d org=%d", budget.Used(), budget.OrgUsed("org-pin"))
	}
	c.releaseSessionState()
	if budget.trackedOrgs() != 0 {
		t.Fatal("org entry not evicted after teardown")
	}
}

// Teardown at the end of the message loop returns every charge and the org
// entry, whatever the session left open.
func TestMessageLoopTeardownReturnsAllCharges(t *testing.T) {
	c, out, _ := newSessionStateConn(t, 5)
	c.orgID = "org-teardown"
	budget := c.server.protocolBudget
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s1", "SELECT * FROM t"),
		parseFrame("s2", "DELETE FROM t WHERE id = 1"),
		bindFrame("p1", "s1"),
		executeMaxRowsFrame("p1", 2), // suspended portal with an open rowset
		bindFrame("p2", "s2"),
		closeFrame('S', "s1"),
		pgFrame(wire.MsgSync, nil),
		queryFrame("DECLARE c1 CURSOR FOR SELECT 1"),
		queryFrame("FETCH 1 FROM c1"),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v (frames %q)", err, frameTypes(frames))
	}
	if len(c.stmts)+len(c.portals)+len(c.cursors) != 0 {
		t.Fatalf("state left after teardown: %d stmts, %d portals, %d cursors", len(c.stmts), len(c.portals), len(c.cursors))
	}
	if c.protoAcct.retained != 0 || budget.Used() != 0 || budget.OrgUsed("org-teardown") != 0 || budget.trackedOrgs() != 0 {
		t.Fatalf("charges after teardown: session=%d process=%d org=%d orgs=%d",
			c.protoAcct.retained, budget.Used(), budget.OrgUsed("org-teardown"), budget.trackedOrgs())
	}
	// Teardown is idempotent.
	c.releaseSessionState()
}

// Outside a transaction block, Sync destroys completed portals but keeps a
// suspended one so the client can keep paging.
func TestIdleSyncCollectsCompletedPortalsKeepsSuspended(t *testing.T) {
	c, out, executor := newSessionStateConn(t, 3)
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s1", "SELECT * FROM t"),
		bindFrame("p_done", "s1"),
		bindFrame("p_susp", "s1"),
		bindFrame("p_unrun", "s1"),
		executeMaxRowsFrame("p_done", 0),
		executeMaxRowsFrame("p_susp", 2),
		pgFrame(wire.MsgSync, nil),
		executeMaxRowsFrame("p_susp", 0), // resumes after Sync
		pgFrame(wire.MsgSync, nil),
		executeMaxRowsFrame("p_unrun", 0), // bound, not yet executed: kept
		pgFrame(wire.MsgSync, nil),
		executeMaxRowsFrame("p_done", 0), // collected at the first Sync
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 34000" {
		t.Fatalf("errors = %v, want [ERROR 34000] for the collected portal only", got)
	}
	if got := countFrames(frames, wire.MsgDataRow); got != 9 {
		t.Fatalf("data rows = %d, want 9 (3 + 2 + 1 + 3)", got)
	}
	if got := countFrames(frames, wire.MsgPortalSuspended); got != 1 {
		t.Fatalf("PortalSuspended = %d, want 1", got)
	}
	if got := executor.queryCalls.Load(); got != 3 {
		t.Fatalf("query executions = %d, want 3 (the suspended portal resumed, not re-ran)", got)
	}
}

// Inside a transaction block Sync keeps completed portals; COMMIT destroys
// every portal.
func TestTransactionEndDestroysAllPortals(t *testing.T) {
	c, out, _ := newSessionStateConn(t, 2)
	frames, err := runLoop(t, c, out, joinFrames(
		queryFrame("BEGIN"),
		parseFrame("s1", "SELECT * FROM t"),
		bindFrame("p1", "s1"),
		executeMaxRowsFrame("p1", 0),
		pgFrame(wire.MsgSync, nil),
		executeMaxRowsFrame("p1", 0), // still there inside the transaction
		pgFrame(wire.MsgSync, nil),
		queryFrame("COMMIT"),
		executeMaxRowsFrame("p1", 0), // destroyed at transaction end
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 34000" {
		t.Fatalf("errors = %v, want [ERROR 34000] after COMMIT only", got)
	}
	if got := countFrames(frames, wire.MsgDataRow); got != 4 {
		t.Fatalf("data rows = %d, want 4", got)
	}
}

// A cursor read to its end releases its result stream but stays open at the
// end: later FETCHes return no rows without re-running the query.
func TestExhaustedCursorReleasesStream(t *testing.T) {
	c, out, executor := newSessionStateConn(t, 3)
	frames, err := runLoop(t, c, out, joinFrames(
		queryFrame("DECLARE c1 CURSOR FOR SELECT * FROM t"),
		queryFrame("FETCH 2 FROM c1"),
		queryFrame("FETCH 10 FROM c1"), // reads past the end
		queryFrame("FETCH 10 FROM c1"),
		queryFrame("MOVE 5 IN c1"),
		queryFrame("CLOSE c1"),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if errs := errorSeverityCodes(frames); len(errs) != 0 {
		t.Fatalf("errors = %v", errs)
	}
	if got := countFrames(frames, wire.MsgDataRow); got != 3 {
		t.Fatalf("data rows = %d, want 3", got)
	}
	if got := executor.queryCalls.Load(); got != 1 {
		t.Fatalf("cursor query ran %d times, want 1", got)
	}
	if len(executor.rowSets) != 1 || !executor.rowSets[0].closed {
		t.Fatal("exhausted cursor stream was not released")
	}
}

// Ordinary client usage stays well inside the limits.
func TestSessionLimitsAdmitOrdinaryWorkloads(t *testing.T) {
	c, out, _ := newSessionStateConn(t, 1)
	var stream [][]byte
	for i := 0; i < 512; i++ {
		stream = append(stream, parseFrame(fmt.Sprintf("stmt_%d", i), fmt.Sprintf("DELETE FROM t WHERE id = %d", i)))
	}
	stream = append(stream, pgFrame(wire.MsgSync, nil))
	for tx := 0; tx < 6; tx++ {
		stream = append(stream, queryFrame("BEGIN"))
		for i := 0; i < 500; i++ {
			stream = append(stream, bindFrame(fmt.Sprintf("portal_%d_%d", tx, i), fmt.Sprintf("stmt_%d", i)))
		}
		stream = append(stream, pgFrame(wire.MsgSync, nil), queryFrame("COMMIT"))
	}
	frames, err := runLoop(t, c, out, joinFrames(stream...))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if errs := errorSeverityCodes(frames); len(errs) != 0 {
		t.Fatalf("errors = %v", errs[:min(len(errs), 3)])
	}
	if got := countFrames(frames, '2'); got != 3000 {
		t.Fatalf("BindComplete = %d, want 3000", got)
	}
}

func TestParseRejectsMalformedParameterTypeCount(t *testing.T) {
	c, out, _ := newSessionStateConn(t, 1)
	var body bytes.Buffer
	body.WriteString("s\x00DELETE FROM t WHERE id = $1\x00")
	_ = binary.Write(&body, binary.BigEndian, uint16(0xFFFF)) // claims 65535 OIDs, sends one
	_ = binary.Write(&body, binary.BigEndian, int32(23))
	frames, err := runLoop(t, c, out, joinFrames(pgFrame(wire.MsgParse, body.Bytes()), pgFrame(wire.MsgSync, nil)))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 08P01" {
		t.Fatalf("errors = %v, want [ERROR 08P01]", got)
	}

	// A count above 32767 is valid when the OIDs are present.
	c2, out2, _ := newSessionStateConn(t, 1)
	body.Reset()
	body.WriteString("s\x00DELETE FROM t WHERE id = $1\x00")
	_ = binary.Write(&body, binary.BigEndian, uint16(40000))
	body.Write(make([]byte, 4*40000))
	frames, err = runLoop(t, c2, out2, joinFrames(pgFrame(wire.MsgParse, body.Bytes()), pgFrame(wire.MsgSync, nil)))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := frameTypes(frames); got != "1Z" {
		t.Fatalf("frames = %q, want 1Z", got)
	}
}

// wideResultExecutor answers every query with a fresh three-row result set
// of cols columns with long names, recording the result sets it handed out.
type wideResultExecutor struct {
	pipelineRecordingExecutor
	cols    int
	rowSets []*streamingRowSet
}

func (e *wideResultExecutor) QueryContext(context.Context, string, ...any) (RowSet, error) {
	rs := &streamingRowSet{}
	row := make([]any, e.cols)
	for i := range row {
		rs.cols = append(rs.cols, fmt.Sprintf("%s_%d", strings.Repeat("c", 1<<10), i))
		rs.colTypers = append(rs.colTypers, stringColumnTyper{})
		row[i] = "v"
	}
	rs.rows = [][]any{row, row, row}
	e.rowSets = append(e.rowSets, rs)
	return rs, nil
}

func (e *wideResultExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}

func (*wideResultExecutor) LastProfilingOutput() string { return "" }

// stateLimitCase selects which protocol memory limit a wide result set
// (128 columns of ~1 KiB names) runs into. setup runs before the connection
// binds its budget share and returns the sessions holding the rest of the
// shared budget.
type stateLimitCase struct {
	name     string
	wantCode string
	setup    func(t *testing.T, c *clientConn) []*clientConn
}

// holdBudget charges n bytes to a separate session of org, standing in for
// other sessions sharing the budget.
func holdBudget(t *testing.T, c *clientConn, org string, n int64) *clientConn {
	t.Helper()
	other := &clientConn{server: c.server, orgID: org}
	other.bindProtocolBudget()
	if err := other.reserveSessionBytes(n); err != nil {
		t.Fatalf("prefill %s: %v", org, err)
	}
	return other
}

func stateLimitCases() []stateLimitCase {
	return []stateLimitCase{
		{
			name:     "session limit",
			wantCode: "ERROR 54000",
			setup: func(t *testing.T, c *clientConn) []*clientConn {
				setLimit(t, &maxSessionRetainedBytes, 64<<10)
				c.server.cfg.MaxWireMessageSize = 64 << 10
				return nil
			},
		},
		{
			name:     "organization limit",
			wantCode: "ERROR 53200",
			setup: func(t *testing.T, c *clientConn) []*clientConn {
				c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
				c.orgID = "org-a"
				return []*clientConn{holdBudget(t, c, "org-a", MinProtocolMemoryBudget/2-64<<10)}
			},
		},
		{
			name:     "process limit",
			wantCode: "ERROR 53200",
			setup: func(t *testing.T, c *clientConn) []*clientConn {
				c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
				c.orgID = "org-a"
				return []*clientConn{
					holdBudget(t, c, "org-b", MinProtocolMemoryBudget/2),
					holdBudget(t, c, "org-c", MinProtocolMemoryBudget/2-64<<10),
				}
			},
		},
	}
}

func newWideResultConn(t *testing.T, tc stateLimitCase) (*clientConn, *bytes.Buffer, *wideResultExecutor, []*clientConn) {
	t.Helper()
	executor := &wideResultExecutor{cols: 128}
	c, out := newPipelineConn(t, executor)
	c.server.protocolBudget = NewProtocolMemoryBudget(DefaultProtocolMemoryBudget)
	c.server.queryLogger = &QueryLogger{ch: make(chan QueryLogEntry, 1000)}
	c.cursors = map[string]*cursorState{}
	others := tc.setup(t, c)
	c.bindProtocolBudget()
	return c, out, executor, others
}

func runSimpleQuery(t *testing.T, c *clientConn, query string) {
	t.Helper()
	if err := c.handleQuery(extendedBody(queryFrame(query))); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// assertBudgetWithinLimits checks that no shared counter was pushed above
// its limit.
func assertBudgetWithinLimits(t *testing.T, c *clientConn) {
	t.Helper()
	budget := c.server.protocolBudget
	if budget.Used() > budget.Limit() {
		t.Fatalf("process usage %d above its limit %d", budget.Used(), budget.Limit())
	}
	for _, org := range []string{"org-a", "org-b", "org-c"} {
		if used := budget.OrgUsed(org); used > budget.Limit()/protocolBudgetOrgShareDivisor {
			t.Fatalf("%s usage %d above its share %d", org, used, budget.Limit()/protocolBudgetOrgShareDivisor)
		}
	}
}

// assertAllChargesReturned tears every session down and checks the budget
// is back to zero.
func assertAllChargesReturned(t *testing.T, c *clientConn, others []*clientConn) {
	t.Helper()
	c.releaseSessionState()
	for _, o := range others {
		o.releaseSessionState()
	}
	budget := c.server.protocolBudget
	if budget.Used() != 0 || budget.trackedOrgs() != 0 {
		t.Fatalf("budget after teardown: used=%d orgs=%d", budget.Used(), budget.trackedOrgs())
	}
}

// Opening a cursor whose result metadata does not fit the session's
// protocol memory is refused with the limit's SQLSTATE: the result stream
// is closed, the cursor stays declared but unopened, nothing beyond the
// declaration stays charged and no shared counter goes above its limit.
func TestCursorOpenRefusedByProtocolMemoryLimits(t *testing.T) {
	prepareFetch := func(c *clientConn) {
		c.handleParse(extendedBody(parseFrame("f", "FETCH 1 FROM c1")))
		c.handleBind(extendedBody(bindFrame("pf", "f")))
	}
	opens := []struct {
		name    string
		prepare func(c *clientConn)
		open    func(t *testing.T, c *clientConn)
	}{
		{"fetch", nil, func(t *testing.T, c *clientConn) { runSimpleQuery(t, c, "FETCH 1 FROM c1") }},
		{"cursor as portal", nil, func(_ *testing.T, c *clientConn) { c.handleDescribe([]byte("Pc1\x00")) }},
		{"describe statement", prepareFetch, func(_ *testing.T, c *clientConn) { c.handleDescribe([]byte("Sf\x00")) }},
		{"describe portal", prepareFetch, func(_ *testing.T, c *clientConn) { c.handleDescribe([]byte("Ppf\x00")) }},
		{"extended fetch", prepareFetch, func(_ *testing.T, c *clientConn) { c.handleExecute(portalExecBody("pf", 0)) }},
	}
	for _, tc := range stateLimitCases() {
		for _, op := range opens {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				c, out, executor, others := newWideResultConn(t, tc)
				budget := c.server.protocolBudget
				runSimpleQuery(t, c, "BEGIN")
				runSimpleQuery(t, c, "DECLARE c1 CURSOR FOR SELECT * FROM wide")
				if op.prepare != nil {
					op.prepare(c)
				}
				declared, usedBefore := c.protoAcct.retained, budget.Used()

				op.open(t, c)

				_ = c.writer.Flush()
				if got := errorSeverityCodes(scanWireFrames(t, out.Bytes())); len(got) != 1 || got[0] != tc.wantCode {
					t.Fatalf("errors = %v, want [%s]", got, tc.wantCode)
				}
				if bytes.Contains(out.Bytes(), []byte("out of memory: session")) {
					t.Fatal("session limit reported with the shared-budget wording")
				}
				if len(executor.rowSets) != 1 || !executor.rowSets[0].closed {
					t.Fatalf("result stream not closed after the refusal (%d opened)", len(executor.rowSets))
				}
				cs := c.cursors["c1"]
				if cs == nil || cs.rows != nil || cs.cols != nil || cs.colTypes != nil || cs.typeOIDs != nil || cs.cleanup != nil {
					t.Fatalf("cursor not left declared and unopened: %+v", cs)
				}
				if c.protoAcct.retained != declared || budget.Used() != usedBefore {
					t.Fatalf("charges after the refusal: session %d (declared %d), process %d (before %d)",
						c.protoAcct.retained, declared, budget.Used(), usedBefore)
				}
				assertBudgetWithinLimits(t, c)
				if c.txStatus != txStatusError {
					t.Fatalf("txStatus = %c, want failed transaction", c.txStatus)
				}

				runSimpleQuery(t, c, "ROLLBACK")
				if len(c.cursors) != 0 {
					t.Fatalf("%d cursors left after ROLLBACK", len(c.cursors))
				}
				assertAllChargesReturned(t, c, others)
			})
		}
	}
}

// Suspending a portal whose execution state does not fit the session's
// protocol memory ends the execution with the limit's SQLSTATE instead of
// PortalSuspended: the result stream is closed, the portal keeps no
// execution state, nothing beyond the bound portal stays charged and no
// shared counter goes above its limit.
func TestPortalSuspensionRefusedByProtocolMemoryLimits(t *testing.T) {
	for _, tc := range stateLimitCases() {
		t.Run(tc.name, func(t *testing.T) {
			c, out, executor, others := newWideResultConn(t, tc)
			budget := c.server.protocolBudget
			runSimpleQuery(t, c, "BEGIN")
			c.handleParse(extendedBody(parseFrame("s1", "SELECT * FROM wide")))
			c.handleBind(extendedBody(bindFrame("p1", "s1")))
			bound, usedBefore := c.protoAcct.retained, budget.Used()

			c.handleExecute(portalExecBody("p1", 1))

			_ = c.writer.Flush()
			frames := scanWireFrames(t, out.Bytes())
			if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != tc.wantCode {
				t.Fatalf("errors = %v, want [%s]", got, tc.wantCode)
			}
			if got := countFrames(frames, wire.MsgPortalSuspended); got != 0 {
				t.Fatalf("PortalSuspended sent %d times for a refused suspension", got)
			}
			if len(executor.rowSets) == 0 {
				t.Fatal("query never ran")
			}
			for i, rs := range executor.rowSets {
				if !rs.closed {
					t.Fatalf("result stream %d not closed after the refusal", i)
				}
			}
			if p := c.portals["p1"]; p == nil || p.exec != nil {
				t.Fatalf("portal kept execution state after the refusal: %+v", p)
			}
			if c.protoAcct.retained != bound || budget.Used() != usedBefore {
				t.Fatalf("charges after the refusal: session %d (bound %d), process %d (before %d)",
					c.protoAcct.retained, bound, budget.Used(), usedBefore)
			}
			assertBudgetWithinLimits(t, c)
			if c.txStatus != txStatusError {
				t.Fatalf("txStatus = %c, want failed transaction", c.txStatus)
			}
			assertAllChargesReturned(t, c, others)
		})
	}
}

// A Bind refused by the session limits fails the explicit transaction it
// runs in, like any other failed message.
func TestRefusedBindFailsTransaction(t *testing.T) {
	setLimit(t, &maxSessionPortals, 1)
	c, out, _ := newSessionStateConn(t, 1)
	frames, err := runLoop(t, c, out, joinFrames(
		queryFrame("BEGIN"),
		parseFrame("s", "DELETE FROM t WHERE id = 1"),
		bindFrame("p1", "s"),
		bindFrame("p2", "s"), // refused
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := frameTypes(frames); got != "CZ12EZ" {
		t.Fatalf("frames = %q, want CZ12EZ", got)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 54000" {
		t.Fatalf("errors = %v, want [ERROR 54000]", got)
	}
	if status := frames[len(frames)-1].body[0]; status != txStatusError {
		t.Fatalf("ReadyForQuery status = %c, want failed transaction", status)
	}
}

func TestBinaryNumericDecodeLimitsAndSync(t *testing.T) {
	for _, tc := range []struct {
		name, portal, code string
		message            func(string) []byte
	}{
		{"named Describe session limit", "p", "54000", describePortalFrame},
		{"unnamed Execute shared limit", "", "53200", executeFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ex := &paramRecordingExecutor{}
			c, out := newPipelineConn(t, ex)
			c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
			c.server.cfg.MaxWireMessageSize = 256
			c.bindProtocolBudget()
			c.txStatus = txStatusTransaction
			c.handleParse(parseMsgBody("s", "SELECT $1::NUMERIC(10,2), $2::NUMERIC(10,2)", OidNumeric, OidNumeric))
			val := binaryNumericOne(80)
			c.handleBind(bindParamMsgBody(tc.portal, "s", []int16{1}, val, val))
			if got := wireTypes(readWire(t, c, out)); got != "12" {
				t.Fatalf("setup responses = %q, want 12", got)
			}

			const headroom = 195 // room for one argument, plus both argument slots
			var others []*clientConn
			if tc.code == "54000" {
				setLimit(t, &maxSessionRetainedBytes, c.protoAcct.retained+headroom)
			} else {
				others = append(others, holdBudget(t, c, "", MinProtocolMemoryBudget-c.protoAcct.retained-headroom))
			}
			frames, err := runLoop(t, c, out, joinFrames(
				tc.message(tc.portal),
				executeFrame(tc.portal), // ignored until Sync
				pgFrame(wire.MsgSync, nil),
				parseFrame("", "ROLLBACK"),
				bindFrame("", ""),
				executeFrame(""),
				pgFrame(wire.MsgSync, nil),
			))
			if err != nil {
				t.Fatalf("messageLoop: %v", err)
			}
			if got := frameTypes(frames); got != "EZ12CZ" {
				t.Fatalf("frames = %q, want EZ12CZ", got)
			}
			if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR "+tc.code {
				t.Fatalf("errors = %v, want [ERROR %s]", got, tc.code)
			}
			if frames[1].body[0] != txStatusError || frames[5].body[0] != txStatusIdle {
				t.Fatalf("ReadyForQuery statuses = %q and %q, want E and I", frames[1].body, frames[5].body)
			}
			if len(ex.calls) != 1 || ex.calls[0] != "ROLLBACK" {
				t.Fatalf("executor calls = %v, want [ROLLBACK]", ex.calls)
			}
			assertAllChargesReturned(t, c, others)
		})
	}
}

// The recovery allowance admits small unnamed statements and portals
// without refusing, but those charges still count toward every limit: a
// named portal pinning an earlier unnamed statement is refused once the
// budget is full, so the overshoot stays within a few allowances however
// long the session repeats the cycle, and ROLLBACK still runs through the
// extended protocol.
func TestRecoveryAllowanceStaysBounded(t *testing.T) {
	c, out, _ := newSessionStateConn(t, 1)
	c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
	budget := c.server.protocolBudget
	other := holdBudget(t, c, "", MinProtocolMemoryBudget-200<<10)
	c.bindProtocolBudget()
	runSimpleQuery(t, c, "BEGIN")

	const allowance = wire.MaxSmallMessageLength + preparedStmtOverhead + sessionMapEntryOverhead
	q := "DELETE FROM t WHERE x = '" + strings.Repeat("a", 9000) + "'"
	refused := 0
	for i := 0; i < 300; i++ {
		c.handleParse(extendedBody(parseFrame("", q)))
		before := len(c.portals)
		c.handleBind(extendedBody(bindFrame(fmt.Sprintf("p%d", i), "")))
		if len(c.portals) == before {
			refused++
		}
		c.handleBind(extendedBody(bindFrame("", ""))) // the unnamed portal pins this statement
		if over := budget.Used() - budget.Limit(); over > 3*allowance {
			t.Fatalf("iteration %d: usage %d bytes above the limit", i, over)
		}
	}
	if refused == 0 {
		t.Fatal("no named portal was refused on a full budget")
	}

	_ = c.writer.Flush()
	out.Reset()
	c.ignoreTillSync = false
	c.handleParse(extendedBody(parseFrame("", "ROLLBACK")))
	c.handleBind(extendedBody(bindFrame("", "")))
	c.handleExecute(portalExecBody("", 0))
	_ = c.writer.Flush()
	if got := errorSeverityCodes(scanWireFrames(t, out.Bytes())); len(got) != 0 {
		t.Fatalf("ROLLBACK on an exhausted session: errors %v", got)
	}
	if c.txStatus != txStatusIdle {
		t.Fatalf("txStatus = %c after ROLLBACK, want idle", c.txStatus)
	}
	assertAllChargesReturned(t, c, []*clientConn{other})
}

type largeExactColumnType struct {
	name  string
	exact string
}

func (l largeExactColumnType) DatabaseTypeName() string              { return l.name }
func (l largeExactColumnType) ExactDatabaseTypeName() (string, bool) { return l.exact, l.exact != "" }

type customTypesRowSet struct {
	*streamingRowSet
	colTypes []ColumnTyper
}

func (r *customTypesRowSet) ColumnTypes() ([]ColumnTyper, error) { return r.colTypes, nil }

type customTypesExecutor struct {
	pipelineRecordingExecutor
	cols     []string
	colTypes []ColumnTyper
}

func (e *customTypesExecutor) QueryContext(context.Context, string, ...any) (RowSet, error) {
	rs := newSuspensionRowSet(1)
	rs.cols = e.cols
	return &customTypesRowSet{streamingRowSet: rs, colTypes: e.colTypes}, nil
}

// Opening a cursor drops large composite and transport-backed type descriptors
// down to compact type names that preserve identical PostgreSQL TypeInfo.
func TestCursorOpenCompactsLargeTypeDescriptors(t *testing.T) {
	bigStruct := `STRUCT("` + strings.Repeat("f", 200<<10) + `" INTEGER)`
	cases := []ColumnTyper{
		largeExactColumnType{name: bigStruct, exact: bigStruct},
		largeExactColumnType{name: "VARCHAR(" + strings.Repeat("9", 64<<10) + ")", exact: "VARCHAR"},
		largeExactColumnType{name: "DECIMAL(" + strings.Repeat(" ", 16<<10) + "12,3)", exact: "DECIMAL(12,3)"},
		largeExactColumnType{name: "INTEGER[]", exact: "INTEGER[]"},
		largeExactColumnType{name: "UUID", exact: "UUID"},
		largeExactColumnType{name: "TIMESTAMPTZ", exact: "TIMESTAMPTZ"},
	}
	cols := make([]string, len(cases))
	for i := range cases {
		cols[i] = fmt.Sprintf("c%d", i)
	}
	c, _, _ := newSessionStateConn(t, 1)
	c.executor = &customTypesExecutor{cols: cols, colTypes: cases}

	runSimpleQuery(t, c, "BEGIN")
	runSimpleQuery(t, c, "DECLARE c1 CURSOR FOR SELECT * FROM t")
	runSimpleQuery(t, c, "FETCH 1 FROM c1")

	cs := c.cursors["c1"]
	if cs == nil || len(cs.colTypes) != len(cases) {
		t.Fatalf("cursor colTypes = %v, want %d entries", cs, len(cases))
	}
	for i, orig := range cases {
		got := cs.colTypes[i]
		if _, isExact := got.(sqlcore.ExactColumnTyper); isExact {
			t.Fatalf("col %d still retains ExactColumnTyper %T", i, got)
		}
		if gotInfo, wantInfo := getTypeInfo(got), getTypeInfo(orig); gotInfo != wantInfo {
			t.Fatalf("col %d TypeInfo = %+v, want %+v", i, gotInfo, wantInfo)
		}
		if len(got.DatabaseTypeName()) > 32 {
			t.Fatalf("col %d retained %d-byte type name", i, len(got.DatabaseTypeName()))
		}
	}
	if cs.payloadCharged > 4096 {
		t.Fatalf("compacted cursor charge = %d bytes, expected compact metadata", cs.payloadCharged)
	}
	assertAllChargesReturned(t, c, nil)
}

// cursorPayloadBytes accounts for both DatabaseTypeName and ExactDatabaseTypeName,
// so any uncompacted large descriptor is charged and refused by rechargeCursor.
func TestCursorPayloadBytesAccountsForTypeDescriptors(t *testing.T) {
	bigName := strings.Repeat("x", 128<<10)
	bigExact := strings.Repeat("y", 128<<10)
	cs := &cursorState{
		query:    "SELECT 1",
		cols:     []string{"c"},
		colTypes: []ColumnTyper{largeExactColumnType{name: bigName, exact: bigExact}},
		typeOIDs: []int32{OidText},
	}
	if got := cursorPayloadBytes(cs); got < int64(len(bigName)+len(bigExact)) {
		t.Fatalf("cursorPayloadBytes = %d, want >= %d", got, len(bigName)+len(bigExact))
	}

	c, _, _ := newSessionStateConn(t, 1)
	c.server.cfg.MaxWireMessageSize = 64 << 10
	origLimit := maxSessionRetainedBytes
	maxSessionRetainedBytes = 64 << 10
	t.Cleanup(func() { maxSessionRetainedBytes = origLimit })

	if err := c.storeCursor("c1", &cursorState{query: "SELECT 1"}); err != nil {
		t.Fatalf("storeCursor: %v", err)
	}
	stored := c.cursors["c1"]
	stored.cols = cs.cols
	stored.colTypes = cs.colTypes
	stored.typeOIDs = cs.typeOIDs
	err := c.rechargeCursor(stored)
	if !isProtocolLimitError(err) {
		t.Fatalf("rechargeCursor err = %v, want protocol limit error", err)
	}
	if code, _ := protocolLimitFields(err); code != "54000" {
		t.Fatalf("SQLSTATE = %s, want 54000", code)
	}
	assertBudgetWithinLimits(t, c)
	assertAllChargesReturned(t, c, nil)
}

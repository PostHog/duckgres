package server

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/posthog/duckgres/server/wire"
)

// smallLimitConn is a pipeline connection with a 64 KiB message size limit
// (framing ceiling 128 KiB) and its own protocol memory budget.
func smallLimitConn(t *testing.T) (*clientConn, *bytes.Buffer, *pipelineRecordingExecutor) {
	t.Helper()
	executor := &pipelineRecordingExecutor{}
	c, out := newPipelineConn(t, executor)
	c.server.cfg.MaxWireMessageSize = 64 << 10
	c.server.protocolBudget = NewProtocolMemoryBudget(DefaultProtocolMemoryBudget)
	return c, out, executor
}

// runLoop runs the message loop over stream (Terminate appended) and returns
// its error and the frames written.
func runLoop(t *testing.T, c *clientConn, out *bytes.Buffer, stream io.Reader) ([]wireFrame, error) {
	t.Helper()
	c.reader = bufio.NewReader(io.MultiReader(stream, bytes.NewReader(pgFrame(wire.MsgTerminate, nil))))
	err := c.messageLoop()
	_ = c.writer.Flush()
	return scanWireFrames(t, out.Bytes()), err
}

func joinFrames(frames ...[]byte) io.Reader {
	return bytes.NewReader(bytes.Join(frames, nil))
}

// frameErrorFields returns the severity and SQLSTATE of an ErrorResponse frame.
func frameErrorFields(f wireFrame) (severity, code string) {
	for _, field := range bytes.Split(f.body, []byte{0}) {
		if len(field) == 0 {
			continue
		}
		switch field[0] {
		case 'S':
			severity = string(field[1:])
		case 'C':
			code = string(field[1:])
		}
	}
	return severity, code
}

// errorSeverityCodes lists "SEVERITY SQLSTATE" for every ErrorResponse frame.
func errorSeverityCodes(frames []wireFrame) []string {
	var codes []string
	for _, f := range frames {
		if f.msgType == wire.MsgErrorResponse {
			severity, code := frameErrorFields(f)
			codes = append(codes, severity+" "+code)
		}
	}
	return codes
}

// queryOfSize builds a Query message whose total length is exactly n bytes.
func queryOfSize(n int) []byte {
	body := make([]byte, n-4)
	copy(body, "DELETE FROM t WHERE x = '")
	for i := len("DELETE FROM t WHERE x = '"); i < len(body)-2; i++ {
		body[i] = 'a'
	}
	body[len(body)-2] = '\''
	body[len(body)-1] = 0
	return pgFrame(wire.MsgQuery, body)
}

// lazyFrame streams a message whose body is n zero bytes without
// materializing it.
func lazyFrame(msgType byte, n int) io.Reader {
	hdr := []byte{msgType, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(hdr[1:], uint32(n+4))
	return io.MultiReader(bytes.NewReader(hdr), io.LimitReader(zeroReader{}, int64(n)))
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestOversizedQueryIsRefusedAndConnectionReused(t *testing.T) {
	c, out, executor := smallLimitConn(t)
	frames, err := runLoop(t, c, out, joinFrames(
		queryOfSize(100<<10), // above the 64 KiB limit, below the ceiling
		queryFrame("DELETE FROM t WHERE id = 1"),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got, want := frameTypes(frames), "EZCZ"; got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 54000" {
		t.Fatalf("errors = %v, want [ERROR 54000]", got)
	}
	if len(executor.execCalls) != 1 || !strings.HasPrefix(executor.execCalls[0], "DELETE FROM t WHERE id = 1") {
		t.Fatalf("exec calls = %v, want only the follow-up DELETE", executor.execCalls)
	}
	if used := c.server.protocolBudget.Used(); used != 0 {
		t.Fatalf("budget used after the loop = %d, want 0", used)
	}
}

func TestOversizedQueryFailsExplicitTransaction(t *testing.T) {
	c, out, _ := smallLimitConn(t)
	c.txStatus = txStatusTransaction
	frames, err := runLoop(t, c, out, joinFrames(queryOfSize(100<<10)))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := frameTypes(frames); got != "EZ" || frames[1].body[0] != txStatusError {
		t.Fatalf("frames = %q (status %q), want EZ with failed-transaction status", got, frames[len(frames)-1].body)
	}
}

func TestOversizedParseArmsSkipUntilSync(t *testing.T) {
	c, out, executor := smallLimitConn(t)
	bigParse := pgFrame(wire.MsgParse, append(append([]byte("s_big\x00"), bytes.Repeat([]byte("x"), 100<<10)...), 0, 0, 0))
	frames, err := runLoop(t, c, out, joinFrames(
		bigParse,
		bindFrame("p", "s_big"),
		executeFrame("p"),
		pgFrame(wire.MsgSync, nil),
		// After Sync the session is usable again.
		parseFrame("s_ok", "DELETE FROM t WHERE id = 1"),
		bindFrame("p", "s_ok"),
		executeFrame("p"),
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got, want := frameTypes(frames), "EZ12CZ"; got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 54000" {
		t.Fatalf("errors = %v, want exactly one ERROR 54000", got)
	}
	if len(executor.execCalls) != 1 {
		t.Fatalf("exec calls = %v, want only the DELETE after Sync", executor.execCalls)
	}
}

func TestOversizedBindInsideTransactionFailsIt(t *testing.T) {
	c, out, _ := smallLimitConn(t)
	c.txStatus = txStatusTransaction
	var body bytes.Buffer
	body.WriteString("p\x00s\x00")
	_ = binary.Write(&body, binary.BigEndian, int16(0))
	_ = binary.Write(&body, binary.BigEndian, int16(1))
	_ = binary.Write(&body, binary.BigEndian, int32(100<<10))
	body.Write(make([]byte, 100<<10))
	_ = binary.Write(&body, binary.BigEndian, int16(0))
	frames, err := runLoop(t, c, out, joinFrames(pgFrame(wire.MsgBind, body.Bytes()), pgFrame(wire.MsgSync, nil)))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := frameTypes(frames); got != "EZ" || frames[1].body[0] != txStatusError {
		t.Fatalf("frames = %q, want EZ with failed-transaction status", got)
	}
}

func TestSkipUntilSyncDrainsOversizedMessagesSilently(t *testing.T) {
	c, out, _ := smallLimitConn(t)
	var bigBind bytes.Buffer
	bigBind.WriteString("p\x00s\x00")
	bigBind.Write(make([]byte, 100<<10))
	frames, err := runLoop(t, c, out, joinFrames(
		parseFrame("s_bad", badParseSQL), // error arms skip-until-Sync
		pgFrame(wire.MsgBind, bigBind.Bytes()),
		executeFrame("p"),
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got, want := frameTypes(frames), "EZ"; got != want {
		t.Fatalf("frames = %q, want %q (one error, then ReadyForQuery)", got, want)
	}
}

// Discarding message bodies during skip-until-Sync, and stale CopyData
// outside COPY, must not buffer them.
func TestDiscardedBodiesAreNotBuffered(t *testing.T) {
	executor := &pipelineRecordingExecutor{}
	c, out := newPipelineConn(t, executor)
	const bodyLen = 30 << 20 // under the default 32 MiB message limit
	stream := io.MultiReader(
		bytes.NewReader(parseFrame("s_bad", badParseSQL)),
		lazyFrame(wire.MsgBind, bodyLen),
		lazyFrame(wire.MsgParse, bodyLen),
		bytes.NewReader(pgFrame(wire.MsgSync, nil)),
		lazyFrame(wire.MsgCopyData, 3*bodyLen),
		bytes.NewReader(queryFrame("DELETE FROM t WHERE id = 1")),
	)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	frames, err := runLoop(t, c, out, stream)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got, want := frameTypes(frames), "EZCZ"; got != want {
		t.Fatalf("frames = %q, want %q", got, want)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 8<<20 {
		t.Fatalf("allocated %d bytes while discarding %d bytes of bodies; bodies must not be buffered", allocated, 5*bodyLen)
	}
}

func TestMessageAboveFramingCeilingIsFatal(t *testing.T) {
	c, out, _ := smallLimitConn(t)
	hdr := []byte{wire.MsgQuery, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(hdr[1:], 200<<10) // ceiling is 128 KiB; body never sent
	frames, err := runLoop(t, c, out, bytes.NewReader(hdr))
	if !errors.Is(err, errFrontendProtocolViolation) {
		t.Fatalf("messageLoop error = %v, want a protocol violation", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "FATAL 08P01" {
		t.Fatalf("errors = %v, want [FATAL 08P01]", got)
	}
	if strings.Contains(frameTypes(frames), "Z") {
		t.Fatalf("frames = %q: no ReadyForQuery after a framing violation", frameTypes(frames))
	}
}

func TestOversizedControlMessageIsFatal(t *testing.T) {
	for _, msgType := range []byte{wire.MsgSync, wire.MsgExecute, wire.MsgClose, wire.MsgDescribe, wire.MsgFlush, wire.MsgCopyDone, wire.MsgCopyFail} {
		c, out, _ := smallLimitConn(t)
		frames, err := runLoop(t, c, out, joinFrames(pgFrame(msgType, make([]byte, wire.MaxSmallMessageLength-3))))
		if !errors.Is(err, errFrontendProtocolViolation) {
			t.Fatalf("%q: messageLoop error = %v, want a protocol violation", msgType, err)
		}
		if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "FATAL 08P01" {
			t.Fatalf("%q: errors = %v, want [FATAL 08P01]", msgType, got)
		}
	}
	// At the limit the message is accepted.
	c, out, _ := smallLimitConn(t)
	frames, err := runLoop(t, c, out, joinFrames(pgFrame(wire.MsgFlush, make([]byte, wire.MaxSmallMessageLength-4))))
	if err != nil || len(errorSeverityCodes(frames)) != 0 {
		t.Fatalf("Flush at the limit: err=%v errors=%v", err, errorSeverityCodes(frames))
	}
}

func TestInvalidFrontendMessageTypeIsFatal(t *testing.T) {
	for _, msgType := range []byte{wire.MsgPassword, 'F', 0x7f} {
		c, out, _ := smallLimitConn(t)
		frames, err := runLoop(t, c, out, joinFrames(pgFrame(msgType, []byte("x"))))
		if !errors.Is(err, errFrontendProtocolViolation) {
			t.Fatalf("%q: messageLoop error = %v, want a protocol violation", msgType, err)
		}
		if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "FATAL 08P01" {
			t.Fatalf("%q: errors = %v, want [FATAL 08P01]", msgType, got)
		}
	}
}

func TestInvalidMessageLengthIsFatal(t *testing.T) {
	c, out, _ := smallLimitConn(t)
	frames, err := runLoop(t, c, out, bytes.NewReader([]byte{wire.MsgSync, 0, 0, 0, 2}))
	if !errors.Is(err, errFrontendProtocolViolation) {
		t.Fatalf("messageLoop error = %v, want a protocol violation", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "FATAL 08P01" {
		t.Fatalf("errors = %v, want [FATAL 08P01]", got)
	}
}

// A full shared budget refuses large statements with 53200 but still admits
// short ones (ROLLBACK) and control messages.
func TestSharedBudgetRefusalKeepsRecoveryPath(t *testing.T) {
	c, out, executor := smallLimitConn(t)
	budget := NewProtocolMemoryBudget(MinProtocolMemoryBudget)
	c.server.protocolBudget = budget
	budget.forceReserve(nil, MinProtocolMemoryBudget) // somebody else holds it all
	frames, err := runLoop(t, c, out, joinFrames(
		queryOfSize(20<<10),
		queryFrame("ROLLBACK"),
		pgFrame(wire.MsgSync, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 53200" {
		t.Fatalf("errors = %v, want [ERROR 53200]", got)
	}
	if len(executor.execCalls) != 1 || executor.execCalls[0] != "ROLLBACK" {
		t.Fatalf("exec calls = %v, want [ROLLBACK]", executor.execCalls)
	}
	budget.release(nil, MinProtocolMemoryBudget)
	if used := budget.Used(); used != 0 {
		t.Fatalf("budget used after the loop = %d, want 0", used)
	}
}

// A refused body that does not arrive within the drain bound disconnects.
func TestRefusedBodyDrainTimeoutDisconnects(t *testing.T) {
	previous := oversizedMessageDrainTimeout
	oversizedMessageDrainTimeout = 50 * time.Millisecond
	t.Cleanup(func() { oversizedMessageDrainTimeout = previous })

	serverSide, clientSide := net.Pipe()
	t.Cleanup(func() { _ = serverSide.Close(); _ = clientSide.Close() })
	c, _, _ := smallLimitConn(t)
	c.conn = serverSide
	c.reader = bufio.NewReader(serverSide)
	c.writer = bufio.NewWriter(io.Discard)

	go func() {
		hdr := []byte{wire.MsgQuery, 0, 0, 0, 0}
		binary.BigEndian.PutUint32(hdr[1:], 100<<10)
		_, _ = clientSide.Write(hdr)
		_, _ = clientSide.Write(make([]byte, 1024)) // then stall
	}()

	done := make(chan error, 1)
	go func() { done <- c.messageLoop() }()
	select {
	case err := <-done:
		if err == nil || !isTimeoutErr(errors.Unwrap(err)) && !strings.Contains(err.Error(), "timeout") {
			t.Fatalf("messageLoop error = %v, want a drain timeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("messageLoop did not give up on a stalled refused body")
	}
}

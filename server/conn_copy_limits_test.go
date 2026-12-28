package server

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/server/wire"
)

// copyLimitsExecutor answers the COPY schema probe with fixed columns and
// records every Exec. failInsert makes the n-th generated INSERT fail;
// insertErr, when set, is that failure's error.
type copyLimitsExecutor struct {
	noopProfiling
	columns    []string
	types      []ColumnTyper
	execs      []string
	failInsert int
	insertErr  error
	inserts    int
	spoolBytes int64
	onInsert   func(args []any) // runs before each generated INSERT is answered
}

func (e *copyLimitsExecutor) QueryContext(context.Context, string, ...any) (RowSet, error) {
	return &copyFallbackTelemetryRowSet{columns: e.columns, types: e.types}, nil
}

func (e *copyLimitsExecutor) Query(q string, args ...any) (RowSet, error) {
	return e.QueryContext(context.Background(), q, args...)
}

func (e *copyLimitsExecutor) ExecContext(_ context.Context, query string, args ...any) (ExecResult, error) {
	e.execs = append(e.execs, query)
	upper := strings.ToUpper(query)
	switch {
	case strings.HasPrefix(upper, "INSERT INTO"):
		e.inserts++
		if e.onInsert != nil {
			e.onInsert(args)
		}
		if e.failInsert > 0 && e.inserts == e.failInsert {
			if e.insertErr != nil {
				return nil, e.insertErr
			}
			return nil, errors.New("Constraint Error: duplicate key")
		}
		return copyFallbackTelemetryExecResult{rows: int64(len(args) / max(len(e.columns), 1))}, nil
	case strings.HasPrefix(upper, "COPY "):
		// Local spool path: report the spooled file's size.
		if i := strings.Index(query, "'"); i >= 0 {
			if j := strings.Index(query[i+1:], "'"); j >= 0 {
				if st, err := os.Stat(query[i+1 : i+1+j]); err == nil {
					e.spoolBytes = st.Size()
				}
			}
		}
	}
	return copyFallbackTelemetryExecResult{}, nil
}

func (e *copyLimitsExecutor) Exec(query string, args ...any) (ExecResult, error) {
	return e.ExecContext(context.Background(), query, args...)
}

func (*copyLimitsExecutor) ConnContext(context.Context) (RawConn, error) { return nil, nil }
func (*copyLimitsExecutor) PingContext(context.Context) error            { return nil }
func (*copyLimitsExecutor) Close() error                                 { return nil }

// copyLimitsStreamer adds the remote-worker streaming capability; it consumes
// the stream in small reads without keeping it.
type copyLimitsStreamer struct {
	*copyLimitsExecutor
	streamed int64
	calls    int
}

func (s *copyLimitsStreamer) CopyFromStdin(_ context.Context, _ sqlcore.CopyFromStdinRequest, r io.Reader) (int64, error) {
	s.calls++
	n, err := io.CopyBuffer(io.Discard, r, make([]byte, 32<<10))
	s.streamed += n
	return 1, err
}

func textColumns(n int, typ string) ([]string, []ColumnTyper) {
	cols := make([]string, n)
	types := make([]ColumnTyper, n)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d", i)
		types[i] = copyFallbackTelemetryColumnType(typ)
	}
	return cols, types
}

func newCopyLimitsConn(t *testing.T, executor QueryExecutor) (*clientConn, *bytes.Buffer) {
	t.Helper()
	c, out := newPipelineConn(t, executor)
	c.server.cfg.DataDir = t.TempDir()
	c.server.protocolBudget = NewProtocolMemoryBudget(DefaultProtocolMemoryBudget)
	c.cursors = map[string]*cursorState{}
	return c, out
}

// lazyCopyData streams total bytes of filler rows as CopyData frames of
// frameSize bytes, generated on demand.
func lazyCopyData(total, frameSize int64) io.Reader {
	var parts []io.Reader
	row := []byte("abcdefghijklmnopqrstuvwxyz,0123456789\n")
	for sent := int64(0); sent < total; sent += frameSize {
		n := min(frameSize, total-sent)
		hdr := []byte{wire.MsgCopyData, 0, 0, 0, 0}
		binary.BigEndian.PutUint32(hdr[1:], uint32(n+4))
		parts = append(parts, bytes.NewReader(hdr), io.LimitReader(&repeatReader{pattern: row}, n))
	}
	return io.MultiReader(parts...)
}

type repeatReader struct {
	pattern []byte
	off     int
}

func (r *repeatReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.pattern[r.off]
		r.off = (r.off + 1) % len(r.pattern)
	}
	return len(p), nil
}

func totalAlloc() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

func TestCopyDataReaderStreamsLargeFrameWithoutBuffering(t *testing.T) {
	const size = 64 << 20 // one CopyData message, larger than any statement limit
	c := &clientConn{server: &Server{}}
	c.reader = bufio.NewReader(io.MultiReader(
		lazyCopyData(size, size),
		bytes.NewReader(pgFrame(wire.MsgCopyDone, nil)),
	))
	r := c.newCopyDataReader(context.Background(), false)
	before := totalAlloc()
	n, err := io.CopyBuffer(io.Discard, r, make([]byte, 16<<10))
	allocated := totalAlloc() - before
	if err != nil || n != size {
		t.Fatalf("streamed %d bytes (err %v), want %d", n, err, size)
	}
	if allocated > 4<<20 {
		t.Fatalf("streaming a %d-byte CopyData message allocated %d bytes", size, allocated)
	}
	if err := r.finish(); err != nil || r.failure() != nil {
		t.Fatalf("finish = %v, failure = %+v", err, r.failure())
	}
}

func TestCopyDataReaderIgnoresFlushSyncAndEndMarker(t *testing.T) {
	c := &clientConn{server: &Server{}}
	c.reader = bufio.NewReader(joinFrames(
		pgFrame(wire.MsgCopyData, []byte("a,b\n")),
		pgFrame(wire.MsgFlush, nil),
		pgFrame(wire.MsgCopyData, []byte("c\n")), // short data that is not an end marker
		pgFrame(wire.MsgSync, nil),
		pgFrame(wire.MsgCopyData, []byte("\\.\n")),
		pgFrame(wire.MsgCopyDone, nil),
		pgFrame(wire.MsgQuery, []byte("SELECT 1\x00")),
	))
	r := c.newCopyDataReader(context.Background(), false)
	got, err := io.ReadAll(r)
	if err != nil || string(got) != "a,b\nc\n" {
		t.Fatalf("read %q (err %v), want %q", got, err, "a,b\nc\n")
	}
	if err := r.finish(); err != nil || r.failure() != nil {
		t.Fatalf("finish = %v, failure = %+v", err, r.failure())
	}
	if b, _ := c.reader.Peek(1); b[0] != wire.MsgQuery {
		t.Fatalf("stream not left at the next message: %q", b)
	}
}

func TestCopyDataReaderErrorsAreSticky(t *testing.T) {
	cases := []struct {
		name     string
		stream   io.Reader
		wantCode string
		fatal    bool
		next     byte // message expected next on the stream, if any
	}{
		{
			name:     "CopyFail",
			stream:   joinFrames(pgFrame(wire.MsgCopyData, []byte("x\n")), pgFrame(wire.MsgCopyFail, []byte("client gave up\x00")), pgFrame(wire.MsgSync, nil)),
			wantCode: "57014",
			next:     wire.MsgSync,
		},
		{
			name:     "unexpected message",
			stream:   joinFrames(pgFrame(wire.MsgCopyData, []byte("x\n")), pgFrame(wire.MsgQuery, []byte("SELECT 1\x00")), pgFrame(wire.MsgSync, nil)),
			wantCode: "08P01",
			next:     wire.MsgSync,
		},
		{
			name:   "oversized control message",
			stream: io.MultiReader(bytes.NewReader(pgFrame(wire.MsgCopyData, []byte("x\n"))), lazyFrame(wire.MsgCopyDone, wire.MaxSmallMessageLength)),
			fatal:  true,
		},
		{
			name:   "invalid message type",
			stream: joinFrames(pgFrame(wire.MsgCopyData, []byte("x\n")), pgFrame('!', nil)),
			fatal:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &clientConn{server: &Server{}}
			c.reader = bufio.NewReader(tc.stream)
			r := c.newCopyDataReader(context.Background(), false)
			_, err := io.ReadAll(r)
			if err == nil {
				t.Fatal("ReadAll succeeded")
			}
			if _, again := r.Read(make([]byte, 8)); again == nil || again.Error() != err.Error() {
				t.Fatalf("second Read = %v, want the same error %v", again, err)
			}
			_ = r.finish()
			f := r.failure()
			if f == nil {
				t.Fatal("no failure recorded")
			}
			if f.fatal != tc.fatal || (!tc.fatal && f.code != tc.wantCode) {
				t.Fatalf("failure = %+v, want code %q fatal %v", f, tc.wantCode, tc.fatal)
			}
			if tc.next != 0 {
				if b, _ := c.reader.Peek(1); len(b) == 0 || b[0] != tc.next {
					t.Fatalf("stream not left at the next message: %q", b)
				}
			}
		})
	}
}

func TestCopyDataReaderFinishDiscardsUnreadBody(t *testing.T) {
	c := &clientConn{server: &Server{}}
	c.reader = bufio.NewReader(io.MultiReader(
		lazyCopyData(1<<20, 1<<20),
		bytes.NewReader(pgFrame(wire.MsgCopyDone, nil)),
	))
	r := c.newCopyDataReader(context.Background(), false)
	if _, err := io.ReadFull(r, make([]byte, 10)); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := r.finish(); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if b, _ := c.reader.Peek(1); b[0] != wire.MsgCopyDone {
		t.Fatalf("unread CopyData body not discarded; next byte %q", b)
	}
}

// A statement cancel interrupts a read blocked waiting for COPY data and
// leaves the connection at a message boundary.
func TestCopyDataReaderCancelInterruptsBlockedRead(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() {
		_ = clientSide.Close()
		_ = serverSide.Close()
	})
	c := &clientConn{server: &Server{}, conn: serverSide, reader: bufio.NewReader(serverSide)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, _ = clientSide.Write(pgFrame(wire.MsgCopyData, []byte("x\n"))) }()
	r := c.newCopyDataReader(ctx, false)
	time.AfterFunc(100*time.Millisecond, cancel)
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(r)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, errCopyAborted) {
			t.Fatalf("ReadAll = %v, want errCopyAborted", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not interrupt the blocked read")
	}
	if err := r.finish(); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if f := r.failure(); f == nil || f.code != "57014" {
		t.Fatalf("failure = %+v, want 57014", f)
	}
	// The read deadline is back to the idle policy: the next message is read.
	go func() { _, _ = clientSide.Write(pgFrame(wire.MsgSync, nil)) }()
	hdr, err := wire.ReadMessageHeader(c.reader)
	if err != nil || hdr.Type != wire.MsgSync {
		t.Fatalf("next message = %+v (err %v), want Sync", hdr, err)
	}
}

func TestCopyDataReaderHonorsStatementDeadline(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	t.Cleanup(func() {
		_ = clientSide.Close()
		_ = serverSide.Close()
	})
	c := &clientConn{server: &Server{}, conn: serverSide, reader: bufio.NewReader(serverSide)}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	r := c.newCopyDataReader(ctx, false)
	start := time.Now()
	_, err := io.ReadAll(r) // the client never sends anything
	if !errors.Is(err, errCopyAborted) || time.Since(start) > 5*time.Second {
		t.Fatalf("ReadAll = %v after %v, want errCopyAborted near the deadline", err, time.Since(start))
	}
	_ = r.finish()
	if f := r.failure(); f == nil || f.code != "57014" {
		t.Fatalf("failure = %+v, want 57014", f)
	}
}

// The native streaming paths are not capped: a COPY far larger than the
// session and process protocol limits streams through in small pieces.
func TestCopyFromStdinStreamingIsNotCapped(t *testing.T) {
	setLimit(t, &maxSessionRetainedBytes, 1<<20)
	const size = 160 << 20
	cols, types := textColumns(2, "VARCHAR")

	t.Run("remote", func(t *testing.T) {
		streamer := &copyLimitsStreamer{copyLimitsExecutor: &copyLimitsExecutor{columns: cols, types: types}}
		c, out := newCopyLimitsConn(t, streamer)
		c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
		stream := io.MultiReader(
			bytes.NewReader(pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN\x00"))),
			lazyCopyData(size, 8<<20),
			bytes.NewReader(pgFrame(wire.MsgCopyDone, nil)),
			bytes.NewReader(pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN\x00"))),
			lazyCopyData(40<<20, 40<<20), // a single CopyData message above the statement ceiling
			bytes.NewReader(pgFrame(wire.MsgCopyDone, nil)),
		)
		before := totalAlloc()
		frames, err := runLoop(t, c, out, stream)
		allocated := totalAlloc() - before
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GCZGCZ" {
			t.Fatalf("frames = %q, want GCZGCZ (errors %v)", got, errorSeverityCodes(frames))
		}
		if streamer.streamed != size+40<<20 {
			t.Fatalf("streamed %d bytes, want %d", streamer.streamed, size+40<<20)
		}
		if allocated > 16<<20 {
			t.Fatalf("streaming %d bytes allocated %d bytes", size, allocated)
		}
	})

	t.Run("local spool", func(t *testing.T) {
		executor := &copyLimitsExecutor{columns: cols, types: types}
		c, out := newCopyLimitsConn(t, executor)
		stream := io.MultiReader(
			bytes.NewReader(pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN\x00"))),
			lazyCopyData(size, 4<<20),
			bytes.NewReader(pgFrame(wire.MsgCopyDone, nil)),
		)
		before := totalAlloc()
		frames, err := runLoop(t, c, out, stream)
		allocated := totalAlloc() - before
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GCZ" {
			t.Fatalf("frames = %q, want GCZ (errors %v)", got, errorSeverityCodes(frames))
		}
		if executor.spoolBytes != size {
			t.Fatalf("spooled %d bytes, want %d", executor.spoolBytes, size)
		}
		if allocated > 16<<20 {
			t.Fatalf("spooling %d bytes allocated %d bytes", size, allocated)
		}
	})
}

func blobCopyRows(n int) []byte {
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "%d,%s\n", i, strings.Repeat("z", 64))
	}
	return b.Bytes()
}

// The buffering fallbacks are bounded by the session's protocol memory and
// the connection stays usable after a refusal.
func TestCopyFallbacksAreBounded(t *testing.T) {
	setLimit(t, &maxSessionRetainedBytes, 1<<20)
	blobCols := []string{"id", "payload"}
	blobTypes := []ColumnTyper{copyFallbackTelemetryColumnType("INTEGER"), copyFallbackTelemetryColumnType("BLOB")}

	t.Run("blob csv session limit", func(t *testing.T) {
		executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes}
		c, out := newCopyLimitsConn(t, executor)
		c.server.cfg.MaxWireMessageSize = 64 << 10
		frames, err := runLoop(t, c, out, io.MultiReader(
			bytes.NewReader(pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00"))),
			lazyCopyData(4<<20, 256<<10),
			joinFrames(
				pgFrame(wire.MsgCopyDone, nil),
				queryFrame("DELETE FROM t WHERE id = 1"),
			),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GEZCZ" {
			t.Fatalf("frames = %q, want GEZCZ", got)
		}
		if got := errorSeverityCodes(frames); got[0] != "ERROR 54000" {
			t.Fatalf("errors = %v, want ERROR 54000", got)
		}
		if executor.inserts != 0 {
			t.Fatalf("%d INSERTs ran for a refused COPY", executor.inserts)
		}
		if c.protoAcct.retained != 0 || c.server.protocolBudget.Used() != 0 {
			t.Fatalf("charges left after the COPY: session=%d process=%d", c.protoAcct.retained, c.server.protocolBudget.Used())
		}
	})

	t.Run("legacy binary process limit", func(t *testing.T) {
		cols, types := textColumns(2, "VARCHAR")
		executor := &copyLimitsExecutor{columns: cols, types: types}
		c, out := newCopyLimitsConn(t, executor)
		c.server.cfg.MaxWireMessageSize = 64 << 10
		c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
		setLimit(t, &maxSessionRetainedBytes, 64<<20)
		// Another session holds most of the shared budget.
		other := &clientConn{server: c.server}
		if err := other.reserveSessionBytes(MinProtocolMemoryBudget - 512<<10); err != nil {
			t.Fatalf("prefill: %v", err)
		}
		defer other.releaseSessionState()

		payload := copyFallbackTelemetryBinaryPayload(20000, 2, "first")
		frames, err := runLoop(t, c, out, joinFrames(
			pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT binary)\x00")),
			pgFrame(wire.MsgCopyData, payload),
			pgFrame(wire.MsgCopyDone, nil),
			queryFrame("DELETE FROM t WHERE id = 1"),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GEZCZ" {
			t.Fatalf("frames = %q, want GEZCZ", got)
		}
		if got := errorSeverityCodes(frames); got[0] != "ERROR 53200" {
			t.Fatalf("errors = %v, want ERROR 53200", got)
		}
	})

	t.Run("within limits", func(t *testing.T) {
		executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes}
		c, out := newCopyLimitsConn(t, executor)
		frames, err := runLoop(t, c, out, joinFrames(
			pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00")),
			pgFrame(wire.MsgCopyData, blobCopyRows(2500)),
			pgFrame(wire.MsgCopyDone, nil),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GCZ" {
			t.Fatalf("frames = %q, want GCZ (errors %v)", got, errorSeverityCodes(frames))
		}
		if executor.inserts != 3 {
			t.Fatalf("INSERT batches = %d, want 3", executor.inserts)
		}
		if c.protoAcct.retained != 0 {
			t.Fatalf("session charge left after the COPY: %d", c.protoAcct.retained)
		}
	})
}

func TestBinaryCopyFallbackChargesDecodedNumeric(t *testing.T) {
	for _, tc := range []struct {
		name, code string
	}{
		{"session", "54000"},
		{"shared", "53200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols, types := textColumns(1, "DECIMAL(10,2)")
			ex := &copyLimitsExecutor{columns: cols, types: types}
			c, out := newCopyLimitsConn(t, ex)
			c.server.cfg.MaxWireMessageSize = 64 << 10
			const headroom = copyFallbackMinGrowth + 210
			var others []*clientConn
			if tc.code == "54000" {
				setLimit(t, &maxSessionRetainedBytes, int64(headroom))
			} else {
				c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
				others = append(others, holdBudget(t, c, "", MinProtocolMemoryBudget-headroom))
			}

			var payload bytes.Buffer
			payload.WriteString("PGCOPY\n\xff\r\n\x00")
			copyFallbackTelemetryWriteInt32(&payload, 0)
			copyFallbackTelemetryWriteInt32(&payload, 0)
			val := binaryNumericOne(80)
			for range 2 {
				copyFallbackTelemetryWriteInt16(&payload, 1)
				copyFallbackTelemetryWriteInt32(&payload, int32(len(val)))
				payload.Write(val)
			}
			copyFallbackTelemetryWriteInt16(&payload, -1)
			frames, err := runLoop(t, c, out, joinFrames(
				queryFrame("BEGIN"),
				queryFrame("COPY t (c0) FROM STDIN WITH (FORMAT binary)"),
				pgFrame(wire.MsgCopyData, payload.Bytes()),
				pgFrame(wire.MsgCopyDone, nil),
				queryFrame("ROLLBACK"),
			))
			if err != nil {
				t.Fatalf("messageLoop: %v", err)
			}
			if got := frameTypes(frames); got != "CZGEZCZ" {
				t.Fatalf("frames = %q, want CZGEZCZ (errors %v)", got, errorSeverityCodes(frames))
			}
			if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR "+tc.code {
				t.Fatalf("errors = %v, want [ERROR %s]", got, tc.code)
			}
			if frames[4].body[0] != txStatusError || frames[6].body[0] != txStatusIdle || ex.inserts != 0 {
				t.Fatalf("ReadyForQuery statuses = %q and %q, INSERTs = %d", frames[4].body, frames[6].body, ex.inserts)
			}
			assertAllChargesReturned(t, c, others)
		})
	}
}

func blobCopyRowsOfSize(n, size int) []byte {
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "%d,%s\n", i, strings.Repeat("z", size))
	}
	return b.Bytes()
}

// Fallback INSERT batches are bounded by the size of the statement with its
// arguments inlined as literals (BLOBs hex-encoded), and that inlined size
// is charged to protocol memory while each batch runs.
func TestCopyFallbackBatchesBoundInlinedSize(t *testing.T) {
	blobCols := []string{"id", "payload"}
	blobTypes := []ColumnTyper{copyFallbackTelemetryColumnType("INTEGER"), copyFallbackTelemetryColumnType("BLOB")}

	t.Run("split and charged", func(t *testing.T) {
		setLimit(t, &copyFallbackBatchLiteralBytes, 64<<10)
		const rows, payload = 40, 8 << 10
		executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes}
		c, out := newCopyLimitsConn(t, executor)
		var batchRows []int
		executor.onInsert = func(args []any) {
			var literal int64
			for _, a := range args {
				literal += flightclient.ArgLiteralSizeBound(a)
			}
			if n := len(args) / len(blobCols); n > 1 && literal > copyFallbackBatchLiteralBytes {
				t.Errorf("batch of %d rows inlines to about %d bytes, above the %d-byte cap", n, literal, copyFallbackBatchLiteralBytes)
			}
			// Decoded rows (at least their payload) plus twice the inlined
			// literals must be charged while the batch runs.
			if min := int64(rows*payload) + 2*literal; c.protoAcct.retained < min {
				t.Errorf("charged %d bytes while a batch inlining %d bytes ran, want at least %d", c.protoAcct.retained, literal, min)
			}
			if c.server.protocolBudget.Used() < c.protoAcct.retained {
				t.Errorf("process charge %d below the session's %d", c.server.protocolBudget.Used(), c.protoAcct.retained)
			}
			batchRows = append(batchRows, len(args)/len(blobCols))
		}
		frames, err := runLoop(t, c, out, joinFrames(
			pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00")),
			pgFrame(wire.MsgCopyData, blobCopyRowsOfSize(rows, payload)),
			pgFrame(wire.MsgCopyDone, nil),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := frameTypes(frames); got != "GCZ" {
			t.Fatalf("frames = %q, want GCZ (errors %v)", got, errorSeverityCodes(frames))
		}
		total := 0
		for _, n := range batchRows {
			total += n
		}
		if len(batchRows) < 2 || total != rows {
			t.Fatalf("batches = %v, want several byte-bounded batches covering %d rows", batchRows, rows)
		}
		if !strings.HasPrefix(executor.execs[0], "BEGIN") || !strings.HasPrefix(executor.execs[len(executor.execs)-1], "COMMIT") {
			t.Fatalf("multi-batch COPY did not run in its own transaction: %q", executor.execs)
		}
		if c.protoAcct.retained != 0 || c.server.protocolBudget.Used() != 0 {
			t.Fatalf("charges left after the COPY: session=%d process=%d", c.protoAcct.retained, c.server.protocolBudget.Used())
		}
	})

	// Two 200 KiB BLOB rows: input and decoded rows fit, but a batch's
	// hex-inlined form does not.
	refusals := []struct {
		name     string
		wantCode string
		setup    func(t *testing.T, c *clientConn) []*clientConn
	}{
		{"session limit", "ERROR 54000", func(t *testing.T, c *clientConn) []*clientConn {
			setLimit(t, &maxSessionRetainedBytes, 1<<20)
			c.server.cfg.MaxWireMessageSize = 64 << 10
			return nil
		}},
		{"process limit", "ERROR 53200", func(t *testing.T, c *clientConn) []*clientConn {
			c.server.protocolBudget = NewProtocolMemoryBudget(MinProtocolMemoryBudget)
			c.server.cfg.MaxWireMessageSize = 64 << 10
			return []*clientConn{holdBudget(t, c, "", MinProtocolMemoryBudget-1<<20)}
		}},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes}
			c, out := newCopyLimitsConn(t, executor)
			others := tc.setup(t, c)
			held := c.server.protocolBudget.Used()
			frames, err := runLoop(t, c, out, joinFrames(
				pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00")),
				pgFrame(wire.MsgCopyData, blobCopyRowsOfSize(2, 200<<10)),
				pgFrame(wire.MsgCopyDone, nil),
				queryFrame("DELETE FROM t WHERE id = 1"),
			))
			if err != nil {
				t.Fatalf("messageLoop: %v", err)
			}
			if got := frameTypes(frames); got != "GEZCZ" {
				t.Fatalf("frames = %q, want GEZCZ", got)
			}
			if got := errorSeverityCodes(frames); got[0] != tc.wantCode {
				t.Fatalf("errors = %v, want %s", got, tc.wantCode)
			}
			if executor.inserts != 0 {
				t.Fatalf("%d INSERTs ran for a batch that does not fit", executor.inserts)
			}
			if c.protoAcct.retained != 0 || c.server.protocolBudget.Used() != held {
				t.Fatalf("charges left after the COPY: session=%d process=%d (held by others %d)",
					c.protoAcct.retained, c.server.protocolBudget.Used(), held)
			}
			for _, o := range others {
				o.releaseSessionState()
			}
			if c.server.protocolBudget.Used() != 0 {
				t.Fatalf("budget after teardown: %d", c.server.protocolBudget.Used())
			}
		})
	}
}

func TestCopyFallbacksRejectMalformedInput(t *testing.T) {
	blobCols := []string{"id", "payload"}
	blobTypes := []ColumnTyper{copyFallbackTelemetryColumnType("INTEGER"), copyFallbackTelemetryColumnType("BLOB")}
	binCols, binTypes := textColumns(1, "VARCHAR")

	binaryWith := func(build func(*bytes.Buffer)) []byte {
		var b bytes.Buffer
		b.Write([]byte{'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xFF, '\r', '\n', 0x00})
		build(&b)
		return b.Bytes()
	}
	be32 := func(b *bytes.Buffer, v int32) { _ = binary.Write(b, binary.BigEndian, v) }
	be16 := func(b *bytes.Buffer, v int16) { _ = binary.Write(b, binary.BigEndian, v) }

	cases := []struct {
		name    string
		cols    []string
		types   []ColumnTyper
		query   string
		payload []byte
	}{
		{"csv field count", blobCols, blobTypes, "COPY t FROM STDIN WITH (FORMAT csv)", []byte("1,a\n2,b,c\n")},
		{"csv short record", blobCols, blobTypes, "COPY t FROM STDIN WITH (FORMAT csv)", []byte("1,a\n2\n")},
		{"binary negative field length", binCols, binTypes, "COPY t FROM STDIN WITH (FORMAT binary)", binaryWith(func(b *bytes.Buffer) {
			be32(b, 0)
			be32(b, 0)
			be16(b, 1)
			be32(b, -2)
			be16(b, -1)
		})},
		{"binary truncated extension area", binCols, binTypes, "COPY t FROM STDIN WITH (FORMAT binary)", binaryWith(func(b *bytes.Buffer) {
			be32(b, 0)
			be32(b, 1<<30)
		})},
		{"binary data after trailer", binCols, binTypes, "COPY t FROM STDIN WITH (FORMAT binary)", binaryWith(func(b *bytes.Buffer) {
			be32(b, 0)
			be32(b, 0)
			be16(b, -1)
			b.WriteString("junk")
		})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			executor := &copyLimitsExecutor{columns: tc.cols, types: tc.types}
			c, out := newCopyLimitsConn(t, executor)
			frames, err := runLoop(t, c, out, joinFrames(
				pgFrame(wire.MsgQuery, []byte(tc.query+"\x00")),
				pgFrame(wire.MsgCopyData, tc.payload),
				pgFrame(wire.MsgCopyDone, nil),
			))
			if err != nil {
				t.Fatalf("messageLoop: %v", err)
			}
			if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 22P02" {
				t.Fatalf("errors = %v (frames %q), want [ERROR 22P02]", got, frameTypes(frames))
			}
			if executor.inserts != 0 {
				t.Fatalf("%d INSERTs ran for malformed input", executor.inserts)
			}
		})
	}
}

// A generated INSERT refused by argument substitution (for example a text
// value with a NUL byte, sent to a remote worker) fails the COPY with the
// refusal's own SQLSTATE on both buffering fallbacks, not 22P02.
func TestCopyFallbacksKeepSubstitutionState(t *testing.T) {
	blobCols := []string{"id", "payload"}
	blobTypes := []ColumnTyper{copyFallbackTelemetryColumnType("INTEGER"), copyFallbackTelemetryColumnType("BLOB")}
	binCols, binTypes := textColumns(1, "VARCHAR")

	var binaryRow bytes.Buffer
	binaryRow.Write([]byte{'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xFF, '\r', '\n', 0x00})
	_ = binary.Write(&binaryRow, binary.BigEndian, int32(0)) // flags
	_ = binary.Write(&binaryRow, binary.BigEndian, int32(0)) // header extension length
	_ = binary.Write(&binaryRow, binary.BigEndian, int16(1)) // field count
	_ = binary.Write(&binaryRow, binary.BigEndian, int32(3)) // field length
	binaryRow.WriteString("abc")
	_ = binary.Write(&binaryRow, binary.BigEndian, int16(-1)) // trailer

	cases := []struct {
		name    string
		cols    []string
		types   []ColumnTyper
		query   string
		payload []byte
	}{
		{"csv with BLOB column", blobCols, blobTypes, "COPY t FROM STDIN WITH (FORMAT csv)", []byte("1,abc\n")},
		{"binary", binCols, binTypes, "COPY t FROM STDIN WITH (FORMAT binary)", binaryRow.Bytes()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			executor := &copyLimitsExecutor{
				columns:    tc.cols,
				types:      tc.types,
				failInsert: 1,
				insertErr:  &sqlcore.ParamError{Code: "22021", Msg: "invalid byte sequence for encoding \"UTF8\": 0x00 in parameter value"},
			}
			c, out := newCopyLimitsConn(t, executor)
			frames, err := runLoop(t, c, out, joinFrames(
				pgFrame(wire.MsgQuery, []byte(tc.query+"\x00")),
				pgFrame(wire.MsgCopyData, tc.payload),
				pgFrame(wire.MsgCopyDone, nil),
			))
			if err != nil {
				t.Fatalf("messageLoop: %v", err)
			}
			if got := errorSeverityCodes(frames); len(got) != 1 || got[0] != "ERROR 22021" {
				t.Fatalf("errors = %v (frames %q), want [ERROR 22021]", got, frameTypes(frames))
			}
			if executor.inserts != 1 {
				t.Fatalf("%d INSERTs ran, want 1", executor.inserts)
			}
		})
	}
}

// A multi-batch fallback COPY outside a transaction block is atomic; inside
// one it joins the client's transaction.
func TestCopyFallbackTransactionOwnership(t *testing.T) {
	blobCols := []string{"id", "payload"}
	blobTypes := []ColumnTyper{copyFallbackTelemetryColumnType("INTEGER"), copyFallbackTelemetryColumnType("BLOB")}

	t.Run("idle batch failure rolls back", func(t *testing.T) {
		executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes, failInsert: 2}
		c, out := newCopyLimitsConn(t, executor)
		frames, err := runLoop(t, c, out, joinFrames(
			pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00")),
			pgFrame(wire.MsgCopyData, blobCopyRows(2500)),
			pgFrame(wire.MsgCopyDone, nil),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := errorSeverityCodes(frames); len(got) != 1 {
			t.Fatalf("errors = %v, want one", got)
		}
		want := []string{"BEGIN", "INSERT", "INSERT", "ROLLBACK"}
		if len(executor.execs) != len(want) {
			t.Fatalf("execs = %q, want %v", executor.execs, want)
		}
		for i, w := range want {
			if !strings.HasPrefix(strings.ToUpper(executor.execs[i]), w) {
				t.Fatalf("execs = %q, want %v", executor.execs, want)
			}
		}
		if c.txStatus != txStatusIdle {
			t.Fatalf("txStatus = %c, want idle", c.txStatus)
		}
	})

	t.Run("client transaction is joined", func(t *testing.T) {
		executor := &copyLimitsExecutor{columns: blobCols, types: blobTypes}
		c, out := newCopyLimitsConn(t, executor)
		c.txStatus = txStatusTransaction
		frames, err := runLoop(t, c, out, joinFrames(
			pgFrame(wire.MsgQuery, []byte("COPY t FROM STDIN WITH (FORMAT csv)\x00")),
			pgFrame(wire.MsgCopyData, blobCopyRows(2500)),
			pgFrame(wire.MsgCopyDone, nil),
		))
		if err != nil {
			t.Fatalf("messageLoop: %v", err)
		}
		if got := errorSeverityCodes(frames); len(got) != 0 {
			t.Fatalf("errors = %v", got)
		}
		for _, q := range executor.execs {
			if !strings.HasPrefix(strings.ToUpper(q), "INSERT") {
				t.Fatalf("unexpected statement %q inside the client's transaction", q)
			}
		}
		if executor.inserts != 3 {
			t.Fatalf("INSERT batches = %d, want 3", executor.inserts)
		}
	})
}

// End to end against DuckDB: a failed multi-batch fallback COPY leaves no
// rows behind.
func TestCopyFallbackRollbackLeavesNoRows(t *testing.T) {
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload BLOB)"); err != nil {
		t.Fatal(err)
	}
	c, out := newCopyLimitsConn(t, NewLocalExecutor(db))
	rows := blobCopyRows(1500)
	rows = append(rows, []byte("5,dup\n")...) // duplicate key in the second batch
	frames, err := runLoop(t, c, out, joinFrames(
		pgFrame(wire.MsgQuery, []byte("COPY blobs FROM STDIN WITH (FORMAT csv)\x00")),
		pgFrame(wire.MsgCopyData, rows),
		pgFrame(wire.MsgCopyDone, nil),
	))
	if err != nil {
		t.Fatalf("messageLoop: %v", err)
	}
	if got := errorSeverityCodes(frames); len(got) != 1 {
		t.Fatalf("errors = %v (frames %q), want one", got, frameTypes(frames))
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM blobs").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d rows left behind by a failed COPY", n)
	}
}

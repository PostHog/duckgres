package server

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/posthog/duckgres/server/wire"
)

// Wire message size policy for established sessions.
//
//   - Control messages (Close, Describe, Execute, Flush, Sync, Terminate,
//     CopyDone, CopyFail) are capped at wire.MaxSmallMessageLength.
//   - Query, Parse and Bind are capped by a configurable size limit
//     (Config.MaxWireMessageSize). A message above it but within the
//     framing ceiling is drained without being buffered and fails with
//     SQLSTATE 54000; the connection stays usable.
//   - Anything above the framing ceiling, an invalid length, or a message
//     type a client may not send closes the connection with FATAL 08P01.
const (
	// DefaultMaxWireMessageSize is the default Query/Parse/Bind size limit.
	DefaultMaxWireMessageSize int64 = 32 << 20

	// wireFramingCeilingCap bounds the framing ceiling derived from the size
	// limit (twice the limit, capped here, never below the limit itself).
	wireFramingCeilingCap int64 = 128 << 20
)

// oversizedMessageDrainTimeout bounds the wall-clock time spent discarding
// the body of a message that is refused but still resynchronizable. A client
// that does not deliver the body in time is disconnected. Variable for tests.
var oversizedMessageDrainTimeout = 60 * time.Second

// errFrontendProtocolViolation marks a framing error that was reported to
// the client as FATAL 08P01; the connection must close.
var errFrontendProtocolViolation = errors.New("frontend protocol violation")

// wireMessageLimits returns the Query/Parse/Bind size limit and the framing
// ceiling, both compared against the message length (length word included).
func (c *clientConn) wireMessageLimits() (limit, ceiling int64) {
	limit = DefaultMaxWireMessageSize
	if c.server != nil && c.server.cfg.MaxWireMessageSize > 0 {
		limit = c.server.cfg.MaxWireMessageSize
	}
	if limit > wire.MaxMessageLength {
		limit = wire.MaxMessageLength
	}
	ceiling = 2 * limit
	if ceiling > wireFramingCeilingCap {
		ceiling = wireFramingCeilingCap
	}
	if ceiling < limit {
		ceiling = limit
	}
	if ceiling > wire.MaxMessageLength {
		ceiling = wire.MaxMessageLength
	}
	return limit, ceiling
}

// frontendFrame is one admitted frontend message.
type frontendFrame struct {
	typ  byte
	body []byte
	// skipped means the body was discarded unread (skip-until-Sync, or stale
	// CopyData outside COPY); body is nil.
	skipped bool
	// reject is a refused Query/Parse/Bind whose body was drained: report it
	// and resynchronize instead of handling the message.
	reject *protocolLimitError
}

// isExtendedQueryMessage reports the messages discarded during
// skip-until-Sync error recovery.
func isExtendedQueryMessage(msgType byte) bool {
	switch msgType {
	case wire.MsgParse, wire.MsgBind, wire.MsgDescribe, wire.MsgExecute, wire.MsgClose:
		return true
	}
	return false
}

// failFrontendFraming reports a framing violation as FATAL 08P01 (best
// effort) and returns the error that ends the message loop.
func (c *clientConn) failFrontendFraming(err error) error {
	msg := "invalid frontend message"
	var fe *wire.FrameError
	if errors.As(err, &fe) {
		if fe.Limit > 0 {
			msg = fmt.Sprintf("invalid message length: message type %q of %d bytes exceeds the limit of %d bytes", fe.Type, fe.Length, fe.Limit)
		} else if fe.Reason != "" {
			msg = fmt.Sprintf("%s: message type %q", fe.Reason, fe.Type)
		}
	}
	c.sendError("FATAL", "08P01", msg)
	return fmt.Errorf("%w: %v", errFrontendProtocolViolation, err)
}

// readFrontendBody admits the body of a frontend message whose header was
// just read, applying the per-type limits and the protocol memory budget.
// A non-nil error ends the connection (a FATAL was already sent for
// framing violations; transport errors are returned as-is).
func (c *clientConn) readFrontendBody(hdr wire.MessageHeader) (frontendFrame, error) {
	frame := frontendFrame{typ: hdr.Type}
	switch wire.ClassifyFrontendMessage(hdr.Type) {
	case wire.FrontendMessageSmall:
		if hdr.Length() > wire.MaxSmallMessageLength {
			return frame, c.failFrontendFraming(&wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: wire.MaxSmallMessageLength, Reason: "invalid message length"})
		}
		if c.ignoreTillSync && isExtendedQueryMessage(hdr.Type) {
			frame.skipped = true
			return frame, wire.DiscardMessageBody(c.reader, hdr.BodyLen)
		}
		// Small control messages are charged but never refused, so a session
		// can always Close, Sync or Terminate its way out of a full budget.
		c.forceChargeFrame(int64(hdr.BodyLen))
		body, err := wire.ReadMessageBody(c.reader, hdr.BodyLen)
		frame.body = body
		return frame, err

	case wire.FrontendMessageCopyData:
		// CopyData outside COPY mode: PostgreSQL discards these after a
		// backend-detected COPY failure. Nothing is buffered.
		frame.skipped = true
		return frame, wire.DiscardMessageBody(c.reader, hdr.BodyLen)

	case wire.FrontendMessageStatement:
		limit, ceiling := c.wireMessageLimits()
		if hdr.Length() > ceiling {
			return frame, c.failFrontendFraming(&wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: ceiling, Reason: "invalid message length"})
		}
		if c.ignoreTillSync && hdr.Type != wire.MsgQuery {
			frame.skipped = true
			if hdr.Length() > limit {
				return frame, c.drainRefusedBody(hdr.BodyLen)
			}
			return frame, wire.DiscardMessageBody(c.reader, hdr.BodyLen)
		}
		if hdr.Length() > limit {
			if err := c.drainRefusedBody(hdr.BodyLen); err != nil {
				return frame, err
			}
			frame.reject = &protocolLimitError{
				Code:    "54000",
				Message: fmt.Sprintf("message too large: %d bytes exceeds the maximum message size of %d bytes", hdr.Length(), limit),
			}
			return frame, nil
		}
		if hdr.Length() <= wire.MaxSmallMessageLength {
			// Short statements (ROLLBACK, CLOSE, DEALLOCATE, ...) are always
			// admitted, like control messages.
			c.forceChargeFrame(int64(hdr.BodyLen))
		} else if err := c.tryChargeFrame(int64(hdr.BodyLen)); err != nil {
			if drainErr := c.drainRefusedBody(hdr.BodyLen); drainErr != nil {
				return frame, drainErr
			}
			var limitErr *protocolLimitError
			if errors.As(err, &limitErr) {
				frame.reject = limitErr
			} else {
				frame.reject = &protocolLimitError{Code: "53200", Message: err.Error()}
			}
			return frame, nil
		}
		body, err := wire.ReadMessageBody(c.reader, hdr.BodyLen)
		frame.body = body
		return frame, err

	default:
		return frame, c.failFrontendFraming(&wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Reason: "invalid frontend message type"})
	}
}

// drainRefusedBody discards a refused message body within a fixed
// wall-clock bound. Failing to drain it in time leaves the stream
// unsynchronized, so the error ends the connection.
func (c *clientConn) drainRefusedBody(n int) error {
	if c.conn != nil {
		_ = c.conn.SetReadDeadline(time.Now().Add(oversizedMessageDrainTimeout))
	}
	err := wire.DiscardMessageBody(c.reader, n)
	c.restoreIdleReadDeadline()
	if err != nil {
		return fmt.Errorf("discarding refused message body: %w", err)
	}
	return nil
}

// restoreIdleReadDeadline returns the read deadline to the connection's idle
// policy after a read that used its own deadline. Unlike
// armIdleReadDeadline it clears the deadline when idle timeouts are off.
func (c *clientConn) restoreIdleReadDeadline() {
	if c.conn == nil {
		return
	}
	var idle time.Duration
	if c.server != nil {
		idle = c.effectiveIdleTimeout()
	}
	if idle > 0 {
		_ = c.conn.SetReadDeadline(time.Now().Add(idle))
		return
	}
	_ = c.conn.SetReadDeadline(time.Time{})
}

// rejectRefusedFrame reports a refused Query/Parse/Bind and resynchronizes
// like any failed message of that type: a Query fails its (implicit or
// explicit) transaction and gets ReadyForQuery; Parse and Bind arm
// skip-until-Sync, which runExtendedQueryMessage would otherwise do.
// Returns true when the message loop is back at a ReadyForQuery boundary.
func (c *clientConn) rejectRefusedFrame(frame frontendFrame) bool {
	c.sendError("ERROR", frame.reject.Code, frame.reject.Message)
	c.setTxError()
	if frame.typ == wire.MsgQuery {
		c.ignoreTillSync = false
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return true
	}
	c.ignoreTillSync = true
	return false
}

// executePortalName returns the portal named by an Execute message body.
func executePortalName(body []byte) (string, bool) {
	i := bytes.IndexByte(body, 0)
	if i < 0 {
		return "", false
	}
	return string(body[:i]), true
}

// handleExecuteMessage runs Execute and marks the portal completed when it
// was not left suspended, so an idle Sync can collect it.
func (c *clientConn) handleExecuteMessage(body []byte) {
	c.handleExecute(body)
	name, ok := executePortalName(body)
	if !ok {
		return
	}
	if p, exists := c.portals[name]; exists && p.exec == nil {
		p.completed = true
	}
}

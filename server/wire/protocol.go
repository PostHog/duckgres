package wire

import (
	"bufio"
	"context"
	"encoding/binary"
	"fmt"
	"io"
)

// PostgreSQL message types
const (
	// Frontend (client) messages
	MsgQuery     = 'Q'
	MsgTerminate = 'X'
	MsgPassword  = 'p'
	MsgParse     = 'P'
	MsgBind      = 'B'
	MsgDescribe  = 'D'
	MsgExecute   = 'E'
	MsgSync      = 'S'
	MsgClose     = 'C'
	MsgFlush     = 'H'

	// Backend (server) messages
	MsgAuth            = 'R'
	MsgParamStatus     = 'S'
	MsgBackendKeyData  = 'K'
	MsgReadyForQuery   = 'Z'
	MsgRowDescription  = 'T'
	MsgDataRow         = 'D'
	MsgCommandComplete = 'C'
	MsgErrorResponse   = 'E'
	MsgNoticeResponse  = 'N'
	MsgEmptyQuery      = 'I'
	MsgParseComplete   = '1'
	MsgBindComplete    = '2'
	MsgCloseComplete   = '3'
	MsgNoData          = 'n'
	MsgPortalSuspended = 's'

	// COPY messages (both directions)
	MsgCopyData        = 'd' // Contains COPY data
	MsgCopyDone        = 'c' // COPY completed
	MsgCopyFail        = 'f' // COPY failed (frontend only)
	MsgCopyInResponse  = 'G' // Server ready to receive COPY data
	MsgCopyOutResponse = 'H' // Server about to send COPY data
)

// Authentication types
const (
	authOK           = 0
	authCleartextPwd = 3
	authMD5Pwd       = 5
)

// Message length bounds. Lengths are client-supplied (and read pre-auth for
// startup messages), so they MUST be validated before allocation: a negative
// or absurd length would otherwise panic in make() and crash the process.
const (
	// maxStartupMessageLength caps the startup packet. Matches PostgreSQL's
	// MAX_STARTUP_PACKET_LENGTH and controlplane's readStartupFromRaw guard.
	maxStartupMessageLength = 10000

	// maxMessageLength caps regular protocol messages (1 GiB). Generous enough
	// for large COPY data and bind parameters while bounding allocations.
	maxMessageLength = 1 << 30
)

// Frontend message length limits. All limits count the whole message after
// the type byte, i.e. the 4-byte length word plus the body, which is how
// PostgreSQL itself compares a message against its limits.
const (
	// MaxMessageLength is the absolute framing ceiling for any message.
	MaxMessageLength = maxMessageLength

	// MaxSmallMessageLength caps frontend messages that never carry SQL or
	// data: Close, Describe, Execute, Flush, Sync, Terminate, CopyDone and
	// CopyFail. Same value PostgreSQL uses for these message types.
	MaxSmallMessageLength = 10000

	// MaxPasswordMessageLength caps the authentication response message.
	MaxPasswordMessageLength = 65535
)

// FrontendMessageClass groups frontend message types by how their length is
// bounded once a session is established.
type FrontendMessageClass int

const (
	// FrontendMessageInvalid is a type a client may not send in the
	// established-session message loop.
	FrontendMessageInvalid FrontendMessageClass = iota
	// FrontendMessageSmall is a control message capped at MaxSmallMessageLength.
	FrontendMessageSmall
	// FrontendMessageStatement is a message carrying SQL or parameter data
	// (Query, Parse, Bind), bounded by the configurable message size limit.
	FrontendMessageStatement
	// FrontendMessageCopyData is a CopyData message. Its body can be streamed
	// or discarded without holding the whole frame in memory.
	FrontendMessageCopyData
)

// ClassifyFrontendMessage reports how a frontend message type is bounded.
func ClassifyFrontendMessage(msgType byte) FrontendMessageClass {
	switch msgType {
	case MsgClose, MsgDescribe, MsgExecute, MsgFlush, MsgSync, MsgTerminate, MsgCopyDone, MsgCopyFail:
		return FrontendMessageSmall
	case MsgQuery, MsgParse, MsgBind:
		return FrontendMessageStatement
	case MsgCopyData:
		return FrontendMessageCopyData
	default:
		return FrontendMessageInvalid
	}
}

// FrameError reports a message whose type or length violates the framing
// rules. The connection cannot be resynchronized after one: callers report it
// with SQLSTATE 08P01 and close the connection.
type FrameError struct {
	Type   byte
	Length int64 // message length as sent (length word + body)
	Limit  int64 // limit that was exceeded; 0 for an invalid length or type
	Reason string
}

func (e *FrameError) Error() string {
	if e.Limit > 0 {
		return fmt.Sprintf("%s: message type %q length %d exceeds limit %d", e.Reason, e.Type, e.Length, e.Limit)
	}
	return fmt.Sprintf("%s: message type %q length %d", e.Reason, e.Type, e.Length)
}

// MessageHeader is the type byte and body length of a regular message.
type MessageHeader struct {
	Type    byte
	BodyLen int
}

// Length returns the message length as carried on the wire (length word
// included), the value every limit is compared against.
func (h MessageHeader) Length() int64 {
	return int64(h.BodyLen) + 4
}

// ReadMessageHeader reads a message's type byte and length word without
// touching the body, so a caller can decide whether to allocate, stream or
// discard it. A clean end of stream before the first byte returns io.EOF;
// transport errors (including read deadlines) are returned unwrapped.
func ReadMessageHeader(r io.Reader) (MessageHeader, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return MessageHeader{}, err
	}
	length := int32(binary.BigEndian.Uint32(hdr[1:]))
	if length < 4 || length > maxMessageLength {
		return MessageHeader{}, &FrameError{Type: hdr[0], Length: int64(length), Reason: "invalid message length"}
	}
	return MessageHeader{Type: hdr[0], BodyLen: int(length) - 4}, nil
}

// ReadMessageBody allocates and reads a body of exactly n bytes. Callers
// validate n against their limits first.
func ReadMessageBody(r io.Reader, n int) ([]byte, error) {
	body := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, fmt.Errorf("failed to read message body: %w", err)
		}
	}
	return body, nil
}

// DiscardMessageBody consumes exactly n body bytes without allocating a
// buffer for them.
func DiscardMessageBody(r io.Reader, n int) error {
	if n <= 0 {
		return nil
	}
	if br, ok := r.(*bufio.Reader); ok {
		discarded, err := br.Discard(n)
		if err != nil {
			return fmt.Errorf("failed to discard message body (%d of %d bytes): %w", discarded, n, err)
		}
		return nil
	}
	copied, err := io.CopyN(io.Discard, r, int64(n))
	if err != nil {
		return fmt.Errorf("failed to discard message body (%d of %d bytes): %w", copied, n, err)
	}
	return nil
}

// UnexpectedMessageError reports a message of the wrong type during
// authentication. Its body has not been read.
type UnexpectedMessageError struct {
	Type byte
}

func (e *UnexpectedMessageError) Error() string {
	return fmt.Sprintf("expected password message, got %q", e.Type)
}

// ReadPasswordMessage reads the client's authentication response. The type
// is checked before any body allocation, and the message is capped at
// MaxPasswordMessageLength. Returns *UnexpectedMessageError for another type
// and *FrameError for an invalid or oversized length.
func ReadPasswordMessage(r io.Reader) ([]byte, error) {
	hdr, err := ReadMessageHeader(r)
	if err != nil {
		return nil, err
	}
	if hdr.Type != MsgPassword {
		return nil, &UnexpectedMessageError{Type: hdr.Type}
	}
	if hdr.Length() > MaxPasswordMessageLength {
		return nil, &FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: MaxPasswordMessageLength, Reason: "password message too long"}
	}
	return ReadMessageBody(r, hdr.BodyLen)
}

// StartupMessage is the parsed initial message from a PostgreSQL client. Cancel
// credentials intentionally live outside Params: callers log ordinary startup
// fields such as user and application_name, but must never log a cancel key.
type StartupMessage struct {
	Params                   map[string]string
	SSLRequest               bool
	GSSENCRequest            bool
	CancelRequest            bool
	CancelCredentialsPresent bool
	CancelPID                int32
	CancelSecretKey          int32
}

// ReadStartupMessage reads the initial startup message from the client.
func ReadStartupMessage(r io.Reader) (StartupMessage, error) {
	// Read message length (4 bytes)
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return StartupMessage{}, fmt.Errorf("failed to read startup message length: %w", err)
	}

	// Validate before allocating: minimum 8 = length field (4) + protocol
	// version (4), which also guarantees remaining[:4] below is in range.
	if length < 8 || length > maxStartupMessageLength {
		return StartupMessage{}, fmt.Errorf("invalid startup message length: %d", length)
	}

	// Read remaining bytes
	remaining := make([]byte, length-4)
	if _, err := io.ReadFull(r, remaining); err != nil {
		return StartupMessage{}, fmt.Errorf("failed to read startup message body: %w", err)
	}

	// Read protocol version (4 bytes)
	protocolVersion := binary.BigEndian.Uint32(remaining[:4])

	// Check for SSL request (80877103)
	if protocolVersion == 80877103 {
		return StartupMessage{SSLRequest: true}, nil
	}

	// Check for GSSENCRequest (80877104, PostgreSQL 12+)
	// JDBC drivers with gssEncMode=prefer send this before SSLRequest.
	if protocolVersion == 80877104 {
		return StartupMessage{GSSENCRequest: true}, nil
	}

	// Check for cancel request (80877102)
	// Format: 4 bytes length, 4 bytes request code, 4 bytes pid, 4 bytes secret key
	if protocolVersion == 80877102 {
		if len(remaining) >= 12 {
			return StartupMessage{
				CancelRequest:            true,
				CancelCredentialsPresent: true,
				CancelPID:                int32(binary.BigEndian.Uint32(remaining[4:8])),
				CancelSecretKey:          int32(binary.BigEndian.Uint32(remaining[8:12])),
			}, nil
		}
		return StartupMessage{CancelRequest: true}, nil
	}

	// Parse parameters (null-terminated key-value pairs)
	params := make(map[string]string)
	data := remaining[4:] // Skip protocol version

	for len(data) > 1 {
		// Find key
		keyEnd := 0
		for keyEnd < len(data) && data[keyEnd] != 0 {
			keyEnd++
		}
		if keyEnd >= len(data) {
			break
		}
		key := string(data[:keyEnd])
		data = data[keyEnd+1:]

		// Find value
		valEnd := 0
		for valEnd < len(data) && data[valEnd] != 0 {
			valEnd++
		}
		// An unterminated value (no trailing NUL) means a malformed/truncated
		// packet. Break instead of re-slicing past the end: with valEnd ==
		// len(data), data[valEnd+1:] would be data[len(data)+1:] and panic
		// with "slice bounds out of range". Mirrors the key-scan guard above.
		if valEnd >= len(data) {
			break
		}
		value := string(data[:valEnd])
		data = data[valEnd+1:]

		if key != "" {
			params[key] = value
		}
	}

	return StartupMessage{Params: params}, nil
}

// readMessage reads a single message from the client
func ReadMessage(r io.Reader) (byte, []byte, error) {
	// Read message type (1 byte)
	typeBuf := make([]byte, 1)
	if _, err := io.ReadFull(r, typeBuf); err != nil {
		return 0, nil, err
	}
	msgType := typeBuf[0]

	// Read message length (4 bytes, includes itself)
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return 0, nil, fmt.Errorf("failed to read message length: %w", err)
	}

	// Validate before allocating: minimum 4 = the length field itself.
	if length < 4 || length > maxMessageLength {
		return 0, nil, fmt.Errorf("invalid message length: %d", length)
	}

	// Read message body
	body := make([]byte, length-4)
	if length > 4 {
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, nil, fmt.Errorf("failed to read message body: %w", err)
		}
	}

	return msgType, body, nil
}

// writeMessage writes a message to the client
func WriteMessage(w io.Writer, msgType byte, data []byte) error {
	// Write message type
	if _, err := w.Write([]byte{msgType}); err != nil {
		return err
	}

	// Write length (includes itself, 4 bytes)
	length := int32(len(data) + 4)
	if err := binary.Write(w, binary.BigEndian, length); err != nil {
		return err
	}

	// Write data
	if len(data) > 0 {
		if _, err := w.Write(data); err != nil {
			return err
		}
	}

	return nil
}

// writeAuthOK sends authentication success
func WriteAuthOK(w io.Writer) error {
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, authOK)
	return WriteMessage(w, MsgAuth, data)
}

// writeAuthCleartextPassword requests cleartext password
func WriteAuthCleartextPassword(w io.Writer) error {
	data := make([]byte, 4)
	binary.BigEndian.PutUint32(data, authCleartextPwd)
	return WriteMessage(w, MsgAuth, data)
}

// writeParameterStatus sends a parameter status message
func WriteParameterStatus(w io.Writer, name, value string) error {
	data := []byte(name)
	data = append(data, 0)
	data = append(data, []byte(value)...)
	data = append(data, 0)
	return WriteMessage(w, MsgParamStatus, data)
}

// writeBackendKeyData sends the backend key data (for cancel requests)
func WriteBackendKeyData(w io.Writer, pid, secretKey int32) error {
	data := make([]byte, 8)
	binary.BigEndian.PutUint32(data[:4], uint32(pid))
	binary.BigEndian.PutUint32(data[4:], uint32(secretKey))
	return WriteMessage(w, MsgBackendKeyData, data)
}

// writeReadyForQuery indicates the server is ready for a new query
func WriteReadyForQuery(w io.Writer, txStatus byte) error {
	return WriteMessage(w, MsgReadyForQuery, []byte{txStatus})
}

// writeErrorResponse sends an error to the client
func WriteErrorResponse(w io.Writer, severity, code, message string) error {
	message = RedactSecrets(message)

	var data []byte

	// Severity
	data = append(data, 'S')
	data = append(data, []byte(severity)...)
	data = append(data, 0)

	// SQLSTATE code
	data = append(data, 'C')
	data = append(data, []byte(code)...)
	data = append(data, 0)

	// Message
	data = append(data, 'M')
	data = append(data, []byte(message)...)
	data = append(data, 0)

	// Terminator
	data = append(data, 0)

	return WriteMessage(w, MsgErrorResponse, data)
}

// writeNoticeResponse sends a notice/warning to the client
// Unlike errors, notices are informational and don't terminate the command
func WriteNoticeResponse(w io.Writer, severity, code, message string) error {
	var data []byte

	// Severity (WARNING, NOTICE, INFO, DEBUG, LOG)
	data = append(data, 'S')
	data = append(data, []byte(severity)...)
	data = append(data, 0)

	// SQLSTATE code
	data = append(data, 'C')
	data = append(data, []byte(code)...)
	data = append(data, 0)

	// Message
	data = append(data, 'M')
	data = append(data, []byte(message)...)
	data = append(data, 0)

	// Terminator
	data = append(data, 0)

	return WriteMessage(w, MsgNoticeResponse, data)
}

// writeCommandComplete sends a command completion message
func WriteCommandComplete(w io.Writer, tag string) error {
	data := []byte(tag)
	data = append(data, 0)
	return WriteMessage(w, MsgCommandComplete, data)
}

// writeEmptyQueryResponse sends an empty query response
func WriteEmptyQueryResponse(w io.Writer) error {
	return WriteMessage(w, MsgEmptyQuery, nil)
}

// writeParseComplete sends parse complete
func WriteParseComplete(w io.Writer) error {
	return WriteMessage(w, MsgParseComplete, nil)
}

// writeBindComplete sends bind complete
func WriteBindComplete(w io.Writer) error {
	return WriteMessage(w, MsgBindComplete, nil)
}

// writeCloseComplete sends close complete
func WriteCloseComplete(w io.Writer) error {
	return WriteMessage(w, MsgCloseComplete, nil)
}

// writeNoData sends no data response
func WriteNoData(w io.Writer) error {
	return WriteMessage(w, MsgNoData, nil)
}

// WritePortalSuspended signals that Execute reached its row-count limit
// before exhausting the portal; the client issues another Execute on the
// same portal to continue fetching.
func WritePortalSuspended(w io.Writer) error {
	return WriteMessage(w, MsgPortalSuspended, nil)
}

// writeCopyOutResponse tells client we're about to send COPY data
// Format: overall format (0=text, 1=binary), num columns, format per column
func WriteCopyOutResponse(w io.Writer, numColumns int16, textFormat bool) error {
	var data []byte

	// Overall format (0=text)
	if textFormat {
		data = append(data, 0)
	} else {
		data = append(data, 1)
	}

	// Number of columns
	colBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(colBytes, uint16(numColumns))
	data = append(data, colBytes...)

	// Format for each column (0=text)
	for i := int16(0); i < numColumns; i++ {
		formatBytes := make([]byte, 2)
		if textFormat {
			binary.BigEndian.PutUint16(formatBytes, 0)
		} else {
			binary.BigEndian.PutUint16(formatBytes, 1)
		}
		data = append(data, formatBytes...)
	}

	return WriteMessage(w, MsgCopyOutResponse, data)
}

// writeCopyInResponse tells client to send COPY data
func WriteCopyInResponse(w io.Writer, numColumns int16, textFormat bool) error {
	var data []byte

	// Overall format (0=text)
	if textFormat {
		data = append(data, 0)
	} else {
		data = append(data, 1)
	}

	// Number of columns
	colBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(colBytes, uint16(numColumns))
	data = append(data, colBytes...)

	// Format for each column (0=text)
	for i := int16(0); i < numColumns; i++ {
		formatBytes := make([]byte, 2)
		if textFormat {
			binary.BigEndian.PutUint16(formatBytes, 0)
		} else {
			binary.BigEndian.PutUint16(formatBytes, 1)
		}
		data = append(data, formatBytes...)
	}

	return WriteMessage(w, MsgCopyInResponse, data)
}

// writeCopyData sends a row of COPY data
func WriteCopyData(w io.Writer, data []byte) error {
	return WriteMessage(w, MsgCopyData, data)
}

// writeCopyDone signals the end of COPY data
func WriteCopyDone(w io.Writer) error {
	return WriteMessage(w, MsgCopyDone, nil)
}

// QueryIDMetadataKey carries the control plane's per-statement query ID on
// worker RPCs. The worker stamps it on its own logs and events, so a statement
// can be followed from the client connection through to the engine that ran it.
const QueryIDMetadataKey = "x-duckgres-query-id"

type queryIDContextKey struct{}

// WithQueryID attaches a statement's query ID to a context.
//
// Propagation is context-based rather than executor state so it reaches the
// worker from every front-end: the PostgreSQL wire path and the Flight SQL
// ingress both funnel into the same executor, and neither has to know the
// header exists.
func WithQueryID(ctx context.Context, queryID string) context.Context {
	if ctx == nil || queryID == "" {
		return ctx
	}
	return context.WithValue(ctx, queryIDContextKey{}, queryID)
}

// QueryIDFromContext returns the statement's query ID, or "" if unset.
func QueryIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	queryID, _ := ctx.Value(queryIDContextKey{}).(string)
	return queryID
}

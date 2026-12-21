package server

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/posthog/duckgres/server/wire"
)

func handshakeTestTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	dir := t.TempDir()
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := EnsureCertificates(certFile, keyFile); err != nil {
		t.Fatalf("create test certificate: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatalf("load test certificate: %v", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}}
}

func startupPacket(params map[string]string) []byte {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	for k, v := range params {
		body.WriteString(k)
		body.WriteByte(0)
		body.WriteString(v)
		body.WriteByte(0)
	}
	body.WriteByte(0)
	out := make([]byte, 4, 4+body.Len())
	binary.BigEndian.PutUint32(out, uint32(4+body.Len()))
	return append(out, body.Bytes()...)
}

func negotiationPacket(code uint32) []byte {
	out := make([]byte, 8)
	binary.BigEndian.PutUint32(out, 8)
	binary.BigEndian.PutUint32(out[4:], code)
	return out
}

// startHandshakeServer runs handleStartup on one end of a pipe and returns
// the client end plus a channel with handleStartup's result.
func startHandshakeServer(t *testing.T) (net.Conn, <-chan error) {
	t.Helper()
	client, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = serverConn.Close()
	})
	c := &clientConn{
		server: &Server{
			cfg:         Config{Users: map[string]string{"alice": "secret"}},
			tlsConfig:   handshakeTestTLSConfig(t),
			rateLimiter: NewRateLimiter(DefaultRateLimitConfig()),
		},
		conn:   serverConn,
		reader: bufio.NewReader(serverConn),
		writer: bufio.NewWriter(serverConn),
	}
	done := make(chan error, 1)
	go func() {
		err := c.handleStartup()
		// Close the raw end: a TLS close_notify would wait for the client
		// to read it.
		_ = serverConn.Close()
		done <- err
	}()
	return client, done
}

// negotiateTLS performs the SSLRequest exchange and the client TLS handshake.
func negotiateTLS(t *testing.T, client net.Conn) *tls.Conn {
	t.Helper()
	if _, err := client.Write(negotiationPacket(80877103)); err != nil {
		t.Fatalf("write SSLRequest: %v", err)
	}
	var resp [1]byte
	if _, err := io.ReadFull(client, resp[:]); err != nil || resp[0] != 'S' {
		t.Fatalf("SSL response = %q (err %v), want S", resp[0], err)
	}
	tlsClient := tls.Client(client, &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // self-signed test peer
	if err := tlsClient.Handshake(); err != nil {
		t.Fatalf("client TLS handshake: %v", err)
	}
	return tlsClient
}

// sendStartupAwaitPasswordRequest sends the startup packet and reads the
// cleartext password request.
func sendStartupAwaitPasswordRequest(t *testing.T, conn io.ReadWriter) *bufio.Reader {
	t.Helper()
	if _, err := conn.Write(startupPacket(map[string]string{"user": "alice", "database": "test"})); err != nil {
		t.Fatalf("write startup packet: %v", err)
	}
	r := bufio.NewReader(conn)
	msgType, body, err := wire.ReadMessage(r)
	if err != nil || msgType != wire.MsgAuth || !bytes.Equal(body, []byte{0, 0, 0, 3}) {
		t.Fatalf("expected cleartext password request, got %c %v (err %v)", msgType, body, err)
	}
	return r
}

func awaitHandshakeResult(t *testing.T, done <-chan error, within time.Duration) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatal("handleStartup did not return")
		return nil
	}
}

func shortenStartupReadTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := startupReadTimeout
	startupReadTimeout = d
	t.Cleanup(func() { startupReadTimeout = old })
}

func TestHandleStartupPostTLSStartupStallTimesOut(t *testing.T) {
	shortenStartupReadTimeout(t, 300*time.Millisecond)
	client, done := startHandshakeServer(t)
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	// Send nothing after the handshake.
	if err := awaitHandshakeResult(t, done, 5*time.Second); !isTimeoutErr(err) {
		t.Fatalf("handleStartup = %v, want a read timeout", err)
	}
}

func TestHandleStartupPasswordStallTimesOut(t *testing.T) {
	shortenStartupReadTimeout(t, 300*time.Millisecond)
	client, done := startHandshakeServer(t)
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	sendStartupAwaitPasswordRequest(t, tlsClient)
	// Never send the password.
	if err := awaitHandshakeResult(t, done, 5*time.Second); !isTimeoutErr(err) {
		t.Fatalf("handleStartup = %v, want a read timeout", err)
	}
}

func TestHandleStartupClearsDeadlineAfterPassword(t *testing.T) {
	shortenStartupReadTimeout(t, 300*time.Millisecond)
	client, serverConn := net.Pipe()
	defer func() { _ = client.Close() }()
	c := &clientConn{
		server: &Server{
			cfg:         Config{Users: map[string]string{"alice": "secret"}},
			tlsConfig:   handshakeTestTLSConfig(t),
			rateLimiter: NewRateLimiter(DefaultRateLimitConfig()),
		},
		conn:   serverConn,
		reader: bufio.NewReader(serverConn),
		writer: bufio.NewWriter(serverConn),
	}
	done := make(chan error, 1)
	go func() { done <- c.handleStartup() }()
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	sendStartupAwaitPasswordRequest(t, tlsClient)
	if _, err := tlsClient.Write(passwordMessage(t, "secret")); err != nil {
		t.Fatalf("write password: %v", err)
	}
	if err := awaitHandshakeResult(t, done, 5*time.Second); err != nil {
		t.Fatalf("handleStartup: %v", err)
	}
	// The startup deadline must not survive authentication: a read issued
	// after it would have fired still waits for data.
	time.Sleep(400 * time.Millisecond)
	readErr := make(chan error, 1)
	go func() {
		_, err := c.reader.ReadByte()
		readErr <- err
	}()
	if _, err := tlsClient.Write([]byte{'X'}); err != nil {
		t.Fatalf("write after auth: %v", err)
	}
	if err := <-readErr; err != nil {
		t.Fatalf("read after the startup bound elapsed: %v", err)
	}
	_ = serverConn.Close()
}

func TestHandleStartupRejectsOversizedPasswordMessage(t *testing.T) {
	client, done := startHandshakeServer(t)
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	r := sendStartupAwaitPasswordRequest(t, tlsClient)
	// Header only: the server must refuse on the declared length.
	hdr := []byte{wire.MsgPassword, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(hdr[1:], uint32(wire.MaxPasswordMessageLength+1))
	if _, err := tlsClient.Write(hdr); err != nil {
		t.Fatalf("write password header: %v", err)
	}
	msgType, body, err := wire.ReadMessage(r)
	if err != nil || msgType != wire.MsgErrorResponse {
		t.Fatalf("expected ErrorResponse, got %c (err %v)", msgType, err)
	}
	if sev, code := frameErrorFields(wireFrame{msgType: msgType, body: body}); sev != "FATAL" || code != "08P01" {
		t.Fatalf("error = %s %s, want FATAL 08P01", sev, code)
	}
	if err := awaitHandshakeResult(t, done, 5*time.Second); err == nil {
		t.Fatal("handleStartup accepted an oversized password message")
	}
}

func TestHandleStartupRejectsNonPasswordMessage(t *testing.T) {
	client, done := startHandshakeServer(t)
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	r := sendStartupAwaitPasswordRequest(t, tlsClient)
	hdr := []byte{wire.MsgQuery, 0, 0x10, 0, 0} // 1 MiB declared, never read
	if _, err := tlsClient.Write(hdr); err != nil {
		t.Fatalf("write header: %v", err)
	}
	msgType, body, err := wire.ReadMessage(r)
	if err != nil || msgType != wire.MsgErrorResponse {
		t.Fatalf("expected ErrorResponse, got %c (err %v)", msgType, err)
	}
	if _, code := frameErrorFields(wireFrame{msgType: msgType, body: body}); code != "28000" {
		t.Fatalf("error code = %s, want 28000", code)
	}
	if err := awaitHandshakeResult(t, done, 5*time.Second); err == nil {
		t.Fatal("handleStartup accepted a non-password message")
	}
}

func TestHandleStartupBoundsNegotiationRounds(t *testing.T) {
	client, done := startHandshakeServer(t)
	go func() {
		for i := 0; i < 4; i++ {
			if _, err := client.Write(negotiationPacket(80877104)); err != nil {
				return
			}
			var resp [1]byte
			if _, err := io.ReadFull(client, resp[:]); err != nil {
				return
			}
		}
	}()
	err := awaitHandshakeResult(t, done, 5*time.Second)
	if err == nil || !strings.Contains(err.Error(), "negotiation") {
		t.Fatalf("handleStartup = %v, want a negotiation-limit error", err)
	}
}

func TestHandleStartupRejectsRepeatedSSLRequest(t *testing.T) {
	client, done := startHandshakeServer(t)
	tlsClient := negotiateTLS(t, client)
	defer func() { _ = tlsClient.Close() }()
	if _, err := tlsClient.Write(negotiationPacket(80877103)); err != nil {
		t.Fatalf("write second SSLRequest: %v", err)
	}
	if err := awaitHandshakeResult(t, done, 5*time.Second); err == nil {
		t.Fatal("handleStartup accepted an SSLRequest inside TLS")
	}
}

func TestAuthenticateChildClientRejectsOversizedPasswordMessage(t *testing.T) {
	hdr := []byte{wire.MsgPassword, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(hdr[1:], uint32(wire.MaxPasswordMessageLength+1))
	exitCode, out := runChildAuth(t, map[string]string{"alice": "secret"}, "alice", hdr)
	if exitCode != ExitError {
		t.Fatalf("exit code = %d, want ExitError", exitCode)
	}
	r := bytes.NewReader(out)
	if msgType, _, err := wire.ReadMessage(r); err != nil || msgType != wire.MsgAuth {
		t.Fatalf("expected password request first, got %c (err %v)", msgType, err)
	}
	msgType, body, err := wire.ReadMessage(r)
	if err != nil || msgType != wire.MsgErrorResponse {
		t.Fatalf("expected ErrorResponse, got %c (err %v)", msgType, err)
	}
	if sev, code := frameErrorFields(wireFrame{msgType: msgType, body: body}); sev != "FATAL" || code != "08P01" {
		t.Fatalf("error = %s %s, want FATAL 08P01", sev, code)
	}
}

func TestAuthenticateChildClientAcceptsMaximumPasswordMessage(t *testing.T) {
	password := strings.Repeat("x", wire.MaxPasswordMessageLength-5) // 4-byte length + NUL
	exitCode, _ := runChildAuth(t, map[string]string{"alice": password}, "alice", passwordMessage(t, password))
	if exitCode != ExitSuccess {
		t.Fatalf("exit code = %d, want ExitSuccess", exitCode)
	}
}

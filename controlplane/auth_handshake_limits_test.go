package controlplane

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/posthog/duckgres/server"
)

type handshakeAddrConn struct {
	net.Conn
	remote net.Addr
}

func (c handshakeAddrConn) RemoteAddr() net.Addr { return c.remote }

func handshakeTLSConfig(t *testing.T) *tls.Config {
	t.Helper()
	dir := t.TempDir()
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	if err := server.EnsureCertificates(certFile, keyFile); err != nil {
		t.Fatalf("create test certificate: %v", err)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatalf("load test certificate: %v", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}}
}

// startControlPlaneHandshake runs handleConnection on one end of a pipe,
// completes the SSLRequest and TLS handshake from the client side, and
// returns the client TLS connection plus a channel closed when
// handleConnection returns.
func startControlPlaneHandshake(t *testing.T, rateLimiter *server.RateLimiter, addr net.Addr) (*tls.Conn, <-chan struct{}) {
	t.Helper()
	cp := &ControlPlane{tlsConfig: handshakeTLSConfig(t), rateLimiter: rateLimiter}
	client, serverConn := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = serverConn.Close()
	})
	done := make(chan struct{})
	go func() {
		cp.handleConnection(handshakeAddrConn{Conn: serverConn, remote: addr})
		close(done)
	}()

	sslRequest := make([]byte, 8)
	binary.BigEndian.PutUint32(sslRequest, 8)
	binary.BigEndian.PutUint32(sslRequest[4:], 80877103)
	if _, err := client.Write(sslRequest); err != nil {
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
	return tlsClient, done
}

func sendControlPlaneStartup(t *testing.T, conn *tls.Conn) *bufio.Reader {
	t.Helper()
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, uint32(196608))
	body.WriteString("user\x00alice\x00database\x00test\x00\x00")
	packet := make([]byte, 4, 4+body.Len())
	binary.BigEndian.PutUint32(packet, uint32(4+body.Len()))
	if _, err := conn.Write(append(packet, body.Bytes()...)); err != nil {
		t.Fatalf("write startup packet: %v", err)
	}
	r := bufio.NewReader(conn)
	msgType, body2, err := server.ReadMessage(r)
	if err != nil || msgType != 'R' || !bytes.Equal(body2, []byte{0, 0, 0, 3}) {
		t.Fatalf("expected cleartext password request, got %c %v (err %v)", msgType, body2, err)
	}
	return r
}

func awaitControlPlaneReturn(t *testing.T, done <-chan struct{}, within time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(within):
		t.Fatal("handleConnection did not return")
	}
}

func testHandshakeRateLimiter() *server.RateLimiter {
	return server.NewRateLimiter(server.RateLimitConfig{
		MaxFailedAttempts:   1,
		FailedAttemptWindow: time.Minute,
		BanDuration:         time.Hour,
		MaxConnectionsPerIP: 10,
		MaxConnections:      10,
	})
}

func shortenAuthHandshakeReadTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	old := authHandshakeReadTimeout
	authHandshakeReadTimeout = func() time.Duration { return d }
	t.Cleanup(func() { authHandshakeReadTimeout = old })
}

func TestHandleConnectionPostTLSStartupStallReturns(t *testing.T) {
	shortenAuthHandshakeReadTimeout(t, 300*time.Millisecond)
	addr := &net.TCPAddr{IP: net.ParseIP("198.51.100.20"), Port: 5432}
	tlsClient, done := startControlPlaneHandshake(t, testHandshakeRateLimiter(), addr)
	go func() { _, _ = io.Copy(io.Discard, tlsClient) }()
	awaitControlPlaneReturn(t, done, 5*time.Second)
}

func TestHandleConnectionPasswordStallReturns(t *testing.T) {
	shortenAuthHandshakeReadTimeout(t, 300*time.Millisecond)
	addr := &net.TCPAddr{IP: net.ParseIP("198.51.100.21"), Port: 5432}
	tlsClient, done := startControlPlaneHandshake(t, testHandshakeRateLimiter(), addr)
	r := sendControlPlaneStartup(t, tlsClient)
	go func() { _, _ = io.Copy(io.Discard, r) }()
	awaitControlPlaneReturn(t, done, 5*time.Second)
}

func TestHandleConnectionRejectsOversizedPasswordMessage(t *testing.T) {
	addr := &net.TCPAddr{IP: net.ParseIP("198.51.100.22"), Port: 5432}
	rateLimiter := testHandshakeRateLimiter()
	tlsClient, done := startControlPlaneHandshake(t, rateLimiter, addr)
	r := sendControlPlaneStartup(t, tlsClient)
	hdr := []byte{'p', 0, 0, 0, 0}
	binary.BigEndian.PutUint32(hdr[1:], 65536) // one byte over the password-message limit
	if _, err := tlsClient.Write(hdr); err != nil {
		t.Fatalf("write password header: %v", err)
	}
	msgType, body, err := server.ReadMessage(r)
	if err != nil || msgType != 'E' {
		t.Fatalf("expected ErrorResponse, got %c (err %v)", msgType, err)
	}
	if !bytes.Contains(body, []byte("SFATAL\x00")) || !bytes.Contains(body, []byte("C08P01\x00")) {
		t.Fatalf("error body = %q, want FATAL 08P01", body)
	}
	go func() { _, _ = io.Copy(io.Discard, r) }()
	awaitControlPlaneReturn(t, done, 5*time.Second)
	if !rateLimiter.IsBanned(addr) {
		t.Fatal("a rejected password message should count as a failed authentication attempt")
	}
}

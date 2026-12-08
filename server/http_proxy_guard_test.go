package server

import (
	"bufio"
	"bytes"
	"context"
	"testing"
)

// Every way a client can redirect a worker's httpfs traffic away from the cache
// proxy. Each was confirmed against DuckDB 1.5.5 to change where requests go:
// SET/PRAGMA/quoted spellings clear the global proxy, and an HTTP secret's
// HTTP_PROXY option replaces it for matching URLs.
var httpProxyOverrideStatements = []string{
	"SET http_proxy = ''",
	"SET GLOBAL http_proxy = ''",
	"set http_proxy to '10.0.0.5:3128'",
	`SET "HTTP_PROXY" = ''`,
	"RESET http_proxy",
	"RESET GLOBAL http_proxy",
	"PRAGMA http_proxy = ''",
	"SET http_proxy_username = 'x'",
	"SET http_proxy_password = 'x'",
	"CREATE SECRET p (TYPE http, HTTP_PROXY '10.0.0.5:3128')",
	"CREATE TEMPORARY SECRET p (TYPE HTTP, http_proxy_username 'u', http_proxy_password 'p')",
	"select 1; SET http_proxy = ''",
	"/* leading comment */ SET http_proxy = ''",
}

func TestHTTPProxyOverridePatternMatchesEverySpelling(t *testing.T) {
	for _, q := range httpProxyOverrideStatements {
		if !httpProxyReferencePattern.MatchString(q) {
			t.Errorf("pattern missed %q", q)
		}
	}
}

func TestHTTPProxyOverridePatternLeavesOrdinarySQLAlone(t *testing.T) {
	for _, q := range []string{
		"SELECT 1",
		"SET search_path = 'main'",
		"SET threads = 4",
		"CREATE SECRET s3 (TYPE s3, KEY_ID 'a', SECRET 'b', REGION 'us-east-1')",
		"SELECT * FROM read_parquet('s3://bucket/http/proxy/file.parquet')",
		"SELECT xhttp_proxy FROM t", // not a word-boundary match
	} {
		if httpProxyReferencePattern.MatchString(q) {
			t.Errorf("pattern matched ordinary statement %q", q)
		}
	}
}

func TestHTTPProxyGuardIsOffUnlessConfigured(t *testing.T) {
	c := &clientConn{server: &Server{}}
	if err := c.checkClientHTTPProxyOverride("SET http_proxy = ''"); err != nil {
		t.Fatalf("guard must be a no-op when BlockClientHTTPProxyChanges is off (standalone, process backend): %v", err)
	}
	var nilServer clientConn
	if err := nilServer.checkClientHTTPProxyOverride("SET http_proxy = ''"); err != nil {
		t.Fatalf("guard must tolerate a connection without a server: %v", err)
	}
}

func newHTTPProxyGuardConn(output *bytes.Buffer) *clientConn {
	return &clientConn{
		server:   &Server{cfg: Config{BlockClientHTTPProxyChanges: true}},
		writer:   bufio.NewWriter(output),
		ctx:      context.Background(),
		username: "root",
		orgID:    "org-a",
		txStatus: txStatusIdle,
		// Passthrough users skip the transpiler entirely. The guard must run
		// before that branch, so the test uses the most permissive mode. With
		// no executor or activator, a statement that slipped past the guard
		// would fail differently (no 42501) or panic.
		passthrough: true,
	}
}

func TestSimpleQueryRejectsHTTPProxyOverride(t *testing.T) {
	for _, q := range httpProxyOverrideStatements {
		var output bytes.Buffer
		c := newHTTPProxyGuardConn(&output)
		if err := c.handleQuery([]byte(q + "\x00")); err != nil {
			t.Fatalf("handleQuery(%q): %v", q, err)
		}
		_ = c.writer.Flush()
		got := output.Bytes()
		if !bytes.Contains(got, []byte("42501")) || !bytes.Contains(got, []byte(errHTTPProxyOverride.Error())) {
			t.Fatalf("handleQuery(%q) did not reject with 42501; wire output: %q", q, got)
		}
		if bytes.Contains(got, []byte("10.0.0.5")) {
			t.Fatalf("rejection echoed the statement for %q: %q", q, got)
		}
		if got[len(got)-6] != 'Z' {
			t.Fatalf("handleQuery(%q) must end with ReadyForQuery so the connection stays usable; got %q", q, got)
		}
	}
}

func TestExtendedParseRejectsHTTPProxyOverride(t *testing.T) {
	for _, q := range httpProxyOverrideStatements {
		var output bytes.Buffer
		c := newHTTPProxyGuardConn(&output)
		var body bytes.Buffer
		body.WriteString("stmt\x00")
		body.WriteString(q + "\x00")
		body.Write([]byte{0, 0}) // no parameter types
		c.handleParse(body.Bytes())
		_ = c.writer.Flush()
		got := output.Bytes()
		if !bytes.Contains(got, []byte("42501")) {
			t.Fatalf("handleParse(%q) did not reject with 42501; wire output: %q", q, got)
		}
		if _, ok := c.stmts["stmt"]; ok {
			t.Fatalf("handleParse(%q) registered the statement despite rejecting it", q)
		}
	}
}

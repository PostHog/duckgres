package server

import (
	"errors"
	"regexp"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

// httpProxyReferencePattern matches any mention of DuckDB's HTTP proxy
// settings: http_proxy, http_proxy_username and http_proxy_password, and the
// HTTP_PROXY / HTTP_PROXY_USERNAME / HTTP_PROXY_PASSWORD options of a
// `CREATE SECRET (TYPE http, ...)`.
//
// On the remote backend every httpfs request a worker makes is meant to leave
// through the cache proxy, which `SET GLOBAL http_proxy` installs at
// activation. A client that changes or clears that setting, or creates an HTTP
// secret with its own proxy, sends its requests straight out of the worker pod
// instead, past the proxy's destination checks. DuckDB only accepts a setting
// or secret-option name as an identifier (`query()` refuses non-SELECT
// statements, and there is no function that sets an option by name), so a
// statement that changes one of them must spell the name out.
//
// The match is deliberately coarse: it also rejects a string literal or a
// column alias that happens to contain the name. A false positive is an error
// to the client; a false negative is an egress bypass.
var httpProxyReferencePattern = regexp.MustCompile(`(?i)\bhttp_proxy`)

// unicodeEscapePattern finds PostgreSQL Unicode-escape literals and
// identifiers (U&"..." and U&'...', optionally with UESCAPE). They are the
// only way PostgreSQL syntax spells an identifier with escapes: U&"http\005Fproxy"
// is the identifier http_proxy, and the transpiler emits it decoded.
var unicodeEscapePattern = regexp.MustCompile(`(?i)u&["']`)

// errHTTPProxyOverride is returned for a client statement that references the
// HTTP proxy settings. The message never echoes the statement.
var errHTTPProxyOverride = errors.New("permission denied: the HTTP proxy settings are managed by duckgres; statements that reference them are not allowed")

// ReferencesHTTPProxySetting reports whether a statement names one of DuckDB's
// HTTP proxy settings or HTTP-secret proxy options, either literally or through
// PostgreSQL Unicode escapes. Besides the client guard below, the worker uses
// it to refuse replaying a stored persistent secret that carries its own proxy
// (one stored before the guard existed).
func ReferencesHTTPProxySetting(query string) bool {
	if httpProxyReferencePattern.MatchString(query) {
		return true
	}
	if !unicodeEscapePattern.MatchString(query) {
		return false
	}
	// pg_query decodes escaped identifiers and strings into the parse tree,
	// the same text the transpiler later emits. A statement pg_query cannot
	// parse (SET GLOBAL, PRAGMA, CREATE SECRET) goes to DuckDB as written.
	// DuckDB rejects U& syntax today (TestDuckDBRejectsUnicodeEscapes), but
	// the guard does not depend on that: an escape it cannot decode is
	// refused.
	tree, err := pg_query.ParseToJSON(query)
	return err != nil || httpProxyReferencePattern.MatchString(tree)
}

// checkClientHTTPProxyOverride rejects a client statement that references the
// HTTP proxy settings when the server is configured to protect them. It runs at
// the two places client SQL enters a connection (simple Query and extended
// Parse), ahead of the passthrough branch, the user-secret interception and the
// native DuckDB fallback, so every protocol path and every user mode is
// covered. Both paths also run it on the transpiled SQL, so a name the
// transpiler produces is caught even if the client text did not spell it.
func (c *clientConn) checkClientHTTPProxyOverride(query string) error {
	if c.server == nil || !c.server.cfg.BlockClientHTTPProxyChanges {
		return nil
	}
	if ReferencesHTTPProxySetting(query) {
		return errHTTPProxyOverride
	}
	return nil
}

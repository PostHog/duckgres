package server

import (
	"errors"
	"regexp"
)

// httpProxyReferencePattern matches any mention of DuckDB's HTTP proxy
// settings: http_proxy, http_proxy_username and http_proxy_password, and the
// HTTP_PROXY / HTTP_PROXY_USERNAME / HTTP_PROXY_PASSWORD options of a
// `CREATE SECRET (TYPE http, ...)`.
//
// On the remote backend every httpfs request a worker makes is meant to leave
// through the node-local cache proxy, which `SET GLOBAL http_proxy` installs at
// activation. A client that changes or clears that setting, or creates an HTTP
// secret with its own proxy, sends its requests straight out of the worker pod
// instead, past the proxy's destination checks. DuckDB only accepts a setting
// or secret-option name as a literal identifier (`query()` refuses non-SELECT
// statements, and there is no function that sets an option by name), so a
// statement that changes one of them always spells the name out. A scan of the
// raw text therefore cannot be bypassed by building the name at runtime.
//
// The match is deliberately coarse: it also rejects a string literal or a
// column alias that happens to contain the name. A false positive is an error
// to the client; a false negative is an egress bypass.
var httpProxyReferencePattern = regexp.MustCompile(`(?i)\bhttp_proxy`)

// errHTTPProxyOverride is returned for a client statement that references the
// HTTP proxy settings. The message never echoes the statement.
var errHTTPProxyOverride = errors.New("permission denied: the HTTP proxy settings are managed by duckgres and cannot be read or changed")

// ReferencesHTTPProxySetting reports whether a statement names one of DuckDB's
// HTTP proxy settings or HTTP-secret proxy options. Besides the client guard
// below, the worker uses it to refuse replaying a stored persistent secret that
// carries its own proxy (one stored before the guard existed).
func ReferencesHTTPProxySetting(query string) bool {
	return httpProxyReferencePattern.MatchString(query)
}

// checkClientHTTPProxyOverride rejects a client statement that references the
// HTTP proxy settings when the server is configured to protect them. It runs at
// the two places client SQL enters a connection (simple Query and extended
// Parse), ahead of the passthrough branch, the user-secret interception and the
// native DuckDB fallback, so every protocol path and every user mode is
// covered.
func (c *clientConn) checkClientHTTPProxyOverride(query string) error {
	if c.server == nil || !c.server.cfg.BlockClientHTTPProxyChanges {
		return nil
	}
	if ReferencesHTTPProxySetting(query) {
		return errHTTPProxyOverride
	}
	return nil
}

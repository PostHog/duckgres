package server

import (
	"errors"
	"regexp"

	"github.com/posthog/duckgres/internal/pgparse"
)

// httpProxyReferencePattern matches DuckDB's HTTP proxy settings
// (http_proxy, http_proxy_username, http_proxy_password) and the matching
// options of an HTTP secret. On the remote backend, activation routes httpfs
// through the cache proxy with SET GLOBAL http_proxy; a client that clears or
// replaces it sends requests straight out of the worker. DuckDB only takes
// these names as identifiers, so a statement that changes one must spell it
// out. The match is deliberately coarse: a false positive is an error, a false
// negative is an egress bypass.
var httpProxyReferencePattern = regexp.MustCompile(`(?i)\bhttp_proxy`)

// unicodeEscapePattern finds PostgreSQL Unicode escapes (U&"..." / U&'...').
// pg_query decodes U&"http\005Fproxy" to http_proxy, and so does the
// transpiler's output.
var unicodeEscapePattern = regexp.MustCompile(`(?i)u&["']`)

// errHTTPProxyOverride never echoes the statement.
var errHTTPProxyOverride = errors.New("permission denied: the HTTP proxy settings are managed by duckgres; statements that reference them are not allowed")

// ReferencesHTTPProxySetting reports whether a statement names an HTTP proxy
// setting, literally or through Unicode escapes. The worker also uses it to
// skip replaying stored secrets that set a proxy.
func ReferencesHTTPProxySetting(query string) bool {
	refs, _ := referencesHTTPProxySetting(query)
	return refs
}

// referencesHTTPProxySetting is ReferencesHTTPProxySetting that also returns
// the parser rejection, if that is why the statement could not be checked.
func referencesHTTPProxySetting(query string) (bool, error) {
	if httpProxyReferencePattern.MatchString(query) {
		return true, nil
	}
	if !unicodeEscapePattern.MatchString(query) {
		return false, nil
	}
	// An escape pg_query cannot parse (SET GLOBAL, PRAGMA, CREATE SECRET) is
	// refused rather than trusting DuckDB to reject U& syntax
	// (TestDuckDBRejectsUnicodeEscapes).
	tree, err := pgparse.ParseToJSON(query)
	if err != nil {
		if pgparse.IsTerminal(err) {
			return true, err
		}
		return true, nil
	}
	return httpProxyReferencePattern.MatchString(tree), nil
}

// checkClientHTTPProxyOverride runs where client SQL enters (simple Query,
// extended Parse) ahead of passthrough, secret interception and native
// fallback, and again on transpiled and batched statements.
func (c *clientConn) checkClientHTTPProxyOverride(query string) error {
	if c.server == nil || !c.server.cfg.BlockClientHTTPProxyChanges {
		return nil
	}
	refs, err := referencesHTTPProxySetting(query)
	if err != nil {
		// Still a refusal, reported with the parser rejection's SQLSTATE.
		return err
	}
	if refs {
		return errHTTPProxyOverride
	}
	return nil
}

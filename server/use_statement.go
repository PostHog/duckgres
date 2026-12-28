package server

import (
	"strings"

	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/transpiler"
)

// useStatement describes a query whose first word is USE.
type useStatement struct {
	// exact is set when the whole query is `USE <identifier>`, with at most one
	// trailing ';'. target and semicolon are only meaningful then.
	exact     bool
	target    string
	semicolon bool
}

// parseUseStatement reports whether query starts with the word USE and, if it
// is nothing but `USE <identifier>[;]`, which identifier it names. PostgreSQL
// has no USE, so pg_query cannot describe it: this token match over the whole
// query is the only check it gets.
//
// The query is read in both of the blocked-function gate's views (see
// CheckBlockedFunctionsAllowing). It starts with USE if either view says so,
// and is exact only if both views agree on every token.
func parseUseStatement(query string) (stmt useStatement, isUse bool) {
	engineView := duckdbParserView(query)
	stmt, isUse = parseUseView(engineView)
	if wideView := normalizeGateWhitespace(query); wideView != engineView {
		wide, wideIsUse := parseUseView(wideView)
		if stmt != wide || isUse != wideIsUse {
			return useStatement{}, isUse || wideIsUse
		}
	}
	return stmt, isUse
}

func parseUseView(view string) (useStatement, bool) {
	const keyword = "USE"
	// Look at the first word before tokenizing: every query passes through here.
	start, _ := sqlcore.SkipSpaceAndComments(view, 0)
	view = view[start:]
	if len(view) < len(keyword) || !strings.EqualFold(view[:len(keyword)], keyword) ||
		(len(view) > len(keyword) && isSQLIdentPart(view[len(keyword)])) {
		return useStatement{}, false
	}
	toks, err := tokenizeSQL(view)
	if err != nil {
		return useStatement{}, true
	}
	semicolon := len(toks) == 3 && toks[2].isPunct(';')
	if len(toks) != 2 && !semicolon {
		return useStatement{}, true
	}
	if toks[1].kind != sqlTokIdent && toks[1].kind != sqlTokQuotedIdent {
		return useStatement{}, true
	}
	return useStatement{exact: true, target: toks[1].value, semicolon: semicolon}, true
}

// canonicalProjectUse is the text a project-scoped session runs for the one USE
// its policy allows.
const canonicalProjectUse = "USE " + physicalDuckLakeCatalog

// authorizeClientQuery applies the session's access policy and returns the text
// to run in place of query. For a project-scoped session that text is either
// exactly what the policy authorized or, for USE, built here: the client's own
// spelling of a USE is never forwarded.
func (c *clientConn) authorizeClientQuery(query string) (string, error) {
	if c.queryAccessPolicy == nil {
		return query, nil
	}
	if err := c.queryAccessPolicy.Authorize(query); err != nil {
		return "", err
	}
	if _, isUse := parseUseStatement(query); isUse {
		return canonicalProjectUse, nil
	}
	return query, nil
}

// rewriteRefusedError marks a gate refusal of SQL the transpiler produced, so
// errorResponseFor reports it as 42501 and not as a syntax error.
type rewriteRefusedError struct{ err error }

func (e *rewriteRefusedError) Error() string { return e.err.Error() }
func (e *rewriteRefusedError) Unwrap() error { return e.err }

// transpileClientSQL transpiles one client statement and runs the
// blocked-function gate again on the SQL that comes out. The gate and the
// transpiler each read the statement for themselves, so a rewrite must not be
// able to surface a call the gate did not see in the original.
//
// gated says that query itself already passed the gate as written, which makes
// a second look unnecessary when the transpiler returns it unchanged. It is
// false for text deparsed from a larger statement.
func (c *clientConn) transpileClientSQL(query string, convertPlaceholders, gated bool) (*transpiler.Result, error) {
	if c.queryAccessPolicy != nil && query == canonicalProjectUse {
		// Server-built, and not PostgreSQL syntax: a project-scoped
		// transpiler accepts nothing pg_query cannot parse.
		return &transpiler.Result{SQL: query}, nil
	}
	result, err := c.newTranspiler(convertPlaceholders).Transpile(query)
	if err != nil {
		return nil, err
	}
	var check []string
	if !gated || result.SQL != strings.TrimSpace(query) {
		check = append(check, result.SQL)
	}
	check = append(check, result.Statements...)
	check = append(check, result.CleanupStatements...)
	for _, sql := range check {
		if err := CheckBlockedFunctionsAllowing(sql, c.federatedCatalogs()); err != nil {
			return nil, &rewriteRefusedError{err: err}
		}
	}
	return result, nil
}

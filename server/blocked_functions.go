package server

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/posthog/duckgres/internal/pgparse"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// BlockedFunctionError is returned when any connection (including root /
// unscoped / passthrough / service-credential logins) attempts to call a
// DuckDB function that is unconditionally disabled for security.
type BlockedFunctionError struct {
	Function string
}

func (e *BlockedFunctionError) Error() string {
	return fmt.Sprintf("permission denied: function %q is disabled", e.Function)
}

// GateError is returned when the gate refuses a statement for a reason other
// than a blocked function call: input it cannot tokenize the way the engine
// does, or a statement the client statement policy does not allow.
type GateError struct {
	Reason string
}

func (e *GateError) Error() string {
	return "permission denied: " + e.Reason
}

// errUnresolvedUnicodeCall is returned for a U&"..." identifier in call
// position that pg_query could not parse, so its decoded name is unknown.
var errUnresolvedUnicodeCall = &GateError{Reason: "function names written as Unicode escapes (U&\"...\") are not allowed in this statement"}

// json_execute_serialized_sql runs a statement from its JSON serialization, so
// a caller can assemble any blocked function name with string functions and
// never spell it in the submitted SQL. It is the same dynamic-SQL escape as
// query() and has to be blocked with it: DuckDB does not gate postgres_scan on
// enable_external_access, so this text check is the only barrier for it.
//
// import_database is the pragma behind IMPORT DATABASE, which runs the SQL
// files of an exported database directory (see statement_policy.go).
var globallyBlockedFunctionNames = map[string]struct{}{
	"import_database":             {},
	"json_execute_serialized_sql": {},
	"query":                       {},
	"read_blob":                   {},
	"read_postgres_binary":        {},
	"read_text":                   {},
}

func isGloballyBlockedFunction(name string) bool {
	name = strings.ToLower(name)
	if _, ok := globallyBlockedFunctionNames[name]; ok {
		return true
	}
	return strings.HasPrefix(name, "postgres_")
}

// CheckBlockedFunctions rejects SQL that calls any globally disabled DuckDB
// function (postgres_scan, postgres_scan_pushdown, postgres_query,
// postgres_execute, postgres_attach, postgres_configure_pool, read_blob,
// read_text, read_postgres_binary, query, json_execute_serialized_sql,
// import_database), and statements the client statement policy refuses
// (statement_policy.go).
//
// This gate runs for ALL clients — including root, service-credential, and
// passthrough connections — before transpilation or execution. It uses two
// layers so neither PostgreSQL-only nor DuckDB-native syntax can bypass it:
//
//  1. A token scan (sql_tokens.go) over the query as DuckDB's parser sees it,
//     and again over a copy with every Unicode space, format and control
//     character turned into a space. The scan handles DuckDB-only syntax
//     (FROM-first queries, SELECT * EXCLUDE, multi-statement batches),
//     schema/catalog qualification, quoted identifiers and comments between a
//     function name and '(', and ignores string literals and comments. Input
//     the engine would reject as unterminated is refused.
//  2. A pg_query AST walk whenever the query parses as PostgreSQL (catches
//     PostgreSQL-specific identifier spellings such as U&"..." unicode escapes).
func CheckBlockedFunctions(query string) error {
	return CheckBlockedFunctionsAllowing(query, nil)
}

// federatedQueryFunction is the one blocked function a federated catalog
// re-opens. postgres_query('<catalog>', '<sql>') runs SQL on a database that is
// ALREADY attached; it takes no connection string, so it cannot reach a
// destination the worker did not attach before the lockdown.
const federatedQueryFunction = "postgres_query"

// CheckBlockedFunctionsAllowing is CheckBlockedFunctions with one exception:
// postgres_query is allowed when its first argument is a plain string literal
// naming one of federatedCatalogs (the read-only Postgres catalogs the worker
// attached before the lockdown, see server/pgfederation). Every other blocked
// function, and postgres_query in any other form, is still refused.
func CheckBlockedFunctionsAllowing(query string, federatedCatalogs []string) error {
	var allowed map[string]struct{}
	if len(federatedCatalogs) > 0 {
		allowed = make(map[string]struct{}, len(federatedCatalogs))
		for _, name := range federatedCatalogs {
			allowed[strings.ToLower(name)] = struct{}{}
		}
	}

	// The engine's own view decides where tokens end. The widened view is
	// defense in depth: it reads every Unicode space-like character as a
	// space, so it sees a call wherever any engine could.
	engineView := duckdbParserView(query)
	views := []string{engineView}
	wideView := normalizeGateWhitespace(query)
	if wideView != engineView {
		views = append(views, wideView)
	}
	unicodeCall := false
	for _, view := range views {
		toks, err := tokenizeSQL(view)
		if err != nil {
			return err
		}
		sawUnicodeCall, err := scanBlockedFunctionCalls(toks, allowed)
		if err != nil {
			return err
		}
		unicodeCall = unicodeCall || sawUnicodeCall
		if err := checkClientStatementPolicy(toks); err != nil {
			return err
		}
	}

	parsed := false
	texts := []string{query}
	if wideView != query {
		texts = append(texts, wideView)
	}
	for _, text := range texts {
		tree, err := pgparse.Parse(text)
		if err != nil {
			// A statement the parser refuses as too complex is refused here
			// too (54001), never handed on unchecked. Any other parse failure
			// is a DuckDB-only spelling, already covered by the token scan.
			if pgparse.IsTerminal(err) {
				return err
			}
			continue
		}
		if tree == nil {
			continue
		}
		parsed = true
		for _, raw := range tree.Stmts {
			if raw == nil || raw.Stmt == nil {
				continue
			}
			if err := walkBlockedFunctionAST(raw.Stmt.ProtoReflect(), allowed); err != nil {
				return err
			}
		}
	}
	// A U&"..." name in call position is decoded by pg_query (and the AST walk
	// above checked the decoded name). Without a parse its name is unknown.
	if unicodeCall && !parsed {
		return errUnresolvedUnicodeCall
	}
	return nil
}

// isFederatedQueryCall reports whether the call whose '(' is toks[paren] is
// postgres_query('<allowed catalog>', ...). The first argument must be a plain
// single-quoted literal followed by a comma: no E-string, no prefix, no
// continuation, no concatenation, no expression, so the catalog name cannot be
// assembled at run time.
func isFederatedQueryCall(name string, toks []sqlToken, paren int, allowed map[string]struct{}) bool {
	if len(allowed) == 0 || name != federatedQueryFunction || paren+2 >= len(toks) {
		return false
	}
	literal := toks[paren+1]
	if !literal.isPlainString() {
		return false
	}
	if _, ok := allowed[strings.ToLower(literal.value)]; !ok {
		return false
	}
	return toks[paren+2].isPunct(',')
}

// isFederatedQueryCallAST is the parsed-tree form of isFederatedQueryCall.
func isFederatedQueryCallAST(name string, call *pg_query.FuncCall, allowed map[string]struct{}) bool {
	if len(allowed) == 0 || name != federatedQueryFunction || call == nil || len(call.Args) < 2 {
		return false
	}
	constant := call.Args[0].GetAConst()
	if constant == nil || constant.GetSval() == nil {
		return false
	}
	_, ok := allowed[strings.ToLower(constant.GetSval().GetSval())]
	return ok
}

func walkBlockedFunctionAST(msg protoreflect.Message, allowed map[string]struct{}) error {
	switch typed := msg.Interface().(type) {
	case *pg_query.FuncCall:
		name := functionName(typed)
		if isGloballyBlockedFunction(name) && !isFederatedQueryCallAST(strings.ToLower(name), typed, allowed) {
			return &BlockedFunctionError{Function: name}
		}
	case *pg_query.CallStmt:
		if typed.Funccall != nil {
			name := functionName(typed.Funccall)
			if isGloballyBlockedFunction(name) && !isFederatedQueryCallAST(strings.ToLower(name), typed.Funccall, allowed) {
				return &BlockedFunctionError{Function: name}
			}
		}
	}

	var blocked error
	msg.Range(func(_ protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		if value.IsValid() {
			return walkBlockedFunctionValue(value, &blocked, allowed)
		}
		return true
	})
	return blocked
}

func walkBlockedFunctionValue(value protoreflect.Value, blocked *error, allowed map[string]struct{}) bool {
	switch v := value.Interface().(type) {
	case protoreflect.List:
		for i := 0; i < v.Len(); i++ {
			elem := v.Get(i)
			if msg, ok := elem.Interface().(protoreflect.Message); ok {
				if err := walkBlockedFunctionAST(msg, allowed); err != nil {
					*blocked = err
					return false
				}
			}
		}
	case protoreflect.Message:
		if err := walkBlockedFunctionAST(v, allowed); err != nil {
			*blocked = err
			return false
		}
	}
	return true
}

// normalizeGateWhitespace returns query with every character that an engine
// may read as whitespace replaced by an ASCII space, so the gate tokenizes the
// text the way the engine does.
//
// DuckDB replaces Unicode spaces (no-break space, the U+2000 block, zero-width
// space, the byte order mark, ...) with a space before it parses. PostgreSQL's
// lexer, and so pg_query, reads the same bytes as identifier characters. Left
// alone, `read_text<U+00A0>(...)` is a call to read_text for DuckDB and an
// unknown name for both scanners below.
//
// The set here is deliberately wider than DuckDB's: every Unicode space,
// separator, format and control character. Replacing a character DuckDB does
// not treat as a space can only make the gate see a call the engine would not
// run. It applies inside literals too, which changes nothing the gate reads.
//
// Because it is wider, it can also split an identifier the engine reads whole
// (DuckDB reads every non-space byte >= 0x80 as an identifier character), so
// the gate never relies on this view alone: duckdbParserView is the engine's
// exact view, and both are scanned.
func normalizeGateWhitespace(query string) string {
	clean := true
	for i := 0; i < len(query); i++ {
		if c := query[i]; c >= 0x80 || (c < 0x20 && c != '\t' && c != '\n' && c != '\r' && c != '\f') || c == 0x7f {
			clean = false
			break
		}
	}
	if clean {
		return query
	}
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\t' || r == '\n' || r == '\r' || r == '\f':
			return r
		case r == utf8.RuneError:
			// Invalid UTF-8: keep it out of identifiers.
			return ' '
		case unicode.IsSpace(r), unicode.IsControl(r),
			unicode.In(r, unicode.Zs, unicode.Zl, unicode.Zp, unicode.Cf):
			return ' '
		}
		return r
	}, query)
}

// scanBlockedFunctionCalls rejects any identifier matching
// isGloballyBlockedFunction that is followed by '(' (comments and whitespace
// are already gone from toks), except where the grammar makes the name a
// relation or CTE being declared, or the call is an allowed federated
// postgres_query. It also reports whether a U&"..." name appears in call
// position.
func scanBlockedFunctionCalls(toks []sqlToken, allowed map[string]struct{}) (bool, error) {
	cteNames := genuineCTENames(toks)
	unicodeCall := false
	for i, tok := range toks {
		if !tok.isIdentLike() {
			continue
		}
		paren := sqlCallParen(toks, i)
		if paren < 0 {
			continue
		}
		if tok.kind == sqlTokUnicodeIdent {
			unicodeCall = true
			continue
		}
		name := strings.ToLower(tok.value)
		if !isGloballyBlockedFunction(name) {
			continue
		}
		if cteNames[i] || isRelationDeclarationContext(toks, i) || isFederatedQueryCall(name, toks, paren, allowed) {
			continue
		}
		return unicodeCall, &BlockedFunctionError{Function: name}
	}
	return unicodeCall, nil
}

// sqlCallParen returns the index of the '(' that makes toks[i] a call, or -1.
// A Unicode-escaped name may carry a UESCAPE 'c' clause before it.
func sqlCallParen(toks []sqlToken, i int) int {
	j := i + 1
	if toks[i].kind == sqlTokUnicodeIdent && j+1 < len(toks) && toks[j].isWord("UESCAPE") && toks[j+1].kind == sqlTokString {
		j += 2
	}
	if j < len(toks) && toks[j].isPunct('(') {
		return j
	}
	return -1
}

// isRelationDeclarationContext distinguishes relations whose name collides
// with a blocked function (CREATE TABLE postgres_events (id INT),
// INSERT INTO query (id) VALUES (1)) from calls to that function. It applies
// to every blocked name: the postgres_ prefix in particular matches ordinary
// tables imported from Postgres sources.
//
// Each keyword here is one the grammar follows with a relation name, never
// with a function call, so exempting the name there never exempts a call. A
// quoted identifier is never a keyword. COPY is deliberately absent: conn_copy.go
// rewrites `COPY <x> TO STDOUT` into `SELECT * FROM <x>`, which would turn an
// exempt name back into a call. CTE headers are recognized structurally by
// genuineCTENames instead.
func isRelationDeclarationContext(toks []sqlToken, i int) bool {
	k := i
	for k >= 2 && toks[k-1].isPunct('.') && toks[k-2].isIdentLike() {
		k -= 2
	}
	if k == 0 || toks[k-1].kind != sqlTokIdent {
		return false
	}
	switch strings.ToUpper(toks[k-1].value) {
	case "TABLE", "VIEW", "INTO", "EXISTS", "INDEX":
		return true
	}
	return false
}

// genuineCTENames returns the token indexes of names declared by a WITH
// clause's CTE list:
//
//	WITH [RECURSIVE] name [(col, ...)] [USING KEY (col, ...)] AS [NOT] [MATERIALIZED] ( ... )
//	                 [, name ... AS ... ( ... )]*
//
// Column lists must be identifiers only, and every later CTE must follow the
// closing parenthesis of the one before it, so a table function in a comma
// join (`FROM t, f(...) AS (a INT)`, `... AS materialized(a)`) is never
// mistaken for a CTE header.
//
// WITH ORDINALITY and WITH TIME ZONE are not CTE lists. (The grammar does
// allow a CTE named ordinality or time; a later CTE in such a list that is
// named like a blocked function is refused, which is only a false positive.)
func genuineCTENames(toks []sqlToken) map[int]bool {
	var names map[int]bool
	for i := 0; i < len(toks); i++ {
		if !toks[i].isWord("WITH") {
			continue
		}
		j := i + 1
		if j < len(toks) && (toks[j].isWord("ORDINALITY") || toks[j].isWord("TIME")) {
			continue
		}
		if j < len(toks) && toks[j].isWord("RECURSIVE") {
			j++
		}
		for {
			body, ok := parseCTEHeader(toks, j)
			if !ok {
				break
			}
			end := matchingSQLParen(toks, body)
			if end < 0 {
				break
			}
			if names == nil {
				names = make(map[int]bool)
			}
			names[j] = true
			if end+1 < len(toks) && toks[end+1].isPunct(',') {
				j = end + 2
				continue
			}
			break
		}
	}
	return names
}

// parseCTEHeader parses one CTE header starting at its name and returns the
// index of the '(' that opens its body.
func parseCTEHeader(toks []sqlToken, j int) (int, bool) {
	n := len(toks)
	if j >= n || (toks[j].kind != sqlTokIdent && toks[j].kind != sqlTokQuotedIdent) {
		return 0, false
	}
	k := j + 1
	if k < n && toks[k].isPunct('(') {
		end, ok := parseSQLNameList(toks, k, false)
		if !ok {
			return 0, false
		}
		k = end + 1
	}
	if k+2 < n && toks[k].isWord("USING") && toks[k+1].isWord("KEY") && toks[k+2].isPunct('(') {
		end, ok := parseSQLNameList(toks, k+2, true)
		if !ok {
			return 0, false
		}
		k = end + 1
	}
	if k >= n || !toks[k].isWord("AS") {
		return 0, false
	}
	k++
	if k < n && toks[k].isWord("NOT") {
		k++
		if k >= n || !toks[k].isWord("MATERIALIZED") {
			return 0, false
		}
		k++
	} else if k < n && toks[k].isWord("MATERIALIZED") {
		k++
	}
	if k >= n || !toks[k].isPunct('(') {
		return 0, false
	}
	return k, true
}

// parseSQLNameList parses "(name, name, ...)" starting at the '(' and returns
// the index of the closing ')'. Names are bare or quoted identifiers; with
// qualified, a name may be dotted (a.b). A trailing comma is accepted, as the
// grammar does for CTE column lists.
func parseSQLNameList(toks []sqlToken, open int, qualified bool) (int, bool) {
	n := len(toks)
	k := open + 1
	for {
		if k >= n || (toks[k].kind != sqlTokIdent && toks[k].kind != sqlTokQuotedIdent) {
			return 0, false
		}
		k++
		for qualified && k+1 < n && toks[k].isPunct('.') &&
			(toks[k+1].kind == sqlTokIdent || toks[k+1].kind == sqlTokQuotedIdent) {
			k += 2
		}
		if k >= n {
			return 0, false
		}
		if toks[k].isPunct(')') {
			return k, true
		}
		if !toks[k].isPunct(',') {
			return 0, false
		}
		k++
		if k < n && toks[k].isPunct(')') {
			return k, true
		}
	}
}

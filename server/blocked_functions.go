package server

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	pg_query "github.com/pganalyze/pg_query_go/v6"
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

// json_execute_serialized_sql runs a statement from its JSON serialization, so
// a caller can assemble any blocked function name with string functions and
// never spell it in the submitted SQL. It is the same dynamic-SQL escape as
// query() and has to be blocked with it: DuckDB does not gate postgres_scan on
// enable_external_access, so this text check is the only barrier for it.
var globallyBlockedFunctionNames = map[string]struct{}{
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
// read_text, read_postgres_binary, query, json_execute_serialized_sql).
//
// This gate runs for ALL clients — including root, service-credential, and
// passthrough connections — before transpilation or execution. It uses two
// layers so neither PostgreSQL-only nor DuckDB-native syntax can bypass it:
//
//  1. A SQL-aware lexer scan over the raw query text (handles DuckDB-only
//     syntax such as FROM-first queries, SELECT * EXCLUDE, multi-statement
//     batches, schema/catalog qualification, double-quoted identifiers, and
//     comments between function name and '(' while ignoring string literals
//     and comments).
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
	query = normalizeGateWhitespace(query)
	if err := scanBlockedFunctionCalls(query, allowed); err != nil {
		return err
	}
	tree, err := pg_query.Parse(query)
	if err == nil && tree != nil {
		for _, raw := range tree.Stmts {
			if raw == nil || raw.Stmt == nil {
				continue
			}
			if err := walkBlockedFunctionAST(raw.Stmt.ProtoReflect(), allowed); err != nil {
				return err
			}
		}
	}
	return nil
}

// isFederatedQueryCallText reports whether the call whose '(' is at parenIdx is
// postgres_query('<allowed catalog>', ...). The first argument must be a plain
// single-quoted literal followed by a comma: no E-string, no concatenation,
// no expression, so the catalog name cannot be assembled at run time.
func isFederatedQueryCallText(name, sql string, parenIdx int, allowed map[string]struct{}) bool {
	if len(allowed) == 0 || name != federatedQueryFunction {
		return false
	}
	pos := skipSQLSpaceAndComments(sql, parenIdx+1)
	if pos >= len(sql) || sql[pos] != '\'' {
		return false
	}
	end := skipSingleQuotedLiteral(sql, pos, false)
	if end <= pos+1 || end > len(sql) || sql[end-1] != '\'' {
		return false
	}
	literal := strings.ReplaceAll(sql[pos+1:end-1], "''", "'")
	if _, ok := allowed[strings.ToLower(literal)]; !ok {
		return false
	}
	next := skipSQLSpaceAndComments(sql, end)
	return next < len(sql) && sql[next] == ','
}

// isFederatedQueryCallAST is the parsed-tree form of isFederatedQueryCallText.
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

// scanBlockedFunctionCalls tokenizes SQL (PostgreSQL + DuckDB dialect) and
// rejects any identifier matching isGloballyBlockedFunction when followed by
// '(' (ignoring intervening whitespace and comments).
func scanBlockedFunctionCalls(sql string, allowed map[string]struct{}) error {
	i := 0
	n := len(sql)
	// prevWord holds the previous non-dot significant token (uppercased) to
	// avoid false positives on table/CTE declarations that share a blocked
	// name (e.g. CREATE TABLE public.query (id INT) or
	// INSERT INTO postgres_events (id) VALUES (1)).
	prevWord := ""
	prevBeforeDot := ""
	lastWasDot := false

	for i < n {
		c := sql[i]

		// Whitespace
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' {
			i++
			continue
		}

		// Line comment: -- ... \n
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' && sql[i] != '\r' {
				i++
			}
			continue
		}

		// Block comment: /* ... */ (supports nesting)
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i = skipNestedBlockComment(sql, i)
			continue
		}

		// Single-quoted string literal (including E'...' backslash escapes)
		if c == '\'' {
			i = skipSingleQuotedLiteral(sql, i, false)
			prevWord = ""
			prevBeforeDot = ""
			lastWasDot = false
			continue
		}
		if (c == 'E' || c == 'e') && i+1 < n && sql[i+1] == '\'' {
			i = skipSingleQuotedLiteral(sql, i+1, true)
			prevWord = ""
			prevBeforeDot = ""
			lastWasDot = false
			continue
		}

		// Dollar-quoted string literal: $$...$$ or $tag$...$tag$
		if c == '$' {
			if tag, ok := parseSQLDollarTag(sql, i); ok {
				i += len(tag)
				if end := strings.Index(sql[i:], tag); end >= 0 {
					i += end + len(tag)
				} else {
					i = n
				}
				prevWord = ""
				prevBeforeDot = ""
				lastWasDot = false
				continue
			}
			i++
			continue
		}

		// Double-quoted identifier: "..." (with "" escapes)
		if c == '"' {
			ident, next := readDoubleQuotedIdent(sql, i)
			i = next
			lower := strings.ToLower(ident)
			if isGloballyBlockedFunction(lower) {
				parenIdx := skipSQLSpaceAndComments(sql, i)
				if parenIdx < n && sql[parenIdx] == '(' {
					contextWord := prevWord
					if lastWasDot {
						contextWord = prevBeforeDot
					}
					if !isRelationDeclarationContext(sql, contextWord, parenIdx) &&
						!isFederatedQueryCallText(lower, sql, parenIdx, allowed) {
						return &BlockedFunctionError{Function: lower}
					}
				}
			}
			if !lastWasDot {
				prevBeforeDot = prevWord
			}
			prevWord = strings.ToUpper(ident)
			lastWasDot = false
			continue
		}

		// Bare identifier or keyword
		if isSQLIdentStart(c) {
			start := i
			i++
			for i < n && isSQLIdentPart(sql[i]) {
				i++
			}
			word := sql[start:i]
			lower := strings.ToLower(word)
			if isGloballyBlockedFunction(lower) {
				parenIdx := skipSQLSpaceAndComments(sql, i)
				if parenIdx < n && sql[parenIdx] == '(' {
					contextWord := prevWord
					if lastWasDot {
						contextWord = prevBeforeDot
					}
					if !isRelationDeclarationContext(sql, contextWord, parenIdx) &&
						!isFederatedQueryCallText(lower, sql, parenIdx, allowed) {
						return &BlockedFunctionError{Function: lower}
					}
				}
			}
			if !lastWasDot {
				prevBeforeDot = prevWord
			}
			prevWord = strings.ToUpper(word)
			lastWasDot = false
			continue
		}

		if c == '.' {
			lastWasDot = true
			i++
			continue
		}

		// Any other punctuation / operator / digit
		if c == ',' {
			prevWord = ","
			prevBeforeDot = ","
		} else {
			prevWord = ""
			prevBeforeDot = ""
		}
		lastWasDot = false
		i++
	}

	return nil
}

// isRelationDeclarationContext distinguishes relations and CTEs whose name
// collides with a blocked function (CREATE TABLE postgres_events (id INT),
// INSERT INTO query (id) VALUES (1), WITH query (a) AS (...)) from calls to
// that function. It applies to every blocked name: the postgres_ prefix in
// particular matches ordinary tables imported from Postgres sources.
//
// Each keyword here is one the grammar follows with a relation name, never
// with a function call, so a real call cannot hide behind it. COPY is
// deliberately absent: conn_copy.go rewrites `COPY <x> TO STDOUT` into
// `SELECT * FROM <x>`, which would turn an exempt name back into a call.
func isRelationDeclarationContext(sql, prevWord string, parenIdx int) bool {
	switch prevWord {
	case "TABLE", "VIEW", "INTO", "EXISTS", "INDEX", "WITH", "RECURSIVE", "MATERIALIZED":
		return true
	case ",":
		// CTE list item with explicit column list:
		// WITH a AS (SELECT 1), query (col1) AS [NOT] [MATERIALIZED] (SELECT 2) ...
		// Require '(' after AS [NOT] [MATERIALIZED] so a comma-join alias like
		// `FROM t, query('SELECT 1') AS q` is never mistaken for a CTE header.
		afterParen := skipSQLBalancedParens(sql, parenIdx+1)
		pos := skipSQLSpaceAndComments(sql, afterParen)
		kw, next := peekSQLWord(sql, pos)
		if !strings.EqualFold(kw, "AS") {
			return false
		}
		pos = skipSQLSpaceAndComments(sql, next)
		kw, next = peekSQLWord(sql, pos)
		if strings.EqualFold(kw, "NOT") {
			pos = skipSQLSpaceAndComments(sql, next)
			kw, next = peekSQLWord(sql, pos)
		}
		if strings.EqualFold(kw, "MATERIALIZED") {
			pos = skipSQLSpaceAndComments(sql, next)
		}
		return pos < len(sql) && sql[pos] == '('
	}
	return false
}

func peekSQLWord(sql string, pos int) (string, int) {
	if pos >= len(sql) || !isSQLIdentStart(sql[pos]) {
		return "", pos
	}
	end := pos + 1
	for end < len(sql) && isSQLIdentPart(sql[end]) {
		end++
	}
	return sql[pos:end], end
}

func skipNestedBlockComment(s string, i int) int {
	depth := 1
	i += 2
	for i < len(s) && depth > 0 {
		if i+1 < len(s) && s[i] == '/' && s[i+1] == '*' {
			depth++
			i += 2
		} else if i+1 < len(s) && s[i] == '*' && s[i+1] == '/' {
			depth--
			i += 2
		} else {
			i++
		}
	}
	return i
}

func skipSingleQuotedLiteral(s string, i int, backslashEscape bool) int {
	i++ // skip opening '\''
	for i < len(s) {
		if backslashEscape && s[i] == '\\' {
			i += 2
			continue
		}
		if s[i] == '\'' {
			i++
			if i < len(s) && s[i] == '\'' {
				i++
				continue
			}
			return i
		}
		i++
	}
	return i
}

func readDoubleQuotedIdent(s string, i int) (string, int) {
	i++ // skip opening '"'
	var sb strings.Builder
	for i < len(s) {
		if s[i] == '"' {
			i++
			if i < len(s) && s[i] == '"' {
				sb.WriteByte('"')
				i++
				continue
			}
			return sb.String(), i
		}
		sb.WriteByte(s[i])
		i++
	}
	return sb.String(), i
}

func parseSQLDollarTag(s string, i int) (string, bool) {
	if i >= len(s) || s[i] != '$' {
		return "", false
	}
	j := i + 1
	if j < len(s) && s[j] == '$' {
		return "$$", true
	}
	if j >= len(s) || !isSQLIdentStart(s[j]) {
		return "", false
	}
	j++
	for j < len(s) {
		if s[j] == '$' {
			return s[i : j+1], true
		}
		if isSQLIdentPart(s[j]) {
			j++
			continue
		}
		return "", false
	}
	return "", false
}

func skipSQLSpaceAndComments(s string, i int) int {
	n := len(s)
	for i < n {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' {
			i++
		} else if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
		} else if c == '/' && i+1 < n && s[i+1] == '*' {
			i = skipNestedBlockComment(s, i)
		} else {
			break
		}
	}
	return i
}

func skipSQLBalancedParens(s string, i int) int {
	depth := 1
	n := len(s)
	for i < n && depth > 0 {
		switch s[i] {
		case '(':
			depth++
			i++
		case ')':
			depth--
			i++
		case '\'':
			i = skipSingleQuotedLiteral(s, i, false)
		case '"':
			_, i = readDoubleQuotedIdent(s, i)
		case '-':
			if i+1 < n && s[i+1] == '-' {
				i += 2
				for i < n && s[i] != '\n' && s[i] != '\r' {
					i++
				}
			} else {
				i++
			}
		case '/':
			if i+1 < n && s[i+1] == '*' {
				i = skipNestedBlockComment(s, i)
			} else {
				i++
			}
		default:
			i++
		}
	}
	return i
}

func isSQLIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}

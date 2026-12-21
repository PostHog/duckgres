package server

import (
	"strings"
)

// This file holds the SQL tokenizer shared by the blocked-function gate, the
// client statement policy (gate_policy.go) and COPY parsing (conn_copy.go).
//
// It follows DuckDB 1.5.5's lexer (third_party/libpg_query/scan.l) closely
// enough that every token boundary the engine sees is a token boundary here:
// where a string, quoted identifier, dollar-quoted string or comment starts
// and ends, and where an identifier starts and ends. Token values are only
// decoded where a caller needs them (identifiers and standard strings).
//
// Anything the engine would reject as unterminated is reported as an error
// instead of being read to the end of the input, so a caller can fail closed.

type sqlTokenKind uint8

const (
	// sqlTokIdent is a bare identifier or keyword; value is the text as written.
	sqlTokIdent sqlTokenKind = iota + 1
	// sqlTokQuotedIdent is a "double quoted" identifier; value is unescaped.
	sqlTokQuotedIdent
	// sqlTokUnicodeIdent is a U&"..." identifier; value is the undecoded body.
	sqlTokUnicodeIdent
	// sqlTokString is a standard-conforming '...' string; value is unescaped.
	sqlTokString
	// sqlTokEscapeString is an E'...' string; value is not decoded.
	sqlTokEscapeString
	// sqlTokDollarString is a $tag$...$tag$ string; value is not decoded.
	sqlTokDollarString
	// sqlTokNumber is a numeric literal.
	sqlTokNumber
	// sqlTokParam is a positional parameter ($1 or ?1).
	sqlTokParam
	// sqlTokPunct is any other single byte (operators, parentheses, ...).
	sqlTokPunct
)

type sqlToken struct {
	kind       sqlTokenKind
	start, end int
	value      string
	// continued is set on a string literal the lexer joined with a following
	// literal across a newline ('a'\n'b' is one literal 'ab').
	continued bool
}

func (t sqlToken) isPunct(c byte) bool {
	return t.kind == sqlTokPunct && len(t.value) == 1 && t.value[0] == c
}

// isWord reports whether t is the bare keyword w (case-insensitive). A quoted
// identifier is never a keyword.
func (t sqlToken) isWord(w string) bool {
	return t.kind == sqlTokIdent && strings.EqualFold(t.value, w)
}

// isIdentLike reports whether t names something: a bare, quoted or
// Unicode-escaped identifier.
func (t sqlToken) isIdentLike() bool {
	return t.kind == sqlTokIdent || t.kind == sqlTokQuotedIdent || t.kind == sqlTokUnicodeIdent
}

// isPlainString reports whether t is a single standard-conforming literal:
// no E/B/X/N/U& prefix, no dollar quoting, no continuation.
func (t sqlToken) isPlainString() bool {
	return t.kind == sqlTokString && !t.continued
}

// sqlLexError reports input the engine's lexer would reject as unterminated.
type sqlLexError struct {
	what string
}

func (e *sqlLexError) Error() string {
	return "permission denied: unterminated " + e.what
}

func isSQLSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
}

func isSQLDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// isSQLIdentStart and isSQLIdentPart follow DuckDB's ident_start and
// ident_cont: every byte >= 0x80 is an identifier character, so a multi-byte
// UTF-8 letter (or any other non-ASCII byte the engine did not turn into a
// space first) continues an identifier.
func isSQLIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func isSQLIdentPart(c byte) bool {
	return isSQLIdentStart(c) || isSQLDigit(c) || c == '$'
}

// isSQLDollarTagPart is DuckDB's dolq_cont: like an identifier but without '$'.
func isSQLDollarTagPart(c byte) bool {
	return isSQLIdentStart(c) || isSQLDigit(c)
}

// tokenizeSQL splits s into tokens, dropping whitespace and comments.
func tokenizeSQL(s string) ([]sqlToken, error) {
	toks := make([]sqlToken, 0, len(s)/4+1)
	n := len(s)
	i := 0
	for i < n {
		c := s[i]
		switch {
		case isSQLSpace(c):
			i++

		case c == '-' && i+1 < n && s[i+1] == '-':
			i = skipSQLLineComment(s, i)

		case c == '/' && i+1 < n && s[i+1] == '*':
			end, ok := skipNestedBlockComment(s, i)
			if !ok {
				return nil, &sqlLexError{what: "block comment"}
			}
			i = end

		case c == '\'':
			tok, err := scanSQLQuotedString(s, i, i, false)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.end

		case (c == 'e' || c == 'E') && i+1 < n && s[i+1] == '\'':
			tok, err := scanSQLQuotedString(s, i, i+1, true)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.end

		case (c == 'u' || c == 'U') && i+2 < n && s[i+1] == '&' && s[i+2] == '"':
			body, end, ok := scanSQLQuotedIdent(s, i+2)
			if !ok {
				return nil, &sqlLexError{what: "quoted identifier"}
			}
			toks = append(toks, sqlToken{kind: sqlTokUnicodeIdent, start: i, end: end, value: body})
			i = end

		case c == '"':
			body, end, ok := scanSQLQuotedIdent(s, i)
			if !ok {
				return nil, &sqlLexError{what: "quoted identifier"}
			}
			toks = append(toks, sqlToken{kind: sqlTokQuotedIdent, start: i, end: end, value: body})
			i = end

		case c == '$':
			if i+1 < n && isSQLDigit(s[i+1]) {
				end := scanSQLInteger(s, i+1)
				toks = append(toks, sqlToken{kind: sqlTokParam, start: i, end: end, value: s[i:end]})
				i = end
				continue
			}
			if tag, ok := parseSQLDollarTag(s, i); ok {
				closeAt := strings.Index(s[i+len(tag):], tag)
				if closeAt < 0 {
					return nil, &sqlLexError{what: "dollar-quoted string"}
				}
				end := i + len(tag) + closeAt + len(tag)
				toks = append(toks, sqlToken{kind: sqlTokDollarString, start: i, end: end, value: s[i+len(tag) : end-len(tag)]})
				i = end
				continue
			}
			toks = append(toks, sqlToken{kind: sqlTokPunct, start: i, end: i + 1, value: "$"})
			i++

		case c == '?' && i+1 < n && isSQLDigit(s[i+1]):
			end := scanSQLInteger(s, i+1)
			toks = append(toks, sqlToken{kind: sqlTokParam, start: i, end: end, value: s[i:end]})
			i = end

		case isSQLDigit(c) || (c == '.' && i+1 < n && isSQLDigit(s[i+1])):
			end := scanSQLNumber(s, i)
			toks = append(toks, sqlToken{kind: sqlTokNumber, start: i, end: end, value: s[i:end]})
			i = end

		case isSQLIdentStart(c):
			end := i + 1
			for end < n && isSQLIdentPart(s[end]) {
				end++
			}
			toks = append(toks, sqlToken{kind: sqlTokIdent, start: i, end: end, value: s[i:end]})
			i = end

		default:
			toks = append(toks, sqlToken{kind: sqlTokPunct, start: i, end: i + 1, value: s[i : i+1]})
			i++
		}
	}
	return toks, nil
}

// skipSQLLineComment skips a "--" comment. The engine ends it at '\n' or '\r';
// a comment that runs to the end of the input is valid.
func skipSQLLineComment(s string, i int) int {
	i += 2
	for i < len(s) && s[i] != '\n' && s[i] != '\r' {
		i++
	}
	return i
}

// skipNestedBlockComment skips a /* ... */ comment, which nests. It reports
// false when the comment is not closed.
func skipNestedBlockComment(s string, i int) (int, bool) {
	depth := 1
	i += 2
	for i < len(s) {
		if i+1 < len(s) && s[i] == '/' && s[i+1] == '*' {
			depth++
			i += 2
		} else if i+1 < len(s) && s[i] == '*' && s[i+1] == '/' {
			depth--
			i += 2
			if depth == 0 {
				return i, true
			}
		} else {
			i++
		}
	}
	return i, false
}

// scanSQLQuotedString scans a single-quoted literal whose opening quote is at
// quote (start is where the token begins, before any E prefix). In E-strings
// a backslash escapes the next byte. ” is an escaped quote in both forms.
//
// Like the engine, a literal continues across a newline into an immediately
// following literal ('a'\n'b' is 'ab'), still in the same escape mode.
func scanSQLQuotedString(s string, start, quote int, backslash bool) (sqlToken, error) {
	n := len(s)
	var value strings.Builder
	continued := false
	i := quote + 1
	for {
		if i >= n {
			return sqlToken{}, &sqlLexError{what: "quoted string"}
		}
		c := s[i]
		if backslash && c == '\\' {
			if i+1 >= n {
				return sqlToken{}, &sqlLexError{what: "quoted string"}
			}
			i += 2
			continue
		}
		if c != '\'' {
			value.WriteByte(c)
			i++
			continue
		}
		if i+1 < n && s[i+1] == '\'' {
			value.WriteByte('\'')
			i += 2
			continue
		}
		// Closing quote. A literal on a following line continues this one.
		if next, ok := sqlQuoteContinuation(s, i+1); ok {
			continued = true
			i = next
			continue
		}
		kind := sqlTokString
		if backslash {
			kind = sqlTokEscapeString
		}
		return sqlToken{kind: kind, start: start, end: i + 1, value: value.String(), continued: continued}, nil
	}
}

// sqlQuoteContinuation implements the lexer's quotecontinue rule. j is the
// offset just after a closing quote. It reports the offset just after the
// opening quote of a continuation literal, if there is one: horizontal
// whitespace or "--" comments, a newline, then any whitespace or
// newline-terminated comments, then a quote.
func sqlQuoteContinuation(s string, j int) (int, bool) {
	n := len(s)
	k := j
	for k < n {
		if s[k] == ' ' || s[k] == '\t' || s[k] == '\f' {
			k++
			continue
		}
		if s[k] == '-' && k+1 < n && s[k+1] == '-' {
			k = skipSQLLineComment(s, k)
			continue
		}
		break
	}
	if k >= n || (s[k] != '\n' && s[k] != '\r') {
		return 0, false
	}
	k++
	for k < n {
		if isSQLSpace(s[k]) {
			k++
			continue
		}
		if s[k] == '-' && k+1 < n && s[k+1] == '-' {
			m := skipSQLLineComment(s, k)
			if m >= n {
				return 0, false
			}
			k = m + 1
			continue
		}
		break
	}
	if k < n && s[k] == '\'' {
		return k + 1, true
	}
	return 0, false
}

// scanSQLQuotedIdent scans a "..." identifier starting at the quote and
// returns its unescaped body and the offset after the closing quote.
func scanSQLQuotedIdent(s string, i int) (string, int, bool) {
	i++
	var sb strings.Builder
	for i < len(s) {
		if s[i] == '"' {
			if i+1 < len(s) && s[i+1] == '"' {
				sb.WriteByte('"')
				i += 2
				continue
			}
			return sb.String(), i + 1, true
		}
		sb.WriteByte(s[i])
		i++
	}
	return "", i, false
}

// parseSQLDollarTag returns the $tag$ delimiter starting at i, if any. A tag
// starts with an identifier-start byte (any byte >= 0x80 included) and does
// not contain '$'.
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
		if !isSQLDollarTagPart(s[j]) {
			return "", false
		}
		j++
	}
	return "", false
}

// scanSQLInteger scans DuckDB's integer: digits with single underscores
// between them (1_000).
func scanSQLInteger(s string, i int) int {
	n := len(s)
	if i >= n || !isSQLDigit(s[i]) {
		return i
	}
	i++
	for i < n {
		if isSQLDigit(s[i]) {
			i++
			continue
		}
		if s[i] == '_' && i+1 < n && isSQLDigit(s[i+1]) {
			i += 2
			continue
		}
		break
	}
	return i
}

// scanSQLNumber scans a numeric literal the way the engine does, including
// its fallbacks: "1..2" is 1 followed by "..", and "1e" without an exponent
// is 1 followed by an identifier or E-string starting at the e.
func scanSQLNumber(s string, i int) int {
	n := len(s)
	end := scanSQLInteger(s, i)
	if end < n && s[end] == '.' {
		if end+1 < n && s[end+1] == '.' {
			return end
		}
		end = scanSQLInteger(s, end+1)
	}
	if end < n && (s[end] == 'e' || s[end] == 'E') {
		k := end + 1
		if k < n && (s[k] == '+' || s[k] == '-') {
			k++
		}
		if k < n && isSQLDigit(s[k]) {
			end = scanSQLInteger(s, k)
		}
	}
	return end
}

// matchingSQLParen returns the index of the ')' closing the '(' at open, or -1.
func matchingSQLParen(toks []sqlToken, open int) int {
	depth := 0
	for i := open; i < len(toks); i++ {
		switch {
		case toks[i].isPunct('('):
			depth++
		case toks[i].isPunct(')'):
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// splitSQLStatements splits tokens at every ';'. Empty statements are dropped.
func splitSQLStatements(toks []sqlToken) [][]sqlToken {
	var out [][]sqlToken
	start := 0
	for i, t := range toks {
		if t.isPunct(';') {
			if i > start {
				out = append(out, toks[start:i])
			}
			start = i + 1
		}
	}
	if start < len(toks) {
		out = append(out, toks[start:])
	}
	return out
}

// duckdbParserView returns query as DuckDB's parser lexes it. Before parsing,
// DuckDB replaces a fixed set of Unicode spaces with ASCII spaces, skipping
// text it believes is quoted or commented, and repeats until nothing changes
// (Parser::StripUnicodeSpaces in src/parser/parser.cpp). Every other byte
// >= 0x80 is an identifier character to the lexer, so which bytes become
// spaces decides where identifiers end.
//
// This is a direct port, quirks included: the quote tracking knows no
// backslash escapes and no block comments, a dollar tag is matched from the
// opening tag's final '$', and the last two bytes are never examined.
func duckdbParserView(query string) string {
	for {
		next, changed := duckdbStripUnicodeSpacesOnce(query)
		if !changed {
			return query
		}
		query = next
	}
}

func duckdbStripUnicodeSpacesOnce(q string) (string, bool) {
	type span struct{ pos, n int }
	var spaces []span
	n := len(q)
	pos := 0
	var quote byte
	var tag string
	var start int

regular:
	for ; pos+2 < n; pos++ {
		if q[pos] == 0xC2 {
			if q[pos+1] == 0xA0 {
				// U+00A0
				spaces = append(spaces, span{pos, 2})
			}
		}
		if q[pos] == 0xE2 {
			switch q[pos+1] {
			case 0x80:
				if q[pos+2] >= 0x80 && q[pos+2] <= 0x8B {
					// U+2000 to U+200B
					spaces = append(spaces, span{pos, 3})
				} else if q[pos+2] == 0xAF {
					// U+202F
					spaces = append(spaces, span{pos, 3})
				}
			case 0x81:
				if q[pos+2] == 0x9F || q[pos+2] == 0xA0 {
					// U+205F, U+2060
					spaces = append(spaces, span{pos, 3})
				}
			}
		} else if q[pos] == 0xE3 {
			if q[pos+1] == 0x80 && q[pos+2] == 0x80 {
				// U+3000
				spaces = append(spaces, span{pos, 3})
			}
		} else if q[pos] == 0xEF {
			if q[pos+1] == 0xBB && q[pos+2] == 0xBF {
				// U+FEFF
				spaces = append(spaces, span{pos, 3})
			}
		} else if q[pos] == '"' || q[pos] == '\'' {
			quote = q[pos]
			pos++
			goto inQuotes
		} else if q[pos] == '$' && (q[pos+1] == '$' || duckdbDollarTagFirst(q[pos+1])) {
			pos++
			start = pos
			for ; pos+2 < n; pos++ {
				if q[pos] == '$' {
					tag = q[start:pos]
					goto inDollarQuotes
				}
				if !duckdbDollarTagFirst(q[pos]) && !isSQLDigit(q[pos]) {
					goto regular
				}
			}
			goto end
		} else if q[pos] == '-' && q[pos+1] == '-' {
			goto inComment
		}
	}
	goto end

inQuotes:
	for ; pos+1 < n; pos++ {
		if q[pos] == quote {
			if q[pos+1] == quote {
				pos++
				continue
			}
			pos++
			goto regular
		}
	}
	goto end

inDollarQuotes:
	for ; pos+2 < n; pos++ {
		if q[pos] == '$' && n-(pos+1) >= len(tag)+1 && q[pos+len(tag)+1] == '$' && q[pos+1:pos+1+len(tag)] == tag {
			pos += len(tag) + 1
			goto regular
		}
	}
	goto end

inComment:
	for ; pos < n; pos++ {
		if q[pos] == '\n' || q[pos] == '\r' {
			goto regular
		}
	}

end:
	if len(spaces) == 0 {
		return q, false
	}
	var sb strings.Builder
	sb.Grow(n)
	prev := 0
	for _, sp := range spaces {
		sb.WriteString(q[prev:sp.pos])
		sb.WriteByte(' ')
		prev = sp.pos + sp.n
	}
	sb.WriteString(q[prev:])
	return sb.String(), true
}

func duckdbDollarTagFirst(c byte) bool {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' || c >= 0x80
}

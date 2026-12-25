package sqlcore

import (
	"strings"
	"unicode/utf8"
)

// This file holds a SQL lexer that follows DuckDB 1.5.5's lexer
// (third_party/libpg_query/scan.l) closely enough that every token boundary
// the engine sees is a token boundary here: where a string, quoted
// identifier, dollar-quoted string or comment starts and ends, where an
// identifier or number starts and ends, and which spellings the engine reads
// as a prepared-statement parameter. It is shared by parameter counting
// (extended-protocol Parse) and by the Flight executor's argument
// substitution, which re-lexes its own output with the same rules.
//
// Callers that need the engine's view of a statement run
// NormalizeUnicodeSpaces first: DuckDB rewrites a fixed set of Unicode spaces
// to ASCII spaces before lexing, and that decides where identifiers end.
//
// Anything the engine would reject as unterminated is reported as an error
// instead of being read to the end of the input, so callers fail closed.

// TokenKind classifies a lexed SQL token.
type TokenKind uint8

const (
	// TokIdent is a bare identifier or keyword.
	TokIdent TokenKind = iota + 1
	// TokQuotedIdent is a "double quoted" identifier.
	TokQuotedIdent
	// TokUnicodeIdent is a U&"..." identifier.
	TokUnicodeIdent
	// TokString is a standard-conforming '...' string literal.
	TokString
	// TokEscapeString is an E'...' string literal (backslash escapes).
	TokEscapeString
	// TokPrefixedString is a B'...', X'...' or N'...' string literal.
	TokPrefixedString
	// TokUnicodeString is a U&'...' string literal.
	TokUnicodeString
	// TokDollarString is a $tag$...$tag$ string literal.
	TokDollarString
	// TokNumber is a numeric literal.
	TokNumber
	// TokParam is a positional $n parameter (digits, possibly with the
	// underscores the engine's integer rule accepts).
	TokParam
	// TokNamedParam is a named $name parameter.
	TokNamedParam
	// TokQuestionParam is a ? or ?n parameter.
	TokQuestionParam
	// TokPunct is any other single byte (operators, parentheses, ...), or
	// the two-byte "..".
	TokPunct
)

// Token is one lexed token: its kind and its byte span in the lexed input.
// Whitespace and comments produce no tokens.
type Token struct {
	Kind       TokenKind
	Start, End int
	// Continued is set on a string literal the lexer joined with a following
	// literal across a newline ('a'\n'b' is one literal 'ab').
	Continued bool
}

// LexError reports input the engine's lexer would reject.
type LexError struct {
	What string
}

func (e *LexError) Error() string {
	return e.What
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

// LexSQL splits s into tokens, dropping whitespace and comments. It lexes s
// exactly as given; run NormalizeUnicodeSpaces first for the engine's view.
// Input that is not valid UTF-8 or contains a NUL byte is rejected.
func LexSQL(s string) ([]Token, error) {
	return lexSQL(s, -1)
}

// lexSQL can cap the token buffer when a caller knows the expected count.
// One extra slot lets the caller detect an unexpected token without growing
// the buffer, including when it is the last token in the input.
func lexSQL(s string, expectedTokens int) ([]Token, error) {
	if !utf8.ValidString(s) {
		return nil, &LexError{What: "statement is not valid UTF-8"}
	}
	if strings.IndexByte(s, 0) >= 0 {
		return nil, &LexError{What: "statement contains a NUL byte"}
	}
	capacity := len(s)/4 + 1
	if expectedTokens >= 0 {
		capacity = expectedTokens + 1
	}
	toks := make([]Token, 0, capacity)
	n := len(s)
	i := 0
	for i < n {
		if expectedTokens >= 0 && len(toks) > expectedTokens {
			return nil, &LexError{What: "unexpected extra SQL token"}
		}
		c := s[i]
		switch {
		case isSQLSpace(c):
			i++

		case c == '-' && i+1 < n && s[i+1] == '-':
			i = skipSQLLineComment(s, i)

		case c == '/' && i+1 < n && s[i+1] == '*':
			end, ok := skipNestedBlockComment(s, i)
			if !ok {
				return nil, &LexError{What: "unterminated block comment"}
			}
			i = end

		case c == '\'':
			tok, err := scanSQLQuotedString(s, i, i, false, TokString)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.End

		case (c == 'e' || c == 'E') && i+1 < n && s[i+1] == '\'':
			tok, err := scanSQLQuotedString(s, i, i+1, true, TokEscapeString)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.End

		case (c == 'b' || c == 'B' || c == 'x' || c == 'X' || c == 'n' || c == 'N') && i+1 < n && s[i+1] == '\'':
			tok, err := scanSQLQuotedString(s, i, i+1, false, TokPrefixedString)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.End

		case (c == 'u' || c == 'U') && i+2 < n && s[i+1] == '&' && s[i+2] == '\'':
			tok, err := scanSQLQuotedString(s, i, i+2, false, TokUnicodeString)
			if err != nil {
				return nil, err
			}
			toks = append(toks, tok)
			i = tok.End

		case (c == 'u' || c == 'U') && i+2 < n && s[i+1] == '&' && s[i+2] == '"':
			end, ok := scanSQLQuotedIdent(s, i+2)
			if !ok {
				return nil, &LexError{What: "unterminated quoted identifier"}
			}
			toks = append(toks, Token{Kind: TokUnicodeIdent, Start: i, End: end})
			i = end

		case c == '"':
			end, ok := scanSQLQuotedIdent(s, i)
			if !ok {
				return nil, &LexError{What: "unterminated quoted identifier"}
			}
			toks = append(toks, Token{Kind: TokQuotedIdent, Start: i, End: end})
			i = end

		case c == '$':
			if i+1 < n && isSQLDigit(s[i+1]) {
				end := scanSQLInteger(s, i+1)
				toks = append(toks, Token{Kind: TokParam, Start: i, End: end})
				i = end
				continue
			}
			if tag, ok := parseSQLDollarTag(s, i); ok {
				closeAt := strings.Index(s[i+len(tag):], tag)
				if closeAt < 0 {
					return nil, &LexError{What: "unterminated dollar-quoted string"}
				}
				end := i + len(tag) + closeAt + len(tag)
				toks = append(toks, Token{Kind: TokDollarString, Start: i, End: end})
				i = end
				continue
			}
			if i+1 < n && isSQLIdentStart(s[i+1]) {
				end := i + 2
				for end < n && isSQLDollarTagPart(s[end]) {
					end++
				}
				toks = append(toks, Token{Kind: TokNamedParam, Start: i, End: end})
				i = end
				continue
			}
			toks = append(toks, Token{Kind: TokPunct, Start: i, End: i + 1})
			i++

		case c == '?':
			end := i + 1
			if end < n && isSQLDigit(s[end]) {
				end = scanSQLInteger(s, end)
			}
			toks = append(toks, Token{Kind: TokQuestionParam, Start: i, End: end})
			i = end

		case c == '.' && i+1 < n && s[i+1] == '.':
			// The engine's dot_dot token: "..2" is ".." then 2, not "." then .2.
			toks = append(toks, Token{Kind: TokPunct, Start: i, End: i + 2})
			i += 2

		case isSQLDigit(c) || (c == '.' && i+1 < n && isSQLDigit(s[i+1])):
			end := scanSQLNumber(s, i)
			toks = append(toks, Token{Kind: TokNumber, Start: i, End: end})
			i = end

		case isSQLIdentStart(c):
			end := i + 1
			for end < n && isSQLIdentPart(s[end]) {
				end++
			}
			toks = append(toks, Token{Kind: TokIdent, Start: i, End: end})
			i = end

		default:
			toks = append(toks, Token{Kind: TokPunct, Start: i, End: i + 1})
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
// quote (start is where the token begins, before any prefix). With backslash
// set (E-strings) a backslash escapes the next byte. ” is an escaped quote in
// every form.
//
// Like the engine, a literal continues across a newline into an immediately
// following literal ('a'\n'b' is 'ab'), still in the same escape mode.
func scanSQLQuotedString(s string, start, quote int, backslash bool, kind TokenKind) (Token, error) {
	n := len(s)
	continued := false
	i := quote + 1
	for {
		if i >= n {
			return Token{}, &LexError{What: "unterminated quoted string"}
		}
		c := s[i]
		if backslash && c == '\\' {
			if i+1 >= n {
				return Token{}, &LexError{What: "unterminated quoted string"}
			}
			i += 2
			continue
		}
		if c != '\'' {
			i++
			continue
		}
		if i+1 < n && s[i+1] == '\'' {
			i += 2
			continue
		}
		// Closing quote. A literal on a following line continues this one.
		if next, ok := sqlQuoteContinuation(s, i+1); ok {
			continued = true
			i = next
			continue
		}
		return Token{Kind: kind, Start: start, End: i + 1, Continued: continued}, nil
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
// returns the offset after the closing quote.
func scanSQLQuotedIdent(s string, i int) (int, bool) {
	i++
	for i < len(s) {
		if s[i] == '"' {
			if i+1 < len(s) && s[i+1] == '"' {
				i += 2
				continue
			}
			return i + 1, true
		}
		i++
	}
	return i, false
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
// is 1 followed by an identifier or E-string starting at the e. The engine
// has no 0x/0b/0o literals: "0x1F" is 0 followed by the identifier x1F.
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

// NormalizeUnicodeSpaces returns query as DuckDB's parser lexes it. Before
// parsing, DuckDB replaces a fixed set of Unicode spaces with ASCII spaces,
// skipping text it believes is quoted or commented, and repeats until nothing
// changes (Parser::StripUnicodeSpaces in src/parser/parser.cpp). Every other
// byte >= 0x80 is an identifier character to the lexer, so which bytes become
// spaces decides where identifiers end.
//
// This is a direct port, quirks included: the quote tracking knows no
// backslash escapes and no block comments, a dollar tag is matched from the
// opening tag's final '$', and the last two bytes are never examined.
func NormalizeUnicodeSpaces(query string) string {
	for {
		next, changed := duckdbStripUnicodeSpacesOnce(query, false)
		if !changed {
			return query
		}
		query = next
	}
}

func duckdbStripUnicodeSpacesOnce(q string, detectOnly bool) (string, bool) {
	type span struct{ pos, n int }
	var spaces []span
	n := len(q)
	pos := 0
	var quote byte
	var tag string
	var start int

regular:
	for ; pos+2 < n; pos++ {
		width := 0
		if q[pos] == 0xC2 {
			if q[pos+1] == 0xA0 {
				// U+00A0
				width = 2
			}
		}
		if q[pos] == 0xE2 {
			switch q[pos+1] {
			case 0x80:
				if q[pos+2] >= 0x80 && q[pos+2] <= 0x8B {
					// U+2000 to U+200B
					width = 3
				} else if q[pos+2] == 0xAF {
					// U+202F
					width = 3
				}
			case 0x81:
				if q[pos+2] == 0x9F || q[pos+2] == 0xA0 {
					// U+205F, U+2060
					width = 3
				}
			}
		} else if q[pos] == 0xE3 {
			if q[pos+1] == 0x80 && q[pos+2] == 0x80 {
				// U+3000
				width = 3
			}
		} else if q[pos] == 0xEF {
			if q[pos+1] == 0xBB && q[pos+2] == 0xBF {
				// U+FEFF
				width = 3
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
		if width > 0 {
			if detectOnly {
				return q, true
			}
			spaces = append(spaces, span{pos, width})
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

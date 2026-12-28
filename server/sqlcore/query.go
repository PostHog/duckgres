package sqlcore

import "strings"

// IsEmptyQuery checks if a query contains only semicolons, whitespace, and/or
// SQL comments. PostgreSQL returns EmptyQueryResponse for queries like ";",
// "-- ping", "/* */", etc.
func IsEmptyQuery(query string) bool {
	stripped := StripLeadingComments(query)
	for _, r := range stripped {
		if r != ';' && r != ' ' && r != '\t' && r != '\n' && r != '\r' {
			return false
		}
	}
	return true
}

// StripLeadingComments removes the whitespace and comments before the first
// token of a query, and trailing whitespace. It is the only leading-comment
// stripper: a stripper that disagrees with the parsers about where a comment
// ends reads a keyword the parsers never see, and every routing decision made
// on that keyword is then made on the wrong statement.
//
// Comments end where DuckDB's and PostgreSQL's lexers end them: "--" at '\n' or
// '\r', and block comments nest. An unterminated block comment is not removed:
// the result starts with its "/*", so no caller can read a keyword out of it
// and the query does not count as empty.
func StripLeadingComments(query string) string {
	start, _ := SkipSpaceAndComments(query, 0)
	return strings.TrimRight(query[start:], " \t\n\r\f")
}

// SkipSpaceAndComments returns the offset of the first token at or after i,
// skipping whitespace and comments. ok is false when an unterminated block
// comment is in the way; next is then the offset of its "/*".
//
// Whitespace is what an engine can read as whitespace before a statement: the
// lexer's ASCII set, the vertical tab (PostgreSQL's lexer skips it, DuckDB
// skips it only at the very start of a statement) and the Unicode spaces DuckDB
// turns into spaces before it lexes (NormalizeUnicodeSpaces). Where the engines
// differ this errs toward skipping: a keyword read out of a statement the
// engine rejects costs nothing, one missed in a statement it runs does.
func SkipSpaceAndComments(s string, i int) (next int, ok bool) {
	for i < len(s) {
		if isSQLSpace(s[i]) || s[i] == '\v' {
			i++
			continue
		}
		if n := unicodeSpaceLen(s[i:]); n > 0 {
			i += n
			continue
		}
		end, found, closed := SkipComment(s, i)
		if !found {
			return i, true
		}
		if !closed {
			return i, false
		}
		i = end
	}
	return i, true
}

// SkipComment returns the offset just past the comment that starts at s[i].
// found is false when no comment starts there. closed is false for a block
// comment that never ends; end is then len(s). The '\n' or '\r' that ends a
// "--" comment is not part of it.
func SkipComment(s string, i int) (end int, found, closed bool) {
	if i+1 >= len(s) {
		return i, false, false
	}
	switch {
	case s[i] == '-' && s[i+1] == '-':
		return skipSQLLineComment(s, i), true, true
	case s[i] == '/' && s[i+1] == '*':
		end, closed = skipNestedBlockComment(s, i)
		return end, true, closed
	}
	return i, false, false
}

// unicodeSpaceLen returns the byte length of the Unicode space s starts with,
// if it is one DuckDB replaces with an ASCII space (the set in
// duckdbStripUnicodeSpacesOnce), or 0.
func unicodeSpaceLen(s string) int {
	if s == "" || s[0] < 0x80 {
		return 0
	}
	if strings.HasPrefix(s, "\u00a0") {
		return 2
	}
	if len(s) < 3 {
		return 0
	}
	switch {
	case s[0] == 0xE2 && s[1] == 0x80 && (s[2] >= 0x80 && s[2] <= 0x8B || s[2] == 0xAF), // U+2000-U+200B, U+202F
		s[0] == 0xE2 && s[1] == 0x81 && (s[2] == 0x9F || s[2] == 0xA0), // U+205F, U+2060
		s[0] == 0xE3 && s[1] == 0x80 && s[2] == 0x80,                   // U+3000
		s[0] == 0xEF && s[1] == 0xBB && s[2] == 0xBF:                   // U+FEFF
		return 3
	}
	return 0
}

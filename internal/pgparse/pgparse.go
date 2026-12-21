// Package pgparse is the only entry point to the PostgreSQL parser
// (pg_query_go / libpg_query). Every parse, deparse and split in duckgres goes
// through it (enforced by parser_hygiene_test.go at the repository root), so
// the parser options and the safety checks live in one place:
//
//   - The parser's native complexity limits (stack depth, protobuf nesting,
//     grammar stack) surface as ErrQueryTooComplex (SQLSTATE 54001).
//   - Deparse validates the tree before handing it to C: bounded depth and
//     size, no cycles, and no empty value where the deparser needs one
//     (ErrInvalidDeparse, SQLSTATE 42601).
//
// Both errors are terminal (IsTerminal): callers must report them and must
// not fall back to running the statement another way.
package pgparse

import (
	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// parserOptions selects the standard top-level SQL grammar with the default
// string-literal settings.
const parserOptions = pg_query.ParseDefault

// Parse parses sql into a tree. A statement beyond the parser's complexity
// limits returns ErrQueryTooComplex; other errors (syntax errors) are returned
// unchanged.
func Parse(sql string) (*pg_query.ParseResult, error) {
	tree, err := pg_query.Parse(sql, parserOptions)
	if err != nil {
		return nil, classifyParseError(err)
	}
	return tree, nil
}

// ParseToJSON parses sql into the parser's JSON representation, with the
// same error contract as Parse.
func ParseToJSON(sql string) (string, error) {
	out, err := pg_query.ParseToJSON(sql, parserOptions)
	if err != nil {
		return "", classifyParseError(err)
	}
	return out, nil
}

// Deparse turns tree back into SQL after validating it (see
// validateForDeparse). It returns ErrQueryTooComplex or ErrInvalidDeparse for
// trees it refuses, and the deparser's own error otherwise.
func Deparse(tree *pg_query.ParseResult) (string, error) {
	if err := validateForDeparse(tree); err != nil {
		return "", err
	}
	out, err := pg_query.Deparse(tree)
	if err != nil {
		return "", classifyDeparseError(err)
	}
	return out, nil
}

// SplitWithScanner splits sql into statements with the PostgreSQL lexer, so
// a semicolon inside a literal or comment does not split.
func SplitWithScanner(sql string, trimSpace bool) ([]string, error) {
	return pg_query.SplitWithScanner(sql, trimSpace)
}

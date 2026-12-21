package pgparse

import (
	"errors"
	"strings"

	"github.com/pganalyze/pg_query_go/v18/parser"
)

// Error is a statement rejection from this package. It carries the SQLSTATE
// the client should see (the SQLState method matches the interface the
// connection layer already reads) and it is terminal: callers report it as-is
// and must not retry the statement another way (native DuckDB, a rewritten
// form, a placeholder value).
//
// Messages are fixed strings that never contain statement text, so they are
// safe to log and to carry across the Flight boundary, where the control plane
// restores the error from its message (RejectionFromMessage).
type Error struct {
	code  string
	msg   string
	kind  *Error // sentinel this error is an instance of; nil for the sentinels
	cause error  // native error, if any; kept for errors.As/debugging only
}

func (e *Error) Error() string    { return e.msg }
func (e *Error) SQLState() string { return e.code }
func (e *Error) Unwrap() error    { return e.cause }

// Is makes every instance match its sentinel under errors.Is.
func (e *Error) Is(target error) bool { return e.kind != nil && target == e.kind }

var (
	// ErrQueryTooComplex: the statement nests deeper than the parser, the
	// protobuf transport or the deparser can process (SQLSTATE 54001,
	// statement_too_complex, as PostgreSQL reports its own stack limit).
	ErrQueryTooComplex = &Error{code: "54001", msg: "statement is too complex: it is nested too deeply"}

	// ErrInvalidDeparse: the tree cannot be turned back into SQL safely, e.g.
	// an empty value where the statement needs one (SQLSTATE 42601,
	// syntax_error).
	ErrInvalidDeparse = &Error{code: "42601", msg: "invalid statement: it cannot be processed"}
)

func tooComplex(cause error) error {
	return &Error{code: ErrQueryTooComplex.code, msg: ErrQueryTooComplex.msg, kind: ErrQueryTooComplex, cause: cause}
}

func invalidDeparse(detail string) error {
	return &Error{code: ErrInvalidDeparse.code, msg: "invalid statement: " + detail, kind: ErrInvalidDeparse}
}

// IsTerminal reports whether err is a rejection from this package.
func IsTerminal(err error) bool {
	return errors.Is(err, ErrQueryTooComplex) || errors.Is(err, ErrInvalidDeparse)
}

// SQLState returns the SQLSTATE of a rejection from this package.
func SQLState(err error) (string, bool) {
	var e *Error
	if errors.As(err, &e) {
		return e.code, true
	}
	return "", false
}

// RejectionFromMessage restores a rejection from its exact message, for
// errors that crossed a transport as text. It returns nil for anything else.
func RejectionFromMessage(msg string) error {
	if msg == ErrQueryTooComplex.msg {
		return tooComplex(nil)
	}
	for _, detail := range invalidDeparseDetails {
		if msg == "invalid statement: "+detail {
			return invalidDeparse(detail)
		}
	}
	return nil
}

// Native messages for the parser's complexity limits. They are matched
// exactly against the structured error, never as substrings: a syntax error's
// message quotes the input, so it can contain any text.
const (
	// check_stack_depth(), raised by the recursive tree walkers in parsing,
	// serialization, reading and deparsing.
	nativeStackDepthMessage = "stack depth limit exceeded"
	// The protobuf encoder's nesting limit while serializing a parse result.
	nativeSerializeDepthMessage = "parse tree is nested too deeply to serialize to protobuf"
	// The protobuf decoder refused the tree handed to the deparser; for a tree
	// serialized by proto.Marshal this means its nesting or stack limit.
	nativeDecodeMessage = "could not parse protobuf"
	// Bison's parser stack reached its maximum depth (deeply nested parentheses/subqueries).
	// It is reported through scanner_yyerror as "<msg> at or near ..." or
	// "<msg> at end of input".
	nativeGrammarStackFunc   = "scanner_yyerror"
	nativeGrammarStackPrefix = "memory exhausted at "
	// protobuf-go's recursion limit while decoding the parse result in Go.
	goDecodeDepthText = "exceeded maximum recursion depth"
)

// classifyParseError maps the parser's complexity limits to ErrQueryTooComplex
// and returns every other error (ordinary syntax errors) unchanged.
func classifyParseError(err error) error {
	var pe *parser.Error
	if errors.As(err, &pe) {
		switch {
		case pe.Message == nativeStackDepthMessage,
			pe.Message == nativeSerializeDepthMessage,
			pe.Funcname == nativeGrammarStackFunc && strings.HasPrefix(pe.Message, nativeGrammarStackPrefix):
			return tooComplex(err)
		}
		return err
	}
	// Not from the C parser: the only other failure is decoding its output in
	// Go. That text comes from protobuf-go, not from the statement.
	if strings.Contains(err.Error(), goDecodeDepthText) {
		return tooComplex(err)
	}
	return err
}

// classifyDeparseError maps the deparser's complexity limits to
// ErrQueryTooComplex and returns every other error unchanged.
func classifyDeparseError(err error) error {
	var pe *parser.Error
	if errors.As(err, &pe) {
		switch pe.Message {
		case nativeStackDepthMessage, nativeDecodeMessage:
			return tooComplex(err)
		}
	}
	return err
}

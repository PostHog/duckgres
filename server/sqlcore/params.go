package sqlcore

import (
	"fmt"
	"strconv"
)

// ParamError is a parameter-handling failure with a PostgreSQL SQLSTATE. Its
// message never contains statement text or bound values, so it is safe to
// return to the client and to log.
type ParamError struct {
	Code string
	Msg  string
}

func (e *ParamError) Error() string    { return e.Msg }
func (e *ParamError) SQLState() string { return e.Code }

func paramErr(code, format string, args ...any) *ParamError {
	return &ParamError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// SQLSTATEs used by parameter handling.
const (
	sqlStateSyntaxError              = "42601"
	sqlStateUndefinedParameter       = "42P02"
	sqlStateFeatureNotSupported      = "0A000"
	sqlStateCharacterNotInRepertoire = "22021"
	sqlStateInternalError            = "XX000"
)

// lexErrorToParamError maps a lexer failure to a client-facing error.
func lexErrorToParamError(err error) *ParamError {
	if le, ok := err.(*LexError); ok {
		switch le.What {
		case "statement is not valid UTF-8", "statement contains a NUL byte":
			return paramErr(sqlStateCharacterNotInRepertoire, "%s", le.What)
		}
		return paramErr(sqlStateSyntaxError, "syntax error: %s", le.What)
	}
	return paramErr(sqlStateSyntaxError, "syntax error: %v", err)
}

// maxParamNumber bounds a $n reference. Larger spellings are rejected rather
// than parsed, so an over-long digit string can never wrap around to a small
// number.
const maxParamNumber = 1<<31 - 1

// PositionalParamNumber returns n for a canonical $n token text: '$' followed
// by a decimal number with no leading zero and no underscore. The engine
// reads "$01" and "$1_0" as $1; those spellings are rejected so every
// accepted reference has exactly one spelling.
func PositionalParamNumber(text string) (int, error) {
	if len(text) < 2 || text[0] != '$' {
		return 0, paramErr(sqlStateSyntaxError, "invalid parameter reference")
	}
	digits := text[1:]
	for i := 0; i < len(digits); i++ {
		if !isSQLDigit(digits[i]) {
			return 0, paramErr(sqlStateSyntaxError, "invalid parameter reference: use $n with a plain decimal number")
		}
	}
	if digits == "0" {
		return 0, paramErr(sqlStateUndefinedParameter, "there is no parameter $0")
	}
	if digits[0] == '0' {
		return 0, paramErr(sqlStateSyntaxError, "invalid parameter reference: use $n without leading zeros")
	}
	if len(digits) > 10 {
		return 0, paramErr(sqlStateUndefinedParameter, "parameter number out of range")
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n > maxParamNumber {
		return 0, paramErr(sqlStateUndefinedParameter, "parameter number out of range")
	}
	return int(n), nil
}

// checkParamToken validates a lexed token as the engine would read it in a
// statement that may only reference canonical $n parameters. It returns the
// parameter number for a $n token, 0 for any token that is not a parameter,
// or an error for every other parameter form and for Unicode-escape forms.
func checkParamToken(s string, tok Token) (int, error) {
	switch tok.Kind {
	case TokParam:
		return PositionalParamNumber(s[tok.Start:tok.End])
	case TokQuestionParam:
		return 0, paramErr(sqlStateSyntaxError, "unsupported parameter placeholder: use $n")
	case TokNamedParam:
		return 0, paramErr(sqlStateSyntaxError, "unsupported named parameter: use $n")
	case TokUnicodeString, TokUnicodeIdent:
		return 0, paramErr(sqlStateFeatureNotSupported, "Unicode escape strings and identifiers (U&) are not supported")
	}
	return 0, nil
}

// ScanParams lexes sql the way the engine does and returns the highest $n
// parameter it references. It fails closed on input the engine could not lex
// (unterminated strings or comments, invalid UTF-8, NUL bytes), on every
// parameter spelling other than canonical $n (?, ?n, $name, $0, $01, $1_0),
// and on U& forms. Parameters inside strings, quoted identifiers, dollar
// quotes and comments are not parameters and are not counted.
func ScanParams(sql string) (int, error) {
	norm := NormalizeUnicodeSpaces(sql)
	toks, err := LexSQL(norm)
	if err != nil {
		return 0, lexErrorToParamError(err)
	}
	maxN := 0
	for _, tok := range toks {
		n, err := checkParamToken(norm, tok)
		if err != nil {
			return 0, err
		}
		if n > maxN {
			maxN = n
		}
	}
	return maxN, nil
}

// ValidateParamRefs checks that every parameter the engine would see in sql
// is a canonical $n with 1 <= n <= slots. allowUnbound permits $n above
// slots; extended-protocol Parse sets it only for a statement that has no
// outer parameters but carries $n inside an independent parameter scope
// (PREPARE ... AS, EXECUTE (...), a function body), which the engine binds
// on its own.
func ValidateParamRefs(sql string, slots int, allowUnbound bool) error {
	norm := NormalizeUnicodeSpaces(sql)
	toks, err := LexSQL(norm)
	if err != nil {
		return lexErrorToParamError(err)
	}
	for _, tok := range toks {
		n, err := checkParamToken(norm, tok)
		if err != nil {
			return err
		}
		if n > slots && !allowUnbound {
			return paramErr(sqlStateUndefinedParameter, "there is no parameter $%d", n)
		}
	}
	return nil
}

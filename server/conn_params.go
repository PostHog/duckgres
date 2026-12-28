package server

import (
	"errors"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/transpiler/transform"
)

// stmtParams is a prepared statement's parameter metadata, fixed at Parse.
type stmtParams struct {
	// slots is the number of values every Bind must supply:
	// max(declared parameter types, highest $n in the statement's own scope).
	slots int
	// types holds one OID per slot: the client-declared OIDs, with 0 (send as
	// text) for slots the client did not declare.
	types []int32
	// innerScope is set when $n appears only inside an independent parameter
	// scope (PREPARE ... AS, EXECUTE (...), a function body).
	innerScope bool
}

// resolveStmtParams computes a statement's parameter metadata from the
// original query, before any transpiler transform or interception can change
// or drop parts of it. tree/parseErr are the query's parse (pgparse.Parse);
// when PostgreSQL cannot parse it, the engine-aligned lexer counts instead.
// A parser rejection (pgparse.IsTerminal) is returned as-is: the statement
// is refused, never counted another way.
func resolveStmtParams(query string, tree *pg_query.ParseResult, parseErr error, declared []int32) (stmtParams, error) {
	var p stmtParams
	if pgparse.IsTerminal(parseErr) {
		return p, parseErr
	}
	maxRef := 0
	if parseErr == nil {
		info, err := transform.CollectParams(tree)
		if err != nil {
			return p, err
		}
		maxRef, p.innerScope = info.MaxOuter, info.HasInnerScope
	} else {
		n, err := countDollarParams(query)
		if err != nil {
			return p, err
		}
		maxRef = n
	}
	if maxRef > transform.MaxParamNumber {
		return p, &sqlcore.ParamError{Code: "08P01", Msg: "parameter number exceeds the protocol limit of 32767"}
	}
	p.slots = max(len(declared), maxRef)
	if p.slots > 0 && p.innerScope {
		// Substitution works on statement text and cannot tell scopes apart.
		return p, &sqlcore.ParamError{Code: "0A000", Msg: "bound parameters cannot be combined with $n inside PREPARE, EXECUTE or a function body"}
	}
	p.types = normalizedParamTypes(declared, p.slots)
	return p, nil
}

// validateExecutionParams checks the SQL a prepared statement will actually
// send to the engine: every parameter the engine would see must be a
// canonical $n within the statement's slots. A statement with no slots may
// still carry $n inside an independent parameter scope, which the engine
// binds itself.
func validateExecutionParams(p stmtParams, texts ...string) error {
	allowUnbound := p.slots == 0 && p.innerScope
	for _, sql := range texts {
		if sql == "" {
			continue
		}
		if err := sqlcore.ValidateParamRefs(sql, p.slots, allowUnbound); err != nil {
			return err
		}
	}
	return nil
}

// normalizedParamTypes returns exactly n parameter type OIDs: the declared
// ones (kept as sent, including 0 for "unspecified") followed by 0 for every
// undeclared slot. ParameterDescription reports 0 as text.
func normalizedParamTypes(declared []int32, n int) []int32 {
	if len(declared) == n {
		return declared
	}
	types := make([]int32, n)
	copy(types, declared)
	return types
}

// paramErrorState reports the SQLSTATE and message of a parameter-handling
// failure (Parse-time validation or argument substitution), which must reach
// the client as its own error rather than a generic one. ok is false for any
// other error, reported as a syntax error with its own message.
func paramErrorState(err error) (code, msg string, ok bool) {
	var limitErr *protocolLimitError
	if errors.As(err, &limitErr) {
		return limitErr.Code, limitErr.Message, true
	}
	var pe *sqlcore.ParamError
	if errors.As(err, &pe) {
		return pe.Code, pe.Msg, true
	}
	return "42601", err.Error(), false
}

func (c *clientConn) sendParamDecodeError(err error) {
	c.setTxError()
	if isProtocolLimitError(err) {
		c.sendProtocolLimitError(err)
		return
	}
	c.sendError("ERROR", "08P01", "insufficient data left in message: "+err.Error())
}

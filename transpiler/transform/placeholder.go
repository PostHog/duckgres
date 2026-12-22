package transform

import (
	"math"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/posthog/duckgres/server/sqlcore"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Parameter metadata for the extended query protocol. Statements keep their
// PostgreSQL $n placeholders all the way to the executor: the local DuckDB
// driver binds them natively, and the Flight executor substitutes literals
// for them (sqlcore.SubstituteArgs). Nothing here rewrites the AST; it only
// counts.

// MaxParamNumber is the highest $n a client can bind: the Bind message
// carries an int16 parameter count.
const MaxParamNumber = math.MaxInt16

// maxParamWalkNodes bounds the traversal. A parse tree comes from a single
// protocol message, so this is never reached by a real statement; it keeps
// the walk's cost bounded regardless of input.
const maxParamWalkNodes = 1 << 22

// ParamInfo describes the $n parameter references of a parsed statement.
type ParamInfo struct {
	// MaxOuter is the highest $n in the statement's own parameter scope: the
	// references a Bind message must supply values for.
	MaxOuter int
	// HasInnerScope is set when $n appears inside an independent parameter
	// scope the engine binds on its own: the body of PREPARE ... AS, the
	// argument list of EXECUTE, or a CREATE FUNCTION definition.
	HasInnerScope bool
}

// CollectParams walks every node of tree and returns its parameter metadata.
// The walk is generic over the protobuf message structure, so every
// expression position (subqueries, CTEs, function arguments, GREATEST/LEAST,
// ARRAY[...], FILTER, OVER, ON CONFLICT, EXPLAIN, CREATE TABLE AS, ...) is
// covered without enumerating node types.
//
// It returns a *sqlcore.ParamError for $0, which pg_query deparses as "?",
// and for numbers outside 1..MaxParamNumber (the parser itself refuses a
// number beyond int32 as a syntax error).
func CollectParams(tree *pg_query.ParseResult) (ParamInfo, error) {
	var info ParamInfo
	if tree == nil {
		return info, nil
	}
	type frame struct {
		msg   protoreflect.Message
		inner bool
	}
	stack := make([]frame, 0, 64)
	for _, raw := range tree.Stmts {
		if raw != nil && raw.Stmt != nil {
			stack = append(stack, frame{msg: raw.Stmt.ProtoReflect()})
		}
	}
	visited := 0
	for len(stack) > 0 {
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		visited++
		if visited > maxParamWalkNodes {
			return info, &sqlcore.ParamError{Code: "54001", Msg: "statement is too complex"}
		}

		inner := f.inner
		switch n := f.msg.Interface().(type) {
		case *pg_query.ParamRef:
			num := n.GetNumber()
			switch {
			case num == 0:
				return info, &sqlcore.ParamError{Code: "42P02", Msg: "there is no parameter $0"}
			case num < 0 || num > MaxParamNumber:
				return info, &sqlcore.ParamError{Code: "08P01", Msg: "parameter number exceeds the protocol limit of 32767"}
			}
			if inner {
				info.HasInnerScope = true
			} else if int(num) > info.MaxOuter {
				info.MaxOuter = int(num)
			}
			continue
		case *pg_query.PrepareStmt, *pg_query.ExecuteStmt, *pg_query.CreateFunctionStmt:
			inner = true
		}

		f.msg.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
			if fd.Message() == nil || fd.IsMap() {
				return true
			}
			if fd.IsList() {
				list := v.List()
				for i := 0; i < list.Len(); i++ {
					stack = append(stack, frame{msg: list.Get(i).Message(), inner: inner})
				}
				return true
			}
			stack = append(stack, frame{msg: v.Message(), inner: inner})
			return true
		})
	}
	return info, nil
}

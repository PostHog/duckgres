package server

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/posthog/duckgres/internal/pgparse"
)

// Parser rejections (internal/pgparse: a statement nested beyond the parser's
// limits, or a tree the deparser cannot render) are terminal. Every entry
// point reports them with their own SQLSTATE and fixed message, and never
// runs the statement another way: not on native DuckDB, not rewritten, not
// with a part of it substituted.

// parserRejection returns the SQLSTATE and message for err when it is a
// parser rejection, and ok=false otherwise so the caller keeps its own code.
func parserRejection(err error) (code, message string, ok bool) {
	var rejection *pgparse.Error
	if !errors.As(err, &rejection) {
		return "", "", false
	}
	return rejection.SQLState(), rejection.Error(), true
}

// errorCodeOr is the SQLSTATE of a parser rejection, or fallback for any
// other error.
func errorCodeOr(err error, fallback string) string {
	if code, _, ok := parserRejection(err); ok {
		return code
	}
	return fallback
}

// errorResponseFor is the SQLSTATE and message for a statement that failed
// before execution: a parser rejection's own, 42501 for a rewrite the gate
// refused (transpileClientSQL), or the caller's.
func errorResponseFor(err error, fallbackCode, fallbackMessage string) (string, string) {
	if code, msg, ok := parserRejection(err); ok {
		return code, msg
	}
	var refused *rewriteRefusedError
	if errors.As(err, &refused) {
		return "42501", refused.Error()
	}
	return fallbackCode, fallbackMessage
}

// parserRejectionSQLState restores the SQLSTATE of a parser rejection that
// reached the control plane from a worker. Flight carries it as
// InvalidArgument with the rejection's fixed message (GateRejectionStatus);
// both must match exactly, so a DuckDB error that merely quotes the text does
// not qualify.
func parserRejectionSQLState(err error) (string, bool) {
	if code, _, ok := parserRejection(err); ok {
		return code, true
	}
	var carrier interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &carrier) {
		return "", false
	}
	st := carrier.GRPCStatus()
	if st == nil || st.Code() != codes.InvalidArgument {
		return "", false
	}
	return pgparse.SQLState(pgparse.RejectionFromMessage(st.Message()))
}

// GateRejectionStatus is the gRPC status a Flight SQL handler returns when
// CheckBlockedFunctionsAllowing refuses a statement: InvalidArgument with the
// fixed message for a parser rejection (restored to its SQLSTATE by
// parserRejectionSQLState), PermissionDenied for a blocked function.
func GateRejectionStatus(err error) error {
	if _, msg, ok := parserRejection(err); ok {
		return status.Error(codes.InvalidArgument, msg)
	}
	return status.Error(codes.PermissionDenied, err.Error())
}

// sendErrorFor sends an ERROR for a statement that failed before execution,
// with a parser rejection's SQLSTATE and message or the caller's, and returns
// the code sent.
func (c *clientConn) sendErrorFor(err error, fallbackCode, fallbackMessage string) string {
	code, msg := errorResponseFor(err, fallbackCode, fallbackMessage)
	c.sendError("ERROR", code, msg)
	return code
}

package server

import (
	"strings"
)

// The client statement policy runs inside the blocked-function gate, so every
// client entry point applies it: pgwire simple and extended query, passthrough,
// multi-statement batches and Flight SQL.
//
// Client COPY ... TO and EXPORT DATABASE may write only to STDOUT or a cloud
// object store. The local paths in the engine allowlist (runtime_lockdown.go)
// are for duckgres's internal use. IMPORT DATABASE and import_database are
// disabled.

var (
	errClientLocalOutput = &GateError{Reason: "COPY ... TO and EXPORT DATABASE may only write to STDOUT or a cloud object store (" +
		strings.Join(runtimeAllowedCloudPrefixes, ", ") + ")"}
	errClientImportDatabase = &GateError{Reason: "IMPORT DATABASE is disabled"}
)

// checkClientStatementPolicy applies the policy to every statement of toks.
func checkClientStatementPolicy(toks []sqlToken) error {
	for _, stmt := range splitSQLStatements(toks) {
		stmt = skipSQLStatementPrefixes(stmt)
		if len(stmt) == 0 {
			continue
		}
		switch {
		case stmt[0].isWord("IMPORT") && len(stmt) > 1 && stmt[1].isWord("DATABASE"):
			return errClientImportDatabase
		case stmt[0].isWord("PRAGMA") && len(stmt) > 1 && stmt[1].isIdentLike() &&
			strings.EqualFold(stmt[1].value, "import_database"):
			return &BlockedFunctionError{Function: "import_database"}
		case stmt[0].isWord("COPY"):
			if err := checkClientCopyTarget(stmt); err != nil {
				return err
			}
		case stmt[0].isWord("EXPORT") && len(stmt) > 1 && stmt[1].isWord("DATABASE"):
			if err := checkClientExportTarget(stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

// skipSQLStatementPrefixes strips the wrappers that run another statement:
// EXPLAIN [ANALYZE] [VERBOSE], EXPLAIN (options), and PREPARE name [(types)] AS.
func skipSQLStatementPrefixes(stmt []sqlToken) []sqlToken {
	for len(stmt) > 0 {
		switch {
		case stmt[0].isWord("EXPLAIN"):
			stmt = stmt[1:]
			if len(stmt) > 0 && stmt[0].isPunct('(') {
				end := matchingSQLParen(stmt, 0)
				if end < 0 {
					return stmt
				}
				stmt = stmt[end+1:]
				continue
			}
			if len(stmt) > 0 && (stmt[0].isWord("ANALYZE") || stmt[0].isWord("ANALYSE")) {
				stmt = stmt[1:]
			}
			if len(stmt) > 0 && stmt[0].isWord("VERBOSE") {
				stmt = stmt[1:]
			}
		case stmt[0].isWord("PREPARE") && len(stmt) > 2:
			k := 2
			if stmt[k].isPunct('(') {
				end := matchingSQLParen(stmt, k)
				if end < 0 {
					return stmt
				}
				k = end + 1
			}
			if k >= len(stmt) || !stmt[k].isWord("AS") {
				return stmt
			}
			stmt = stmt[k+1:]
		default:
			return stmt
		}
	}
	return stmt
}

// checkClientCopyTarget allows COPY ... FROM (the engine's file allowlist
// governs reads), COPY FROM DATABASE, COPY ... TO STDOUT and COPY ... TO a
// plain string literal naming a cloud object store. Every other target is
// refused: a local path, a bare word (a relative file name to DuckDB), an
// expression or a parameter. A COPY the parser does not recognize is refused
// too; stmt starts with COPY in statement position, so it can only be a COPY.
func checkClientCopyTarget(stmt []sqlToken) error {
	if len(stmt) > 2 && stmt[1].isWord("FROM") && stmt[2].isWord("DATABASE") {
		return nil
	}
	k, ok := skipCopySource(stmt)
	if !ok || k >= len(stmt) {
		return errClientLocalOutput
	}
	if stmt[k].isWord("FROM") {
		return nil
	}
	if !stmt[k].isWord("TO") || k+1 >= len(stmt) {
		return errClientLocalOutput
	}
	target := stmt[k+1]
	if target.isWord("STDOUT") {
		return nil
	}
	if target.isPlainString() && isAllowedCloudURL(target.value) {
		return nil
	}
	return errClientLocalOutput
}

// skipCopySource returns the index just past the source of a COPY statement:
// "(query)" or "[BINARY] name[.name...] [(columns)] [WITH OIDS]".
func skipCopySource(stmt []sqlToken) (int, bool) {
	k := 1
	if k < len(stmt) && stmt[k].isPunct('(') {
		end := matchingSQLParen(stmt, k)
		if end < 0 {
			return 0, false
		}
		return end + 1, true
	}
	// COPY BINARY t FROM ... (but COPY binary TO ... names a table "binary").
	if k+1 < len(stmt) && stmt[k].isWord("BINARY") && stmt[k+1].isIdentLike() &&
		!stmt[k+1].isWord("FROM") && !stmt[k+1].isWord("TO") {
		k++
	}
	if k >= len(stmt) || !stmt[k].isIdentLike() {
		return 0, false
	}
	k++
	for k+1 < len(stmt) && stmt[k].isPunct('.') && stmt[k+1].isIdentLike() {
		k += 2
	}
	if k < len(stmt) && stmt[k].isPunct('(') {
		end := matchingSQLParen(stmt, k)
		if end < 0 {
			return 0, false
		}
		k = end + 1
	}
	if k+1 < len(stmt) && stmt[k].isWord("WITH") && stmt[k+1].isWord("OIDS") {
		k += 2
	}
	return k, true
}

// checkClientExportTarget allows EXPORT DATABASE [name TO] '<cloud URL>' only.
func checkClientExportTarget(stmt []sqlToken) error {
	k := 2
	if k+1 < len(stmt) && stmt[k].isIdentLike() && stmt[k+1].isWord("TO") {
		k += 2
	}
	if k < len(stmt) && stmt[k].isPlainString() && isAllowedCloudURL(stmt[k].value) {
		return nil
	}
	return errClientLocalOutput
}

// isAllowedCloudURL reports whether target starts with one of the object-store
// schemes the runtime lockdown allows (case-sensitive, like the allowlist).
func isAllowedCloudURL(target string) bool {
	for _, prefix := range runtimeAllowedCloudPrefixes {
		if strings.HasPrefix(target, prefix) && len(target) > len(prefix) {
			return true
		}
	}
	return false
}

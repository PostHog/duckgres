package server

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/flightclient"
)

// This file parses client COPY statements from tokens (sql_tokens.go) and
// validates the COPY templates a worker receives from the control plane.
//
// Only the COPY statement itself counts: comments are not tokens, so a COPY
// spelled inside a comment, a string or a later statement is never parsed as
// the client's COPY. The relation and column list must be identifiers; that
// text is later placed into generated SQL (schema probe, COPY template,
// fallback INSERTs, COPY TO STDOUT's SELECT), so nothing else may reach it.

type copyStatementKind int

const (
	// copyKindOther is any COPY this server does not rewrite (a file COPY or
	// COPY FROM DATABASE); it is executed as written.
	copyKindOther copyStatementKind = iota
	copyKindFromStdin
	copyKindToStdout
)

var errCopyNotSingleStatement = errors.New("COPY FROM STDIN and COPY TO STDOUT must be the only statement in the query")

// clientCopyStatement is a client COPY statement.
type clientCopyStatement struct {
	kind copyStatementKind
	// table is the relation as validated identifier tokens joined with '.',
	// each part written as the client wrote it (bare or "quoted").
	table string
	// columns holds the column list's identifiers, written as the client
	// wrote them. Empty when there is no column list.
	columns []string
	// query is the body of COPY (query) TO STDOUT.
	query   string
	isQuery bool
	// optionText is the text after STDIN/STDOUT with comments removed.
	optionText string
	binary     bool
}

func (s *clientCopyStatement) columnList() string {
	if len(s.columns) == 0 {
		return ""
	}
	return "(" + strings.Join(s.columns, ", ") + ")"
}

// isFirstSQLWord reports whether the first token of query, after comments and
// whitespace, is the bare keyword word.
func isFirstSQLWord(query, word string) bool {
	toks, err := tokenizeSQL(duckdbParserView(query))
	return err == nil && len(toks) > 0 && toks[0].isWord(word)
}

// parseClientCopyStatement parses a query whose first statement is COPY.
func parseClientCopyStatement(query string) (*clientCopyStatement, error) {
	view := duckdbParserView(query)
	toks, err := tokenizeSQL(view)
	if err != nil {
		return nil, err
	}
	stmts := splitSQLStatements(toks)
	if len(stmts) == 0 || !stmts[0][0].isWord("COPY") {
		return nil, errors.New("not a COPY statement")
	}
	stmt := stmts[0]
	out := &clientCopyStatement{kind: copyKindOther}

	if len(stmt) > 2 && stmt[1].isWord("FROM") && stmt[2].isWord("DATABASE") {
		return out, nil
	}

	k := 1
	var tableToks, columnToks []sqlToken
	columnListOK := true
	if k < len(stmt) && stmt[k].isPunct('(') {
		end := matchingSQLParen(stmt, k)
		if end < 0 {
			return out, nil
		}
		out.isQuery = true
		out.query = strings.TrimSpace(view[stmt[k].end:stmt[end].start])
		k = end + 1
	} else {
		if k+1 < len(stmt) && stmt[k].isWord("BINARY") && stmt[k+1].isIdentLike() &&
			!stmt[k+1].isWord("FROM") && !stmt[k+1].isWord("TO") {
			out.binary = true
			k++
		}
		if k >= len(stmt) || !stmt[k].isIdentLike() {
			return out, nil
		}
		tableToks = append(tableToks, stmt[k])
		k++
		for k+1 < len(stmt) && stmt[k].isPunct('.') && stmt[k+1].isIdentLike() {
			tableToks = append(tableToks, stmt[k+1])
			k += 2
		}
		if k < len(stmt) && stmt[k].isPunct('(') {
			end := matchingSQLParen(stmt, k)
			if end < 0 {
				return out, nil
			}
			columnToks, columnListOK = sqlIdentifierList(stmt[k : end+1])
			k = end + 1
		}
		if k+1 < len(stmt) && stmt[k].isWord("WITH") && stmt[k+1].isWord("OIDS") {
			k += 2
		}
	}
	if k+1 >= len(stmt) {
		return out, nil
	}
	switch {
	case stmt[k].isWord("FROM") && stmt[k+1].isWord("STDIN") && !out.isQuery:
		out.kind = copyKindFromStdin
	case stmt[k].isWord("TO") && stmt[k+1].isWord("STDOUT"):
		out.kind = copyKindToStdout
	default:
		return out, nil
	}
	if len(stmts) > 1 {
		return nil, errCopyNotSingleStatement
	}

	if !out.isQuery {
		table, err := renderSQLQualifiedName(view, tableToks)
		if err != nil {
			return nil, err
		}
		out.table = table
		if !columnListOK {
			return nil, errors.New("COPY column list must be a list of column names")
		}
		for _, t := range columnToks {
			out.columns = append(out.columns, view[t.start:t.end])
		}
	}

	tail := stmt[k+2:]
	out.optionText = joinSQLTokens(view, tail)
	if copyOptionsAreBinary(tail) {
		out.binary = true
	}
	if err := crossCheckCopyStatement(view, out, tableToks, columnToks); err != nil {
		return nil, err
	}
	return out, nil
}

// sqlIdentifierList returns the identifiers of "(a, b, ...)". ok is false
// when the list holds anything but bare or quoted identifiers.
func sqlIdentifierList(toks []sqlToken) ([]sqlToken, bool) {
	if len(toks) < 3 || !toks[0].isPunct('(') || !toks[len(toks)-1].isPunct(')') {
		return nil, false
	}
	var out []sqlToken
	inner := toks[1 : len(toks)-1]
	for i, t := range inner {
		if i%2 == 1 {
			if !t.isPunct(',') {
				return nil, false
			}
			continue
		}
		if !isPlainSQLIdentifier(t) {
			return nil, false
		}
		out = append(out, t)
	}
	if len(inner)%2 == 0 {
		return nil, false
	}
	return out, true
}

// isPlainSQLIdentifier reports whether t is a bare identifier or a non-empty
// quoted identifier. Unicode-escaped identifiers are not accepted.
func isPlainSQLIdentifier(t sqlToken) bool {
	switch t.kind {
	case sqlTokIdent:
		return true
	case sqlTokQuotedIdent:
		return t.value != "" && !strings.ContainsRune(t.value, 0)
	}
	return false
}

// renderSQLQualifiedName validates a relation name of one to three
// identifiers and returns it as written, joined with '.'.
func renderSQLQualifiedName(text string, parts []sqlToken) (string, error) {
	if len(parts) == 0 || len(parts) > 3 {
		return "", errors.New("COPY requires a table name of one to three identifiers")
	}
	rendered := make([]string, len(parts))
	for i, p := range parts {
		if !isPlainSQLIdentifier(p) {
			return "", errors.New("COPY table name must be made of identifiers")
		}
		rendered[i] = text[p.start:p.end]
	}
	return strings.Join(rendered, "."), nil
}

// joinSQLTokens rebuilds the text of toks without comments: adjacent tokens
// stay adjacent, any gap becomes one space.
func joinSQLTokens(text string, toks []sqlToken) string {
	var sb strings.Builder
	for i, t := range toks {
		if i > 0 && toks[i-1].end != t.start {
			sb.WriteByte(' ')
		}
		sb.WriteString(text[t.start:t.end])
	}
	return sb.String()
}

// copyOptionsAreBinary reports whether COPY options select the binary format:
// a BINARY keyword, or FORMAT binary / "binary" / 'binary'.
func copyOptionsAreBinary(toks []sqlToken) bool {
	for i, t := range toks {
		if t.isWord("BINARY") {
			return true
		}
		if t.isWord("FORMAT") && i+1 < len(toks) {
			next := toks[i+1]
			if (next.kind == sqlTokIdent || next.kind == sqlTokQuotedIdent || next.kind == sqlTokString) &&
				strings.EqualFold(next.value, "binary") {
				return true
			}
		}
	}
	return false
}

// crossCheckCopyStatement compares the token parse with pg_query's CopyStmt
// when the statement parses as PostgreSQL. DuckDB-only spellings (FORMAT
// options pg_query rejects, QUALIFY, struct literals, ...) do not parse and
// rely on the token parse alone. A parser rejection is returned as is so
// callers report its SQLSTATE. A statement that parses as something other
// than one COPY of the same relation, columns and direction is refused.
func crossCheckCopyStatement(view string, stmt *clientCopyStatement, tableToks, columnToks []sqlToken) error {
	tree, err := pgparse.Parse(view)
	if err != nil {
		// A parser rejection (54001/42601) fails the COPY with its own
		// SQLSTATE; it is never treated as a DuckDB-only spelling.
		if pgparse.IsTerminal(err) {
			return err
		}
		return nil
	}
	if tree == nil {
		return nil
	}
	mismatch := errors.New("COPY statement could not be validated")
	if len(tree.Stmts) != 1 || tree.Stmts[0].GetStmt() == nil {
		return mismatch
	}
	copyStmt := tree.Stmts[0].GetStmt().GetCopyStmt()
	if copyStmt == nil || copyStmt.GetFilename() != "" || copyStmt.GetIsProgram() {
		return mismatch
	}
	if copyStmt.GetIsFrom() != (stmt.kind == copyKindFromStdin) {
		return mismatch
	}
	if stmt.isQuery {
		if copyStmt.GetQuery() == nil || copyStmt.GetRelation() != nil {
			return mismatch
		}
		return nil
	}
	rel := copyStmt.GetRelation()
	if rel == nil || copyStmt.GetQuery() != nil {
		return mismatch
	}
	var astParts []string
	for _, p := range []string{rel.GetCatalogname(), rel.GetSchemaname(), rel.GetRelname()} {
		if p != "" {
			astParts = append(astParts, p)
		}
	}
	if !sameSQLNames(astParts, tableToks) {
		return mismatch
	}
	var astColumns []string
	for _, node := range copyStmt.GetAttlist() {
		s := node.GetString_()
		if s == nil {
			return mismatch
		}
		astColumns = append(astColumns, s.GetSval())
	}
	if !sameSQLNames(astColumns, columnToks) {
		return mismatch
	}
	return nil
}

// sameSQLNames compares names pg_query decoded with identifier tokens.
// PostgreSQL truncates identifiers to 63 bytes, so only that prefix is compared.
func sameSQLNames(ast []string, toks []sqlToken) bool {
	if len(ast) != len(toks) {
		return false
	}
	const maxIdentifierBytes = 63
	for i, t := range toks {
		want := t.value
		if len(want) > maxIdentifierBytes && len(ast[i]) == maxIdentifierBytes {
			want = want[:maxIdentifierBytes]
		}
		if !strings.EqualFold(ast[i], want) {
			return false
		}
	}
	return true
}

// ValidateCopyFromStdinTextTemplate checks the SQL a worker runs for a text or
// CSV COPY FROM STDIN upload. It must be exactly one statement of the form
//
//	COPY <table> [(<column>, ...)] FROM '<spool placeholder>' [(<option> [<value>], ...)]
//
// with an identifier-only table and column list, the worker's spool
// placeholder as the only source, option values that are plain literals or
// words, and nothing the blocked-function gate refuses.
func ValidateCopyFromStdinTextTemplate(sql string) error {
	if strings.Count(sql, flightclient.CopyFromStdinPathPlaceholder) != 1 ||
		strings.Contains(sql, flightclient.CopyFromStdinSizePlaceholder) {
		return errors.New("COPY template must name the spool placeholder exactly once")
	}
	view := duckdbParserView(sql)
	toks, err := tokenizeSQL(view)
	if err != nil {
		return err
	}
	if n := len(toks); n > 0 && toks[n-1].isPunct(';') {
		toks = toks[:n-1]
	}
	k := 0
	expectWord := func(w string) bool {
		if k < len(toks) && toks[k].isWord(w) {
			k++
			return true
		}
		return false
	}
	if !expectWord("COPY") {
		return errors.New("COPY template must be a COPY statement")
	}
	var parts []sqlToken
	for {
		if k >= len(toks) || !isPlainSQLIdentifier(toks[k]) {
			return errors.New("COPY template table must be an identifier")
		}
		parts = append(parts, toks[k])
		k++
		if k+1 < len(toks) && toks[k].isPunct('.') {
			k++
			continue
		}
		break
	}
	if _, err := renderSQLQualifiedName(view, parts); err != nil {
		return err
	}
	if k < len(toks) && toks[k].isPunct('(') {
		end := matchingSQLParen(toks, k)
		if end < 0 {
			return errors.New("COPY template column list is not closed")
		}
		if _, ok := sqlIdentifierList(toks[k : end+1]); !ok {
			return errors.New("COPY template column list must be a list of column names")
		}
		k = end + 1
	}
	if !expectWord("FROM") {
		return errors.New("COPY template must read FROM the spool file")
	}
	if k >= len(toks) || !toks[k].isPlainString() || toks[k].value != flightclient.CopyFromStdinPathPlaceholder {
		return errors.New("COPY template must read FROM the spool placeholder")
	}
	k++
	if k < len(toks) {
		if !toks[k].isPunct('(') {
			return errors.New("COPY template options must be a parenthesized list")
		}
		end := matchingSQLParen(toks, k)
		if end != len(toks)-1 {
			return errors.New("COPY template must end with its option list")
		}
		if err := validateCopyTemplateOptions(toks[k+1 : end]); err != nil {
			return err
		}
	}
	return CheckBlockedFunctions(sql)
}

// validateCopyTemplateOptions accepts "name [value], ..." where value is one
// plain string, number or word.
func validateCopyTemplateOptions(toks []sqlToken) error {
	bad := errors.New("COPY template options must be names with literal values")
	i := 0
	for i < len(toks) {
		if toks[i].kind != sqlTokIdent {
			return bad
		}
		i++
		if i < len(toks) && !toks[i].isPunct(',') {
			v := toks[i]
			if !v.isPlainString() && v.kind != sqlTokNumber && v.kind != sqlTokIdent {
				return bad
			}
			i++
		}
		if i < len(toks) {
			if !toks[i].isPunct(',') || i+1 >= len(toks) {
				return bad
			}
			i++
		}
	}
	return nil
}

// ValidateCopyFromStdinBinaryTemplate checks the SQL a worker runs for a
// native PostgreSQL binary COPY FROM STDIN upload. It must be exactly
//
//	INSERT INTO <table> [(<column>, ...)] SELECT * FROM read_postgres_binary(...)
//
// where everything from SELECT on is what the control plane generates for
// databaseTypeNames (BuildPostgresBinaryInsertSQL), reading the worker's
// spool placeholder, and the target is an identifier-only table and column
// list. read_postgres_binary stays blocked for client SQL; this exact,
// worker-generated shape is the only way it runs.
func ValidateCopyFromStdinBinaryTemplate(sql string, databaseTypeNames []string) error {
	suffix, ok := postgresBinaryInsertSuffix(flightclient.CopyFromStdinPathPlaceholder, databaseTypeNames)
	if !ok {
		return errors.New("binary COPY column types are not supported by the native reader")
	}
	const prefix = "INSERT INTO "
	if !strings.HasPrefix(sql, prefix) || !strings.HasSuffix(sql, suffix) || len(sql) <= len(prefix)+len(suffix) {
		return errors.New("binary COPY template does not match the generated statement")
	}
	if strings.Count(sql, flightclient.CopyFromStdinPathPlaceholder) != 1 ||
		strings.Count(sql, flightclient.CopyFromStdinSizePlaceholder) != 1 {
		return errors.New("binary COPY template must name each spool placeholder exactly once")
	}
	target := sql[len(prefix) : len(sql)-len(suffix)]
	view := duckdbParserView(target)
	if view != target {
		return errors.New("binary COPY target must not contain Unicode spaces")
	}
	toks, err := tokenizeSQL(target)
	if err != nil {
		return err
	}
	// Only whitespace may separate the target's tokens, so the statement is
	// exactly the target followed by the generated reader call.
	if !sqlGapsAreWhitespace(target, toks) {
		return errors.New("binary COPY target must not contain comments")
	}
	k := 0
	var parts []sqlToken
	for {
		if k >= len(toks) || !isPlainSQLIdentifier(toks[k]) {
			return errors.New("binary COPY target table must be an identifier")
		}
		parts = append(parts, toks[k])
		k++
		if k+1 < len(toks) && toks[k].isPunct('.') {
			k++
			continue
		}
		break
	}
	if _, err := renderSQLQualifiedName(target, parts); err != nil {
		return err
	}
	if k < len(toks) {
		if !toks[k].isPunct('(') || matchingSQLParen(toks, k) != len(toks)-1 {
			return errors.New("binary COPY target must be a table and an optional column list")
		}
		if _, ok := sqlIdentifierList(toks[k:]); !ok {
			return errors.New("binary COPY column list must be a list of column names")
		}
	}
	return nil
}

// sqlGapsAreWhitespace reports whether text holds nothing but toks and
// whitespace.
func sqlGapsAreWhitespace(text string, toks []sqlToken) bool {
	prev := 0
	for _, t := range toks {
		if strings.TrimLeft(text[prev:t.start], " \t\n\r\f") != "" {
			return false
		}
		prev = t.end
	}
	return strings.TrimLeft(text[prev:], " \t\n\r\f") == ""
}

// postgresBinaryInsertSuffix returns the generated reader part of a native
// binary COPY statement, from " SELECT" to the end.
func postgresBinaryInsertSuffix(filePath string, databaseTypeNames []string) (string, bool) {
	if len(databaseTypeNames) == 0 {
		return "", false
	}
	columns := make([]string, len(databaseTypeNames))
	for i, databaseTypeName := range databaseTypeNames {
		readerType, ok := postgresBinaryReaderType(databaseTypeName)
		if !ok {
			return "", false
		}
		columns[i] = "c" + strconv.Itoa(i) + ": '" + strings.ReplaceAll(readerType, "'", "''") + "'"
	}
	return fmt.Sprintf(
		" SELECT * FROM read_postgres_binary('%s', columns = {%s}, buffer_size = %s)",
		strings.ReplaceAll(filePath, "'", "''"),
		strings.Join(columns, ", "),
		flightclient.CopyFromStdinSizePlaceholder,
	), true
}

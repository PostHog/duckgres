package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/posthog/duckgres/duckdbservice/arrowmap"
	"github.com/posthog/duckgres/server/flightclient"
	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/server/wire"
)

// shouldHandleCopyBeforeTranspile reports whether the query's first statement
// is COPY. Leading comments are skipped; text inside comments and literals is
// never mistaken for the statement.
func shouldHandleCopyBeforeTranspile(query string) bool {
	return isFirstSQLWord(query, "COPY")
}

// Regular expressions for COPY options. They run on a statement's option text
// (clientCopyStatement.optionText), never on the whole query.
var (
	copyWithCSVRegex    = regexp.MustCompile(`(?i)\bCSV\b`)
	copyWithHeaderRegex = regexp.MustCompile(`(?i)\bHEADER\b`)
	copyDelimiterRegex  = regexp.MustCompile(`(?i)\bDELIMITER\s+['"](.)['"]\b`)
	copyNullRegex       = regexp.MustCompile(`(?i)\bNULL\s+'([^']*)'`)
	copyQuoteRegex      = regexp.MustCompile(`(?i)\bQUOTE\s+['"](.)['"]\s*`)
	copyEscapeRegex     = regexp.MustCompile(`(?i)\bESCAPE\s+['"](.)['"]\s*`)
)

// stripPublicSchema maps PostgreSQL's "public" schema to DuckDB's default schema
// in COPY table names. Handles both quoted ("public"."table") and unquoted (public.table) forms.
// This mirrors the transpiler's PublicSchemaTransform but operates on raw table name strings
// since COPY commands bypass the SQL transpiler (pg_query can't parse COPY ... FORMAT BINARY).
func stripPublicSchema(tableName string) string {
	// Quoted form: "public"."tablename" → "tablename"
	if strings.HasPrefix(tableName, `"public".`) {
		return tableName[len(`"public".`):]
	}
	// Unquoted form: public.tablename → tablename
	if strings.HasPrefix(strings.ToLower(tableName), "public.") {
		return tableName[len("public."):]
	}
	return tableName
}

// CopyFromOptions contains parsed options from a COPY FROM STDIN command
type CopyFromOptions struct {
	TableName  string
	ColumnList string // Empty string or "(col1, col2, ...)"
	Delimiter  string
	HasHeader  bool
	NullString string
	Quote      string // Quote character (default " for CSV)
	Escape     string // Escape character (default same as Quote)
	IsBinary   bool   // True if FORMAT binary
}

// DuckDB sizes CSV buffers from MAX_LINE_SIZE. Keep enough headroom for large
// records without exhausting the memory available to a standard worker.
const copyMaxLineSizeBytes = 16 * 1024 * 1024

// ParseCopyFromOptions extracts options from a COPY FROM STDIN command. The
// table and column list are validated identifiers (see copy_parse.go).
func ParseCopyFromOptions(query string) (*CopyFromOptions, error) {
	stmt, err := parseClientCopyStatement(query)
	if err != nil {
		return nil, err
	}
	if stmt.kind != copyKindFromStdin {
		return nil, fmt.Errorf("invalid COPY FROM STDIN syntax")
	}
	return copyFromOptionsFor(stmt), nil
}

func copyFromOptionsFor(stmt *clientCopyStatement) *CopyFromOptions {
	opts := &CopyFromOptions{
		TableName:  stripPublicSchema(stmt.table),
		ColumnList: stmt.columnList(),
		Delimiter:  "\t",  // Default PostgreSQL text format delimiter
		NullString: "\\N", // Default PostgreSQL null representation
	}
	if stmt.binary {
		opts.IsBinary = true
		return opts
	}

	options := stmt.optionText
	upperOptions := strings.ToUpper(options)
	isCSV := copyWithCSVRegex.MatchString(upperOptions)

	// Parse delimiter
	if m := copyDelimiterRegex.FindStringSubmatch(options); len(m) > 1 {
		opts.Delimiter = m[1]
	} else if isCSV {
		opts.Delimiter = ","
	}

	// Parse header option (only valid with CSV)
	opts.HasHeader = isCSV && copyWithHeaderRegex.MatchString(upperOptions)

	// Parse NULL string option
	if m := copyNullRegex.FindStringSubmatch(options); len(m) > 1 {
		opts.NullString = m[1]
	}

	// Parse QUOTE option (default " for CSV)
	if m := copyQuoteRegex.FindStringSubmatch(options); len(m) > 1 {
		opts.Quote = m[1]
	} else if isCSV {
		opts.Quote = `"` // Default quote character for CSV
	}

	// Parse ESCAPE option (default same as QUOTE)
	if m := copyEscapeRegex.FindStringSubmatch(options); len(m) > 1 {
		opts.Escape = m[1]
	}

	return opts
}

// CopyToOptions contains parsed options from a COPY TO STDOUT command
type CopyToOptions struct {
	Source     string // Table name or (SELECT query)
	ColumnList string // Empty string or "(col1, col2, ...)" for a table source
	Delimiter  string
	HasHeader  bool
	IsQuery    bool // True if Source is a query in parentheses
	IsBinary   bool
}

// ParseCopyToOptions extracts options from a COPY TO STDOUT command
func ParseCopyToOptions(query string) (*CopyToOptions, error) {
	stmt, err := parseClientCopyStatement(query)
	if err != nil {
		return nil, err
	}
	if stmt.kind != copyKindToStdout {
		return nil, fmt.Errorf("invalid COPY TO STDOUT syntax")
	}
	return copyToOptionsFor(stmt), nil
}

func copyToOptionsFor(stmt *clientCopyStatement) *CopyToOptions {
	opts := &CopyToOptions{
		Source:     stmt.table,
		ColumnList: stmt.columnList(),
		Delimiter:  "\t", // Default PostgreSQL text format delimiter
		IsQuery:    stmt.isQuery,
		IsBinary:   stmt.binary,
	}
	if stmt.isQuery {
		opts.Source = "(" + stmt.query + ")"
	}

	options := stmt.optionText
	upperOptions := strings.ToUpper(options)
	isCSV := copyWithCSVRegex.MatchString(upperOptions)
	if m := copyDelimiterRegex.FindStringSubmatch(options); len(m) > 1 {
		opts.Delimiter = m[1]
	} else if isCSV {
		opts.Delimiter = ","
	}

	// Parse header option (only valid with CSV)
	opts.HasHeader = isCSV && copyWithHeaderRegex.MatchString(upperOptions)
	return opts
}

// copyOutSelectQuery is the SELECT a COPY TO STDOUT runs: the query body, or
// the validated table and column list.
func copyOutSelectQuery(stmt *clientCopyStatement) string {
	if stmt.isQuery {
		return stmt.query
	}
	columns := "*"
	if len(stmt.columns) > 0 {
		columns = strings.Join(stmt.columns, ", ")
	}
	return fmt.Sprintf("SELECT %s FROM %s", columns, stmt.table)
}

// sqlStringLiteralBody escapes s for use between single quotes.
func sqlStringLiteralBody(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// quoteSQLIdentifier quotes name as a SQL identifier.
func quoteSQLIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// BuildDuckDBCopyFromSQL generates a DuckDB COPY FROM statement
func BuildDuckDBCopyFromSQL(tableName, columnList, filePath string, opts *CopyFromOptions) string {
	// DuckDB syntax: COPY table FROM 'file' (FORMAT CSV, HEADER, NULL 'value', DELIMITER ',', QUOTE '"')
	// AUTO_DETECT FALSE disables sniffer to prevent it from overriding our settings
	// STRICT_MODE FALSE allows reading rows that don't strictly comply with CSV standard
	// PARALLEL FALSE avoids "Parallel CSV Reader does not support full read" errors
	// on files streamed from COPY FROM STDIN (temp files with no seek support for sniffing)
	copyOptions := []string{
		"FORMAT CSV",
		"AUTO_DETECT FALSE",
		"STRICT_MODE FALSE",
		"PARALLEL FALSE",
		fmt.Sprintf("MAX_LINE_SIZE %d", copyMaxLineSizeBytes),
	}
	if opts.HasHeader {
		copyOptions = append(copyOptions, "HEADER")
	}
	// Always specify NULL string - DuckDB doesn't recognize \N by default
	copyOptions = append(copyOptions, fmt.Sprintf("NULL '%s'", sqlStringLiteralBody(opts.NullString)))
	// Always specify DELIMITER explicitly (required when AUTO_DETECT is FALSE)
	copyOptions = append(copyOptions, fmt.Sprintf("DELIMITER '%s'", sqlStringLiteralBody(opts.Delimiter)))
	// Always specify QUOTE for CSV to ensure proper quote handling
	if opts.Quote != "" {
		copyOptions = append(copyOptions, fmt.Sprintf("QUOTE '%s'", sqlStringLiteralBody(opts.Quote)))
		// Set ESCAPE to match QUOTE for RFC 4180 compliance (doubled quotes = escaped quote)
		escape := opts.Escape
		if escape == "" {
			escape = opts.Quote
		}
		copyOptions = append(copyOptions, fmt.Sprintf("ESCAPE '%s'", sqlStringLiteralBody(escape)))
	} else if opts.Escape != "" {
		copyOptions = append(copyOptions, fmt.Sprintf("ESCAPE '%s'", sqlStringLiteralBody(opts.Escape)))
	}

	return fmt.Sprintf("COPY %s %s FROM '%s' (%s)",
		tableName, columnList, sqlStringLiteralBody(filePath), strings.Join(copyOptions, ", "))
}

func postgresBinaryReaderType(typeName string) (string, bool) {
	upper := strings.ToUpper(strings.TrimSpace(typeName))
	// Only opt into the native reader when the established depp encoder and
	// PostgreSQL use the same binary field layout. In particular, depp writes
	// every integer and float as eight bytes, while PostgreSQL uses the target
	// type's width. The legacy decoder deliberately tolerates those mismatches.
	if strings.HasSuffix(upper, "[]") {
		// Arrow schema round-tripping does not preserve PostgreSQL array OIDs
		// for every element type. Keep arrays on the established decoder path
		// rather than risk interpreting text-encoded values as binary arrays.
		return "", false
	}

	switch {
	case upper == "BOOLEAN" || upper == "BOOL":
		return "BOOLEAN", true
	case upper == "BIGINT" || upper == "INT8":
		return "BIGINT", true
	case upper == "DOUBLE" || upper == "FLOAT8":
		return "DOUBLE", true
	case strings.HasPrefix(upper, "DECIMAL") || strings.HasPrefix(upper, "NUMERIC"):
		return upper, true
	case upper == "VARCHAR" || strings.HasPrefix(upper, "VARCHAR(") || upper == "TEXT" || upper == "STRING":
		return "VARCHAR", true
	case upper == "BLOB" || upper == "BYTEA":
		return "BLOB", true
	case upper == "DATE":
		return "DATE", true
	case upper == "TIMESTAMP":
		return "TIMESTAMP", true
	case upper == "TIMESTAMP WITH TIME ZONE" || upper == "TIMESTAMPTZ":
		return "TIMESTAMPTZ", true
	default:
		return "", false
	}
}

func buildDuckDBBinaryInsertSQL(
	tableName, columnList, filePath string,
	colTypes []ColumnTyper,
) (string, []string, bool) {
	if len(colTypes) == 0 {
		return "", nil, false
	}

	databaseTypeNames := make([]string, len(colTypes))
	for i, colType := range colTypes {
		exactColType, ok := colType.(sqlcore.ExactColumnTyper)
		if !ok {
			return "", nil, false
		}
		databaseTypeName, ok := exactColType.ExactDatabaseTypeName()
		if !ok {
			return "", nil, false
		}
		databaseTypeNames[i] = databaseTypeName
	}
	suffix, ok := postgresBinaryInsertSuffix(filePath, databaseTypeNames)
	if !ok {
		return "", nil, false
	}

	target := tableName
	if columnList != "" {
		target += " " + columnList
	}
	return "INSERT INTO " + target + suffix, databaseTypeNames, true
}

// rejectCopy reports a COPY the server refused before running anything.
func (c *clientConn) rejectCopy(start time.Time, query, code, msg string) error {
	c.sendError("ERROR", code, msg)
	c.setTxError()
	c.logQuery(start, query, query, "COPY", 0, 0, code, msg, "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopy handles COPY TO STDOUT and COPY FROM STDIN commands
func (c *clientConn) handleCopy(query, upperQuery string) error {
	start := time.Now()

	stmt, err := parseClientCopyStatement(query)
	if err != nil {
		code, msg := errorResponseFor(err, "42601", fmt.Sprintf("invalid COPY statement: %v", err))
		return c.rejectCopy(start, query, code, msg)
	}
	switch stmt.kind {
	case copyKindToStdout:
		return c.handleCopyOut(query, upperQuery)
	case copyKindFromStdin:
		return c.handleCopyIn(query, upperQuery)
	}

	// Other COPY commands (COPY ... TO a cloud object store, COPY ... FROM a
	// file, COPY FROM DATABASE) run as written. The gate already applied the
	// client statement policy to the client's text; apply it again to the text
	// that runs, which is not always the same string (transpiled queries).
	toks, err := tokenizeSQL(duckdbParserView(query))
	if err == nil {
		err = checkClientStatementPolicy(toks)
	}
	if err != nil {
		return c.rejectCopy(start, query, "42501", err.Error())
	}
	ctx, cleanup := c.queryContext()
	defer cleanup()
	workerStatement := workerStatementWithQuery(workerOriginClient, workerOperationCopyDirect, query)
	queryStart := time.Now()
	var workerRows int64
	c.logWorkerStatementStarted(workerStatement)
	result, err := c.executor.ExecContext(ctx, query)
	var rowsAffected int64
	if result != nil {
		rowsAffected, _ = result.RowsAffected()
	}
	workerRows = rowsAffected
	c.logWorkerStatementFinished(workerStatement, queryStart, workerRows, err)
	if err != nil {
		errCode := "42000"
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, 0, errCode, errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowsAffected))
	c.logQuery(start, query, query, "COPY", 0, rowsAffected, "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopyOut handles COPY ... TO STDOUT
func (c *clientConn) handleCopyOut(query, upperQuery string) error {
	start := time.Now()
	stmt, err := parseClientCopyStatement(query)
	if err != nil || stmt.kind != copyKindToStdout {
		errMsg := "Invalid COPY TO STDOUT syntax"
		if err != nil {
			errMsg += ": " + err.Error()
		}
		code, msg := errorResponseFor(err, "42601", errMsg)
		return c.rejectCopy(start, query, code, msg)
	}
	copyOpts := copyToOptionsFor(stmt)

	// The source is a query in parentheses or a validated table and column list.
	sourceIsQuery := stmt.isQuery
	selectQuery := copyOutSelectQuery(stmt)
	originalSelectQuery := selectQuery

	// The rewritten SELECT is what runs, so it passes the gate itself.
	if err := CheckBlockedFunctionsAllowing(selectQuery, c.federatedCatalogs()); err != nil {
		code, msg := errorResponseFor(err, "42501", err.Error())
		return c.rejectCopy(start, query, code, msg)
	}

	// Transpile the inner SELECT to handle schema mappings (e.g., public -> main)
	// The outer COPY statement may not have been transpiled if pg_query can't parse
	// the full COPY syntax (e.g., FORMAT "binary").
	// Skip for passthrough users who send DuckDB-native SQL.
	if !c.passthrough {
		tr := c.newTranspiler(false)
		result, err := tr.Transpile(selectQuery)
		if code, msg, ok := parserRejection(err); ok {
			// Never fall back to running the untranspiled query.
			c.sendError("ERROR", code, msg)
			c.setTxError()
			c.logQuery(start, query, query, "COPY", 0, 0, code, msg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		if err == nil && !result.FallbackToNative {
			selectQuery = result.SQL
		}
	}
	if selectQuery != originalSelectQuery {
		if err := CheckBlockedFunctionsAllowing(selectQuery, c.federatedCatalogs()); err != nil {
			code, msg := errorResponseFor(err, "42501", err.Error())
			return c.rejectCopy(start, query, code, msg)
		}
	}

	workerStart := time.Now()
	var workerRows int64
	var workerErr error
	workerStatement := generatedWorkerStatement(
		workerOriginCopy,
		workerOperationCopyOutSelect,
		"source_kind", "table",
	)
	if sourceIsQuery {
		workerOrigin := workerOriginForQueries(originalSelectQuery, selectQuery, selectQuery)
		workerStatement = workerStatementForQuery(
			workerOrigin,
			workerOperationCopyOutSelect,
			selectQuery,
			"source_kind", "query",
		)
	}
	c.logWorkerStatementStarted(workerStatement)
	defer func() {
		c.logWorkerStatementFinished(workerStatement, workerStart, workerRows, workerErr)
	}()
	// One statement context for the whole COPY TO: the driving SELECT is the
	// statement, and the timeout bounds it end to end. The disconnect monitor
	// is safe here — COPY TO STDOUT only writes, it never reads the wire.
	ctx, cleanup := c.queryContext()
	defer cleanup()
	rows, err := c.executor.QueryContext(ctx, selectQuery)
	if err != nil {
		workerErr = err
		errCode := "42000"
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		} else {
			c.logger().Error("COPY TO query failed.", "query", selectQuery, "error", err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, 0, errCode, errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		workerErr = err
		c.logger().Error("COPY TO failed to get columns.", "query", selectQuery, "error", err)
		c.sendError("ERROR", "42000", err.Error())
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, 0, "42000", err.Error(), "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	if copyOpts.IsBinary {
		return c.handleCopyOutBinary(query, rows, cols, &workerErr, &workerRows)
	}

	// Get column types for JSON-aware formatting
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		workerErr = err
		c.sendError("ERROR", "42000", err.Error())
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, 0, "42000", err.Error(), "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	typeOIDs := make([]int32, len(colTypes))
	for i, ct := range colTypes {
		typeOIDs[i] = getTypeInfo(ct).OID
	}

	// Text/CSV options
	delimiter := copyOpts.Delimiter

	// Send CopyOutResponse (text format)
	if err := wire.WriteCopyOutResponse(c.writer, int16(len(cols)), true); err != nil {
		return err
	}
	_ = c.flushWriter()

	// Send header if CSV with HEADER
	if copyOpts.HasHeader {
		header := strings.Join(cols, delimiter) + "\n"
		if err := wire.WriteCopyData(c.writer, []byte(header)); err != nil {
			return err
		}
	}

	// Send data rows
	rowCount := 0
	for rows.Next() {
		values := make([]interface{}, len(cols))
		valuePtrs := make([]interface{}, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			workerErr = err
			c.sendError("ERROR", "42000", err.Error())
			c.logQuery(start, query, query, "COPY", 0, int64(rowCount), "42000", err.Error(), "simple")
			break
		}

		// Format row as tab/comma separated values
		var rowData []string
		for i, v := range values {
			if typeOIDs[i] == OidJSON || typeOIDs[i] == OidJSONB {
				rowData = append(rowData, string(encodeJSON(v)))
			} else {
				rowData = append(rowData, c.formatCopyValue(v))
			}
		}
		line := strings.Join(rowData, delimiter) + "\n"
		if err := wire.WriteCopyData(c.writer, []byte(line)); err != nil {
			return err
		}
		rowCount++
	}
	workerRows = int64(rowCount)

	if err := rows.Err(); err != nil {
		workerErr = err
		errCode := "42000"
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, int64(rowCount), errCode, errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	// Send CopyDone
	if err := wire.WriteCopyDone(c.writer); err != nil {
		return err
	}

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(start, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopyOutBinary handles COPY ... TO STDOUT (FORMAT binary)
// Implements PostgreSQL's binary COPY format: header, binary-encoded tuples, trailer.
// Sends one CopyData message per tuple, with header prepended to the first tuple
// and trailer appended to the last, matching how clients like DuckDB's postgres
// extension consume binary COPY streams via PQgetCopyData.
func (c *clientConn) handleCopyOutBinary(query string, rows RowSet, cols []string, workerErr *error, workerRows *int64) error {
	rowCount := 0
	defer func() {
		if workerRows != nil {
			*workerRows = int64(rowCount)
		}
	}()
	start := time.Now()
	colTypes, err := rows.ColumnTypes()
	if err != nil {
		if workerErr != nil {
			*workerErr = err
		}
		c.sendError("ERROR", "42000", err.Error())
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, 0, "42000", err.Error(), "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	// Get type OIDs for each column
	typeOIDs := make([]int32, len(colTypes))
	for i, ct := range colTypes {
		typeOIDs[i] = getTypeInfo(ct).OID
	}

	// Send CopyOutResponse (binary format)
	if err := wire.WriteCopyOutResponse(c.writer, int16(len(cols)), false); err != nil {
		return err
	}
	_ = c.flushWriter()

	// Binary COPY header (19 bytes)
	binaryHeader := []byte{
		'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xFF, '\r', '\n', 0x00,
		0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00,
	}

	// encodeTuple encodes a single tuple in PostgreSQL binary COPY format
	encodeTuple := func(values []interface{}) []byte {
		var buf bytes.Buffer
		_ = binary.Write(&buf, binary.BigEndian, int16(len(values)))
		for i, v := range values {
			if v == nil {
				_ = binary.Write(&buf, binary.BigEndian, int32(-1))
			} else {
				data := encodeBinary(v, typeOIDs[i])
				if data == nil {
					_ = binary.Write(&buf, binary.BigEndian, int32(-1))
				} else {
					_ = binary.Write(&buf, binary.BigEndian, int32(len(data)))
					buf.Write(data)
				}
			}
		}
		return buf.Bytes()
	}

	// Send each tuple as its own CopyData message.
	// The header is prepended to the first tuple's message.
	firstRow := true
	for rows.Next() {
		values := make([]interface{}, len(cols))
		valuePtrs := make([]interface{}, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			if workerErr != nil {
				*workerErr = err
			}
			c.sendError("ERROR", "42000", err.Error())
			c.setTxError()
			c.logQuery(start, query, query, "COPY", 0, int64(rowCount), "42000", err.Error(), "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}

		tupleBytes := encodeTuple(values)

		if firstRow {
			// First CopyData message: header + tuple
			msg := make([]byte, 0, int64(len(binaryHeader))+int64(len(tupleBytes)))
			msg = append(msg, binaryHeader...)
			msg = append(msg, tupleBytes...)
			if err := wire.WriteCopyData(c.writer, msg); err != nil {
				return err
			}
			firstRow = false
		} else {
			if err := wire.WriteCopyData(c.writer, tupleBytes); err != nil {
				return err
			}
		}
		rowCount++
	}

	if err := rows.Err(); err != nil {
		if workerErr != nil {
			*workerErr = err
		}
		errCode := "42000"
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		c.logQuery(start, query, query, "COPY", 0, int64(rowCount), errCode, errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	// If no rows, still need to send header + trailer
	if firstRow {
		// No rows at all: send header + trailer in one message
		msg := make([]byte, 0, len(binaryHeader)+2)
		msg = append(msg, binaryHeader...)
		msg = append(msg, 0xFF, 0xFF) // trailer: -1 as int16
		if err := wire.WriteCopyData(c.writer, msg); err != nil {
			return err
		}
	} else {
		// Send trailer as its own CopyData message
		if err := wire.WriteCopyData(c.writer, []byte{0xFF, 0xFF}); err != nil {
			return err
		}
	}
	// Send CopyDone
	if err := wire.WriteCopyDone(c.writer); err != nil {
		return err
	}

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(start, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopyIn handles COPY ... FROM STDIN
func (c *clientConn) handleCopyIn(query, upperQuery string) error {
	copyStartTime := time.Now()
	c.logger().Debug("COPY FROM STDIN starting.", "query", query)

	// Parse COPY options using the helper function
	// The table and column list are validated identifiers from here on: they
	// go into the schema probe, the COPY template and the fallback INSERTs.
	opts, err := ParseCopyFromOptions(query)
	if err != nil {
		code, msg := errorResponseFor(err, "42601", fmt.Sprintf("Invalid COPY FROM STDIN syntax: %v", err))
		return c.rejectCopy(copyStartTime, query, code, msg)
	}

	tableName := opts.TableName
	columnList := opts.ColumnList
	c.logger().Debug("COPY FROM STDIN parsed.", "table", tableName, "column_list_specified", columnList != "", "binary", opts.IsBinary)

	// One statement context for the whole COPY: schema probe, data receive,
	// and the load itself. The timeout therefore bounds the statement end to
	// end — including a load that wedges in the engine. NO disconnect monitor
	// (queryContextForCursor): the loop below reads CopyData messages inline
	// from c.reader, which would race the monitor's Peek. Cancellation still
	// registers, so CancelRequest reaches the probe and the load; it cannot
	// interrupt a blocked wire read, same as before.
	ctx, cleanup := c.queryContextForCursor()
	defer cleanup()

	// Get column info. If a column list is specified, query only those columns
	// in the specified order to match the binary data field order.
	var colQuery string
	if columnList != "" {
		// columnList is "(col1, col2, ...)" — use it in SELECT to get types in COPY order
		colQuery = fmt.Sprintf("SELECT %s FROM %s LIMIT 0", columnList[1:len(columnList)-1], tableName)
	} else {
		colQuery = fmt.Sprintf("SELECT * FROM %s LIMIT 0", tableName)
	}
	probeStatement := generatedWorkerStatement(
		workerOriginCopy,
		workerOperationCopySchemaProbe,
		"column_list_specified", columnList != "",
	)
	probeStart := time.Now()
	c.logWorkerStatementStarted(probeStatement)
	testRows, err := c.executor.QueryContext(ctx, colQuery)
	if err != nil {
		c.logWorkerStatementFinished(probeStatement, probeStart, 0, err)
		if c.isCallerCancellation(err) {
			errMsg := c.cancellationMessage(err)
			c.sendError("ERROR", "57014", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		c.logger().Error("COPY FROM table check failed.", "table", tableName, "error", err)
		errMsg := fmt.Sprintf("relation \"%s\" does not exist", tableName)
		c.sendError("ERROR", "42P01", errMsg)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "42P01", errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	cols, columnsErr := testRows.Columns()
	colTypes, columnTypesErr := testRows.ColumnTypes()
	closeErr := testRows.Close()
	probeErr := columnsErr
	if probeErr == nil {
		probeErr = columnTypesErr
	}
	if probeErr == nil {
		probeErr = closeErr
	}
	c.logWorkerStatementFinished(probeStatement, probeStart, 0, probeErr)

	// Remote workers can ingest PostgreSQL's binary COPY file format natively.
	// Ship the opaque CopyData bytes through the existing worker spool path and
	// let DuckDB decode them there. Local/process executors retain the legacy Go
	// decoder because they do not have the worker's required-extension contract.
	if opts.IsBinary {
		if streamer, ok := c.executor.(sqlcore.CopyFromStdinExecutor); ok {
			if len(cols) == len(colTypes) {
				if copySQL, databaseTypeNames, supported := buildDuckDBBinaryInsertSQL(
					tableName,
					columnList,
					flightclient.CopyFromStdinPathPlaceholder,
					colTypes,
				); supported {
					if err := wire.WriteCopyInResponse(c.writer, int16(len(cols)), false); err != nil {
						return err
					}
					_ = c.flushWriter()
					c.logger().Debug("COPY FROM STDIN binary: sent CopyInResponse, streaming to worker.")
					request := sqlcore.CopyFromStdinRequest{
						SQLTemplate:                     copySQL,
						PostgresBinaryDatabaseTypeNames: databaseTypeNames,
					}
					return c.handleCopyInRemoteStreaming(ctx, query, request, true, copyStartTime, streamer)
				}
			}
		}
		return c.handleCopyInBinary(ctx, query, opts, cols, colTypes)
	}

	// Check for BLOB columns. DuckDB's CSV parser cannot handle raw binary data
	// in BLOB columns — it auto-detects the type but fails to parse the bytes.
	// Fall back to in-process CSV parsing with batched INSERT for these tables.
	var blobColIndices []int
	for i, ct := range colTypes {
		if ct.DatabaseTypeName() == "BLOB" {
			blobColIndices = append(blobColIndices, i)
		}
	}
	if len(blobColIndices) > 0 {
		c.logger().Debug("COPY FROM STDIN: table has BLOB columns, using CSV parse fallback.", "blob_columns", len(blobColIndices))
		return c.handleCopyInCSVWithBlob(ctx, query, opts, cols, colTypes, blobColIndices)
	}

	// Send CopyInResponse
	if err := wire.WriteCopyInResponse(c.writer, int16(len(cols)), true); err != nil {
		return err
	}
	_ = c.flushWriter()
	c.logger().Debug("COPY FROM STDIN sent CopyInResponse, waiting for data.")

	// Remote-worker (Flight) executors implement CopyFromStdinExecutor so the
	// CSV bytes are streamed to the worker pod via DoPut and spooled to the
	// worker's filesystem there. The legacy local-tempfile path below works
	// only when CP and worker share a filesystem (standalone / process
	// backend), so prefer the streaming path when it's available.
	if streamer, ok := c.executor.(sqlcore.CopyFromStdinExecutor); ok {
		copySQL := BuildDuckDBCopyFromSQL(tableName, columnList, flightclient.CopyFromStdinPathPlaceholder, opts)
		return c.handleCopyInRemoteStreaming(ctx, query, sqlcore.CopyFromStdinRequest{SQLTemplate: copySQL}, false, copyStartTime, streamer)
	}

	// Create temp file upfront in the dedicated copy_spool directory (which is
	// allowlisted under enable_external_access = false, unlike /tmp) and stream
	// data directly to it (avoids memory buffering). This approach leverages
	// DuckDB's highly optimized CSV parser which handles type conversions
	// automatically and can load millions of rows in seconds.
	var spoolDir string
	if c.server != nil {
		var dirErr error
		spoolDir, dirErr = EnsureCopySpoolDir(c.server.cfg)
		if dirErr != nil {
			c.logger().Error("COPY FROM STDIN failed to create copy spool directory.", "error", dirErr)
			errMsg := fmt.Sprintf("failed to create temp file: %v", dirErr)
			c.sendError("ERROR", "58000", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "58000", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
	}
	tmpFile, err := os.CreateTemp(spoolDir, "duckgres-copy-*.csv")
	if err != nil {
		c.logger().Error("COPY FROM STDIN failed to create temp file.", "error", err)
		errMsg := fmt.Sprintf("failed to create temp file: %v", err)
		c.sendError("ERROR", "58000", errMsg)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "58000", errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	tmpPath := tmpFile.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	// Stream COPY data directly to temp file (no memory buffering)
	rowCount := 0
	dataReceiveStart := time.Now()
	r := c.newCopyDataReader(ctx, false)
	bytesWritten, copyErr := io.Copy(tmpFile, r)
	if handled, retErr := c.endCopyReceive(r, query, copyStartTime, int64(rowCount)); handled {
		_ = tmpFile.Close()
		return retErr
	}
	if copyErr != nil {
		// The reader ended cleanly, so this is the spool file write failing.
		c.logger().Error("COPY FROM STDIN failed to write to temp file.", "error", copyErr)
		_ = tmpFile.Close()
		errMsg := fmt.Sprintf("failed to write to temp file: %v", copyErr)
		c.sendError("ERROR", "58000", errMsg)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "58000", errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	_ = tmpFile.Close()
	dataReceiveElapsed := time.Since(dataReceiveStart)
	c.logger().Debug("COPY FROM STDIN CopyDone received.", "bytes", bytesWritten, "duration", dataReceiveElapsed)

	// Build DuckDB COPY FROM statement using the helper function
	copySQL := BuildDuckDBCopyFromSQL(tableName, columnList, tmpPath, opts)

	c.logger().Debug("COPY FROM STDIN executing native DuckDB COPY.", "column_list_specified", columnList != "")
	loadStart := time.Now()

	// The generated local-file COPY must not be presented as client SQL.
	workerStatement := generatedWorkerStatement(
		workerOriginCopy,
		workerOperationCopyFromStdinNative,
		"column_list_specified", columnList != "",
	)
	c.logWorkerStatementStarted(workerStatement)
	result, err := c.executor.ExecContext(ctx, copySQL)
	var copyRowsAffected int64
	if result != nil {
		copyRowsAffected, _ = result.RowsAffected()
	}
	c.logWorkerStatementFinished(workerStatement, loadStart, copyRowsAffected, err)
	if err != nil {
		if c.isCallerCancellation(err) {
			errMsg := c.cancellationMessage(err)
			c.sendError("ERROR", "57014", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "57014", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		c.logger().Error("COPY FROM STDIN DuckDB COPY failed.", "error", err)
		errMsg := fmt.Sprintf("COPY failed: %v", err)
		c.sendError("ERROR", "22P02", errMsg)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "22P02", errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	rowCount = int(copyRowsAffected)

	totalElapsed := time.Since(copyStartTime)
	loadElapsed := time.Since(loadStart)
	c.logger().Info("COPY FROM STDIN completed.", "rows", rowCount, "total_duration", totalElapsed, "load_duration", loadElapsed)

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopyInRemoteStreaming handles COPY FROM STDIN when the executor is
// remote (e.g. Flight, multitenant K8s worker). The control plane does not
// share a filesystem with the worker pod, so the legacy "spool to local
// /tmp, run COPY FROM <path>" approach fails with "No files found". This
// path streams the wire CopyData bytes through the executor's
// CopyFromStdin method, which ships them to the worker via Flight DoPut
// and runs the COPY against a worker-local spool file.
func (c *clientConn) handleCopyInRemoteStreaming(
	ctx context.Context,
	query string,
	request sqlcore.CopyFromStdinRequest,
	binary bool,
	copyStartTime time.Time,
	streamer sqlcore.CopyFromStdinExecutor,
) error {
	c.logger().Debug("COPY FROM STDIN streaming to remote worker.", "binary", binary)

	r := c.newCopyDataReader(ctx, binary)

	loadStart := time.Now()
	workerStatement := generatedWorkerStatement(
		workerOriginCopy,
		workerOperationCopyFromStdinStream,
		"binary", binary,
	)
	c.logWorkerStatementStarted(workerStatement)
	rowCount, err := streamer.CopyFromStdin(ctx, request, r)
	c.logWorkerStatementFinished(workerStatement, loadStart, rowCount, err)

	// On wire-level CopyFail / unexpected message / statement cancel, the
	// reader returns a non-EOF error so the streamer aborts the gRPC stream
	// (its deferred cancel() prevents the worker from running COPY on
	// partial bytes). endCopyReceive surfaces the precise cause from the
	// reader's sticky state; it also discards the rest of a CopyData body the
	// upload stopped reading after a worker-side failure.
	if handled, retErr := c.endCopyReceive(r, query, copyStartTime, 0); handled {
		return retErr
	}
	if err != nil {
		if c.isCallerCancellation(err) {
			errMsg := c.cancellationMessage(err)
			c.sendError("ERROR", "57014", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		c.logger().Error("COPY FROM STDIN remote streaming failed.", "error", err)
		errMsg := fmt.Sprintf("COPY failed: %v", err)
		c.sendError("ERROR", "22P02", errMsg)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "22P02", errMsg, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	totalElapsed := time.Since(copyStartTime)
	loadElapsed := time.Since(loadStart)
	c.logger().Info("COPY FROM STDIN completed (remote streaming).", "rows", rowCount, "bytes", r.bytesRead,
		"total_duration", totalElapsed, "load_duration", loadElapsed)

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(copyStartTime, query, query, "COPY", 0, rowCount, "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// errCopyAborted is returned from copyDataWireReader.Read when the client
// signalled CopyFail, sent an unexpected wire message mid-stream, or the
// statement was cancelled. The streamer propagates this; the deferred gRPC
// context cancel then fires, which causes the worker's Recv to fail with
// Canceled and skip running the partially-uploaded COPY. Callers inspect the
// reader's sticky state (failure) to decide the client-facing error.
var errCopyAborted = errors.New("copy data stream aborted")

// copyDataWireReader adapts the PostgreSQL wire CopyData stream into an
// io.Reader. Every COPY FROM STDIN receive path reads through it: the local
// spool file, the remote-worker upload and the in-process fallbacks.
//
//   - CopyData bodies are streamed straight into the caller's buffer, so no
//     frame is ever held in memory as a whole, whatever its size.
//   - CopyDone           → io.EOF (clean end-of-stream)
//   - CopyFail           → errCopyAborted, with cancelled / cancelMsg sticky
//   - Flush, Sync        → ignored, as PostgreSQL does during COPY IN
//   - other message      → errCopyAborted, with protoErr sticky (its body is
//     discarded unread)
//   - statement cancel/timeout at a message boundary → errCopyAborted, with
//     ctxErr sticky
//   - framing violation  → sticky fatal error; the connection must close
//   - wire transport err → a sticky non-EOF error; transport EOF before
//     CopyDone is io.ErrUnexpectedEOF
//
// Each read waits at most until the earlier of the statement deadline and a
// refreshed idle deadline, and a statement cancel interrupts a blocked read.
//
// Returning a non-EOF error on cancellation matters for correctness:
// if the reader pretended cancellation was a clean EOF, the streamer would
// CloseSend cleanly and the worker would happily run COPY on the partial
// bytes already received.
type copyDataWireReader struct {
	c   *clientConn
	ctx context.Context // statement context; nil disables cancellation checks
	// binary keeps every CopyData byte opaque. In text mode only, PostgreSQL
	// clients may send the legacy end marker before CopyDone.
	binary bool

	remaining int    // unread body bytes of the current CopyData message
	small     []byte // body of a short CopyData message read to check for the end marker
	bytesRead int64

	stopInterrupt func() bool
	// deadlineMu orders the cancel hook against armDeadline and finish, so
	// a cancel is never overwritten by a fresh deadline and never lands
	// after the receive has ended.
	deadlineMu       sync.Mutex
	interruptStopped bool

	done         bool
	cancelled    bool
	cancelMsg    string
	protoErr     string
	ctxErr       error
	fatalErr     error // framing violation: connection must close
	transportErr error
}

// newCopyDataReader starts receiving COPY data for a statement running under
// ctx. Callers must call finish before writing their response.
func (c *clientConn) newCopyDataReader(ctx context.Context, binary bool) *copyDataWireReader {
	r := &copyDataWireReader{c: c, ctx: ctx, binary: binary}
	if ctx != nil && c.conn != nil {
		conn := c.conn
		// A cancel or deadline interrupts a blocked read; the reader then
		// finds ctx done and stops at the message boundary.
		r.stopInterrupt = context.AfterFunc(ctx, func() {
			r.deadlineMu.Lock()
			defer r.deadlineMu.Unlock()
			if !r.interruptStopped {
				_ = conn.SetReadDeadline(time.Unix(1, 0))
			}
		})
	}
	return r
}

// armDeadline bounds the next read by the earlier of the statement deadline
// and a refreshed idle deadline.
func (r *copyDataWireReader) armDeadline() {
	c := r.c
	if c.conn == nil {
		return
	}
	r.deadlineMu.Lock()
	defer r.deadlineMu.Unlock()
	if r.ctx != nil && r.ctx.Err() != nil {
		// Cancelled since the last check: keep the read interrupted.
		_ = c.conn.SetReadDeadline(time.Unix(1, 0))
		return
	}
	var deadline time.Time
	if c.server != nil {
		if idle := c.effectiveIdleTimeout(); idle > 0 {
			deadline = time.Now().Add(idle)
		}
	}
	if r.ctx != nil {
		if d, ok := r.ctx.Deadline(); ok && (deadline.IsZero() || d.Before(deadline)) {
			deadline = d
		}
	}
	_ = c.conn.SetReadDeadline(deadline)
}

// statementDone reports the statement context's error, treating a read that
// timed out at the statement deadline as that deadline.
func (r *copyDataWireReader) statementDone() error {
	if r.ctx == nil {
		return nil
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if d, ok := r.ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}

func isNetTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

// fail records a transport error (or the statement's cancellation, if that
// is what interrupted the read) and returns the error Read reports.
func (r *copyDataWireReader) fail(err error) error {
	r.done = true
	if isNetTimeout(err) {
		if ctxErr := r.statementDone(); ctxErr != nil {
			r.ctxErr = ctxErr
			return errCopyAborted
		}
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		// The binary file trailer is part of CopyData; only a frontend
		// CopyDone successfully terminates PostgreSQL COPY-in mode.
		r.transportErr = fmt.Errorf("copy stream ended before CopyDone: %w", io.ErrUnexpectedEOF)
	} else {
		r.transportErr = err
	}
	return r.transportErr
}

func (r *copyDataWireReader) stickyErr() error {
	switch {
	case r.fatalErr != nil:
		return r.fatalErr
	case r.transportErr != nil:
		return r.transportErr
	case r.cancelled || r.protoErr != "" || r.ctxErr != nil:
		return errCopyAborted
	}
	return io.EOF
}

// nextMessage reads message headers until a CopyData body is pending or the
// stream ends. Called only at a message boundary.
func (r *copyDataWireReader) nextMessage() error {
	c := r.c
	for {
		if err := r.statementDone(); err != nil {
			r.done = true
			r.ctxErr = err
			return errCopyAborted
		}
		r.armDeadline()
		// Wait for the next message without consuming it, so a cancel or
		// deadline that interrupts the wait leaves the stream at a boundary.
		if _, err := c.reader.Peek(1); err != nil {
			return r.fail(err)
		}
		hdr, err := wire.ReadMessageHeader(c.reader)
		if err != nil {
			var frameErr *wire.FrameError
			if errors.As(err, &frameErr) {
				r.done = true
				r.fatalErr = err
				return err
			}
			// A partial header cannot be resumed even when the statement
			// was cancelled meanwhile.
			r.done = true
			r.transportErr = fmt.Errorf("reading COPY message header: %w", err)
			return r.transportErr
		}
		switch hdr.Type {
		case wire.MsgCopyData:
			if !r.binary && (hdr.BodyLen == 2 || hdr.BodyLen == 3) {
				// Skip the PostgreSQL text COPY end-of-data marker (\.\n).
				var marker [3]byte
				if _, err := io.ReadFull(c.reader, marker[:hdr.BodyLen]); err != nil {
					return r.fail(err)
				}
				if marker[0] == '\\' && marker[1] == '.' && (hdr.BodyLen == 2 || marker[2] == '\n') {
					continue
				}
				r.small = append(r.small[:0], marker[:hdr.BodyLen]...)
				return nil
			}
			if hdr.BodyLen == 0 {
				continue
			}
			r.remaining = hdr.BodyLen
			return nil
		case wire.MsgCopyDone, wire.MsgCopyFail, wire.MsgFlush, wire.MsgSync:
			if hdr.Length() > wire.MaxSmallMessageLength {
				r.done = true
				r.fatalErr = &wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: wire.MaxSmallMessageLength, Reason: "invalid message length"}
				return r.fatalErr
			}
			body, err := wire.ReadMessageBody(c.reader, hdr.BodyLen)
			if err != nil {
				return r.fail(err)
			}
			switch hdr.Type {
			case wire.MsgCopyDone:
				r.done = true
				return io.EOF
			case wire.MsgCopyFail:
				r.done = true
				r.cancelled = true
				r.cancelMsg = string(bytes.TrimRight(body, "\x00"))
				return errCopyAborted
			}
			// Flush and Sync are ignored during COPY IN.
			continue
		default:
			// The unexpected message is consumed but not executed, like
			// PostgreSQL. Its body is discarded within the framing limits.
			if fe := frontendFramingViolation(c, hdr); fe != nil {
				r.done = true
				r.fatalErr = fe
				return fe
			}
			if err := wire.DiscardMessageBody(c.reader, hdr.BodyLen); err != nil {
				return r.fail(err)
			}
			r.done = true
			r.protoErr = fmt.Sprintf("unexpected message type during COPY: %c", hdr.Type)
			return errCopyAborted
		}
	}
}

func (r *copyDataWireReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for r.remaining == 0 && len(r.small) == 0 {
		if r.done {
			return 0, r.stickyErr()
		}
		if err := r.nextMessage(); err != nil {
			return 0, err
		}
	}
	if len(r.small) > 0 {
		n := copy(p, r.small)
		r.small = r.small[n:]
		r.bytesRead += int64(n)
		return n, nil
	}
	if len(p) > r.remaining {
		p = p[:r.remaining]
	}
	r.armDeadline()
	n, err := r.c.reader.Read(p)
	r.remaining -= n
	r.bytesRead += int64(n)
	if err != nil {
		return n, r.fail(err)
	}
	return n, nil
}

// failure classifies how the stream ended early, or returns nil for a clean
// CopyDone (or a stream the consumer stopped reading on its own).
func (r *copyDataWireReader) failure() *copyReceiveFailure {
	switch {
	case r.fatalErr != nil:
		return &copyReceiveFailure{fatal: true, err: r.fatalErr}
	case r.transportErr != nil:
		return &copyReceiveFailure{transport: true, err: r.transportErr}
	case r.cancelled:
		return &copyReceiveFailure{code: "57014", message: fmt.Sprintf("COPY failed: %s", r.cancelMsg)}
	case r.protoErr != "":
		return &copyReceiveFailure{code: "08P01", message: r.protoErr}
	case r.ctxErr != nil:
		return &copyReceiveFailure{code: "57014", message: r.c.cancellationMessage(r.ctxErr), err: r.ctxErr}
	}
	return nil
}

// finish ends the receive: it stops the cancel hook, discards the rest of a
// CopyData body the consumer stopped reading mid-way (within a fixed time
// bound) and returns the read deadline to the idle policy. An error means
// the stream could not be resynchronized and the connection must close.
func (r *copyDataWireReader) finish() error {
	r.deadlineMu.Lock()
	r.interruptStopped = true
	r.deadlineMu.Unlock()
	if r.stopInterrupt != nil {
		r.stopInterrupt()
		r.stopInterrupt = nil
	}
	r.small = nil
	if r.remaining > 0 && r.transportErr == nil && r.fatalErr == nil {
		n := r.remaining
		r.remaining = 0
		if err := r.c.drainRefusedBody(n); err != nil {
			r.transportErr = err
			return err
		}
		return nil
	}
	r.c.restoreIdleReadDeadline()
	if r.transportErr != nil {
		return r.transportErr
	}
	if r.fatalErr != nil {
		return r.fatalErr
	}
	return nil
}

// copyReceiveFailure is a COPY receive that ended without CopyDone.
type copyReceiveFailure struct {
	code, message string
	err           error
	fatal         bool // framing violation: FATAL 08P01, close
	transport     bool // connection lost or unsynchronized: close
}

// frontendFramingViolation checks a message header against the per-type
// framing limits of the established-session message loop.
func frontendFramingViolation(c *clientConn, hdr wire.MessageHeader) *wire.FrameError {
	switch wire.ClassifyFrontendMessage(hdr.Type) {
	case wire.FrontendMessageSmall:
		if hdr.Length() > wire.MaxSmallMessageLength {
			return &wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: wire.MaxSmallMessageLength, Reason: "invalid message length"}
		}
	case wire.FrontendMessageStatement:
		if _, ceiling := c.wireMessageLimits(); hdr.Length() > ceiling {
			return &wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Limit: ceiling, Reason: "invalid message length"}
		}
	case wire.FrontendMessageCopyData:
	default:
		return &wire.FrameError{Type: hdr.Type, Length: hdr.Length(), Reason: "invalid frontend message type"}
	}
	return nil
}

// endCopyReceive finishes r and, when the receive failed, reports it. It
// returns handled=true when the caller must return retErr without writing
// its own response: either the failure was reported with ReadyForQuery, or
// the connection must close (retErr non-nil).
func (c *clientConn) endCopyReceive(r *copyDataWireReader, query string, copyStartTime time.Time, rows int64) (handled bool, retErr error) {
	finishErr := r.finish()
	failure := r.failure()
	if failure == nil && finishErr != nil {
		failure = &copyReceiveFailure{transport: true, err: finishErr}
	}
	if failure == nil {
		return false, nil
	}
	switch {
	case failure.fatal:
		c.sendError("FATAL", "08P01", fmt.Sprintf("invalid message during COPY: %v", failure.err))
		return true, fmt.Errorf("%w: %v", errConnectionFatal, failure.err)
	case failure.transport:
		c.logger().Error("COPY FROM STDIN error reading message.", "error", failure.err)
		if errors.Is(failure.err, io.ErrUnexpectedEOF) {
			// The client went away mid-COPY: report it (best effort) and let
			// the message loop see the closed stream on its next read.
			errMsg := fmt.Sprintf("COPY failed: %v", failure.err)
			c.sendError("ERROR", "08P01", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, rows, "08P01", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return true, nil
		}
		return true, failure.err
	}
	if finishErr != nil {
		// The failure itself is recoverable, but the rest of a CopyData body
		// could not be discarded in time: the stream is unsynchronized.
		c.logger().Error("COPY FROM STDIN could not discard pending input.", "error", finishErr)
		return true, finishErr
	}
	c.sendError("ERROR", failure.code, failure.message)
	c.setTxError()
	c.logQuery(copyStartTime, query, query, "COPY", 0, rows, failure.code, failure.message, "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return true, nil
}

// handleCopyInCSVWithBlob handles COPY FROM STDIN for tables that contain BLOB columns.
// DuckDB's native CSV COPY cannot handle raw binary data in BLOB columns because it
// auto-detects the type and fails to parse the bytes. This method parses the CSV in Go,
// converts BLOB column values to []byte, and uses batched INSERT statements.
//
// The input is buffered whole, so the buffer, the decoded rows and each
// generated INSERT batch are charged to the session's protocol memory
// (copyFallbackMemory); a load that does not fit fails with 54000/53200.
func (c *clientConn) handleCopyInCSVWithBlob(ctx context.Context, query string, opts *CopyFromOptions, cols []string, colTypes []ColumnTyper, blobColIndices []int) error {
	copyStartTime := time.Now()

	// Build a set for O(1) BLOB column index lookup
	isBlobCol := make(map[int]bool, len(blobColIndices))
	for _, idx := range blobColIndices {
		isBlobCol[idx] = true
	}

	// Send CopyInResponse (text format)
	if err := wire.WriteCopyInResponse(c.writer, int16(len(cols)), true); err != nil {
		return err
	}
	_ = c.flushWriter()

	mem := &copyFallbackMemory{c: c}
	defer mem.releaseAll()

	// Buffer all CopyData messages into memory (we need to parse CSV, not stream to file)
	r := c.newCopyDataReader(ctx, false)
	data, readErr := mem.readAll(r)
	if handled, retErr := c.endCopyReceive(r, query, copyStartTime, 0); handled {
		return retErr
	}
	if readErr != nil {
		return c.failCopyFallback(query, copyStartTime, readErr)
	}
	c.logger().Debug("COPY FROM STDIN (BLOB fallback) CopyDone received.", "bytes", len(data), "duration", time.Since(copyStartTime))

	// Parse CSV from the buffered data
	csvReader := csv.NewReader(bytes.NewReader(data))
	csvReader.Comma = rune(opts.Delimiter[0])
	csvReader.LazyQuotes = true
	csvReader.FieldsPerRecord = -1 // field count is checked below, with a clear error

	// Skip header row if present
	if opts.HasHeader {
		if _, err := csvReader.Read(); err != nil && !errors.Is(err, io.EOF) {
			return c.failCopyFallback(query, copyStartTime, fmt.Errorf("error reading CSV header: %w", err))
		}
	}

	// Parse all rows and convert BLOB columns to []byte. A malformed record
	// fails the whole COPY, as in PostgreSQL; nothing is skipped silently.
	var rows [][]interface{}
	for {
		record, err := csvReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return c.failCopyFallback(query, copyStartTime, fmt.Errorf("invalid CSV input: %w", err))
		}
		if len(record) != len(cols) {
			line, _ := csvReader.FieldPos(0)
			return c.failCopyFallback(query, copyStartTime, fmt.Errorf("invalid CSV input: line %d has %d fields, expected %d", line, len(record), len(cols)))
		}
		row := make([]interface{}, len(cols))
		rowBytes := copyFallbackRowOverhead(len(cols))
		for j, field := range record {
			if field == opts.NullString {
				row[j] = nil
			} else if isBlobCol[j] {
				row[j] = []byte(field)
			} else {
				row[j] = field
			}
			rowBytes += int64(len(field))
		}
		if err := mem.reserve(rowBytes); err != nil {
			return c.failCopyFallback(query, copyStartTime, err)
		}
		rows = append(rows, row)
	}
	// The decoded rows own copies of every field; the raw input is no longer
	// needed.
	mem.releaseInput()

	if len(rows) == 0 {
		_ = c.writeCommandComplete("COPY 0")
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "", "", "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	loadStart := time.Now()
	rowCount, err := c.batchInsertRows(ctx, opts.TableName, opts.ColumnList, cols, rows, mem)
	if err != nil {
		if c.isCallerCancellation(err) {
			errMsg := c.cancellationMessage(err)
			c.sendError("ERROR", "57014", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "57014", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		c.logger().Error("COPY FROM STDIN (BLOB fallback) INSERT failed.", "error", err)
		return c.failCopyFallback(query, copyStartTime, err)
	}

	totalElapsed := time.Since(copyStartTime)
	loadElapsed := time.Since(loadStart)
	c.logger().Info("COPY FROM STDIN (BLOB fallback) completed.", "rows", rowCount, "total_duration", totalElapsed, "load_duration", loadElapsed)

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// handleCopyInBinary handles COPY ... FROM STDIN with binary format.
// It parses the PostgreSQL binary COPY format, decodes each field, and INSERTs rows.
// Like the BLOB fallback, its buffer, decoded rows and generated batches are
// charged to the session's protocol memory.
func (c *clientConn) handleCopyInBinary(ctx context.Context, query string, opts *CopyFromOptions, cols []string, colTypes []ColumnTyper) error {
	copyStartTime := time.Now()

	// Get type OIDs for decoding
	typeOIDs := make([]int32, len(colTypes))
	for i, ct := range colTypes {
		typeOIDs[i] = getTypeInfo(ct).OID
	}

	// Send CopyInResponse (binary format)
	if err := wire.WriteCopyInResponse(c.writer, int16(len(cols)), false); err != nil {
		return err
	}
	_ = c.flushWriter()
	c.logger().Debug("COPY FROM STDIN binary: sent CopyInResponse.")

	mem := &copyFallbackMemory{c: c}
	defer mem.releaseAll()

	// Collect all CopyData messages into a buffer
	r := c.newCopyDataReader(ctx, true)
	data, readErr := mem.readAll(r)
	if handled, retErr := c.endCopyReceive(r, query, copyStartTime, 0); handled {
		return retErr
	}
	if readErr != nil {
		return c.failCopyFallback(query, copyStartTime, readErr)
	}
	inputBytes := len(data)

	// Parse binary data and insert rows
	rowCount, err := c.parseBinaryCopyAndInsert(ctx, data, opts.TableName, opts.ColumnList, cols, typeOIDs, mem)
	if err != nil {
		if c.isCallerCancellation(err) {
			errMsg := c.cancellationMessage(err)
			c.sendError("ERROR", "57014", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		c.logger().Error("COPY FROM STDIN binary: parse/insert failed.", "error", err)
		return c.failCopyFallback(query, copyStartTime, err)
	}

	elapsed := time.Since(copyStartTime)
	c.logger().Info("COPY FROM STDIN binary completed.", "rows", rowCount, "bytes", inputBytes, "duration", elapsed)

	_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
	c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// failCopyFallback reports a failed fallback COPY: a memory admission
// refusal keeps its SQLSTATE (54000/53200), a refused argument substitution
// keeps its own (copyLoadErrorCode), anything else is a data error (22P02).
// The transaction fails and ReadyForQuery follows; any COPY input still in
// flight is discarded by the message loop.
func (c *clientConn) failCopyFallback(query string, copyStartTime time.Time, err error) error {
	code, errMsg := copyLoadErrorCode(err), fmt.Sprintf("COPY failed: %v", err)
	var limitErr *protocolLimitError
	if errors.As(err, &limitErr) {
		code, errMsg = limitErr.Code, fmt.Sprintf("COPY failed: %s", limitErr.Message)
	}
	c.sendError("ERROR", code, errMsg)
	c.setTxError()
	c.logQuery(copyStartTime, query, query, "COPY", 0, 0, code, errMsg, "simple")
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// copyFallbackMemory charges a fallback COPY's buffered input, decoded rows
// and generated INSERT batches to the session's protocol memory (and through
// it the organization and process budgets). Everything is returned when the
// COPY ends.
type copyFallbackMemory struct {
	c       *clientConn
	charged int64
	input   int64 // part of charged held by the input buffer
}

const copyFallbackMinGrowth = 64 << 10

func copyFallbackRowOverhead(numCols int) int64 {
	return sliceElemOverhead + int64(numCols)*decodedCellOverhead
}

func (m *copyFallbackMemory) reserve(n int64) error {
	if err := m.c.reserveSessionBytes(n); err != nil {
		return err
	}
	m.charged += n
	return nil
}

func (m *copyFallbackMemory) release(n int64) {
	if n > m.charged {
		n = m.charged
	}
	m.c.releaseSessionBytes(n)
	m.charged -= n
}

func (m *copyFallbackMemory) releaseInput() {
	m.release(m.input)
	m.input = 0
}

func (m *copyFallbackMemory) releaseAll() {
	m.release(m.charged)
	m.input = 0
}

// readAll buffers the COPY input, charging the buffer's capacity before each
// growth. It stops with the admission error once the input no longer fits;
// the caller still finishes the reader.
func (m *copyFallbackMemory) readAll(r *copyDataWireReader) ([]byte, error) {
	var data []byte
	for {
		if len(data) == cap(data) {
			grow := cap(data)
			if grow < copyFallbackMinGrowth {
				grow = copyFallbackMinGrowth
			}
			if err := m.reserve(int64(grow)); err != nil {
				if grow == copyFallbackMinGrowth {
					return nil, err
				}
				// Near the limit: grow in small steps instead of doubling.
				grow = copyFallbackMinGrowth
				if err := m.reserve(int64(grow)); err != nil {
					return nil, err
				}
			}
			m.input += int64(grow)
			grown := make([]byte, len(data), cap(data)+grow)
			copy(grown, data)
			data = grown
		}
		n, err := r.Read(data[len(data):cap(data)])
		data = data[:len(data)+n]
		if errors.Is(err, io.EOF) {
			return data, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// copyFallbackBatchSize is the maximum number of rows per generated INSERT.
const copyFallbackBatchSize = 1000

// copyFallbackBatchLiteralBytes caps the estimated size of one generated
// INSERT with its arguments inlined as SQL literals, as remote executors
// send it (see flightclient.ArgLiteralSizeBound). A row whose own estimate
// is larger is sent in a batch of its own and admitted (or refused) by the
// protocol memory limits. Variable so tests can lower it.
var copyFallbackBatchLiteralBytes int64 = 2 << 20

// copyFallbackPlaceholderBytes bounds one "$N, " placeholder in the
// generated INSERT template.
const copyFallbackPlaceholderBytes = 16

// copyFallbackRowLiteralBytes estimates a row's share of a generated INSERT
// with its arguments inlined as SQL literals: the "(...), " template plus
// every argument's literal.
func copyFallbackRowLiteralBytes(row []interface{}) int64 {
	n := int64(4) + int64(len(row))*copyFallbackPlaceholderBytes
	for _, v := range row {
		n += flightclient.ArgLiteralSizeBound(v)
	}
	return n
}

// copyFallbackBatch is one generated INSERT: rows[start:end], whose
// arguments inline to an estimated literalBytes.
type copyFallbackBatch struct {
	start, end   int
	literalBytes int64
}

// planCopyFallbackBatches splits rows into INSERT batches of at most
// copyFallbackBatchSize rows and, unless a single row is larger on its own,
// at most copyFallbackBatchLiteralBytes of estimated inlined literals.
func planCopyFallbackBatches(rows [][]interface{}) []copyFallbackBatch {
	var batches []copyFallbackBatch
	cur := copyFallbackBatch{}
	for i, row := range rows {
		n := copyFallbackRowLiteralBytes(row)
		if i > cur.start && (i-cur.start >= copyFallbackBatchSize || cur.literalBytes+n > copyFallbackBatchLiteralBytes) {
			cur.end = i
			batches = append(batches, cur)
			cur = copyFallbackBatch{start: i}
		}
		cur.literalBytes += n
	}
	if len(rows) > cur.start {
		cur.end = len(rows)
		batches = append(batches, cur)
	}
	return batches
}

// batchInsertRows inserts rows using batched multi-row INSERT statements.
// Used by the COPY fallbacks. Batches are bounded by row count and by the
// estimated size of the statement with its arguments inlined as literals.
// Each batch's generated SQL, arguments and inlined form (the rendered
// statement and its encoded request) are charged to mem before it runs and
// returned after.
//
// More than one batch outside a transaction block runs inside a transaction
// this function owns, so a failure (or cancellation) part-way leaves nothing
// behind, as a single COPY would. Inside the client's transaction block the
// batches simply join it and the caller fails the transaction on error.
func (c *clientConn) batchInsertRows(ctx context.Context, tableName, columnList string, cols []string, rows [][]interface{}, mem *copyFallbackMemory) (rowCount int, retErr error) {
	numCols := len(cols)
	batches := planCopyFallbackBatches(rows)

	colNames := columnList
	if colNames == "" {
		quotedCols := make([]string, numCols)
		for i, col := range cols {
			quotedCols[i] = quoteSQLIdentifier(col)
		}
		colNames = "(" + strings.Join(quotedCols, ", ") + ")"
	}

	if len(batches) > 1 && c.txStatus == txStatusIdle {
		if err := c.execCopyFallbackTxControl(ctx, "BEGIN"); err != nil {
			return 0, fmt.Errorf("failed to start COPY transaction: %w", err)
		}
		committed := false
		defer func() {
			if committed {
				return
			}
			// Roll back on a context that outlives a cancelled statement.
			rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := c.execCopyFallbackTxControl(rbCtx, "ROLLBACK"); err != nil {
				c.logger().Error("COPY FROM STDIN fallback rollback failed.", "error", err)
			}
			rowCount = 0
		}()
		defer func() {
			if retErr != nil {
				return
			}
			if err := c.execCopyFallbackTxControl(ctx, "COMMIT"); err != nil {
				retErr = fmt.Errorf("failed to commit COPY transaction: %w", err)
				return
			}
			committed = true
		}()
	}

	for _, b := range batches {
		start, end := b.start, b.end
		batch := rows[start:end]

		var valueClauses []string
		var args []interface{}
		paramIdx := 1
		for _, row := range batch {
			placeholders := make([]string, numCols)
			for j := range row {
				placeholders[j] = fmt.Sprintf("$%d", paramIdx)
				args = append(args, row[j])
				paramIdx++
			}
			valueClauses = append(valueClauses, "("+strings.Join(placeholders, ", ")+")")
		}

		insertSQL := fmt.Sprintf("INSERT INTO %s %s VALUES %s",
			tableName, colNames, strings.Join(valueClauses, ", "))
		batchBytes := int64(2*len(insertSQL)) + int64(len(args))*decodedCellOverhead + 2*b.literalBytes
		if mem != nil {
			if err := mem.reserve(batchBytes); err != nil {
				return rowCount, err
			}
		}

		// Each generated fallback batch is a physical worker statement. Never
		// attach the generated INSERT, placeholders, identifiers, or arguments
		// to logs that can be confused with the client-authored COPY.
		workerStatement := generatedWorkerStatement(
			workerOriginCopyFallback,
			workerOperationCopyFallbackBatch,
			"row_start", start+1,
			"row_end", end,
			"batch_size", len(batch),
			"column_count", numCols,
			"parameter_count", len(args),
		)
		batchStart := time.Now()
		c.logWorkerStatementStarted(workerStatement)
		result, err := c.executor.ExecContext(ctx, insertSQL, args...)
		var rowsAff int64
		if result != nil {
			rowsAff, _ = result.RowsAffected()
		}
		c.logWorkerStatementFinished(workerStatement, batchStart, rowsAff, err)
		if mem != nil {
			mem.release(batchBytes)
		}
		if err != nil {
			if c.isCallerCancellation(err) {
				return rowCount, err
			}
			return rowCount, fmt.Errorf("batch INSERT failed at rows %d-%d: %w", start+1, start+len(batch), err)
		}
		rowCount += len(batch)
	}

	return rowCount, nil
}

// execCopyFallbackTxControl runs BEGIN/COMMIT/ROLLBACK for a multi-batch
// fallback COPY. It is logged as generated COPY work, separate from the
// batches themselves.
func (c *clientConn) execCopyFallbackTxControl(ctx context.Context, stmt string) error {
	workerStatement := generatedWorkerStatement(workerOriginCopy, workerOperationCopyFallbackTx, "statement", stmt)
	start := time.Now()
	c.logWorkerStatementStarted(workerStatement)
	_, err := c.executor.ExecContext(ctx, stmt)
	c.logWorkerStatementFinished(workerStatement, start, 0, err)
	return err
}

// parseBinaryCopyAndInsert parses PostgreSQL binary COPY format data and
// inserts the rows with batched multi-row INSERT statements on the session's
// own connection, so the load stays inside the client's transaction and
// statement context. Decoded rows are charged to mem; the raw input is
// released once decoded.
func (c *clientConn) parseBinaryCopyAndInsert(ctx context.Context, data []byte, tableName, columnList string, cols []string, typeOIDs []int32, mem *copyFallbackMemory) (int, error) {
	offset := 0

	// Validate and skip header (19+ bytes)
	// Signature: "PGCOPY\n\377\r\n\0" (11 bytes)
	if len(data) < 19 {
		return 0, fmt.Errorf("binary COPY data too short for header")
	}
	expectedSig := []byte{'P', 'G', 'C', 'O', 'P', 'Y', '\n', 0xFF, '\r', '\n', 0x00}
	if !bytes.Equal(data[:11], expectedSig) {
		return 0, fmt.Errorf("invalid binary COPY signature")
	}
	offset = 11

	// Flags (4 bytes) and extension area length (4 bytes)
	offset += 4
	extLen := binary.BigEndian.Uint32(data[offset:])
	offset += 4
	if uint64(extLen) > uint64(len(data)-offset) {
		return 0, fmt.Errorf("truncated binary COPY header extension")
	}
	offset += int(extLen) // skip extension area

	numCols := len(cols)

	// Parse all rows from binary data first
	var rows [][]interface{}
	sawTrailer := false
	for offset < len(data) {
		if offset+2 > len(data) {
			return len(rows), fmt.Errorf("truncated binary COPY data at tuple header")
		}

		fieldCount := int16(binary.BigEndian.Uint16(data[offset:]))
		offset += 2

		// Trailer: field count of -1
		if fieldCount == -1 {
			sawTrailer = true
			break
		}

		if int(fieldCount) != numCols {
			return len(rows), fmt.Errorf("binary COPY field count mismatch: got %d, expected %d", fieldCount, numCols)
		}

		if err := mem.reserve(copyFallbackRowOverhead(numCols)); err != nil {
			return len(rows), err
		}
		values := make([]interface{}, numCols)
		for i := 0; i < numCols; i++ {
			if offset+4 > len(data) {
				return len(rows), fmt.Errorf("truncated binary COPY data at field %d length", i)
			}

			fieldLen := int32(binary.BigEndian.Uint32(data[offset:]))
			offset += 4

			switch {
			case fieldLen == -1:
				values[i] = nil // NULL
			case fieldLen < 0:
				// -1 is the only valid negative length.
				return len(rows), fmt.Errorf("invalid binary COPY field %d length %d", i, fieldLen)
			default:
				if int64(fieldLen) > int64(len(data)-offset) {
					return len(rows), fmt.Errorf("truncated binary COPY data at field %d data", i)
				}
				fieldData := data[offset : offset+int(fieldLen)]
				offset += int(fieldLen)

				var decoded any
				var err error
				oid := typeOIDs[i]
				if oid == OidNumeric {
					decoded, err = decodeNumericWithAdmission(fieldData, mem.reserve)
				} else if err = mem.reserve(int64(fieldLen)); err == nil {
					decoded, err = decodeBinaryCopy(fieldData, oid)
				}
				if err != nil {
					return len(rows), fmt.Errorf("failed to decode field %d (OID %d, %d bytes): %w", i, oid, fieldLen, err)
				}
				if raw, ok := decoded.([]byte); ok {
					decoded = bytes.Clone(raw) // bytea decodes as a view of the input
				}
				values[i] = decoded
			}
		}
		rows = append(rows, values)
	}
	if sawTrailer && offset != len(data) {
		return len(rows), fmt.Errorf("binary COPY data continues after the file trailer")
	}

	// Decoded values do not alias the input; drop it before inserting.
	mem.releaseInput()

	if len(rows) == 0 {
		return 0, nil
	}

	return c.batchInsertRows(ctx, tableName, columnList, cols, rows, mem)
}

// decodeBinaryCopy decodes a binary COPY field, using field length to resolve type ambiguity.
// DuckDB's postgres extension may send different integer widths than what the table OID suggests.
func decodeBinaryCopy(data []byte, oid int32) (interface{}, error) {
	if data == nil {
		return nil, nil
	}

	// Zero-length fields: return empty string for text types, empty bytes for bytea, nil for others
	if len(data) == 0 {
		switch oid {
		case OidText, OidVarchar, OidBpchar, OidName, OidJSON, OidJSONB:
			return "", nil
		case OidBytea:
			return []byte{}, nil
		default:
			return nil, nil
		}
	}

	switch oid {
	case OidBool:
		return decodeBool(data)
	case OidInt2, OidInt4, OidInt8, OidOid:
		// Use field length to determine actual integer width
		switch len(data) {
		case 2:
			return decodeInt2(data)
		case 4:
			return decodeInt4(data)
		case 8:
			return decodeInt8(data)
		default:
			return string(data), nil
		}
	case OidFloat4:
		if len(data) == 8 {
			return decodeFloat8(data)
		}
		return decodeFloat4(data)
	case OidFloat8:
		if len(data) == 4 {
			return decodeFloat4(data)
		}
		return decodeFloat8(data)
	case OidNumeric:
		return decodeNumeric(data)
	case OidDate:
		return decodeDate(data)
	case OidTimestamp, OidTimestamptz:
		return decodeTimestamp(data)
	case OidTime:
		return decodeTime(data)
	case OidInterval:
		return decodeInterval(data)
	case OidUUID:
		return decodeUUID(data)
	case OidBytea:
		return data, nil
	default:
		// For text, varchar, and unknown types, return as string
		return string(data), nil
	}
}

// formatCopyValue formats a value for COPY output
func (c *clientConn) formatCopyValue(v interface{}) string {
	if v == nil {
		return "\\N"
	}
	switch val := v.(type) {
	case []any:
		return formatArrayValue(val)
	case map[string]any:
		return formatMapValue(val)
	case arrowmap.OrderedMapValue:
		return formatOrderedMapValue(val)
	default:
		return fmt.Sprintf("%v", val)
	}
}

// parseCopyLine parses a line of COPY input
func (c *clientConn) parseCopyLine(line, delimiter string) []string {
	// Use encoding/csv for proper handling of quoted values
	reader := csv.NewReader(strings.NewReader(line))
	reader.Comma = rune(delimiter[0])
	reader.LazyQuotes = true // Be lenient with quotes

	fields, err := reader.Read()
	if err != nil {
		// Fall back to simple split if CSV parsing fails
		return strings.Split(line, delimiter)
	}
	return fields
}

// copyLoadErrorCode is the SQLSTATE for a failed COPY FROM load: the
// state of a refused argument substitution when that is the cause (for
// example a NUL byte in a text value), 22P02 otherwise.
func copyLoadErrorCode(err error) string {
	if code, _, ok := paramErrorState(err); ok {
		return code
	}
	return "22P02"
}

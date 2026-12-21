package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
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
	copyDataMessages := 0
	bytesWritten := int64(0)
	dataReceiveStart := time.Now()

	for {
		c.armIdleReadDeadline() // per-message: don't kill an actively-streaming COPY
		msgType, body, err := wire.ReadMessage(c.reader)
		if err != nil {
			c.logger().Error("COPY FROM STDIN error reading message.", "error", err)
			_ = tmpFile.Close()
			return err
		}

		switch msgType {
		case wire.MsgCopyData:
			// Skip the PostgreSQL text COPY end-of-data marker (\.\n).
			// Some clients send this as a CopyData message before CopyDone.
			if (len(body) == 3 && body[0] == '\\' && body[1] == '.' && body[2] == '\n') ||
				(len(body) == 2 && body[0] == '\\' && body[1] == '.') {
				continue
			}
			n, err := tmpFile.Write(body)
			if err != nil {
				c.logger().Error("COPY FROM STDIN failed to write to temp file.", "error", err)
				_ = tmpFile.Close()
				errMsg := fmt.Sprintf("failed to write to temp file: %v", err)
				c.sendError("ERROR", "58000", errMsg)
				c.setTxError()
				c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "58000", errMsg, "simple")
				_ = c.writeReadyForQuery(c.txStatus)
				_ = c.flushWriter()
				return nil
			}
			bytesWritten += int64(n)
			copyDataMessages++
			if copyDataMessages%10000 == 0 {
				c.logger().Debug("COPY FROM STDIN progress.", "messages", copyDataMessages, "bytes", bytesWritten)
			}

		case wire.MsgCopyDone:
			_ = tmpFile.Close()
			dataReceiveElapsed := time.Since(dataReceiveStart)
			c.logger().Debug("COPY FROM STDIN CopyDone received.", "messages", copyDataMessages, "bytes", bytesWritten, "duration", dataReceiveElapsed)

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

		case wire.MsgCopyFail:
			// Client cancelled COPY
			errMsg := string(bytes.TrimRight(body, "\x00"))
			exception := fmt.Sprintf("COPY failed: %s", errMsg)
			c.sendError("ERROR", "57014", exception)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "57014", exception, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil

		default:
			errMsg := fmt.Sprintf("unexpected message type during COPY: %c", msgType)
			c.sendError("ERROR", "08P01", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "08P01", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
	}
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

	r := &copyDataWireReader{c: c, binary: binary}

	loadStart := time.Now()
	workerStatement := generatedWorkerStatement(
		workerOriginCopy,
		workerOperationCopyFromStdinStream,
		"binary", binary,
	)
	c.logWorkerStatementStarted(workerStatement)
	rowCount, err := streamer.CopyFromStdin(ctx, request, r)
	c.logWorkerStatementFinished(workerStatement, loadStart, rowCount, err)

	// On wire-level CopyFail / unexpected message, the reader returns a
	// non-EOF error so the streamer aborts the gRPC stream (its deferred
	// cancel() prevents the worker from running COPY on partial bytes).
	// We then surface the precise cause via the sticky flags below before
	// falling through to the generic transport-error branch.
	if r.cancelled {
		exception := fmt.Sprintf("COPY failed: %s", r.cancelMsg)
		c.sendError("ERROR", "57014", exception)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", exception, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	if r.protoErr != "" {
		c.sendError("ERROR", "08P01", r.protoErr)
		c.setTxError()
		c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "08P01", r.protoErr, "simple")
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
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
// signalled CopyFail or sent an unexpected wire message mid-stream. The
// streamer propagates this; the deferred gRPC context cancel then fires,
// which causes the worker's Recv to fail with Canceled and skip running
// the partially-uploaded COPY. handleCopyInRemoteStreaming inspects the
// reader's sticky flags to decide the client-facing error code (57014 for
// cancellation vs 08P01 for protocol error).
var errCopyAborted = errors.New("copy data stream aborted")

// copyDataWireReader adapts the PostgreSQL wire CopyData stream into an
// io.Reader so it can be fed straight into a remote-worker upload. Behavior:
//   - CopyDone           → io.EOF (clean end-of-stream)
//   - CopyFail           → errCopyAborted, with cancelled / cancelMsg sticky
//   - unexpected message → errCopyAborted, with protoErr sticky
//   - wire transport err → a sticky non-EOF error; transport EOF before
//     CopyDone is io.ErrUnexpectedEOF
//
// Returning a non-EOF error on cancellation matters for correctness:
// if the reader pretended cancellation was a clean EOF, the streamer would
// CloseSend cleanly and the worker would happily run COPY on the partial
// bytes already received.
type copyDataWireReader struct {
	c *clientConn
	// binary keeps every CopyData byte opaque. In text mode only, PostgreSQL
	// clients may send the legacy end marker before CopyDone.
	binary bool

	pending   []byte
	bytesRead int64

	done         bool
	cancelled    bool
	cancelMsg    string
	protoErr     string
	transportErr error
}

func (r *copyDataWireReader) Read(p []byte) (int, error) {
	for len(r.pending) == 0 {
		if r.done {
			if r.transportErr != nil {
				return 0, r.transportErr
			}
			if r.cancelled || r.protoErr != "" {
				return 0, errCopyAborted
			}
			return 0, io.EOF
		}
		r.c.armIdleReadDeadline() // per-message: don't kill an actively-streaming COPY
		msgType, body, err := wire.ReadMessage(r.c.reader)
		if err != nil {
			r.done = true
			if errors.Is(err, io.EOF) {
				// The binary file trailer is part of CopyData; only a frontend
				// CopyDone successfully terminates PostgreSQL COPY-in mode.
				r.transportErr = fmt.Errorf("copy stream ended before CopyDone: %w", io.ErrUnexpectedEOF)
			} else {
				r.transportErr = err
			}
			return 0, r.transportErr
		}
		switch msgType {
		case wire.MsgCopyData:
			// Skip the PostgreSQL text COPY end-of-data marker (\.\n).
			if !r.binary && ((len(body) == 3 && body[0] == '\\' && body[1] == '.' && body[2] == '\n') ||
				(len(body) == 2 && body[0] == '\\' && body[1] == '.')) {
				continue
			}
			r.pending = body
		case wire.MsgCopyDone:
			r.done = true
			return 0, io.EOF
		case wire.MsgCopyFail:
			r.done = true
			r.cancelled = true
			r.cancelMsg = string(bytes.TrimRight(body, "\x00"))
			return 0, errCopyAborted
		default:
			r.done = true
			r.protoErr = fmt.Sprintf("unexpected message type during COPY: %c", msgType)
			return 0, errCopyAborted
		}
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	r.bytesRead += int64(n)
	return n, nil
}

// handleCopyInCSVWithBlob handles COPY FROM STDIN for tables that contain BLOB columns.
// DuckDB's native CSV COPY cannot handle raw binary data in BLOB columns because it
// auto-detects the type and fails to parse the bytes. This method parses the CSV in Go,
// converts BLOB column values to []byte, and uses batched INSERT statements.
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

	// Buffer all CopyData messages into memory (we need to parse CSV, not stream to file)
	var buf bytes.Buffer
	for {
		c.armIdleReadDeadline() // per-message: don't kill an actively-streaming COPY
		msgType, body, err := wire.ReadMessage(c.reader)
		if err != nil {
			return err
		}

		switch msgType {
		case wire.MsgCopyData:
			// Skip end-of-data marker
			if (len(body) == 3 && body[0] == '\\' && body[1] == '.' && body[2] == '\n') ||
				(len(body) == 2 && body[0] == '\\' && body[1] == '.') {
				continue
			}
			buf.Write(body)

		case wire.MsgCopyDone:
			dataReceiveElapsed := time.Since(copyStartTime)
			c.logger().Debug("COPY FROM STDIN (BLOB fallback) CopyDone received.", "bytes", buf.Len(), "duration", dataReceiveElapsed)

			// Parse CSV from the buffered data
			csvReader := csv.NewReader(&buf)
			csvReader.Comma = rune(opts.Delimiter[0])
			csvReader.LazyQuotes = true

			// Skip header row if present
			if opts.HasHeader {
				if _, err := csvReader.Read(); err != nil {
					errMsg := fmt.Sprintf("COPY failed: error reading CSV header: %v", err)
					c.sendError("ERROR", "22P02", errMsg)
					c.setTxError()
					c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "22P02", errMsg, "simple")
					_ = c.writeReadyForQuery(c.txStatus)
					_ = c.flushWriter()
					return nil
				}
			}

			// Parse all rows and convert BLOB columns to []byte
			var rows [][]interface{}
			for {
				record, err := csvReader.Read()
				if err != nil {
					break // EOF or error — stop reading
				}
				if len(record) != len(cols) {
					c.logger().Warn("COPY FROM STDIN (BLOB fallback) skipping row with wrong field count.", "expected", len(cols), "got", len(record))
					continue
				}
				row := make([]interface{}, len(cols))
				for j, field := range record {
					if field == opts.NullString {
						row[j] = nil
					} else if isBlobCol[j] {
						row[j] = []byte(field)
					} else {
						row[j] = field
					}
				}
				rows = append(rows, row)
			}

			if len(rows) == 0 {
				_ = c.writeCommandComplete("COPY 0")
				c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "", "", "simple")
				_ = c.writeReadyForQuery(c.txStatus)
				_ = c.flushWriter()
				return nil
			}

			loadStart := time.Now()
			rowCount, err := c.batchInsertRows(ctx, opts.TableName, opts.ColumnList, cols, rows)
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
				errMsg := fmt.Sprintf("COPY failed: %v", err)
				c.sendError("ERROR", "22P02", errMsg)
				c.setTxError()
				c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "22P02", errMsg, "simple")
				_ = c.writeReadyForQuery(c.txStatus)
				_ = c.flushWriter()
				return nil
			}

			totalElapsed := time.Since(copyStartTime)
			loadElapsed := time.Since(loadStart)
			c.logger().Info("COPY FROM STDIN (BLOB fallback) completed.", "rows", rowCount, "total_duration", totalElapsed, "load_duration", loadElapsed)

			_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil

		case wire.MsgCopyFail:
			errMsg := string(bytes.TrimRight(body, "\x00"))
			exception := fmt.Sprintf("COPY failed: %s", errMsg)
			c.sendError("ERROR", "57014", exception)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", exception, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil

		default:
			errMsg := fmt.Sprintf("unexpected message type during COPY: %c", msgType)
			c.sendError("ERROR", "08P01", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "08P01", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
	}
}

// handleCopyInBinary handles COPY ... FROM STDIN with binary format.
// It parses the PostgreSQL binary COPY format, decodes each field, and INSERTs rows.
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

	// Collect all CopyData messages into a buffer
	var buf bytes.Buffer
	for {
		c.armIdleReadDeadline() // per-message: don't kill an actively-streaming COPY
		msgType, body, err := wire.ReadMessage(c.reader)
		if err != nil {
			c.logger().Error("COPY FROM STDIN binary: error reading message.", "error", err)
			return err
		}

		switch msgType {
		case wire.MsgCopyData:
			buf.Write(body)

		case wire.MsgCopyDone:
			// Parse binary data and insert rows
			data := buf.Bytes()
			rowCount, err := c.parseBinaryCopyAndInsert(ctx, data, opts.TableName, opts.ColumnList, cols, typeOIDs)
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
				errMsg := fmt.Sprintf("COPY failed: %v", err)
				c.sendError("ERROR", "22P02", errMsg)
				c.setTxError()
				c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "22P02", errMsg, "simple")
				_ = c.writeReadyForQuery(c.txStatus)
				_ = c.flushWriter()
				return nil
			}

			elapsed := time.Since(copyStartTime)
			c.logger().Info("COPY FROM STDIN binary completed.", "rows", rowCount, "bytes", buf.Len(), "duration", elapsed)

			_ = c.writeCommandComplete(fmt.Sprintf("COPY %d", rowCount))
			c.logQuery(copyStartTime, query, query, "COPY", 0, int64(rowCount), "", "", "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil

		case wire.MsgCopyFail:
			errMsg := string(bytes.TrimRight(body, "\x00"))
			exception := fmt.Sprintf("COPY failed: %s", errMsg)
			c.sendError("ERROR", "57014", exception)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "57014", exception, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil

		default:
			errMsg := fmt.Sprintf("unexpected message type during COPY: %c", msgType)
			c.sendError("ERROR", "08P01", errMsg)
			c.setTxError()
			c.logQuery(copyStartTime, query, query, "COPY", 0, 0, "08P01", errMsg, "simple")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
	}
}

// splitQualifiedName splits a possibly-quoted SQL name like "schema"."table" into parts.
func splitQualifiedName(name string) []string {
	var parts []string
	var current strings.Builder
	inQuotes := false
	for i := 0; i < len(name); i++ {
		if name[i] == '"' {
			inQuotes = !inQuotes
			continue
		}
		if name[i] == '.' && !inQuotes {
			parts = append(parts, current.String())
			current.Reset()
			continue
		}
		current.WriteByte(name[i])
	}
	parts = append(parts, current.String())
	return parts
}

// appendWithDuckDBAppender uses the DuckDB Appender API for fast bulk inserts.
// Only works for full-column inserts (no column subset).
// batchInsertRows inserts rows using batched multi-row INSERT statements.
// Used as fallback when Appender can't be used (column subsets, unsupported types).
func (c *clientConn) batchInsertRows(ctx context.Context, tableName, columnList string, cols []string, rows [][]interface{}) (int, error) {
	const batchSize = 1000
	numCols := len(cols)

	colNames := columnList
	if colNames == "" {
		quotedCols := make([]string, numCols)
		for i, col := range cols {
			quotedCols[i] = quoteSQLIdentifier(col)
		}
		colNames = "(" + strings.Join(quotedCols, ", ") + ")"
	}

	rowCount := 0
	for start := 0; start < len(rows); start += batchSize {
		end := start + batchSize
		if end > len(rows) {
			end = len(rows)
		}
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
		if err != nil {
			return rowCount, fmt.Errorf("batch INSERT failed at rows %d-%d: %v", start+1, start+len(batch), err)
		}
		rowCount += len(batch)
	}

	return rowCount, nil
}

// parseBinaryCopyAndInsert parses PostgreSQL binary COPY format data and inserts rows.
// Uses the DuckDB Appender API for full-column inserts (fast path), falling back to
// batched multi-row INSERT for column subsets or unsupported types.
func (c *clientConn) parseBinaryCopyAndInsert(ctx context.Context, data []byte, tableName, columnList string, cols []string, typeOIDs []int32) (int, error) {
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
	offset += int(extLen) // skip extension area

	numCols := len(cols)

	// Parse all rows from binary data first
	var rows [][]interface{}
	for offset < len(data) {
		if offset+2 > len(data) {
			return len(rows), fmt.Errorf("truncated binary COPY data at tuple header")
		}

		fieldCount := int16(binary.BigEndian.Uint16(data[offset:]))
		offset += 2

		// Trailer: field count of -1
		if fieldCount == -1 {
			break
		}

		if int(fieldCount) != numCols {
			return len(rows), fmt.Errorf("binary COPY field count mismatch: got %d, expected %d", fieldCount, numCols)
		}

		values := make([]interface{}, numCols)
		for i := 0; i < numCols; i++ {
			if offset+4 > len(data) {
				return len(rows), fmt.Errorf("truncated binary COPY data at field %d length", i)
			}

			fieldLen := int32(binary.BigEndian.Uint32(data[offset:]))
			offset += 4

			if fieldLen == -1 {
				values[i] = nil
			} else {
				if offset+int(fieldLen) > len(data) {
					return len(rows), fmt.Errorf("truncated binary COPY data at field %d data", i)
				}
				fieldData := data[offset : offset+int(fieldLen)]
				offset += int(fieldLen)

				decoded, err := decodeBinaryCopy(fieldData, typeOIDs[i])
				if err != nil {
					return len(rows), fmt.Errorf("failed to decode field %d (OID %d, %d bytes): %v", i, typeOIDs[i], fieldLen, err)
				}
				values[i] = decoded
			}
		}
		rows = append(rows, values)
	}

	if len(rows) == 0 {
		return 0, nil
	}

	// Fast path: use Appender for full-column inserts (no column subset)
	if columnList == "" {
		count, err := c.appendWithDuckDBAppender(tableName, rows)
		if err == nil {
			return count, nil
		}
		c.logger().Warn("Appender failed, falling back to batched INSERT.", "table", tableName, "error", err)
	}

	// Fallback: batched multi-row INSERT
	return c.batchInsertRows(ctx, tableName, columnList, cols, rows)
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

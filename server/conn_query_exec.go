package server

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/posthog/duckgres/internal/pgparse"
	"github.com/posthog/duckgres/server/observe"
	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/server/usersecrets"
	"github.com/posthog/duckgres/server/wire"
	"github.com/posthog/duckgres/transpiler"
)

// executeQueryDirect executes a query directly against DuckDB without any transpilation.
// Used for passthrough users who send DuckDB-native SQL.
func (c *clientConn) executeQueryDirect(query, cmdType string) error {
	if !queryReturnsResults(query) {
		// Handle nested BEGIN
		if cmdType == "BEGIN" && c.txStatus == txStatusTransaction {
			c.sendNotice("WARNING", "25001", "there is already a transaction in progress")
			_ = c.writeCommandComplete("BEGIN")
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}

		// Open cursors pin the session's single DuckDB connection — release
		// them before a transaction-end statement needs it.
		c.closeCursorsAtTxEnd(cmdType)

		ctx, cleanup := c.queryContext()
		defer cleanup()

		workerStatement := workerStatementWithQuery(workerOriginClient, workerOperationDirectExec, query)
		queryStart := time.Now()
		var queryRowsAff int64
		var queryFinalErr error
		c.logWorkerStatementStarted(workerStatement)
		defer func() {
			c.logWorkerStatementFinished(workerStatement, queryStart, queryRowsAff, queryFinalErr)
		}()

		runExec := func() (ExecResult, error) {
			return c.executor.ExecContext(ctx, query)
		}

		result, err := runExec()
		if err != nil && c.txStatus == txStatusIdle && isDuckLakeTransactionConflict(err) {
			ducklakeConflictTotal.Inc()
			result, err = retryOnConflict(runExec)
		}
		if err != nil {
			result, err, _ = recoverAbortedTransaction(
				err,
				c.txStatus == txStatusIdle,
				func() error {
					_, rollbackErr := c.executor.ExecContext(context.Background(), "ROLLBACK")
					return rollbackErr
				},
				func() (ExecResult, error) {
					return c.executor.ExecContext(ctx, query)
				},
			)
		}
		if err != nil {
			queryFinalErr = err
			errCode := classifyErrorCode(err)
			errMsg := err.Error()
			if c.isCallerCancellation(err) {
				errCode = "57014"
				errMsg = c.cancellationMessage(err)
			} else {
				c.logQueryError(query, err)
			}
			c.sendError("ERROR", errCode, errMsg)
			c.setTxError()
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}

		if result != nil {
			queryRowsAff, _ = result.RowsAffected()
		}
		c.updateTxStatus(cmdType)
		tag := c.buildCommandTag(cmdType, result)
		_ = c.writeCommandComplete(tag)
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	_, _, _, err := c.executeSelectQuery(
		query,
		cmdType,
		workerStatementWithQuery(workerOriginClient, workerOperationSelect, query),
	)
	return err
}

// rewriteDirectQuery expands a bare `USE ducklake` to its reliable two-part
// `catalog.schema` target. This is NOT logical-name masking — the catalog name
// is real; the rewrite only works around DuckDB's bare-catalog `USE`
// resolution (a bare `USE ducklake` issued while the session is in another
// catalog resolves `ducklake` as a *schema* within that catalog).
//
// A session connected under its org's logical catalog alias (c.database, the
// org's Trino catalog name) may name the catalog either way: the alias is the
// only catalog name such a client ever sees, so `USE <alias>` has to land where
// `USE ducklake` does. That alias was validated against the session's own org
// at connect time, so it can only ever name this session's own catalog.
//
// Any other `USE <name>` and all other statements are passed through unchanged,
// apart from the plain `INSTALL <name>` rewrite in rewriteInstallToLoad, which
// applies to every session.
func (c *clientConn) rewriteDirectQuery(query string) string {
	if rewritten, ok := rewriteInstallToLoad(query); ok {
		return rewritten
	}
	if c == nil || c.server == nil || c.passthrough || !c.catalogUseRewrite {
		return query
	}

	stripped := strings.TrimSpace(stripLeadingComments(query))
	if stripped == "" {
		return query
	}

	hasSemicolon := strings.HasSuffix(stripped, ";")
	trimmed := strings.TrimSpace(strings.TrimSuffix(stripped, ";"))

	if len(trimmed) < len("USE") || !strings.EqualFold(trimmed[:len("USE")], "USE") {
		return query
	}

	target := strings.TrimSpace(trimmed[len("USE"):])
	if target == "" {
		return query
	}

	unquoted := target
	if len(target) >= 2 && target[0] == '"' && target[len(target)-1] == '"' {
		unquoted = strings.ReplaceAll(target[1:len(target)-1], `""`, `"`)
	}

	if !strings.EqualFold(unquoted, physicalDuckLakeCatalog) && !c.namesDuckLakeCatalog(unquoted) {
		return query
	}
	// `USE ducklake` -> ducklake.main (DuckLake's real schema is `main`).
	target2part := physicalDuckLakeCatalog + ".main"

	rewritten := "USE " + target2part
	if hasSemicolon {
		rewritten += ";"
	}
	return rewritten
}

// plainExtensionStatementPattern matches `INSTALL <name>` or `LOAD <name>` with
// a bare or double-quoted identifier and nothing else: no FROM repository,
// VERSION, path, or FORCE. The identifier cannot hold a `;` or a quote, so a
// query that is only such statements can be split on `;`.
var plainExtensionStatementPattern = regexp.MustCompile(`(?i)^(INSTALL|LOAD)\s+(?:([a-z_][a-z0-9_]*)|"([a-z_][a-z0-9_]*)")$`)

// rewriteInstallToLoad turns each plain `INSTALL <name>` into `LOAD <name>`
// when the query contains only plain INSTALL and LOAD statements, for example
// `INSTALL delta; LOAD delta`. DuckDB receives such a query as one native
// string, so the statements are rewritten here, not one by one.
//
// The runtime lockdown leaves the extension directory unwritable, so every
// INSTALL fails, even for an extension that is already loaded. Clients such as
// PostHog's DuckLake copy workflows run `INSTALL x` then `LOAD x` before each
// use. LOAD succeeds only for an extension that is built in or already loaded
// (the bundled set), and otherwise fails with the extension lockdown's own
// error. The rewrite therefore never permits anything that LOAD itself refuses.
func rewriteInstallToLoad(query string) (string, bool) {
	stripped := strings.TrimSpace(stripLeadingComments(query))
	// Every query passes through here: leave before splitting anything else.
	head := strings.ToUpper(stripped[:min(len(stripped), len("INSTALL"))])
	if !strings.HasPrefix(head, "INSTALL") && !strings.HasPrefix(head, "LOAD") {
		return query, false
	}
	trailingSemicolon := strings.HasSuffix(stripped, ";")
	parts := strings.Split(strings.TrimSuffix(stripped, ";"), ";")
	loads := make([]string, 0, len(parts))
	installs := 0
	for _, part := range parts {
		m := plainExtensionStatementPattern.FindStringSubmatch(strings.TrimSpace(part))
		if m == nil {
			return query, false
		}
		if strings.EqualFold(m[1], "INSTALL") {
			installs++
		}
		name := m[2]
		if name == "" {
			name = m[3]
		}
		loads = append(loads, "LOAD "+name)
	}
	if installs == 0 {
		return query, false
	}
	rewritten := strings.Join(loads, "; ")
	if trailingSemicolon {
		rewritten += ";"
	}
	return rewritten, true
}

// namesDuckLakeCatalog reports whether name is this session's logical alias for
// the physical DuckLake catalog. True only when the session actually executes
// against DuckLake and its PG-visible database name differs from the physical
// one — i.e. the control plane accepted an org catalog name at connect. Every
// other session (standalone, plain "ducklake", memory) has no alias, so this is
// false and nothing new is rewritten.
//
// The empty-database guard is load-bearing, not belt-and-braces. `USE ""`
// arrives here as an empty name — rewriteDirectQuery's empty-target check runs
// BEFORE quote-stripping, so `""` passes it and unquotes to "". Without the
// guard, a session whose database is unset matches its own empty name and
// invalid SQL is silently rewritten into `USE ducklake.main`.
//
// TODO: a catalog-qualified `SET search_path = '<alias>.main'` is NOT rewritten
// and fails on the worker, while the physical `'ducklake.main'` works. Neither
// this function nor the transpiler's LogicalCatalogTransform sees it: the
// catalog name sits inside a string literal, not a RangeVar, so the AST pass
// has nothing to match on and this pass only inspects `USE`. Left alone
// deliberately — SQLMesh selects a catalog with `USE <catalog>` as its own
// statement (the path above), and uses search_path only in dbt code it marks
// unsupported. Fix it here if a client ever needs the qualified form.
func (c *clientConn) namesDuckLakeCatalog(name string) bool {
	return c.physicalCatalog == physicalDuckLakeCatalog &&
		c.database != "" &&
		!strings.EqualFold(c.database, physicalDuckLakeCatalog) &&
		strings.EqualFold(c.database, name)
}

// physicalDuckLakeCatalog is the physical catalog name DuckLake is attached as.
const physicalDuckLakeCatalog = "ducklake"

// executeSelectQuery runs a result-returning query against DuckDB and streams results to the client.
// Sends RowDescription, DataRow messages, CommandComplete, and ReadyForQuery.
// Returns the number of rows sent, any SQLSTATE+message sent to the client,
// and any connection-level error.
func (c *clientConn) executeSelectQuery(query string, cmdType string, workerStatements ...workerStatement) (int64, string, string, error) {
	ctx, cleanup := c.queryContext()
	defer cleanup()
	statement := workerStatementWithQuery(workerOriginClient, workerOperationSelect, query)
	if len(workerStatements) > 0 {
		statement = workerStatements[0]
	}

	execStart := time.Now()
	execCtx, execSpan := observe.Tracer().Start(ctx, "duckgres.execute")
	var queryRowsAff int64
	var queryFinalErr error
	c.logWorkerStatementStarted(statement)
	defer func() {
		c.logWorkerStatementFinished(statement, execStart, queryRowsAff, queryFinalErr)
	}()
	runQuery := func() (RowSet, error) {
		return c.executor.QueryContext(ctx, query)
	}

	rows, err := runQuery()
	if err != nil && c.txStatus == txStatusIdle && isDuckLakeTransactionConflict(err) {
		ducklakeConflictTotal.Inc()
		rows, err = retryOnConflict(runQuery)
	}
	if err != nil {
		rows, err, _ = recoverAbortedTransaction(
			err,
			c.txStatus == txStatusIdle,
			func() error {
				_, rollbackErr := c.executor.ExecContext(context.Background(), "ROLLBACK")
				return rollbackErr
			},
			func() (RowSet, error) {
				return c.executor.QueryContext(ctx, query)
			},
		)
	}
	// Exploratory tier: a read that blew the small worker's memory_limit is
	// transparently re-executed on a normal-size worker. Prepare phase only —
	// nothing has been sent to the client yet, so the retry is invisible. Never
	// inside a transaction: the new worker has none of its accumulated state.
	// runQuery reads c.executor at call time, so it targets the new worker.
	if err != nil && c.onExploratoryWorker && isWorkerOutOfMemoryError(err) && c.txStatus == txStatusIdle {
		if escErr := c.escalateWorker(ctx, escalateReasonOOM); escErr != nil {
			queryFinalErr = err
			execSpan.End()
			return 0, "", "", c.failEscalation(query, escErr, err.Error())
		}
		rows, err = runQuery()
	}
	if err != nil {
		c.lastProfilingSummary = observe.EnrichSpanWithProfiling(execCtx, execSpan, execStart, c.executor, c.orgID)
		execSpan.End()
		queryFinalErr = err
		errCode := classifyErrorCode(err)
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		} else {
			c.logQueryError(query, err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return 0, errCode, errMsg, nil
	}
	defer func() {
		_ = rows.Close()
		c.lastProfilingSummary = observe.EnrichSpanWithProfiling(execCtx, execSpan, execStart, c.executor, c.orgID)
		execSpan.End()
	}()

	cols, err := rows.Columns()
	if err != nil {
		queryFinalErr = err
		errCode := "42000"
		errMsg := err.Error()
		if !c.isCallerCancellation(err) {
			c.logQueryError(query, err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return 0, errCode, errMsg, nil
	}

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		queryFinalErr = err
		errCode := "42000"
		errMsg := err.Error()
		if !c.isCallerCancellation(err) {
			c.logQueryError(query, err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return 0, errCode, errMsg, nil
	}

	_, sendSpan := observe.Tracer().Start(ctx, "duckgres.send_results")
	defer sendSpan.End()

	typeOIDs := make([]int32, len(colTypes))
	for i, ct := range colTypes {
		typeOIDs[i] = getTypeInfo(ct).OID
	}

	stream := c.streamSelectRows(rows, cols, colTypes, typeOIDs, true, nil, 0)

	// Exploratory tier: an OOM raised before a SINGLE DataRow reached the
	// client is still re-executable on a normal-size worker — all the client
	// has seen is the RowDescription, which the identical query on the same
	// engine reproduces exactly, so it is deliberately NOT resent. Once rows
	// are out the door the error must surface: a retry cannot un-send them.
	if stream.rowsErr != nil && stream.rowsSent == 0 &&
		c.onExploratoryWorker && isWorkerOutOfMemoryError(stream.rowsErr) && c.txStatus == txStatusIdle {
		oomErr := stream.rowsErr
		_ = rows.Close()
		if escErr := c.escalateWorker(ctx, escalateReasonOOM); escErr != nil {
			queryFinalErr = oomErr
			return 0, "", "", c.failEscalation(query, escErr, oomErr.Error())
		}
		retryRows, retryErr := runQuery()
		if retryErr != nil {
			stream.rowsErr = retryErr
		} else {
			defer func() { _ = retryRows.Close() }()
			stream = c.streamSelectRows(retryRows, cols, colTypes, typeOIDs, false, nil, 0)
		}
	}

	// Mid-stream wire-write failures (sendRowDescription / sendDataRowWithFormats)
	// surface a broken socket — typically the AWS NLB tearing down a stalled
	// connection, or the kernel collapsing the socket after TCP_USER_TIMEOUT.
	// They must route through logQueryError so the SQLSTATE-class severity
	// router fires Error-level "Query execution errored." for alerts.
	// Pre-fix the only signal was Info-level "Worker statement finished." from the
	// deferred lifecycle log, which silently disappears below alerting.
	if stream.writeErr != nil {
		queryFinalErr = stream.writeErr
		if !c.isCallerCancellation(stream.writeErr) {
			c.logQueryError(query, fmt.Errorf("pgwire client write failed %s: %w", stream.writeStage, stream.writeErr))
		}
		return 0, "", "", stream.writeErr
	}

	if stream.scanErr != nil {
		queryFinalErr = stream.scanErr
		errCode := "42000"
		errMsg := stream.scanErr.Error()
		if !c.isCallerCancellation(stream.scanErr) {
			c.logQueryError(query, stream.scanErr)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return 0, errCode, errMsg, nil
	}

	rowCount := stream.rowsSent
	queryRowsAff = int64(rowCount)

	if err := stream.rowsErr; err != nil {
		queryFinalErr = err
		errCode := "42000"
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		} else {
			c.logQueryError(query, err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return 0, errCode, errMsg, nil
	}

	c.updateTxStatus(cmdType)
	tag := buildCommandTagFromRowCount(cmdType, int64(rowCount))
	_ = c.writeCommandComplete(tag)
	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return int64(rowCount), "", "", nil
}

// selectStream is the outcome of streaming one result set to the client.
// Exactly one of scanErr / rowsErr / writeErr is non-nil (or none of them, on
// a clean stream): the three failure modes are kept apart because the caller
// answers them differently — a Scan failure is always 42000 with rowCount
// suppressed, a terminal RowSet error maps a caller cancellation to 57014, and
// a client-write failure is a connection error with no ErrorResponse at all.
type selectStream struct {
	rowsSent int
	scanErr  error
	rowsErr  error
	// writeErr is the RAW pgwire write error (returned to the caller
	// unwrapped, as before); writeStage names where it happened so the caller
	// can reproduce the exact log wording.
	writeErr   error
	writeStage string
	// limitReached is set when maxRows stopped the stream with the rowset not
	// (yet) known to be exhausted — the extended protocol suspends the portal
	// (PortalSuspended) and a later Execute resumes from the same rowset. All
	// three errors are nil when it is set, and rows.Err() has deliberately
	// NOT been consulted: the rowset is still live.
	limitReached bool
}

// streamSelectRows sends (optionally) the RowDescription and then every DataRow
// of rows. Extracted from executeSelectQuery so the exploratory tier can retry
// a zero-row OOM stream on the escalated worker WITHOUT resending
// RowDescription — pass sendRowDesc=false on such a retry.
//
// formats are the Bind result-format codes (nil = all text, the simple-query
// case). maxRows > 0 caps the DataRows sent, for the extended protocol's
// Execute row limit (portal suspension): the limit is checked BEFORE advancing
// the rowset, so a suspended stream never consumes — and loses — the first row
// of the next page. Matching PostgreSQL, the cap suspends even when the rowset
// happens to be exactly exhausted: knowing would mean consuming the next row,
// so the client's follow-up Execute gets 0 rows and the completion instead.
func (c *clientConn) streamSelectRows(rows RowSet, cols []string, colTypes []ColumnTyper, typeOIDs []int32, sendRowDesc bool, formats []int16, maxRows int32) selectStream {
	if sendRowDesc {
		if err := c.sendRowDescription(cols, colTypes); err != nil {
			return selectStream{writeErr: err, writeStage: "sending row description"}
		}
	}

	var out selectStream
	for {
		if maxRows > 0 && int32(out.rowsSent) >= maxRows {
			out.limitReached = true
			return out
		}
		if !rows.Next() {
			break
		}

		values := make([]interface{}, len(cols))
		valuePtrs := make([]interface{}, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			out.scanErr = err
			return out
		}

		if err := c.sendDataRowWithFormats(values, formats, typeOIDs); err != nil {
			out.writeErr = err
			out.writeStage = "during result streaming"
			return out
		}
		out.rowsSent++
	}
	out.rowsErr = rows.Err()
	return out
}

// handleMultiStatementQuery processes multiple semicolon-separated statements
// from a single Q (simple query) message. Per the PostgreSQL wire protocol,
// each statement gets its own RowDescription/DataRow/CommandComplete messages,
// with a single ReadyForQuery at the end. If any statement fails, remaining
// statements are skipped.
func (c *clientConn) handleMultiStatementQuery(query string) error {
	// Re-parse with long identifiers protected so that splitting the batch via
	// Deparse below does not silently truncate names > 63 bytes (see
	// transpiler/longident.go). executeSingleStatement transpiles each
	// statement again, which re-applies the same protection.
	parseSQL, longIdents := transpiler.ProtectLongIdentifiers(query)
	tree, err := pgparse.Parse(parseSQL)
	if err != nil {
		c.sendErrorFor(err, "42601", fmt.Sprintf("syntax error: %v", err))
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}
	c.logger().Debug("Multi-statement simple query.", "count", len(tree.Stmts))

	for index, stmt := range tree.Stmts {
		// Deparse individual statement back to SQL
		singleTree := &pg_query.ParseResult{
			Stmts: []*pg_query.RawStmt{stmt},
		}
		singleSQL, err := pgparse.Deparse(singleTree)
		if err != nil {
			// Stops the batch; the statements before it have run, none after.
			c.sendErrorFor(err, "42601", fmt.Sprintf("syntax error: %v", err))
			break
		}
		singleSQL = transpiler.RestoreLongIdentifiers(singleSQL, longIdents)

		errSent, fatalErr := c.executeStatementInBatch(singleSQL, index)
		if fatalErr != nil {
			return fatalErr
		}
		if errSent {
			break // Stop processing remaining statements on error
		}
	}

	_ = c.writeReadyForQuery(c.txStatus)
	_ = c.flushWriter()
	return nil
}

// executeSingleStatement transpiles and executes a single SQL statement,
// sending results to the client. Does NOT send ReadyForQuery (the caller
// is responsible for that). Returns (true, nil) if an error was sent to the
// client (so the caller can stop processing a batch), or (false, err) for
// fatal connection errors.
// executeStatementInBatch runs one statement of a batched simple query under
// its own observation scope. Each statement is its own query_id — a QueryStart
// and its terminal event must pair one-to-one — while parent_query_id and
// statement_index keep the originating Query message reconstructable.
func (c *clientConn) executeStatementInBatch(query string, index int) (errSent bool, fatalErr error) {
	scope := c.beginStatementMetrics(time.Now(), index, usersecrets.RedactForLog(query))
	defer c.endStatementScope(scope)
	return c.executeSingleStatement(query)
}

func (c *clientConn) executeSingleStatement(query string) (errSent bool, fatalErr error) {
	start := time.Now()

	// Recheck each deparsed (escape-decoded) statement of a batch.
	if err := c.checkClientHTTPProxyOverride(query); err != nil {
		c.sendError("ERROR", errorCodeOr(err, "42501"), err.Error())
		return true, nil
	}

	// Check for cursor operations before transpilation
	tree, parseErr := pgparse.Parse(query)
	if code, msg, ok := parserRejection(parseErr); ok {
		c.sendError("ERROR", code, msg)
		return true, nil
	}
	if parseErr == nil && len(tree.Stmts) == 1 {
		switch s := tree.Stmts[0].Stmt.Node.(type) {
		case *pg_query.Node_DeclareCursorStmt:
			// Same contract as the single-statement DECLARE in handleQuery:
			// this case returns before the batch hook below, so without this
			// a batched `DECLARE …; FETCH …` would open the cursor's RowSet on
			// the exploratory worker and a later pinning statement would
			// strand it. FETCH/CLOSE below need no hook — an open cursor
			// proves its DECLARE already pinned the connection.
			if err := c.escalateForPinningStatement(query); err != nil {
				return false, err
			}
			innerSQL, err := deparseInnerQuery(s.DeclareCursorStmt.Query)
			if err != nil || innerSQL == "" {
				c.sendErrorFor(err, "42601", "could not deparse cursor query")
				return true, nil
			}
			transpiledSQL := innerSQL
			if !c.passthrough {
				tr := c.newTranspiler(false)
				result, err := tr.Transpile(innerSQL)
				if err != nil {
					c.sendErrorFor(err, "42601", fmt.Sprintf("syntax error in cursor query: %v", err))
					return true, nil
				}
				transpiledSQL = result.SQL
				if result.FallbackToNative {
					transpiledSQL = innerSQL
				}
			}
			if err := c.storeCursor(s.DeclareCursorStmt.Portalname, &cursorState{query: transpiledSQL}); err != nil {
				c.sendProtocolLimitError(err)
				c.setTxError()
				return true, nil
			}
			_ = c.writeCommandComplete("DECLARE CURSOR")
			return false, nil

		case *pg_query.Node_FetchStmt:
			if !isFetchForwardOnly(s.FetchStmt.Direction) {
				c.sendError("ERROR", "0A000", "cursor can only scan forward")
				return true, nil
			}
			cursor, ok := c.cursors[s.FetchStmt.Portalname]
			if !ok {
				c.sendError("ERROR", "34000", fmt.Sprintf("cursor %q does not exist", s.FetchStmt.Portalname))
				return true, nil
			}
			if cursor.rows == nil {
				if err := c.openCursor(cursor); err != nil {
					errCode, errMsg := c.cursorOpenErrorFields(err)
					c.sendError("ERROR", errCode, errMsg)
					c.setTxError()
					return true, nil
				}
			}
			howMany := s.FetchStmt.HowMany
			if howMany < 0 {
				c.sendError("ERROR", "0A000", "cursor can only scan forward")
				return true, nil
			}
			if s.FetchStmt.Ismove {
				moveCount := int64(0)
				for moveCount < howMany && cursor.rows.Next() {
					values := make([]interface{}, len(cursor.cols))
					valuePtrs := make([]interface{}, len(cursor.cols))
					for i := range values {
						valuePtrs[i] = &values[i]
					}
					_ = cursor.rows.Scan(valuePtrs...)
					moveCount++
				}
				c.finishCursorRead(cursor, moveCount, howMany)
				_ = c.writeCommandComplete(fmt.Sprintf("MOVE %d", moveCount))
				return false, nil
			}
			if err := c.sendRowDescription(cursor.cols, cursor.colTypes); err != nil {
				return false, err
			}
			rowCount := int64(0)
			for rowCount < howMany && cursor.rows.Next() {
				values := make([]interface{}, len(cursor.cols))
				valuePtrs := make([]interface{}, len(cursor.cols))
				for i := range values {
					valuePtrs[i] = &values[i]
				}
				if err := cursor.rows.Scan(valuePtrs...); err != nil {
					c.sendError("ERROR", "42000", err.Error())
					c.setTxError()
					return true, nil
				}
				if err := c.sendDataRowWithFormats(values, nil, cursor.typeOIDs); err != nil {
					return false, err
				}
				rowCount++
			}
			if err := cursor.rows.Err(); err != nil {
				if c.isCallerCancellation(err) {
					c.sendError("ERROR", "57014", c.cancellationMessage(err))
				} else {
					c.sendError("ERROR", "42000", err.Error())
				}
				c.setTxError()
				return true, nil
			}
			c.finishCursorRead(cursor, rowCount, howMany)
			_ = c.writeCommandComplete(fmt.Sprintf("FETCH %d", rowCount))
			return false, nil

		case *pg_query.Node_ClosePortalStmt:
			if s.ClosePortalStmt.Portalname == "" {
				c.closeAllCursors()
			} else {
				if _, ok := c.cursors[s.ClosePortalStmt.Portalname]; !ok {
					c.sendError("ERROR", "34000", fmt.Sprintf("cursor %q does not exist", s.ClosePortalStmt.Portalname))
					return true, nil
				}
				c.closeCursor(s.ClosePortalStmt.Portalname)
			}
			_ = c.writeCommandComplete("CLOSE CURSOR")
			return false, nil
		}
	}

	// Intercept pg_cursors queries
	if cursorName, _, ok := matchPgCursorsQuery(query); ok {
		_, exists := c.cursors[cursorName]
		_ = c.sendPgCursorsRowDescriptionWithFormats(nil)
		rowCount := 0
		if exists {
			_ = c.sendDataRowWithFormats([]interface{}{int64(1)}, nil, []int32{23})
			rowCount = 1
		}
		_ = c.writeCommandComplete(fmt.Sprintf("SELECT %d", rowCount))
		return false, nil
	}

	// Intercept pg_stat_activity queries
	if matchPgStatActivityQuery(query) {
		_ = c.sendPgStatActivityRowDescriptionWithFormats(nil)
		conns := c.visiblePgStatActivityConns()
		sort.Slice(conns, func(i, j int) bool { return conns[i].pid < conns[j].pid })
		for _, conn := range conns {
			_ = c.sendPgStatActivityDataRow(conn, nil)
		}
		_ = c.writeCommandComplete(fmt.Sprintf("SELECT %d", len(conns)))
		return false, nil
	}

	// Transpile
	tr := c.newTranspiler(false)
	result, err := tr.Transpile(query)
	if err != nil {
		c.sendErrorFor(err, "42601", fmt.Sprintf("syntax error: %v", err))
		return true, nil
	}

	if result.FallbackToNative {
		// Lazy activation before the engine-touching validate, same contract as
		// the matching site in handleQuery: a parse failure classifies as
		// pinning, so this is the single acquire for the statement.
		if err := c.activateForStatement(query, true); err != nil {
			return false, err
		}
		if err := c.validateWithDuckDB(query); err != nil {
			// Not necessarily a syntax error: a parseable native query (e.g.
			// `DESCRIBE x.y.z`) can fail validation with a real catalog/binder
			// error. classifyErrorCode keeps true Parser Errors at 42601 but maps
			// "Catalog Error: schema … does not exist" to 3F000 / 42P01 so clients
			// see the Postgres-equivalent class. See the matching site in conn.go.
			c.sendError("ERROR", classifyErrorCode(err), unwrapFlightError(err.Error()))
			return true, nil
		}
		c.logger().Debug("Fallback to native DuckDB.", "query", query)
	}

	if result.Error != nil {
		c.sendError("ERROR", transformErrorSQLState(result.Error), result.Error.Error())
		return true, nil
	}

	// duckgres.query_source custom GUC (SET / SHOW): intercepted session-side.
	if result.QuerySourceSet != nil {
		c.setQuerySource(*result.QuerySourceSet)
		_ = c.writeCommandComplete("SET")
		return false, nil
	}
	if result.QuerySourceShow {
		_ = c.sendRowDescription([]string{querySourceGUCName}, []ColumnTyper{staticColumnType("VARCHAR")})
		_ = c.sendDataRowWithFormats([]interface{}{c.QuerySource()}, nil, nil)
		_ = c.writeCommandComplete("SHOW")
		return false, nil
	}

	// duckgres.s3_cache custom GUC (SET / SHOW): intercepted session-side and
	// applied via the worker transport swap. A failed swap aborts the rest of
	// the batch — later statements may depend on the requested cache state.
	if result.S3CacheSet != nil {
		// Lazy activation: the swap needs a worker to apply to (see the matching
		// site in handleQuery). Not pinning, so the exploratory tier is enough.
		if err := c.activateForStatement(query, false); err != nil {
			return false, err
		}
		if err := c.applyS3CacheSetting(*result.S3CacheSet); err != nil {
			c.sendError("ERROR", "XX000", err.Error())
			return true, nil
		}
		_ = c.writeCommandComplete("SET")
		return false, nil
	}
	if result.S3CacheShow {
		// Lazy activation before answering, only if a connect-time option is
		// still pending: see the matching site in handleQuery.
		if err := c.activateForS3CacheShow(query); err != nil {
			return false, err
		}
		_ = c.sendRowDescription([]string{s3CacheGUCName}, []ColumnTyper{staticColumnType("VARCHAR")})
		_ = c.sendDataRowWithFormats([]interface{}{c.s3CacheValue()}, nil, nil)
		_ = c.writeCommandComplete("SHOW")
		return false, nil
	}

	// duckgres.worker_ttl custom GUC (SET / SHOW): intercepted session-side
	// and applied via the bound worker's pool-side hot-idle TTL override. A
	// failed apply aborts the rest of the batch — later statements may depend
	// on the requested warm-retention state.
	if result.WorkerTTLSet != nil {
		// Lazy activation: the override needs a worker to apply to (see the
		// matching site in handleQuery). Not pinning, so the exploratory tier
		// is enough.
		if err := c.activateForStatement(query, false); err != nil {
			return false, err
		}
		if err := c.applyWorkerTTLSetting(*result.WorkerTTLSet); err != nil {
			c.sendError("ERROR", workerTTLApplyErrorSQLState(err), err.Error())
			return true, nil
		}
		_ = c.writeCommandComplete("SET")
		return false, nil
	}
	if result.WorkerTTLShow {
		_ = c.sendRowDescription([]string{WorkerTTLGUCName}, []ColumnTyper{staticColumnType("VARCHAR")})
		_ = c.sendDataRowWithFormats([]interface{}{c.workerTTLValue()}, nil, nil)
		_ = c.writeCommandComplete("SHOW")
		return false, nil
	}

	if result.IsIgnoredSet {
		_ = c.writeCommandComplete("SET")
		return false, nil
	}

	if result.IsNoOp {
		_ = c.writeCommandComplete(result.NoOpTag)
		return false, nil
	}

	// Multi-statement rewrites (writable CTEs) not supported inside batches
	if len(result.Statements) > 0 {
		c.sendError("ERROR", "0A000", "writable CTEs not supported in multi-statement queries")
		return true, nil
	}

	// Exploratory tier: batches re-classify per statement, so a pinning
	// statement anywhere in a batch escalates before it runs. Same contract as
	// the single-statement path in handleQuery: a failed escalation is
	// connection-fatal and aborts the rest of the batch.
	if err := c.escalateForPinningStatement(query); err != nil {
		return false, err
	}

	executedQuery := c.rewriteDirectQuery(result.SQL)
	if executedQuery != query {
		c.logger().Debug("Query transpiled.", "executed", executedQuery)
	}
	workerOrigin := workerOriginForQueries(query, result.SQL, executedQuery)
	workerStatement := workerStatementForQuery(workerOrigin, workerOperationSimpleBatchStatement, executedQuery)

	upperQuery := strings.ToUpper(executedQuery)
	cmdType := c.getCommandType(upperQuery)

	// COPY not supported inside batches
	if cmdType == "COPY" {
		c.sendError("ERROR", "0A000", "COPY not supported in multi-statement queries")
		return true, nil
	}
	if !queryReturnsResults(executedQuery) && cmdType == "BEGIN" && c.txStatus == txStatusTransaction {
		c.sendNotice("WARNING", "25001", "there is already a transaction in progress")
		_ = c.writeCommandComplete("BEGIN")
		return false, nil
	}

	queryStart := time.Now()
	var queryRowsAff int64
	var queryFinalErr error
	c.logWorkerStatementStarted(workerStatement)
	defer func() {
		c.logWorkerStatementFinished(workerStatement, queryStart, queryRowsAff, queryFinalErr)
	}()

	if !queryReturnsResults(executedQuery) {
		// Open cursors pin the session's single DuckDB connection — release
		// them before a transaction-end statement needs it.
		c.closeCursorsAtTxEnd(cmdType)

		ctx, cleanup := c.queryContext()
		defer cleanup()

		runExec := func() (ExecResult, error) {
			execResult, err := c.executor.ExecContext(ctx, executedQuery)
			if err != nil {
				fallbackResult, handled, fallbackErr := c.execCompatibilityFallback(executedQuery, err, func(fallbackQuery string) (ExecResult, error) {
					return c.runGeneratedWorkerStatement(
						generatedWorkerStatement(workerOriginRewrite, workerOperationCompatibilityFallback),
						func() (ExecResult, error) { return c.executor.ExecContext(ctx, fallbackQuery) },
					)
				})
				if handled {
					return fallbackResult, fallbackErr
				}
			}
			return execResult, err
		}

		execResult, err := runExec()
		if err != nil {
			if c.txStatus == txStatusIdle && isDuckLakeTransactionConflict(err) {
				ducklakeConflictTotal.Inc()
				execResult, err = retryOnConflict(runExec)
			}
			if err != nil {
				execResult, err, _ = recoverAbortedTransaction(
					err,
					c.txStatus == txStatusIdle,
					func() error {
						_, rollbackErr := c.executor.ExecContext(context.Background(), "ROLLBACK")
						return rollbackErr
					},
					runExec,
				)
			}
			if err != nil {
				queryFinalErr = err
				errCode := classifyErrorCode(err)
				errMsg := err.Error()
				if c.isCallerCancellation(err) {
					errCode = "57014"
					errMsg = c.cancellationMessage(err)
				} else {
					c.logQueryError(executedQuery, err)
				}
				c.sendError("ERROR", errCode, errMsg)
				c.setTxError()
				c.logQuery(start, query, executedQuery, cmdType, 0, 0, errCode, errMsg, "simple-batch")
				return true, nil
			}
		}

		var writtenRows int64
		if execResult != nil {
			writtenRows, _ = execResult.RowsAffected()
		}
		queryRowsAff = writtenRows
		c.updateTxStatus(cmdType)
		tag := c.buildCommandTag(cmdType, execResult)
		_ = c.writeCommandComplete(tag)
		c.logQuery(start, query, executedQuery, cmdType, 0, writtenRows, "", "", "simple-batch")
		return false, nil
	}

	// SELECT
	ctx, cleanup := c.queryContext()
	defer cleanup()

	runQuery := func() (RowSet, error) {
		return c.executor.QueryContext(ctx, executedQuery)
	}

	rows, err := runQuery()
	if err != nil && c.txStatus == txStatusIdle && isDuckLakeTransactionConflict(err) {
		ducklakeConflictTotal.Inc()
		rows, err = retryOnConflict(runQuery)
	}
	if err != nil {
		rows, err, _ = recoverAbortedTransaction(
			err,
			c.txStatus == txStatusIdle,
			func() error {
				_, rollbackErr := c.executor.ExecContext(context.Background(), "ROLLBACK")
				return rollbackErr
			},
			runQuery,
		)
	}
	if err != nil {
		queryFinalErr = err
		errCode := classifyErrorCode(err)
		errMsg := err.Error()
		if c.isCallerCancellation(err) {
			errCode = "57014"
			errMsg = c.cancellationMessage(err)
		} else {
			c.logQueryError(executedQuery, err)
		}
		c.sendError("ERROR", errCode, errMsg)
		c.setTxError()
		c.logQuery(start, query, executedQuery, cmdType, 0, 0, errCode, errMsg, "simple-batch")
		return true, nil
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		queryFinalErr = err
		c.sendError("ERROR", "42000", err.Error())
		c.setTxError()
		return true, nil
	}

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		queryFinalErr = err
		c.sendError("ERROR", "42000", err.Error())
		c.setTxError()
		return true, nil
	}

	if err := c.sendRowDescription(cols, colTypes); err != nil {
		queryFinalErr = err
		return false, err
	}

	// Extract type OIDs for JSON-aware text formatting
	typeOIDs := make([]int32, len(colTypes))
	for i, ct := range colTypes {
		typeOIDs[i] = getTypeInfo(ct).OID
	}

	rowCount := 0
	for rows.Next() {
		values := make([]interface{}, len(cols))
		valuePtrs := make([]interface{}, len(cols))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			queryFinalErr = err
			c.sendError("ERROR", "42000", err.Error())
			return true, nil
		}

		if err := c.sendDataRowWithFormats(values, nil, typeOIDs); err != nil {
			queryFinalErr = err
			return false, err
		}
		rowCount++
	}
	queryRowsAff = int64(rowCount)

	c.updateTxStatus(cmdType)
	tag := buildCommandTagFromRowCount(cmdType, int64(rowCount))
	_ = c.writeCommandComplete(tag)
	c.logQuery(start, query, executedQuery, cmdType, int64(rowCount), 0, "", "", "simple-batch")
	return false, nil
}

// executeMultiStatement handles execution of multi-statement query rewrites.
// This is used for writable CTE transformations where a single PostgreSQL query
// is rewritten into multiple DuckDB statements.
//
// Execution order:
// 1. Execute setup statements (BEGIN, CREATE TEMP TABLE, etc.) - all but the last
// 2. Execute final statement and obtain cursor (rows object)
// 3. Execute cleanup statements (DROP temp tables, COMMIT) - cursor still valid
// 4. Stream rows from cursor to client
func (c *clientConn) executeMultiStatement(statements []string, cleanup []string) error {
	if len(statements) == 0 {
		_ = wire.WriteEmptyQueryResponse(c.writer)
		_ = c.writeReadyForQuery(c.txStatus)
		_ = c.flushWriter()
		return nil
	}

	// Check if we're adding our own transaction wrapper
	hasOurTransaction := len(statements) >= 2 &&
		strings.ToUpper(strings.TrimSpace(statements[0])) == "BEGIN" &&
		len(cleanup) > 0 &&
		strings.ToUpper(strings.TrimSpace(cleanup[len(cleanup)-1])) == "COMMIT"

	// If already in a transaction, skip our BEGIN/COMMIT wrapper
	if hasOurTransaction && c.txStatus == txStatusTransaction {
		statements = statements[1:]        // Strip BEGIN
		cleanup = cleanup[:len(cleanup)-1] // Strip COMMIT from cleanup
	}

	// The rewrite's steps ARE the statement, so they share one statement
	// context carrying the --statement-timeout deadline and the CancelRequest
	// registration — a wedged writable-CTE rewrite is exactly the shape this
	// knob exists for. (Cleanup statements stay context-less: like ROLLBACK,
	// they must still run after the deadline has fired.)
	ctx, stmtCleanup := c.queryContext()
	defer stmtCleanup()

	// Execute setup statements (all but last). Rewrite-generated SQL is omitted
	// from telemetry; stable operation and position metadata identify each step.
	for i := 0; i < len(statements)-1; i++ {
		stmt := statements[i]
		workerStatement := generatedWorkerStatement(
			workerOriginRewrite,
			workerOperationRewriteSetup,
			"step", i+1,
			"total", len(statements)-1,
		)
		c.logger().Debug("Multi-stmt setup.", "step", i+1, "total", len(statements)-1)
		setupStart := time.Now()
		c.logWorkerStatementStarted(workerStatement)
		result, err := c.executor.ExecContext(ctx, stmt)
		var setupRows int64
		if result != nil {
			setupRows, _ = result.RowsAffected()
		}
		c.logWorkerStatementFinished(workerStatement, setupStart, setupRows, err)
		if err != nil {
			c.logger().Error("Multi-stmt setup error.", "step", i+1, "error_code", classifyErrorCode(err))
			c.setTxError()
			// On error, still try to cleanup (best effort)
			c.executeCleanup(cleanup)
			if c.isCallerCancellation(err) {
				c.sendError("ERROR", "57014", c.cancellationMessage(err))
			} else {
				c.sendError("ERROR", "42000", err.Error())
			}
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
	}

	// Handle final statement
	finalStmt := statements[len(statements)-1]
	upperFinal := strings.ToUpper(strings.TrimSpace(finalStmt))
	cmdType := c.getCommandType(upperFinal)
	c.logger().Debug("Multi-stmt final.", "cmd_type", cmdType)

	finalStart := time.Now()
	var finalRowsAff int64
	var finalErr error
	workerStatement := generatedWorkerStatement(workerOriginRewrite, workerOperationRewriteFinal)
	c.logWorkerStatementStarted(workerStatement)
	defer func() {
		c.logWorkerStatementFinished(workerStatement, finalStart, finalRowsAff, finalErr)
	}()

	if queryReturnsResults(finalStmt) {
		// Result-returning query: obtain cursor FIRST, cleanup SECOND, stream THIRD
		rows, err := c.executor.QueryContext(ctx, finalStmt)
		if err != nil {
			finalErr = err
			c.logger().Error("Multi-stmt final query error.", "error_code", classifyErrorCode(err))
			c.setTxError()
			c.executeCleanup(cleanup)
			if c.isCallerCancellation(err) {
				c.sendError("ERROR", "57014", c.cancellationMessage(err))
			} else {
				c.sendError("ERROR", "42000", err.Error())
			}
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		defer func() { _ = rows.Close() }()

		// Execute cleanup while cursor is open (data is materialized in cursor)
		// DuckDB cursor holds result data even after source tables are dropped
		c.executeCleanup(cleanup)

		// Now stream results from cursor. streamRowsToClient counts rows
		// internally; we approximate Finished's rowsAff with 0 here
		// (logQuery's own structured channel still records the precise
		// count). A future refactor can plumb the count out of
		// streamRowsToClient.
		err = c.streamRowsToClient(rows, cmdType, finalStmt)
		if err != nil {
			finalErr = err
		}
		return err

	} else {
		// Non-result query (DML without RETURNING, DDL, etc.): execute then cleanup
		result, err := c.executor.ExecContext(ctx, finalStmt)
		if err != nil {
			finalErr = err
			c.logger().Error("Multi-stmt final exec error.", "error_code", classifyErrorCode(err))
			c.setTxError()
			c.executeCleanup(cleanup)
			if c.isCallerCancellation(err) {
				c.sendError("ERROR", "57014", c.cancellationMessage(err))
			} else {
				c.sendError("ERROR", "42000", err.Error())
			}
			_ = c.writeReadyForQuery(c.txStatus)
			_ = c.flushWriter()
			return nil
		}
		if result != nil {
			finalRowsAff, _ = result.RowsAffected()
		}

		// Execute cleanup
		c.executeCleanup(cleanup)

		// Send completion
		tag := c.buildCommandTag(cmdType, result)
		_ = c.writeCommandComplete(tag)
		_ = c.writeReadyForQuery(c.txStatus)
		return c.flushWriter()
	}
}

// executeCleanup runs cleanup statements, ignoring errors (best effort).
// This is used to clean up temp tables after a multi-statement query.
func (c *clientConn) executeCleanup(cleanup []string) {
	for i, stmt := range cleanup {
		workerStatement := generatedWorkerStatement(
			workerOriginRewrite,
			workerOperationRewriteCleanup,
			"step", i+1,
			"total", len(cleanup),
		)
		c.logger().Debug("Multi-stmt cleanup.", "step", i+1, "total", len(cleanup))
		cleanupStart := time.Now()
		c.logWorkerStatementStarted(workerStatement)
		result, err := c.executor.Exec(stmt)
		var cleanupRows int64
		if result != nil {
			cleanupRows, _ = result.RowsAffected()
		}
		c.logWorkerStatementFinished(workerStatement, cleanupStart, cleanupRows, err)
		if err != nil {
			// Log but don't fail - cleanup is best effort
			c.logger().Warn("Multi-stmt cleanup error (ignored).", "step", i+1, "error_code", classifyErrorCode(err))
		}
	}
}

// executeMultiStatementExtended handles execution of multi-statement query rewrites
// for the extended query protocol (Parse/Bind/Execute).
// Unlike executeMultiStatement, this does NOT send ReadyForQuery (that's done by Sync).
// stmtCtx is the Execute's statement context (timeout deadline + cancel
// registration); the rewrite's steps are the statement, so they share it.
func (c *clientConn) executeMultiStatementExtended(statements []string, cleanup []string, args []interface{}, resultFormats []int16, described bool, stmtCtx context.Context) {
	if len(statements) == 0 {
		_ = wire.WriteEmptyQueryResponse(c.writer)
		return
	}

	// Check every step's argument substitution before running any step: a
	// step refused after earlier steps ran would leave them applied and then
	// run the cleanup (including the wrapper's COMMIT) over partial work.
	if len(args) > 0 {
		// Keep the peak render charge from preflight for all steps. The same
		// SQL and arguments then fit even if concurrent sessions fill the
		// shared budget after preflight.
		var inUse, reserved int64
		defer func() { c.releaseSessionBytes(reserved) }()
		stmtCtx = sqlcore.WithParamRenderBudget(stmtCtx, func(n int64) error {
			if extra := inUse + n - reserved; extra > 0 {
				if err := c.reserveSessionBytes(extra); err != nil {
					return err
				}
				reserved += extra
			}
			inUse += n
			return nil
		}, func(n int64) { inUse -= n })
		for _, stmt := range statements {
			if err := sqlcore.ValidateArgsContext(stmtCtx, stmt, args); err != nil {
				code, msg, _ := paramErrorState(err)
				c.setTxError()
				c.sendError("ERROR", code, msg)
				return
			}
		}
	}

	// Check if we're adding our own transaction wrapper
	hasOurTransaction := len(statements) >= 2 &&
		strings.ToUpper(strings.TrimSpace(statements[0])) == "BEGIN" &&
		len(cleanup) > 0 &&
		strings.ToUpper(strings.TrimSpace(cleanup[len(cleanup)-1])) == "COMMIT"

	// If already in a transaction, skip our BEGIN/COMMIT wrapper
	if hasOurTransaction && c.txStatus == txStatusTransaction {
		statements = statements[1:]        // Strip BEGIN
		cleanup = cleanup[:len(cleanup)-1] // Strip COMMIT from cleanup
	}

	// Execute setup statements (all but last). Rewrite-generated SQL is omitted
	// from telemetry; stable operation and position metadata identify each step.
	for i := 0; i < len(statements)-1; i++ {
		stmt := statements[i]
		workerStatement := generatedWorkerStatement(
			workerOriginRewrite,
			workerOperationRewriteSetup,
			"step", i+1,
			"total", len(statements)-1,
		)
		c.logger().Debug("Multi-stmt-ext setup.", "step", i+1, "total", len(statements)-1)
		setupStart := time.Now()
		c.logWorkerStatementStarted(workerStatement)
		result, err := c.executor.ExecContext(stmtCtx, stmt, args...)
		var setupRows int64
		if result != nil {
			setupRows, _ = result.RowsAffected()
		}
		c.logWorkerStatementFinished(workerStatement, setupStart, setupRows, err)
		if err != nil {
			c.logger().Error("Multi-stmt-ext setup error.", "step", i+1, "error_code", classifyErrorCode(err))
			c.setTxError()
			// On error, still try to cleanup (best effort)
			c.executeCleanup(cleanup)
			c.sendMultiStatementStepError(err)
			return
		}
	}

	// Handle final statement
	finalStmt := statements[len(statements)-1]
	upperFinal := strings.ToUpper(strings.TrimSpace(finalStmt))
	cmdType := c.getCommandType(upperFinal)
	c.logger().Debug("Multi-stmt-ext final.", "cmd_type", cmdType)

	finalStart := time.Now()
	var finalRowsAff int64
	var finalErr error
	workerStatement := generatedWorkerStatement(workerOriginRewrite, workerOperationRewriteFinal)
	c.logWorkerStatementStarted(workerStatement)
	defer func() {
		c.logWorkerStatementFinished(workerStatement, finalStart, finalRowsAff, finalErr)
	}()

	if queryReturnsResults(finalStmt) {
		// Result-returning query: obtain cursor FIRST, cleanup SECOND, stream THIRD
		rows, err := c.executor.QueryContext(stmtCtx, finalStmt, args...)
		if err != nil {
			finalErr = err
			c.logger().Error("Multi-stmt-ext final query error.", "error_code", classifyErrorCode(err))
			c.setTxError()
			c.executeCleanup(cleanup)
			c.sendMultiStatementStepError(err)
			return
		}
		defer func() { _ = rows.Close() }()

		// Execute cleanup while cursor is open (data is materialized in cursor)
		c.executeCleanup(cleanup)

		// Stream results from cursor (extended protocol version). Row count
		// is tracked by streamRowsToClientExtended; the deferred Finished
		// log uses 0 as an approximation (logQuery still records the
		// precise count via the structured channel).
		c.streamRowsToClientExtended(rows, cmdType, resultFormats, described, finalStmt)

	} else {
		// Non-result query (DML without RETURNING, DDL, etc.): execute then cleanup
		result, err := c.executor.ExecContext(stmtCtx, finalStmt, args...)
		if err != nil {
			finalErr = err
			c.logger().Error("Multi-stmt-ext final exec error.", "error_code", classifyErrorCode(err))
			c.setTxError()
			c.executeCleanup(cleanup)
			c.sendMultiStatementStepError(err)
			return
		}
		if result != nil {
			finalRowsAff, _ = result.RowsAffected()
		}

		// Execute cleanup
		c.executeCleanup(cleanup)

		// Send completion (no ReadyForQuery - that's done by Sync)
		tag := c.buildCommandTag(cmdType, result)
		_ = c.writeCommandComplete(tag)
	}
}

// sendMultiStatementStepError reports a failed step of a multi-statement
// rewrite on the extended protocol.
func (c *clientConn) sendMultiStatementStepError(err error) {
	switch {
	case c.isCallerCancellation(err):
		c.sendError("ERROR", "57014", c.cancellationMessage(err))
	default:
		if code, msg, ok := paramErrorState(err); ok {
			c.sendError("ERROR", code, msg)
			return
		}
		c.sendError("ERROR", "42000", err.Error())
	}
}

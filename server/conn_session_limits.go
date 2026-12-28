package server

import (
	"errors"
	"fmt"
	"unsafe"

	"github.com/posthog/duckgres/server/sqlcore"
	"github.com/posthog/duckgres/server/wire"
)

// Per-session protocol state limits. Prepared statements, portals and
// cursors live in client-named maps for the whole session, so each session
// is capped by object count and by retained bytes; the bytes are also
// charged to the shared ProtocolMemoryBudget (per organization and
// process). Variables so tests can lower them.
var (
	maxSessionPreparedStatements       = 4096
	maxSessionPortals                  = 1024
	maxSessionCursors                  = 256
	maxSessionRetainedBytes      int64 = 32 << 20
)

// Approximate fixed costs of retained objects, on top of their variable
// payload (strings, parameter values, column metadata).
const (
	sessionMapEntryOverhead = 64
	preparedStmtOverhead    = 512
	portalOverhead          = 256
	portalExecOverhead      = 256
	cursorOverhead          = 256
	sliceElemOverhead       = 24
	decodedCellOverhead     = 40 // argument slot plus boxed value
)

// sessionProtocolAccounting is a connection's share of the protocol memory
// budget. Touched only on the connection's message-loop goroutine.
type sessionProtocolAccounting struct {
	retained int64 // bytes charged for retained state and transient query/COPY memory
	frame    int64 // bytes charged for the message currently being handled
	org      *orgProtocolUsage
	orgBound bool
}

func (c *clientConn) protocolBudget() *ProtocolMemoryBudget {
	if c.server == nil {
		return nil
	}
	return c.server.protocolBudget
}

// sessionRetainedLimit is the per-session retained-bytes limit. It always
// admits one statement of the maximum message size.
func (c *clientConn) sessionRetainedLimit() int64 {
	limit, _ := c.wireMessageLimits()
	if maxSessionRetainedBytes > limit {
		return maxSessionRetainedBytes
	}
	return limit
}

// bindProtocolBudget attaches the connection to its organization's share of
// the budget (multi-tenant only). Called when the message loop starts, so
// a connection that never runs one holds no organization entry.
func (c *clientConn) bindProtocolBudget() {
	if c.protoAcct.orgBound || c.protoAcct.retained != 0 || c.protoAcct.frame != 0 {
		return
	}
	c.protoAcct.org = c.protocolBudget().acquireOrg(c.orgID)
	c.protoAcct.orgBound = true
}

// forceChargeFrame charges a small frame (at most wire.MaxSmallMessageLength)
// without refusing; see admitSessionBytes.
func (c *clientConn) forceChargeFrame(n int64) {
	if n <= 0 {
		return
	}
	c.protocolBudget().forceReserve(c.protoAcct.org, n)
	c.protoAcct.frame += n
}

func (c *clientConn) tryChargeFrame(n int64) error {
	if n <= 0 {
		return nil
	}
	if err := c.protocolBudget().reserve(c.protoAcct.org, n); err != nil {
		return err
	}
	c.protoAcct.frame += n
	return nil
}

// releaseFrameCharge returns the charge for the message just handled.
func (c *clientConn) releaseFrameCharge() {
	if c.protoAcct.frame == 0 {
		return
	}
	c.protocolBudget().release(c.protoAcct.org, c.protoAcct.frame)
	c.protoAcct.frame = 0
}

// reserveSessionBytes charges n retained bytes against the session limit
// (54000) and the shared budget (53200). Nothing is charged on refusal.
func (c *clientConn) reserveSessionBytes(n int64) error {
	if n <= 0 {
		return nil
	}
	limit := c.sessionRetainedLimit()
	if c.protoAcct.retained+n > limit {
		return &protocolLimitError{
			Code:    "54000",
			Message: fmt.Sprintf("session protocol state limit exceeded: limit of %d bytes reached (request of %d bytes)", limit, n),
		}
	}
	if err := c.protocolBudget().reserve(c.protoAcct.org, n); err != nil {
		return err
	}
	c.protoAcct.retained += n
	return nil
}

func (c *clientConn) releaseSessionBytes(n int64) {
	if n > c.protoAcct.retained {
		n = c.protoAcct.retained
	}
	if n <= 0 {
		return
	}
	c.protocolBudget().release(c.protoAcct.org, n)
	c.protoAcct.retained -= n
}

// admitSessionBytes reserves n bytes, or charges them without refusing when
// the object qualifies for the recovery allowance (an unnamed object no
// larger than a control message), so ROLLBACK and similar short statements
// still run through the extended protocol on an exhausted session. This and
// the small-frame charge in forceChargeFrame are the only charges that skip
// admission. They still count toward every limit, so the next refusable
// admission (a named portal pinning an unnamed statement, for one) sees
// them; what can sit above a limit is bounded per connection by the unnamed
// objects alive at once (the unnamed statement, an earlier one the unnamed
// portal still pins, the unnamed portal) and one small frame.
func (c *clientConn) admitSessionBytes(name string, n int64) error {
	if name == "" && n > 0 && n <= wire.MaxSmallMessageLength+preparedStmtOverhead+sessionMapEntryOverhead {
		c.protocolBudget().forceReserve(c.protoAcct.org, n)
		c.protoAcct.retained += n
		return nil
	}
	return c.reserveSessionBytes(n)
}

// protocolLimitFields returns the SQLSTATE and message for a refused
// admission.
func protocolLimitFields(err error) (code, msg string) {
	var le *protocolLimitError
	if errors.As(err, &le) {
		return le.Code, le.Message
	}
	return "53200", err.Error()
}

// sendProtocolLimitError reports a refused admission to the client.
func (c *clientConn) sendProtocolLimitError(err error) {
	code, msg := protocolLimitFields(err)
	c.sendError("ERROR", code, msg)
}

// isProtocolLimitError reports whether err is a refused admission.
func isProtocolLimitError(err error) bool {
	var le *protocolLimitError
	return errors.As(err, &le)
}

// sharesStringData reports whether a and b are the same string value in
// memory (one is an alias of the other), so it is charged once.
func sharesStringData(a, b string) bool {
	return len(a) == len(b) && (len(a) == 0 || unsafe.StringData(a) == unsafe.StringData(b))
}

// distinctStringBytes is len(s) unless s aliases one of the strings already
// charged.
func distinctStringBytes(s string, charged ...string) int64 {
	for _, other := range charged {
		if sharesStringData(s, other) {
			return 0
		}
	}
	return int64(len(s))
}

func mapKeyBytes(name string) int64 {
	return int64(len(name)) + sessionMapEntryOverhead
}

func optionalStringBytes(p *string) int64 {
	if p == nil {
		return 0
	}
	return int64(len(*p)) + sliceElemOverhead
}

// preparedStmtBytes approximates the memory a prepared statement retains.
func preparedStmtBytes(ps *preparedStmt) int64 {
	n := int64(preparedStmtOverhead) + int64(len(ps.query))
	n += distinctStringBytes(ps.transpiledQuery, ps.query)
	n += distinctStringBytes(ps.convertedQuery, ps.query, ps.transpiledQuery)
	n += distinctStringBytes(ps.cursorQuery, ps.query, ps.transpiledQuery, ps.convertedQuery)
	n += int64(len(ps.noOpTag) + len(ps.cursorName))
	n += int64(4 * len(ps.paramTypes))
	n += optionalStringBytes(ps.querySourceSet) + optionalStringBytes(ps.s3CacheSet) + optionalStringBytes(ps.workerTTLSet)
	for _, s := range ps.statements {
		n += int64(len(s)) + sliceElemOverhead
	}
	for _, s := range ps.cleanupStatements {
		n += int64(len(s)) + sliceElemOverhead
	}
	return n
}

// portalBytes approximates the memory a bound portal retains, excluding its
// statement (charged once, on the statement) and suspended execution state.
func portalBytes(name string, p *portal) int64 {
	n := int64(portalOverhead) + mapKeyBytes(name)
	for _, v := range p.paramValues {
		n += int64(len(v)) + sliceElemOverhead
	}
	n += int64(2 * (len(p.paramFormats) + len(p.resultFormats)))
	return n
}

// portalExecBytes approximates the execution state e retains when portal p
// is suspended. The query strings normally alias the statement's and are
// charged there.
func portalExecBytes(p *portal, e *portalExec) int64 {
	n := int64(portalExecOverhead) + int64(4*len(e.typeOIDs))
	for _, col := range e.cols {
		n += int64(len(col)) + sliceElemOverhead
	}
	var stmtStrings []string
	if p.stmt != nil {
		stmtStrings = []string{p.stmt.query, p.stmt.transpiledQuery, p.stmt.convertedQuery}
	}
	n += distinctStringBytes(e.originalQuery, stmtStrings...)
	n += distinctStringBytes(e.convertedQuery, append(stmtStrings, e.originalQuery)...)
	return n
}

// cachedCursorColumnType is a compact ColumnTyper holding only the type name
// string needed by sendRowDescription, so a cursor does not retain transport
// schema objects or full composite descriptors after open.
type cachedCursorColumnType string

func (t cachedCursorColumnType) DatabaseTypeName() string {
	return string(t)
}

// compactCursorColumnType replaces ct with a compact ColumnTyper that maps to
// the same PostgreSQL TypeInfo (OID, Size, Typmod) while releasing any backing
// schema tree or composite type descriptor.
func compactCursorColumnType(ct ColumnTyper) (ColumnTyper, int32) {
	if ct == nil {
		return nil, OidText
	}
	name := ct.DatabaseTypeName()
	info := mapDuckDBType(name)
	switch info {
	case TypeInfo{OID: OidText, Size: -1, Typmod: -1}:
		return cachedCursorColumnType("TEXT"), info.OID
	case TypeInfo{OID: OidVarchar, Size: -1, Typmod: -1}:
		return cachedCursorColumnType("VARCHAR"), info.OID
	default:
		if info.Typmod > 4 {
			prec := (info.Typmod - 4) >> 16
			scale := (info.Typmod - 4) & 0xffff
			switch info.OID {
			case OidNumeric:
				return cachedCursorColumnType(fmt.Sprintf("DECIMAL(%d,%d)", prec, scale)), info.OID
			case OidNumericArray:
				return cachedCursorColumnType(fmt.Sprintf("DECIMAL(%d,%d)[]", prec, scale)), info.OID
			}
		}
		return cachedCursorColumnType(name), info.OID
	}
}

func columnTyperBytes(ct ColumnTyper) int64 {
	n := int64(sliceElemOverhead)
	if ct == nil {
		return n
	}
	n += int64(len(ct.DatabaseTypeName()))
	if exact, ok := ct.(sqlcore.ExactColumnTyper); ok {
		if name, hasExact := exact.ExactDatabaseTypeName(); hasExact {
			n += int64(len(name))
		}
	}
	return n
}

// cursorPayloadBytes approximates a cursor's retained state.
func cursorPayloadBytes(cs *cursorState) int64 {
	n := int64(cursorOverhead) + int64(len(cs.query))
	for _, col := range cs.cols {
		n += int64(len(col)) + sliceElemOverhead
	}
	for _, ct := range cs.colTypes {
		n += columnTyperBytes(ct)
	}
	n += int64(4 * len(cs.typeOIDs))
	return n
}

// storePreparedStmt publishes ps under name, replacing any statement of
// that name. The replacement is charged before it is published; on refusal
// the statement is not stored and the error is returned for the caller to
// report. As in PostgreSQL's unnamed-statement handling, the previous
// statement of the same name is gone either way.
func (c *clientConn) storePreparedStmt(name string, ps *preparedStmt) error {
	c.removePreparedStmt(name)
	if c.stmts == nil {
		c.stmts = make(map[string]*preparedStmt)
	}
	if name != "" && namedEntries(c.stmts) >= maxSessionPreparedStatements {
		return &protocolLimitError{
			Code:    "54000",
			Message: fmt.Sprintf("too many prepared statements: limit of %d per session reached", maxSessionPreparedStatements),
		}
	}
	payload := preparedStmtBytes(ps)
	key := mapKeyBytes(name)
	if err := c.admitSessionBytes(name, payload+key); err != nil {
		return err
	}
	ps.payloadCharged = payload
	ps.keyCharged = key
	ps.refs = 1
	c.stmts[name] = ps
	return nil
}

// namedEntries counts the named entries of a statement or portal map; the
// unnamed slot never counts against the per-session limit.
func namedEntries[V any](m map[string]V) int {
	n := len(m)
	if _, ok := m[""]; ok {
		n--
	}
	return n
}

// removePreparedStmt drops the map's reference to a statement. Its payload
// stays charged while a portal still references it.
func (c *clientConn) removePreparedStmt(name string) {
	ps, ok := c.stmts[name]
	if !ok {
		return
	}
	delete(c.stmts, name)
	c.releaseSessionBytes(ps.keyCharged)
	ps.keyCharged = 0
	c.unrefPreparedStmt(ps)
}

func (c *clientConn) refPreparedStmt(ps *preparedStmt) {
	if ps != nil && ps.refs > 0 {
		ps.refs++
	}
}

// unrefPreparedStmt releases one reference; the payload charge is returned
// with the last one.
func (c *clientConn) unrefPreparedStmt(ps *preparedStmt) {
	if ps == nil || ps.refs <= 0 {
		return
	}
	ps.refs--
	if ps.refs == 0 {
		c.releaseSessionBytes(ps.payloadCharged)
		ps.payloadCharged = 0
	}
}

// storePortal publishes p under name (any portal of that name must already
// be removed). The portal pins its statement until it is destroyed.
func (c *clientConn) storePortal(name string, p *portal) error {
	c.removePortal(name)
	if c.portals == nil {
		c.portals = make(map[string]*portal)
	}
	if name != "" && namedEntries(c.portals) >= maxSessionPortals {
		return &protocolLimitError{
			Code:    "54000",
			Message: fmt.Sprintf("too many portals: limit of %d per session reached", maxSessionPortals),
		}
	}
	n := portalBytes(name, p)
	if err := c.admitSessionBytes(name, n); err != nil {
		return err
	}
	p.charged = n
	c.refPreparedStmt(p.stmt)
	c.portals[name] = p
	return nil
}

// removePortal destroys a portal: its open rowset (if suspended), its
// charges and its reference to the statement.
func (c *clientConn) removePortal(name string) {
	p, ok := c.portals[name]
	if !ok {
		return
	}
	p.closeExec()
	delete(c.portals, name)
	c.releaseSessionBytes(p.charged)
	p.charged = 0
	c.unrefPreparedStmt(p.stmt)
}

// closeAllPortals destroys every portal, as at transaction end.
func (c *clientConn) closeAllPortals() {
	for name := range c.portals {
		c.removePortal(name)
	}
}

// collectCompletedPortals destroys portals whose execution completed. Run at
// Sync outside a transaction block. Suspended portals are kept so a client
// can keep paging through Execute/Sync round trips, and portals that were
// bound but not yet executed are left alone.
func (c *clientConn) collectCompletedPortals() {
	for name, p := range c.portals {
		if p.completed && p.exec == nil {
			c.removePortal(name)
		}
	}
}

// suspendPortalExec charges a suspending portal's execution state through
// the session, organization and process admission and, if admitted,
// attaches it to the portal; closeExec returns the charge. On refusal
// nothing is charged or attached, and the caller still owns e's result
// stream.
func (c *clientConn) suspendPortalExec(p *portal, e *portalExec) error {
	n := portalExecBytes(p, e)
	if err := c.reserveSessionBytes(n); err != nil {
		return err
	}
	e.releaseCharge = func() { c.releaseSessionBytes(n) }
	p.exec = e
	return nil
}

// storeCursor publishes a cursor under name, replacing (closing) any cursor
// of that name.
func (c *clientConn) storeCursor(name string, cs *cursorState) error {
	c.closeCursor(name)
	if c.cursors == nil {
		c.cursors = make(map[string]*cursorState)
	}
	if len(c.cursors) >= maxSessionCursors {
		return &protocolLimitError{
			Code:    "54000",
			Message: fmt.Sprintf("too many cursors: limit of %d per session reached", maxSessionCursors),
		}
	}
	key := mapKeyBytes(name)
	payload := cursorPayloadBytes(cs)
	if err := c.reserveSessionBytes(key + payload); err != nil {
		return err
	}
	cs.keyCharged = key
	cs.payloadCharged = payload
	c.cursors[name] = cs
	return nil
}

// rechargeCursor updates a cursor's charge after its column metadata was
// cached on open. Growth goes through the session, organization and
// process admission; on refusal the charge is unchanged and the caller
// discards the metadata.
func (c *clientConn) rechargeCursor(cs *cursorState) error {
	if cs == nil || (cs.keyCharged == 0 && cs.payloadCharged == 0) {
		return nil // not stored through storeCursor
	}
	n := cursorPayloadBytes(cs)
	switch {
	case n > cs.payloadCharged:
		if err := c.reserveSessionBytes(n - cs.payloadCharged); err != nil {
			return err
		}
	case n < cs.payloadCharged:
		c.releaseSessionBytes(cs.payloadCharged - n)
	}
	cs.payloadCharged = n
	return nil
}

// releaseCursorCharges returns a cursor's charges (called when it closes).
func (c *clientConn) releaseCursorCharges(cs *cursorState) {
	c.releaseSessionBytes(cs.keyCharged + cs.payloadCharged)
	cs.keyCharged = 0
	cs.payloadCharged = 0
}

// exhaustedRowSet stands in for a cursor's result set once it was read to
// the end: FETCH and MOVE keep answering zero rows without re-running the
// query, while the real stream (and its statement context) is released.
type exhaustedRowSet struct{}

func (exhaustedRowSet) Columns() ([]string, error)          { return nil, nil }
func (exhaustedRowSet) ColumnTypes() ([]ColumnTyper, error) { return nil, nil }
func (exhaustedRowSet) Next() bool                          { return false }
func (exhaustedRowSet) Scan(...any) error                   { return nil }
func (exhaustedRowSet) Close() error                        { return nil }
func (exhaustedRowSet) Err() error                          { return nil }

// finishCursorRead releases a cursor's result stream once a FETCH or MOVE
// read past its last row (fewer rows than requested, no error). The cursor
// itself stays open at its exhausted position with its cached metadata.
func (c *clientConn) finishCursorRead(cs *cursorState, got, requested int64) {
	if cs == nil || cs.rows == nil || got >= requested {
		return
	}
	if _, done := cs.rows.(exhaustedRowSet); done {
		return
	}
	if cs.rows.Err() != nil {
		return
	}
	_ = cs.rows.Close()
	if cs.cleanup != nil {
		cs.cleanup()
		cs.cleanup = nil
	}
	cs.rows = exhaustedRowSet{}
}

// releaseSessionState tears down every retained protocol object and returns
// all of the connection's budget charges. Idempotent; runs when the message
// loop exits on every serving path (standalone, control plane, isolated
// child process).
func (c *clientConn) releaseSessionState() {
	c.releaseFrameCharge()
	c.closeAllCursors()
	c.closeAllPortals()
	for name := range c.stmts {
		c.removePreparedStmt(name)
	}
	if c.protoAcct.retained > 0 {
		// Objects stored outside the helpers carry no charge, so anything
		// left here is a bookkeeping slip; return it rather than leak it.
		c.protocolBudget().release(c.protoAcct.org, c.protoAcct.retained)
		c.protoAcct.retained = 0
	}
	if c.protoAcct.orgBound {
		c.protocolBudget().releaseOrg(c.protoAcct.org)
		c.protoAcct.org = nil
		c.protoAcct.orgBound = false
	}
}

// publishPreparedStmt stores a parsed statement, reporting a refusal as the
// Parse message's error. Returns false when the statement was not stored.
func (c *clientConn) publishPreparedStmt(name string, ps *preparedStmt) bool {
	if err := c.storePreparedStmt(name, ps); err != nil {
		code, msg := protocolLimitFields(err)
		c.observeExtendedParseQueryError(code, msg)
		return false
	}
	return true
}

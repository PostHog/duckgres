// Package pgfederation implements operator-enabled, read-only Postgres
// federation for a tenant whose workers run under the DuckDB runtime lockdown.
//
// The lockdown (enable_external_access = false, lock_configuration = true)
// refuses ATTACH ... (TYPE postgres) and blocks every postgres_* function, so a
// client can no longer attach its own Postgres database. For an org the
// operator has opted in, the worker attaches the catalog itself, BEFORE the
// lockdown, from the connection parameters of a secret that the named user
// created. An attachment made before the lockdown keeps working after it.
//
// The pieces in this package are pure (no DuckDB, no config store) so both the
// control plane and the worker can share them:
//
//   - Rule: the operator's opt-in for one (org, user, secret) -> catalog.
//   - ParseCreateSecret: a strict parser for the user's CREATE SECRET
//     statement. The statement is never executed for the attachment; only the
//     parsed, allowlisted parameters are used to build new SQL.
//   - ResolveHost: resolves the destination once and returns an address the
//     worker pins with libpq hostaddr, so the destination that was validated is
//     the destination that is dialed.
package pgfederation

import (
	"context"
	"crypto/pbkdf2"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/posthog/duckgres/internal/egress"
)

// EnvRules is the control-plane environment variable that carries the rules.
const EnvRules = "DUCKGRES_POSTGRES_FEDERATION"

// Rule opts one org into a worker-managed Postgres catalog.
type Rule struct {
	// OrgID is the org the rule applies to.
	OrgID string `json:"org"`
	// User is the org user whose secret supplies the connection parameters.
	User string `json:"user"`
	// Secret is the name of that user's CREATE SECRET (TYPE postgres).
	Secret string `json:"secret"`
	// Catalog is the database alias the worker attaches the catalog as.
	Catalog string `json:"catalog"`
	// AllowedCIDRs lists non-public destination ranges the operator accepts
	// for this rule. Empty means public addresses only.
	AllowedCIDRs []string `json:"allowed_cidrs,omitempty"`
}

// reservedCatalogs are names a federated catalog must never take: DuckDB's
// internal catalogs and the catalogs the worker manages itself.
var reservedCatalogs = map[string]struct{}{
	"system": {}, "temp": {}, "memory": {}, "main": {},
	"ducklake": {}, "delta": {},
}

// ParseRules decodes the JSON value of EnvRules. An empty value yields no rules.
func ParseRules(raw string) ([]Rule, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var rules []Rule
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rules); err != nil {
		return nil, fmt.Errorf("parse %s: %w", EnvRules, err)
	}
	seen := map[string]struct{}{}
	for i, r := range rules {
		if r.OrgID == "" || r.User == "" || r.Secret == "" || r.Catalog == "" {
			return nil, fmt.Errorf("%s rule %d: org, user, secret and catalog are all required", EnvRules, i)
		}
		if !isPlainIdent(r.Catalog) || !isPlainIdent(r.Secret) {
			return nil, fmt.Errorf("%s rule %d: secret and catalog must be plain identifiers", EnvRules, i)
		}
		lower := strings.ToLower(r.Catalog)
		if _, bad := reservedCatalogs[lower]; bad || strings.HasPrefix(lower, "__") {
			return nil, fmt.Errorf("%s rule %d: catalog name %q is reserved", EnvRules, i, r.Catalog)
		}
		for _, c := range r.AllowedCIDRs {
			if _, err := netip.ParsePrefix(c); err != nil {
				return nil, fmt.Errorf("%s rule %d: allowed_cidrs entry %q: %w", EnvRules, i, c, err)
			}
		}
		key := r.OrgID + "\x00" + lower
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("%s rule %d: duplicate catalog %q for org %s", EnvRules, i, r.Catalog, r.OrgID)
		}
		seen[key] = struct{}{}
	}
	return rules, nil
}

// RulesForOrg returns the rules that apply to orgID.
func RulesForOrg(rules []Rule, orgID string) []Rule {
	var out []Rule
	for _, r := range rules {
		if r.OrgID == orgID {
			out = append(out, r)
		}
	}
	return out
}

// MatchSecret returns the rule that names this (org, user, secret), if any.
// Secret names are case-insensitive in DuckDB.
func MatchSecret(rules []Rule, orgID, user, secret string) (Rule, bool) {
	for _, r := range rules {
		if r.OrgID == orgID && r.User == user && strings.EqualFold(r.Secret, secret) {
			return r, true
		}
	}
	return Rule{}, false
}

// Params are the allowlisted connection parameters of a Postgres secret.
type Params struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Database string `json:"database"`
	User     string `json:"user"`
	Password string `json:"password"`
	SSLMode  string `json:"sslmode,omitempty"`
}

// fingerprintIterations is the PBKDF2 work factor of Fingerprint. The
// fingerprint appears in logs and in the session-create message, and the
// password is one of its inputs, so a fast hash would let a reader of the logs
// test password guesses cheaply.
const fingerprintIterations = 600_000

// fingerprintCache holds computed fingerprints by parameter set. It lives in
// memory only; the control plane computes a fingerprint on every session
// create of an opted-in user, and the derivation is deliberately slow.
var fingerprintCache sync.Map // Params -> string

// Fingerprint identifies the parameter set without revealing it. The worker
// and the control plane compare fingerprints to detect a worker whose
// attachment is older than the user's current secret.
func (p Params) Fingerprint() string {
	if cached, ok := fingerprintCache.Load(p); ok {
		return cached.(string)
	}
	var public []byte
	for _, part := range []string{p.Host, strconv.Itoa(p.Port), p.Database, p.User, p.SSLMode} {
		public = append(public, strconv.Itoa(len(part))...)
		public = append(public, 0)
		public = append(public, part...)
	}
	// The public parameters are the salt, so equal passwords on different
	// destinations give unrelated fingerprints.
	salt := append([]byte("duckgres-postgres-federation-v1\x00"), public...)
	key, err := pbkdf2.Key(sha256.New, p.Password, salt, fingerprintIterations, 16)
	if err != nil {
		// Unreachable with these fixed arguments; never fall back to a value
		// two different parameter sets could share.
		panic("pgfederation: fingerprint derivation failed: " + err.Error())
	}
	fp := hex.EncodeToString(key)
	fingerprintCache.Store(p, fp)
	return fp
}

// Catalog is one worker-managed catalog, as sent to the worker at activation.
// It carries a password: never log it.
type Catalog struct {
	Name        string `json:"name"`
	Fingerprint string `json:"fingerprint"`
	Params
	// HostAddr is the address the control plane validated. The worker dials
	// exactly this address (libpq hostaddr) and uses Host only for TLS.
	HostAddr string `json:"hostaddr"`
}

// Expected names a catalog and the fingerprint a session's user requires.
type Expected struct {
	Name        string `json:"name"`
	Fingerprint string `json:"fingerprint"`
}

// ErrStaleWorker is the marker a worker puts in its session-create error when
// its attachments do not match what the session expects. The control plane
// recycles such a worker and acquires a fresh one.
const ErrStaleWorker = "postgres federation catalog is stale on this worker"

var allowedSSLModes = map[string]struct{}{
	"disable": {}, "allow": {}, "prefer": {}, "require": {}, "verify-ca": {}, "verify-full": {},
}

// ParseError reports why a CREATE SECRET statement cannot drive a federated
// catalog. Its text never contains parameter values.
type ParseError struct{ Reason string }

func (e *ParseError) Error() string { return e.Reason }

func parseErr(format string, args ...any) error {
	return &ParseError{Reason: fmt.Sprintf(format, args...)}
}

// ParseCreateSecret parses
//
//	CREATE [OR REPLACE] [TEMPORARY|TEMP|PERSISTENT] SECRET [IF NOT EXISTS] <name>
//	    (TYPE postgres, HOST '..', PORT .., DATABASE '..', USER '..', PASSWORD '..' [, SSLMODE '..']) [;]
//
// and nothing else. Any unknown parameter, any value that is not a plain
// literal, and any trailing statement is an error, so a statement that this
// function accepts cannot carry SQL beyond the listed parameters.
func ParseCreateSecret(stmt string) (name string, p Params, err error) {
	s := &scanner{src: stmt}
	if !s.keyword("CREATE") {
		return "", p, parseErr("not a CREATE SECRET statement")
	}
	if s.keyword("OR") {
		if !s.keyword("REPLACE") {
			return "", p, parseErr("expected REPLACE after OR")
		}
	}
	_ = s.keyword("TEMPORARY") || s.keyword("TEMP") || s.keyword("PERSISTENT")
	if !s.keyword("SECRET") {
		return "", p, parseErr("not a CREATE SECRET statement")
	}
	if s.keyword("IF") {
		if !s.keyword("NOT") || !s.keyword("EXISTS") {
			return "", p, parseErr("expected IF NOT EXISTS")
		}
	}
	name, ok := s.ident()
	if !ok {
		return "", p, parseErr("secret must be named")
	}
	if !s.punct('(') {
		return "", p, parseErr("expected '(' after the secret name")
	}
	seen := map[string]struct{}{}
	sawType := false
	for {
		key, ok := s.ident()
		if !ok {
			return "", p, parseErr("expected a parameter name")
		}
		key = strings.ToLower(key)
		if _, dup := seen[key]; dup {
			return "", p, parseErr("parameter %q is given twice", key)
		}
		seen[key] = struct{}{}
		val, ok := s.value()
		if !ok {
			return "", p, parseErr("parameter %q must be a plain literal", key)
		}
		switch key {
		case "type":
			if !strings.EqualFold(val, "postgres") {
				return "", p, parseErr("secret type is not postgres")
			}
			sawType = true
		case "host":
			p.Host = val
		case "port":
			port, convErr := strconv.Atoi(val)
			if convErr != nil || port < 1 || port > 65535 {
				return "", p, parseErr("port is not a valid TCP port")
			}
			p.Port = port
		case "database", "dbname":
			if p.Database != "" {
				return "", p, parseErr("database is given twice")
			}
			p.Database = val
		case "user":
			p.User = val
		case "password":
			p.Password = val
		case "sslmode":
			mode := strings.ToLower(val)
			if _, ok := allowedSSLModes[mode]; !ok {
				return "", p, parseErr("sslmode is not a libpq sslmode")
			}
			p.SSLMode = mode
		default:
			return "", p, parseErr("parameter %q is not supported for a federated catalog", key)
		}
		if s.punct(',') {
			continue
		}
		if s.punct(')') {
			break
		}
		return "", p, parseErr("expected ',' or ')' after parameter %q", key)
	}
	_ = s.punct(';')
	if !s.atEnd() {
		return "", p, parseErr("unexpected text after the CREATE SECRET statement")
	}
	if !sawType {
		return "", p, parseErr("secret has no TYPE")
	}
	if p.Host == "" || p.Database == "" || p.User == "" {
		return "", p, parseErr("host, database and user are required")
	}
	if strings.ContainsAny(p.Host, " \t\r\n'\\/,=") {
		return "", p, parseErr("host is not a plain hostname or address")
	}
	if p.Port == 0 {
		p.Port = 5432
	}
	return name, p, nil
}

// scanner is a minimal SQL tokenizer for ParseCreateSecret. It accepts only
// the token shapes that statement needs and treats everything else as an error.
type scanner struct {
	src string
	pos int
}

// skipSpace skips whitespace and comments: DuckDB reads comments as
// whitespace, and these rules match its lexer.
func (s *scanner) skipSpace() {
	for s.pos < len(s.src) {
		switch c := s.src[s.pos]; {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n' || c == '\f':
			s.pos++
		case c == '-' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '-':
			for s.pos < len(s.src) && s.src[s.pos] != '\n' && s.src[s.pos] != '\r' {
				s.pos++
			}
		case c == '/' && s.pos+1 < len(s.src) && s.src[s.pos+1] == '*':
			end, ok := blockCommentEnd(s.src, s.pos)
			if !ok {
				return
			}
			s.pos = end
		default:
			return
		}
	}
}

// blockCommentEnd returns the offset just past the nested block comment that
// starts at src[start], or false when it never closes.
func blockCommentEnd(src string, start int) (int, bool) {
	depth := 0
	for i := start; i+1 < len(src); {
		switch {
		case src[i] == '/' && src[i+1] == '*':
			depth++
			i += 2
		case src[i] == '*' && src[i+1] == '/':
			depth--
			i += 2
			if depth == 0 {
				return i, true
			}
		default:
			i++
		}
	}
	return 0, false
}

func (s *scanner) atEnd() bool {
	s.skipSpace()
	return s.pos >= len(s.src)
}

func (s *scanner) punct(c byte) bool {
	s.skipSpace()
	if s.pos < len(s.src) && s.src[s.pos] == c {
		s.pos++
		return true
	}
	return false
}

func isIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isIdentPart(c byte) bool { return isIdentStart(c) || (c >= '0' && c <= '9') }

func isPlainIdent(v string) bool {
	if v == "" || !isIdentStart(v[0]) {
		return false
	}
	for i := 1; i < len(v); i++ {
		if !isIdentPart(v[i]) {
			return false
		}
	}
	return true
}

func (s *scanner) bareWord() (string, bool) {
	s.skipSpace()
	if s.pos >= len(s.src) || !isIdentStart(s.src[s.pos]) {
		return "", false
	}
	start := s.pos
	for s.pos < len(s.src) && isIdentPart(s.src[s.pos]) {
		s.pos++
	}
	return s.src[start:s.pos], true
}

// keyword consumes kw (case-insensitive) when it is the next bare word.
func (s *scanner) keyword(kw string) bool {
	save := s.pos
	word, ok := s.bareWord()
	if ok && strings.EqualFold(word, kw) {
		return true
	}
	s.pos = save
	return false
}

func (s *scanner) quoted(q byte) (string, bool) {
	s.skipSpace()
	if s.pos >= len(s.src) || s.src[s.pos] != q {
		return "", false
	}
	i := s.pos + 1
	var sb strings.Builder
	for i < len(s.src) {
		c := s.src[i]
		if c == q {
			if i+1 < len(s.src) && s.src[i+1] == q {
				sb.WriteByte(q)
				i += 2
				continue
			}
			s.pos = i + 1
			return sb.String(), true
		}
		sb.WriteByte(c)
		i++
	}
	return "", false
}

// ident reads a bare or double-quoted identifier.
func (s *scanner) ident() (string, bool) {
	if v, ok := s.quoted('"'); ok {
		return v, v != ""
	}
	return s.bareWord()
}

// value reads one parameter value: a single-quoted string, an identifier, or
// an unsigned integer.
func (s *scanner) value() (string, bool) {
	if v, ok := s.quoted('\''); ok {
		return v, true
	}
	if v, ok := s.ident(); ok {
		return v, true
	}
	s.skipSpace()
	start := s.pos
	for s.pos < len(s.src) && s.src[s.pos] >= '0' && s.src[s.pos] <= '9' {
		s.pos++
	}
	if s.pos == start {
		return "", false
	}
	return s.src[start:s.pos], true
}

// Resolver is the subset of net.Resolver that ResolveHost needs.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// ResolveHost resolves host and returns one address the worker may dial. Every
// address the name resolves to must be acceptable (public, or inside one of
// allowedCIDRs): a name that mixes acceptable and unacceptable addresses is
// refused, because the refused ones show the name is not under the control of
// a party we can trust to keep it pointed at a safe destination.
func ResolveHost(ctx context.Context, resolver Resolver, host string, allowedCIDRs []string) (string, error) {
	policy := &egress.Policy{}
	for _, c := range allowedCIDRs {
		p, err := netip.ParsePrefix(c)
		if err != nil {
			return "", fmt.Errorf("allowed_cidrs entry %q: %w", c, err)
		}
		policy.AllowedPrefixes = append(policy.AllowedPrefixes, p.Masked())
	}
	// internal/egress is the same public-address policy the cache proxy and
	// the worker's cache-proxy router apply to tenant-directed dials.
	acceptable := func(a netip.Addr) bool { return policy.RefusalReason(a) == "" }

	var addrs []netip.Addr
	if literal, err := netip.ParseAddr(host); err == nil {
		addrs = []netip.Addr{literal}
	} else {
		if resolver == nil {
			resolver = net.DefaultResolver
		}
		addrs, err = resolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return "", fmt.Errorf("resolve federation host: %w", err)
		}
	}
	if len(addrs) == 0 {
		return "", errors.New("federation host resolves to no address")
	}
	for _, a := range addrs {
		if !acceptable(a) {
			return "", errors.New("federation host resolves to an address that is not public and not in allowed_cidrs")
		}
	}
	// Prefer IPv4 and keep the choice stable across calls.
	sort.SliceStable(addrs, func(i, j int) bool {
		ai, aj := addrs[i].Unmap(), addrs[j].Unmap()
		if ai.Is4() != aj.Is4() {
			return ai.Is4()
		}
		return ai.Less(aj)
	})
	return addrs[0].Unmap().String(), nil
}

// QuoteLiteral renders v as a single-quoted SQL string literal.
func QuoteLiteral(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'"
}

// QuoteIdent renders v as a double-quoted SQL identifier.
func QuoteIdent(v string) string {
	return `"` + strings.ReplaceAll(v, `"`, `""`) + `"`
}

// SecretSQL builds the temporary secret the worker creates for one attach.
func (c Catalog) SecretSQL(secretName string) string {
	return fmt.Sprintf(
		"CREATE OR REPLACE TEMPORARY SECRET %s (TYPE postgres, HOST %s, PORT %d, DATABASE %s, USER %s, PASSWORD %s)",
		QuoteIdent(secretName), QuoteLiteral(c.Host), c.Port, QuoteLiteral(c.Database), QuoteLiteral(c.User), QuoteLiteral(c.Password))
}

// AttachSQL builds the read-only ATTACH. hostaddr pins the dialed address to
// the one the control plane validated; Host (from the secret) is still what
// TLS verifies.
func (c Catalog) AttachSQL(secretName string) (string, error) {
	addr, err := netip.ParseAddr(c.HostAddr)
	if err != nil {
		return "", fmt.Errorf("federated catalog %q has no valid hostaddr", c.Name)
	}
	dsn := "hostaddr=" + addr.String() + " connect_timeout=10"
	if c.SSLMode != "" {
		if _, ok := allowedSSLModes[c.SSLMode]; !ok {
			return "", fmt.Errorf("federated catalog %q has an invalid sslmode", c.Name)
		}
		dsn += " sslmode=" + c.SSLMode
	}
	return fmt.Sprintf("ATTACH %s AS %s (TYPE postgres, SECRET %s, READ_ONLY)",
		QuoteLiteral(dsn), QuoteIdent(c.Name), QuoteIdent(secretName)), nil
}

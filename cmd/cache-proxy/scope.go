package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"net/http"
	"net/url"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Tenant scoping of the cache.
//
// Every cache key mixes in a scope, and the scope decides who can reach an
// entry. The proxy holds no secret keys and cannot verify a signature, so a
// scope is derived from the caller's session credentials: an access key ID
// is an identifier, not a secret, and is not enough on its own.
//
// This is an interim measure. Per-request authorization with the origin is
// planned; until then the README ("Security boundaries") lists what the
// scope does not cover.
//
// classifyRequest sorts each cacheable GET into one of three groups:
//
//   - STS credentials: a SigV4 Authorization header plus exactly one
//     X-Amz-Security-Token. The scope is a hash of the access key ID and the
//     session token. The token is long, random and known only to the holder
//     of that credential set, so the key ID alone no longer selects a scope.
//   - Anonymous: no Authorization header, no session token, no
//     query-string authentication and no other header an origin may
//     authorize on (any X-Amz-*, Cookie, X-Api-Key). These share one scope,
//     which only ever holds what S3 served to a caller with no credentials.
//   - Everything else is never cached and never served from cache: SigV4
//     without a session token (long-lived static keys), an Authorization
//     header the proxy cannot parse or does not recognize, repeated
//     credential headers, query-string (presigned) authentication, and an
//     SSE-C key header (a second secret the scope does not cover). The
//     request goes to the origin unchanged and the origin decides.
//
// Entries in an STS scope are written only after the origin answered a
// request that carried that key ID and token, and are read only by requests
// that carry both again.

const (
	sigV4Algorithm      = "AWS4-HMAC-SHA256"
	securityTokenHeader = "X-Amz-Security-Token"
	// An SSE-C object is readable only with its key, which no scope covers.
	sseCustomerKeyHeader = "X-Amz-Server-Side-Encryption-Customer-Key"

	// Scope values contain "/", which no scope of the previous cache format
	// could, so keys of the two formats never coincide. Entries of the
	// previous format are removed at startup (cache_format.go).
	stsScopePrefix = "scope/v2/sts/"
	anonymousScope = "scope/v2/anonymous"

	stsScopeDomain   = "duckgres-cache-proxy/tenant-scope/v2\x00"
	scopeLogIDDomain = "duckgres-cache-proxy/scope-log-id/v1\x00"
)

// Credential classes. The cacheable ones label nothing; the others are the
// reason label of cache_proxy_cache_bypass_total.
const (
	credentialClassSTS       = "sts"
	credentialClassAnonymous = "anonymous"

	bypassStaticCredentials    = "static_credentials"
	bypassPresignedURL         = "presigned_url"
	bypassMalformedAuth        = "malformed_authorization"
	bypassUnsupportedAuth      = "unsupported_authorization"
	bypassAmbiguousCredentials = "ambiguous_credentials"
)

var cacheBypassTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "cache_proxy_cache_bypass_total",
	Help: "Cacheable-host GETs forwarded without touching the cache because their credentials cannot scope a cache entry, by reason",
}, []string{"reason"})

// requestScope is the outcome of classifyRequest.
type requestScope struct {
	// class is a credential class or, when cacheable is false, the bypass
	// reason.
	class     string
	cacheable bool
	// scope is mixed into every cache key (CacheKey, BlockKey) and into the
	// object-size map. Empty when cacheable is false. It is derived from the
	// session token, so it must never be logged; log scopeLogID(scope).
	scope string
}

func uncachedScope(reason string) requestScope {
	return requestScope{class: reason}
}

// classifyRequest decides whether a request may use the cache and under
// which scope. It never fails open: anything it cannot classify with
// certainty is not cacheable.
func classifyRequest(r *http.Request) requestScope {
	if hasQueryAuth(r.URL) {
		return uncachedScope(bypassPresignedURL)
	}
	if len(r.Header.Values(sseCustomerKeyHeader)) > 0 {
		return uncachedScope(bypassUnsupportedAuth)
	}
	auth := r.Header.Values("Authorization")
	tokens := r.Header.Values(securityTokenHeader)
	if len(auth) > 1 || len(tokens) > 1 {
		// The origin may read a different value than the proxy would.
		return uncachedScope(bypassAmbiguousCredentials)
	}
	if len(auth) == 0 {
		if len(tokens) > 0 {
			return uncachedScope(bypassAmbiguousCredentials)
		}
		if hasNonSigV4HeaderCredentials(r.Header) {
			return uncachedScope(bypassUnsupportedAuth)
		}
		return requestScope{class: credentialClassAnonymous, cacheable: true, scope: anonymousScope}
	}
	if scheme, _, _ := strings.Cut(auth[0], " "); scheme != sigV4Algorithm {
		return uncachedScope(bypassUnsupportedAuth)
	}
	accessKeyID, ok := parseSigV4AccessKeyID(auth[0])
	if !ok {
		return uncachedScope(bypassMalformedAuth)
	}
	if len(tokens) == 0 || tokens[0] == "" {
		return uncachedScope(bypassStaticCredentials)
	}
	return requestScope{class: credentialClassSTS, cacheable: true, scope: stsScope(accessKeyID, tokens[0])}
}

// hasNonSigV4HeaderCredentials reports whether a request with no
// Authorization header still carries a header an origin may authorize on.
// An unsigned DuckDB httpfs request sends none of these. The list cannot be
// complete for arbitrary origins; it covers S3 and the common cases.
func hasNonSigV4HeaderCredentials(h http.Header) bool {
	for name := range h {
		name = strings.ToLower(name)
		if strings.HasPrefix(name, "x-amz-") || name == "cookie" || name == "x-api-key" {
			return true
		}
	}
	return false
}

// parseSigV4AccessKeyID returns the access key ID of a header of the exact
// form
//
//	AWS4-HMAC-SHA256 Credential=<id>/<date>/<region>/<service>/aws4_request, SignedHeaders=<list>, Signature=<sig>
//
// with each of the three components present once and nothing else. The
// parser is deliberately stricter than the origin's: a header it rejects is
// not cached, so a difference in leniency can only cost a cache hit.
func parseSigV4AccessKeyID(value string) (string, bool) {
	rest, ok := strings.CutPrefix(value, sigV4Algorithm+" ")
	if !ok {
		return "", false
	}
	var accessKeyID string
	var haveCredential, haveSignedHeaders, haveSignature bool
	for _, part := range strings.Split(rest, ",") {
		name, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || val == "" || strings.ContainsAny(val, " \t") {
			return "", false
		}
		switch name {
		case "Credential":
			if haveCredential {
				return "", false
			}
			haveCredential = true
			fields := strings.Split(val, "/")
			if len(fields) != 5 || fields[4] != "aws4_request" {
				return "", false
			}
			for _, f := range fields {
				if f == "" {
					return "", false
				}
			}
			accessKeyID = fields[0]
		case "SignedHeaders":
			if haveSignedHeaders {
				return "", false
			}
			haveSignedHeaders = true
		case "Signature":
			if haveSignature {
				return "", false
			}
			haveSignature = true
		default:
			return "", false
		}
	}
	if !haveCredential || !haveSignedHeaders || !haveSignature {
		return "", false
	}
	return accessKeyID, true
}

// hasQueryAuth reports whether the query string may carry authentication:
// SigV4 presigning (X-Amz-Signature, X-Amz-Credential, X-Amz-Security-Token,
// ...) or SigV2 (AWSAccessKeyId, Signature). It errs toward true: the raw
// query is matched case-insensitively as well as the decoded parameter
// names, and a query that does not parse counts as authenticated.
func hasQueryAuth(u *url.URL) bool {
	if u == nil || u.RawQuery == "" {
		return false
	}
	raw := strings.ToLower(u.RawQuery)
	if strings.Contains(raw, "x-amz-") || strings.Contains(raw, "awsaccesskeyid") || strings.Contains(raw, "signature") {
		return true
	}
	values, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return true
	}
	for name := range values {
		name = strings.ToLower(name)
		if strings.HasPrefix(name, "x-amz-") || name == "awsaccesskeyid" || name == "signature" {
			return true
		}
	}
	return false
}

// stsScope derives the cache scope of an STS credential set. The hash is
// unkeyed and identical on every proxy, because peers exchange entries by
// cache key and on-disk entries must stay reachable after a restart. The
// session token supplies the secrecy: without it the scope cannot be
// computed. Fields are length-prefixed so no pair of values can collide by
// shifting bytes across the boundary.
func stsScope(accessKeyID, sessionToken string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(stsScopeDomain))
	writeLengthPrefixed(h, accessKeyID)
	writeLengthPrefixed(h, sessionToken)
	return stsScopePrefix + hex.EncodeToString(h.Sum(nil))
}

func writeLengthPrefixed(h hash.Hash, s string) {
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(s)))
	_, _ = h.Write(n[:])
	_, _ = h.Write([]byte(s))
}

// scopeLogID is the identifier of a scope that is safe to log and to put in
// a span. It is a separate, truncated, one-way hash: the scope itself plus a
// URL reproduces a cache key, and a cache key is all the peer API asks for.
// The ID is the same on every proxy and across restarts, so hits can be
// attributed to one credential set fleet-wide.
func scopeLogID(scope string) string {
	if scope == anonymousScope {
		return credentialClassAnonymous
	}
	sum := sha256.Sum256([]byte(scopeLogIDDomain + scope))
	return hex.EncodeToString(sum[:8])
}

// cacheKeyLogID shortens a cache key for logs and spans. The full key is a
// capability on the peer API; the first 64 of its 256 bits still identify
// the on-disk file to an operator.
func cacheKeyLogID(key string) string {
	const n = 16
	if len(key) <= n {
		return key
	}
	return key[:n]
}

// logURL renders a request URL for logs. Query-string authentication puts
// the signature and the session token in the URL, so when the query may
// carry any, every parameter value is replaced. A userinfo password is
// always replaced.
func logURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	if !hasQueryAuth(u) {
		return u.Redacted()
	}
	redacted := *u
	params := strings.Split(u.RawQuery, "&")
	for i, param := range params {
		if name, _, hasValue := strings.Cut(param, "="); hasValue {
			params[i] = name + "=REDACTED"
		}
	}
	redacted.RawQuery = strings.Join(params, "&")
	return redacted.Redacted()
}

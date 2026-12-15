package main

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
)

// TenantScope derives the cache namespace of a request and reports whether
// the request may use the cache at all.
//
// The proxy cannot verify a SigV4 signature: it never holds the secret key.
// The scope must therefore be bound to something the requester can only
// present if it holds the credentials. The access key ID alone does not
// qualify: it is an identifier, and a request that copies another tenant's ID
// next to a garbage signature would otherwise be served that tenant's warm
// entries without S3 ever checking it. The STS session token does qualify:
// it is part of the credential secret, unique per issued credential set, and
// sent with every request signed by temporary credentials, such as those the
// control plane brokers through STS AssumeRole.
//
//   - No Authorization header: the shared public namespace (""), cacheable.
//     An entry there comes from an anonymous read, or from a presigned URL
//     whose signature is part of the URL and therefore of the cache key.
//   - SigV4 with a single non-empty X-Amz-Security-Token: a digest of the
//     access key ID and the session token, cacheable. A request missing the
//     token misses and goes to the origin, where S3 authorization applies.
//   - Any SSE-C header: not cacheable, whatever the Authorization.
//   - Any other Authorization (long-term keys without a session token, SigV2,
//     malformed or repeated headers): not cacheable. The request is forwarded
//     verbatim, so it is authorized by the origin every time and never
//     populates an entry another request could match.
//
// The scope is a digest, so neither the session token nor the access key ID
// appears in cache keys or anywhere else the scope flows.
func TenantScope(r *http.Request) (scope string, cacheable bool) {
	// An SSE-C read carries a customer decryption key, a secret the scope
	// cannot include. Caching it would serve plaintext to anyone holding the
	// URL, such as a presigned one, without the key.
	for name := range r.Header {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), "X-Amz-Server-Side-Encryption-Customer-") {
			return "", false
		}
	}
	auths := r.Header.Values("Authorization")
	if len(auths) == 0 {
		return "", true
	}
	tokens := r.Header.Values("X-Amz-Security-Token")
	if len(auths) != 1 || len(tokens) != 1 || tokens[0] == "" {
		return "", false
	}
	accessKeyID := sigV4AccessKeyID(auths[0])
	if accessKeyID == "" {
		return "", false
	}
	// HTTP header values cannot contain NUL, so the separator keeps the
	// access key ID / token boundary unambiguous.
	h := sha256.New()
	_, _ = h.Write([]byte("sigv4-sts\x00"))
	_, _ = h.Write([]byte(accessKeyID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(tokens[0]))
	return hex.EncodeToString(h.Sum(nil)), true
}

// sigV4AccessKeyID returns the access key ID from a SigV4 Authorization header
// ("AWS4-HMAC-SHA256 Credential=<ACCESS_KEY_ID>/<date>/<region>/s3/aws4_request,
// SignedHeaders=..., Signature=...") or "" when the header is not SigV4 or
// lacks any of the three mandatory non-empty fields.
func sigV4AccessKeyID(auth string) string {
	params, ok := strings.CutPrefix(auth, "AWS4-HMAC-SHA256 ")
	if !ok {
		return ""
	}
	fields := map[string]string{}
	for _, part := range strings.Split(params, ",") {
		k, v, found := strings.Cut(strings.TrimSpace(part), "=")
		if !found {
			return ""
		}
		fields[k] = v
	}
	if fields["SignedHeaders"] == "" || fields["Signature"] == "" {
		return ""
	}
	id, _, found := strings.Cut(fields["Credential"], "/")
	if !found {
		return ""
	}
	return id
}

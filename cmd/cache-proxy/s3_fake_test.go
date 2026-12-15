package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// This file is the authenticating origin the tenant-scope tests run against.
// The other origins in this package serve any caller, so counting their
// requests says nothing about what a caller without valid credentials
// receives. fakeS3 verifies SigV4 the way S3 does: it rebuilds the canonical
// request from the headers the caller listed in SignedHeaders and compares
// signatures, checks the session token, then applies a per-credential prefix
// policy. Range and 416 are evaluated only after that.

const (
	fakeS3Region       = "us-east-1"
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// testCredentials is one credential set. An empty SessionToken is a
// long-lived static key.
type testCredentials struct {
	AccessKeyID  string
	SecretKey    string
	SessionToken string
}

// signSigV4 signs req the way DuckDB httpfs does (duckdb-httpfs
// src/s3fs.cpp): the signed headers are host, x-amz-content-sha256,
// x-amz-date and, with a session token, x-amz-security-token. Range is not
// signed, which is what lets the proxy rewrite it in block mode.
func signSigV4(req *http.Request, c testCredentials, at time.Time) {
	amzDate := at.UTC().Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", emptyPayloadSHA256)
	signed := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	if c.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.SessionToken)
		signed = append(signed, "x-amz-security-token")
	}
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	signature := sigV4Signature(req.Method, req.URL, host, req.Header, signed, c.SecretKey, amzDate)
	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s/%s/s3/aws4_request, SignedHeaders=%s, Signature=%s",
		c.AccessKeyID, amzDate[:8], fakeS3Region, strings.Join(signed, ";"), signature))
}

// sigV4Signature computes an AWS Signature Version 4 over exactly the
// headers named in signedHeaders. The signer and the fake origin share it.
func sigV4Signature(method string, u *url.URL, host string, header http.Header, signedHeaders []string, secretKey, amzDate string) string {
	var canonicalHeaders strings.Builder
	for _, name := range signedHeaders {
		value := header.Get(name)
		if name == "host" {
			value = host
		}
		canonicalHeaders.WriteString(name + ":" + strings.TrimSpace(value) + "\n")
	}
	canonicalRequest := strings.Join([]string{
		method,
		u.EscapedPath(),
		canonicalQuery(u),
		canonicalHeaders.String(),
		strings.Join(signedHeaders, ";"),
		header.Get("X-Amz-Content-Sha256"),
	}, "\n")
	date := amzDate[:8]
	requestHash := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		date + "/" + fakeS3Region + "/s3/aws4_request",
		hex.EncodeToString(requestHash[:]),
	}, "\n")
	key := hmacSHA256([]byte("AWS4"+secretKey), date)
	key = hmacSHA256(key, fakeS3Region)
	key = hmacSHA256(key, "s3")
	key = hmacSHA256(key, "aws4_request")
	return hex.EncodeToString(hmacSHA256(key, stringToSign))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(data))
	return mac.Sum(nil)
}

func canonicalQuery(u *url.URL) string {
	values := u.Query()
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	var parts []string
	for _, name := range names {
		for _, value := range values[name] {
			parts = append(parts, awsURIEncode(name)+"="+awsURIEncode(value))
		}
	}
	return strings.Join(parts, "&")
}

func awsURIEncode(s string) string {
	return strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
}

// fakeS3Principal is a credential set the fake origin knows, with the key
// prefix its policy allows.
type fakeS3Principal struct {
	credentials   testCredentials
	allowedPrefix string // object path prefix, for example "/bucket/org-a/"
	expired       bool
}

// fakeS3 is an origin that authenticates and authorizes like S3.
type fakeS3 struct {
	*httptest.Server
	t testing.TB

	mu           sync.Mutex
	principals   map[string]*fakeS3Principal
	objects      map[string][]byte // "/bucket/key" -> body
	publicPrefix string
	// requests counts every request; objectBodies counts authorized object
	// GETs answered with data; lists counts authorized LISTs; denied counts
	// 4xx authentication and authorization refusals.
	requests     int
	objectBodies int
	lists        int
	denied       int
}

func newFakeS3(t testing.TB) *fakeS3 {
	t.Helper()
	f := &fakeS3{
		t:            t,
		principals:   make(map[string]*fakeS3Principal),
		objects:      make(map[string][]byte),
		publicPrefix: "/bucket/public/",
	}
	f.Server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.Close)
	return f
}

func (f *fakeS3) addPrincipal(c testCredentials, allowedPrefix string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.principals[c.AccessKeyID] = &fakeS3Principal{credentials: c, allowedPrefix: allowedPrefix}
}

func (f *fakeS3) expire(accessKeyID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.principals[accessKeyID].expired = true
}

func (f *fakeS3) putObject(path string, body []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[path] = body
}

type fakeS3Counts struct{ requests, objectBodies, lists, denied int }

func (f *fakeS3) counts() fakeS3Counts {
	f.mu.Lock()
	defer f.mu.Unlock()
	return fakeS3Counts{f.requests, f.objectBodies, f.lists, f.denied}
}

// bareSigV4Authorization is a SigV4 Authorization header with a placeholder
// signature, no date and no session token.
func bareSigV4Authorization(accessKeyID string) string {
	return "AWS4-HMAC-SHA256 Credential=" + accessKeyID + "/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc"
}

func (f *fakeS3) deny(w http.ResponseWriter, status int, code, message, extra string) {
	f.denied++
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>`+"\n"+
		`<Error><Code>%s</Code><Message>%s</Message>%s<RequestId>TESTREQUESTID</RequestId></Error>`, code, message, extra)
}

// authenticate returns the caller's principal (nil for an anonymous caller)
// or writes the refusal and returns ok=false.
func (f *fakeS3) authenticate(w http.ResponseWriter, r *http.Request) (principal *fakeS3Principal, ok bool) {
	auth := r.Header.Get("Authorization")
	if auth == "" {
		return nil, true
	}
	accessKeyID, signedHeaders, signature, parsed := parseFakeS3Authorization(auth)
	if !parsed {
		f.deny(w, http.StatusBadRequest, "AuthorizationHeaderMalformed", "The authorization header is malformed.", "")
		return nil, false
	}
	// Like S3, error envelopes echo what the caller sent. The proxy must
	// relay them and must not log them.
	echo := "<AWSAccessKeyId>" + accessKeyID + "</AWSAccessKeyId>"
	principal = f.principals[accessKeyID]
	if principal == nil {
		f.deny(w, http.StatusForbidden, "InvalidAccessKeyId", "The AWS Access Key Id you provided does not exist in our records.", echo)
		return nil, false
	}
	token := r.Header.Get("X-Amz-Security-Token")
	if token != principal.credentials.SessionToken {
		f.deny(w, http.StatusForbidden, "InvalidToken", "The provided token is malformed or otherwise invalid.", echo+"<Token-0>"+token+"</Token-0>")
		return nil, false
	}
	amzDate := r.Header.Get("X-Amz-Date")
	at, err := time.Parse("20060102T150405Z", amzDate)
	if err != nil || time.Since(at).Abs() > 15*time.Minute {
		f.deny(w, http.StatusForbidden, "RequestTimeTooSkewed", "The difference between the request time and the current time is too large.", echo)
		return nil, false
	}
	want := sigV4Signature(r.Method, r.URL, r.Host, r.Header, signedHeaders, principal.credentials.SecretKey, amzDate)
	if !hmac.Equal([]byte(want), []byte(signature)) {
		f.deny(w, http.StatusForbidden, "SignatureDoesNotMatch",
			"The request signature we calculated does not match the signature you provided. Check your key and signing method.",
			echo+"<SignatureProvided>"+signature+"</SignatureProvided><CanonicalRequest>x-amz-security-token:"+token+"</CanonicalRequest>")
		return nil, false
	}
	if principal.expired {
		f.deny(w, http.StatusBadRequest, "ExpiredToken", "The provided token has expired.", "<Token-0>"+token+"</Token-0>")
		return nil, false
	}
	return principal, true
}

func parseFakeS3Authorization(auth string) (accessKeyID string, signedHeaders []string, signature string, ok bool) {
	rest, found := strings.CutPrefix(auth, "AWS4-HMAC-SHA256 ")
	if !found {
		return "", nil, "", false
	}
	for _, part := range strings.Split(rest, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch name {
		case "Credential":
			accessKeyID, _, _ = strings.Cut(value, "/")
		case "SignedHeaders":
			signedHeaders = strings.Split(value, ";")
		case "Signature":
			signature = value
		}
	}
	return accessKeyID, signedHeaders, signature, accessKeyID != "" && len(signedHeaders) > 0 && signature != ""
}

// allowed applies the caller's policy to an object path.
func (f *fakeS3) allowed(principal *fakeS3Principal, path string) bool {
	if strings.HasPrefix(path, f.publicPrefix) {
		return true
	}
	return principal != nil && strings.HasPrefix(path, principal.allowedPrefix)
}

func (f *fakeS3) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests++

	principal, ok := f.authenticate(w, r)
	if !ok {
		return
	}
	if r.URL.Query().Get("list-type") == "2" {
		f.serveList(w, r, principal)
		return
	}
	path := r.URL.Path
	if !f.allowed(principal, path) {
		f.deny(w, http.StatusForbidden, "AccessDenied", "Access Denied", "")
		return
	}
	body, found := f.objects[path]
	if !found {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`)
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		return
	}
	rangeHeader := r.Header.Get("Range")
	if rangeHeader == "" {
		f.objectBodies++
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
		return
	}
	var start, end int
	if _, err := fmt.Sscanf(rangeHeader, "bytes=%d-%d", &start, &end); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if start >= len(body) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(body)))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	end = min(end, len(body)-1)
	f.objectBodies++
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(body)))
	w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(body[start : end+1])
}

// serveList answers ListObjectsV2 on "/bucket?list-type=2&prefix=<p>".
func (f *fakeS3) serveList(w http.ResponseWriter, r *http.Request, principal *fakeS3Principal) {
	bucket := strings.TrimSuffix(r.URL.Path, "/")
	prefix := bucket + "/" + r.URL.Query().Get("prefix")
	if !f.allowed(principal, prefix) {
		f.deny(w, http.StatusForbidden, "AccessDenied", "Access Denied", "")
		return
	}
	var keys []string
	for path := range f.objects {
		if strings.HasPrefix(path, prefix) {
			keys = append(keys, strings.TrimPrefix(path, bucket+"/"))
		}
	}
	sort.Strings(keys)
	f.lists++
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, `<ListBucketResult>`)
	for _, key := range keys {
		_, _ = fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size></Contents>`, key, len(f.objects[bucket+"/"+key]))
	}
	_, _ = io.WriteString(w, `</ListBucketResult>`)
}

// proxyUnderTest is a cache proxy behind a real listener, driven by a real
// HTTP client configured to use it as its forward proxy, as a worker does.
type proxyUnderTest struct {
	proxy  *CacheProxy
	store  *DiskCache
	listen *httptest.Server
	client *http.Client
}

func newProxyUnderTest(t testing.TB, peers *PeerManager, blockSize int64) *proxyUnderTest {
	t.Helper()
	store, err := NewDiskCache(t.TempDir(), 80)
	if err != nil {
		t.Fatal(err)
	}
	proxy := NewCacheProxy(store, peers, nil)
	proxy.originRetryInitialBackoff = 0
	proxy.originRetryMaxBackoff = 0
	if blockSize > 0 {
		proxy.blockMode = true
		proxy.blockSize = blockSize
		proxy.maxSpanBlocks = 8
	}
	listen := httptest.NewServer(http.HandlerFunc(proxy.HandleProxy))
	t.Cleanup(listen.Close)
	proxyURL, err := url.Parse(listen.URL)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{Proxy: http.ProxyURL(proxyURL), DisableCompression: true}
	t.Cleanup(transport.CloseIdleConnections)
	return &proxyUnderTest{proxy: proxy, store: store, listen: listen, client: &http.Client{Transport: transport}}
}

type proxiedResponse struct {
	status int
	header http.Header
	body   []byte
}

// get sends one GET through the proxy. credentials nil sends it unsigned;
// mutate, when set, edits the request after signing.
func (p *proxyUnderTest) get(t testing.TB, target string, credentials *testCredentials, rangeHeader string, mutate func(*http.Request)) proxiedResponse {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, target, nil)
	if err != nil {
		t.Fatal(err)
	}
	if credentials != nil {
		signSigV4(req, *credentials, time.Now())
	}
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	if mutate != nil {
		mutate(req)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		t.Fatalf("GET %s through proxy: %v", target, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", target, err)
	}
	return proxiedResponse{status: resp.StatusCode, header: resp.Header, body: body}
}

func (p *proxyUnderTest) entries() int {
	p.store.mu.Lock()
	defer p.store.mu.Unlock()
	return len(p.store.index)
}

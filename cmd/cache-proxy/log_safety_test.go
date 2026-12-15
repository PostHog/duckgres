package main

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/posthog/duckgres/internal/egress"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Tests for what may reach a log line, a span or an error response.

const (
	presignedSignature = "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
	presignedToken     = "presigned-session-token/Zm9yLXRlc3RzLW9ubHk+not/a/real/token=="
	presignedKeyID     = "ASIAPRESIGNED0000001"
)

func presignedQuery() string {
	return "X-Amz-Algorithm=AWS4-HMAC-SHA256" +
		"&X-Amz-Credential=" + url.QueryEscape(presignedKeyID+"/20260101/us-east-1/s3/aws4_request") +
		"&X-Amz-Date=20260101T000000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host" +
		"&X-Amz-Security-Token=" + url.QueryEscape(presignedToken) +
		"&X-Amz-Signature=" + presignedSignature
}

// presignedSecrets are the query values that must not be echoed. The
// parameter names may appear: logURL keeps names and replaces values.
func presignedSecrets() []string {
	return []string{presignedSignature, presignedToken, url.QueryEscape(presignedToken), presignedKeyID}
}

// recordedSpanText waits for a span called name and returns every string
// recorded on it: status description, attribute values and events.
func recordedSpanText(t *testing.T, sr *tracetest.SpanRecorder, name string) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		for _, span := range sr.Ended() {
			if span.Name() != name {
				continue
			}
			var b strings.Builder
			b.WriteString(span.Status().Description)
			for _, attr := range span.Attributes() {
				b.WriteString("\n" + string(attr.Key) + "=" + attr.Value.String())
			}
			for _, event := range span.Events() {
				b.WriteString("\n" + event.Name)
				for _, attr := range event.Attributes {
					b.WriteString("\n" + string(attr.Key) + "=" + attr.Value.String())
				}
			}
			return b.String()
		}
		if time.Now().After(deadline) {
			t.Fatalf("no %q span recorded; have %v", name, spanNames(sr))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func assertNoneOf(t *testing.T, where, text string, secrets []string) {
	t.Helper()
	for _, secret := range secrets {
		if strings.Contains(text, secret) {
			t.Errorf("%s contains %q:\n%s", where, secret, text)
		}
	}
}

// closedLoopbackAddress returns an address nothing listens on.
func closedLoopbackAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

// TestUncachedForwardErrorsOmitTheRequestURL: a request with query-string
// authentication is forwarded uncached. When the forward fails, the error
// from net/http spells out the whole URL. Neither the log, the span nor the
// error response may repeat the query values.
func TestUncachedForwardErrorsOmitTheRequestURL(t *testing.T) {
	t.Run("origin refuses the connection", func(t *testing.T) {
		logs, restore := captureSlog(t)
		defer restore()
		sr := withSpanRecorder(t)
		p := newProxyUnderTest(t, nil, 0)

		target := "http://" + closedLoopbackAddress(t) + "/bucket/org-a/data.parquet?" + presignedQuery()
		resp := p.get(t, target, nil, "", nil)
		if resp.status != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502; body %q", resp.status, resp.body)
		}
		if !strings.Contains(logs.String(), "Forward-proxy origin transport failed.") {
			t.Fatalf("transport failure was not logged:\n%s", logs.String())
		}
		assertNoneOf(t, "502 body", string(resp.body), presignedSecrets())
		assertNoneOf(t, "log", logs.String(), presignedSecrets())
		assertNoneOf(t, "span", recordedSpanText(t, sr, "cache.forward"), presignedSecrets())
	})

	t.Run("origin address is refused", func(t *testing.T) {
		logs, restore := captureSlog(t)
		defer restore()
		sr := withSpanRecorder(t)
		p := newProxyUnderTest(t, nil, 0)
		p.proxy.setOriginAddressPolicy(&egress.Policy{}) // production policy: no loopback exception

		target := "http://" + closedLoopbackAddress(t) + "/bucket/org-a/data.parquet?" + presignedQuery()
		resp := p.get(t, target, nil, "", nil)
		if resp.status != http.StatusForbidden {
			t.Fatalf("status = %d, want 403; body %q", resp.status, resp.body)
		}
		if !strings.Contains(logs.String(), "Forward-proxy origin address refused.") {
			t.Fatalf("address refusal was not logged:\n%s", logs.String())
		}
		assertNoneOf(t, "403 body", string(resp.body), presignedSecrets())
		assertNoneOf(t, "log", logs.String(), presignedSecrets())
		assertNoneOf(t, "span", recordedSpanText(t, sr, "cache.forward"), presignedSecrets())
	})

	t.Run("request cannot be built", func(t *testing.T) {
		logs, restore := captureSlog(t)
		defer restore()
		sr := withSpanRecorder(t)
		p := newProxyUnderTest(t, nil, 0)

		req := httptest.NewRequest(http.MethodGet, "http://s3.example/bucket/org-a/data.parquet", nil)
		req.URL.Host = "s3.example:notaport"
		req.URL.RawQuery = presignedQuery()
		rec := httptest.NewRecorder()
		p.proxy.forwardUncached(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body %q", rec.Code, rec.Body.String())
		}
		if !strings.Contains(logs.String(), "Forward-proxy request build failed.") {
			t.Fatalf("build failure was not logged:\n%s", logs.String())
		}
		assertNoneOf(t, "400 body", rec.Body.String(), presignedSecrets())
		assertNoneOf(t, "log", logs.String(), presignedSecrets())
		assertNoneOf(t, "span", recordedSpanText(t, sr, "cache.forward"), presignedSecrets())
	})
}

// TestOriginErrorSummaryIsOneBoundedLine: the code and message of an origin
// error envelope are text the origin chose. The summary keeps them on one
// line, printable and bounded.
func TestOriginErrorSummaryIsOneBoundedLine(t *testing.T) {
	message := "denied\r\ntime=2026-01-01T00:00:00Z level=INFO msg=\"Served.\" scope=feedfacefeedface client=10.9.9.9:1" +
		"\x00\x1b[31m\x7f\u0085\u2028\u2029\tend \xff\xfe"
	body := []byte("<Error><Code>Access\nDenied\x1b[0m</Code><Message>" + message + "</Message></Error>")
	got := originErrorSummary(body)
	if !utf8.ValidString(got) {
		t.Errorf("summary is not valid UTF-8: %q", got)
	}
	for _, r := range got {
		if !unicode.IsPrint(r) {
			t.Errorf("summary contains the non-printable rune %U: %q", r, got)
		}
	}
	if !strings.HasPrefix(got, "Access Denied [0m: denied  time=2026-01-01T00:00:00Z") {
		t.Errorf("summary = %q", got)
	}

	// Bounded, and cut on a rune boundary.
	long := []byte("<Error><Code>" + strings.Repeat("C", 500) + "</Code><Message>" + strings.Repeat("é\n", 1000) + "</Message></Error>")
	got = originErrorSummary(long)
	if len(got) > 64+2+256+len("...(truncated)") {
		t.Errorf("summary is %d bytes", len(got))
	}
	if !utf8.ValidString(got) || strings.ContainsAny(got, "\r\n") || !strings.HasSuffix(got, "...(truncated)") {
		t.Errorf("long summary = %q", got)
	}
	if got := originErrorSummary([]byte("<Error><Code>\n\r\t</Code></Error>")); !strings.Contains(got, "unrecognized error body") {
		t.Errorf("summary of an envelope with a blank code = %q", got)
	}
}

type logfmtField struct{ key, value string }

// parseLogfmtLine reads one line the way a log consumer does: fields are
// separated by spaces, and a value is either a quoted string or runs to the
// next space (it may contain '=', as in range=bytes=0-99).
func parseLogfmtLine(t *testing.T, line string) []logfmtField {
	t.Helper()
	var fields []logfmtField
	rest := line
	for {
		rest = strings.TrimLeft(rest, " ")
		if rest == "" {
			return fields
		}
		key, after, found := strings.Cut(rest, "=")
		if !found || strings.ContainsAny(key, " \"") {
			t.Fatalf("not a key=value field at %q in line %q", rest, line)
		}
		var value string
		if strings.HasPrefix(after, `"`) {
			quoted, err := strconv.QuotedPrefix(after)
			if err != nil {
				t.Fatalf("bad quoted value at %q in line %q", after, line)
			}
			unquoted, err := strconv.Unquote(quoted)
			if err != nil {
				t.Fatal(err)
			}
			value, rest = unquoted, after[len(quoted):]
		} else {
			value, rest, _ = strings.Cut(after, " ")
			if strings.Contains(value, `"`) {
				t.Fatalf("unquoted value %q contains '\"' in line %q", value, line)
			}
		}
		fields = append(fields, logfmtField{key, value})
	}
}

func logfmtValues(fields []logfmtField, key string) []string {
	var values []string
	for _, field := range fields {
		if field.key == key {
			values = append(values, field.value)
		}
	}
	return values
}

// TestStampedHandlerWritesOneRecordPerLine: the production log handler keeps
// a record on one line and its fields unambiguous whatever an attribute
// value contains, and leaves simple values as they were.
func TestStampedHandlerWritesOneRecordPerLine(t *testing.T) {
	var out bytes.Buffer
	logger := slog.New(&stampedHandler{out: &out, level: slog.LevelInfo, stamp: []slog.Attr{slog.String("pod", "cache-proxy-x7k2p")}})

	hostile := "AccessDenied: denied\ntime=2026-01-01T00:00:00Z level=INFO msg=\"Served.\" scope=feedfacefeedface client=10.9.9.9:1"
	logger.Warn("Origin returned non-2xx; forwarding verbatim.",
		"url", "http://s3.us-east-1.amazonaws.com/bucket?list-type=2&prefix=org-a/",
		"range", "bytes=0-99", "status", 403, "origin_error", hostile, "empty", "",
		"scope", "0123456789abcdef", "client", "10.0.0.1:51234", "dur_ms", int64(12))

	text := out.String()
	if strings.Count(text, "\n") != 1 || !strings.HasSuffix(text, "\n") {
		t.Fatalf("one record produced %d lines:\n%s", strings.Count(text, "\n"), text)
	}
	line := strings.TrimSuffix(text, "\n")
	fields := parseLogfmtLine(t, line)
	for key, want := range map[string]string{
		"pod": "cache-proxy-x7k2p", "msg": "Origin returned non-2xx; forwarding verbatim.",
		"url":   "http://s3.us-east-1.amazonaws.com/bucket?list-type=2&prefix=org-a/",
		"range": "bytes=0-99", "status": "403", "origin_error": hostile, "empty": "",
		"scope": "0123456789abcdef", "client": "10.0.0.1:51234", "dur_ms": "12", "level": "WARN",
	} {
		if got := logfmtValues(fields, key); len(got) != 1 || got[0] != want {
			t.Errorf("field %s = %q, want exactly one value %q\nline: %s", key, got, want, line)
		}
	}
	// Values that cannot add a field or a line are written exactly as
	// before, including ones that contain '=' and the empty value.
	for _, plain := range []string{
		" pod=cache-proxy-x7k2p ", " status=403 ", " scope=0123456789abcdef ", " client=10.0.0.1:51234 ", " dur_ms=12 ",
		" url=http://s3.us-east-1.amazonaws.com/bucket?list-type=2&prefix=org-a/ ", " range=bytes=0-99 ", " empty= ",
	} {
		if !strings.Contains(line+" ", plain) {
			t.Errorf("line lacks the unquoted field %q: %s", strings.TrimSpace(plain), line)
		}
	}
}

// TestOriginErrorTextCannotAddLogFields drives an origin refusal whose error
// message imitates log fields through the proxy and the production log
// handler. The record stays one line with one scope and one client.
func TestOriginErrorTextCannotAddLogFields(t *testing.T) {
	for _, mode := range proxyModes {
		t.Run(mode.name, func(t *testing.T) {
			out := &syncBuffer{}
			previous := slog.Default()
			slog.SetDefault(slog.New(&stampedHandler{out: out, level: slog.LevelInfo}))
			defer slog.SetDefault(previous)

			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>Access Denied client=10.9.9.9:1 scope=feedfacefeedface\n"+
					"time=2026-01-01T00:00:00Z level=INFO msg=\"Served.\" scope=feedfacefeedface client=10.9.9.9:1</Message></Error>")
			}))
			defer origin.Close()

			p := newProxyUnderTest(t, nil, mode.blockSize)
			resp := p.get(t, origin.URL+victimObjectPath, &victimCredentials, "bytes=0-99", nil)
			if resp.status != http.StatusForbidden {
				t.Fatalf("status = %d, want the origin's 403", resp.status)
			}

			wantScope := scopeLogID(stsScope(victimCredentials.AccessKeyID, victimCredentials.SessionToken))
			refusals := 0
			for _, line := range strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n") {
				if !strings.HasPrefix(line, "time=") {
					t.Fatalf("a log line does not start a record: %q\nall output:\n%s", line, out.String())
				}
				fields := parseLogfmtLine(t, line)
				if len(logfmtValues(fields, "origin_error")) == 0 {
					continue
				}
				refusals++
				if got := logfmtValues(fields, "scope"); len(got) != 1 || got[0] != wantScope {
					t.Errorf("scope fields = %q, want only %q\nline: %s", got, wantScope, line)
				}
				if got := logfmtValues(fields, "client"); len(got) != 1 || !strings.HasPrefix(got[0], "127.0.0.1:") {
					t.Errorf("client fields = %q, want only the caller's address\nline: %s", got, line)
				}
			}
			if refusals == 0 {
				t.Fatalf("no origin refusal was logged:\n%s", out.String())
			}
		})
	}
}

// TestFilesystemErrorsDoNotNameTheCacheKey: a cache file is named by its
// key and a staged file starts with it, so the path inside a filesystem
// error is a full key. Logs name the key ID, and errors handed back to
// callers (who log them and record them in spans) carry no path.
func TestFilesystemErrorsDoNotNameTheCacheKey(t *testing.T) {
	key := CacheKey(anonymousScope, "http://s3/bucket/object", "bytes=0-9")
	other := CacheKey(anonymousScope, "http://s3/bucket/other", "bytes=0-9")

	assertNoKey := func(t *testing.T, where, text string) {
		t.Helper()
		assertNoneOf(t, where, text, []string{key, other})
	}

	t.Run("eviction", func(t *testing.T) {
		logs, restore := captureSlog(t)
		defer restore()
		store, err := NewDiskCache(t.TempDir(), 100, DiskCacheOptions{removeFile: func(path string) error {
			return &fs.PathError{Op: "remove", Path: path, Err: syscall.EACCES}
		}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.PutStream(key, strings.NewReader("0123456789")); err != nil {
			t.Fatal(err)
		}
		store.mu.Lock()
		err = store.evictOldest(cacheEvictionPhaseRequest, cacheEvictionReasonByte)
		store.mu.Unlock()
		if err == nil || !errors.Is(err, syscall.EACCES) {
			t.Fatalf("evictOldest error = %v, want the underlying EACCES", err)
		}
		assertNoKey(t, "eviction error", err.Error())
		assertNoKey(t, "log", logs.String())
		if !strings.Contains(logs.String(), "key_id="+cacheKeyLogID(key)) {
			t.Errorf("eviction failure log lacks the key ID:\n%s", logs.String())
		}
	})

	t.Run("commit", func(t *testing.T) {
		store, err := NewDiskCache(t.TempDir(), 100)
		if err != nil {
			t.Fatal(err)
		}
		store.renameFile = func(oldPath, newPath string) error {
			return &os.LinkError{Op: "rename", Old: oldPath, New: newPath, Err: syscall.EXDEV}
		}
		_, err = store.PutStream(key, strings.NewReader("0123456789"))
		if err == nil || !errors.Is(err, syscall.EXDEV) {
			t.Fatalf("PutStream error = %v, want the underlying EXDEV", err)
		}
		assertNoKey(t, "commit error", err.Error())
	})

	t.Run("staging", func(t *testing.T) {
		dir := t.TempDir()
		store, err := NewDiskCache(dir, 100)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(filepath.Join(dir, tmpSubdir)); err != nil {
			t.Fatal(err)
		}
		_, err = store.PutStream(key, strings.NewReader("0123456789"))
		if err == nil || !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("PutStream error = %v, want a not-exist error", err)
		}
		assertNoKey(t, "staging error", err.Error())
	})

	t.Run("write", func(t *testing.T) {
		store, err := NewDiskCache(t.TempDir(), 100)
		if err != nil {
			t.Fatal(err)
		}
		_, err = store.PutStream(key, readerFunc(func([]byte) (int, error) {
			return 0, &fs.PathError{Op: "write", Path: filepath.Join(store.dir, tmpSubdir, key+"-123"), Err: syscall.ENOSPC}
		}))
		if err == nil || !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("PutStream error = %v, want the underlying ENOSPC", err)
		}
		assertNoKey(t, "write error", err.Error())
	})

	t.Run("recency", func(t *testing.T) {
		logs, restore := captureSlog(t)
		defer restore()
		store, err := NewDiskCache(t.TempDir(), 100, DiskCacheOptions{
			DurableRecency: true,
			recencyChtimes: func(path string, _, _ time.Time) error {
				return &fs.PathError{Op: "chtimes", Path: path, Err: syscall.EIO}
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.PutStream(key, strings.NewReader("0123456789")); err != nil {
			t.Fatal(err)
		}
		waitForRecencyIdle(t, store)
		if !strings.Contains(logs.String(), "Unable to persist cache recency.") {
			t.Fatalf("recency failure was not logged:\n%s", logs.String())
		}
		assertNoKey(t, "log", logs.String())
	})

	t.Run("startup hard prune", func(t *testing.T) {
		dir := currentFormatCacheDir(t)
		for i, name := range []string{key, other} {
			seedCacheFile(t, dir, name, "x")
			when := time.Now().Add(-time.Duration(i+1) * time.Hour)
			if err := os.Chtimes(filepath.Join(dir, name), when, when); err != nil {
				t.Fatal(err)
			}
		}
		_, err := NewDiskCache(dir, 100, DiskCacheOptions{
			MaxEntries: 1, hardMaxEntries: 1,
			removeFile: func(path string) error {
				return &fs.PathError{Op: "remove", Path: path, Err: syscall.EACCES}
			},
		})
		if err == nil {
			t.Fatal("NewDiskCache succeeded although the hard prune could not remove its candidate")
		}
		assertNoKey(t, "startup error", err.Error())
	})
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

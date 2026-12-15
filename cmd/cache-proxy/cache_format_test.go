package main

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
)

// currentFormatCacheDir returns a cache directory that a previous run of
// this version left behind: it holds the current format marker, so entries a
// test seeds into it are kept at startup.
func currentFormatCacheDir(t testing.TB) string {
	t.Helper()
	dir := t.TempDir()
	writeTestCacheFormatMarker(t, dir, strconv.Itoa(cacheFormatVersion)+"\n")
	return dir
}

func writeTestCacheFormatMarker(t testing.TB, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, cacheFormatMarkerName), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func readTestCacheFormatMarker(t testing.TB, dir string) string {
	t.Helper()
	content, err := os.ReadFile(filepath.Join(dir, cacheFormatMarkerName))
	if errors.Is(err, fs.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}

func seedCacheFile(t testing.TB, dir, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func fileExists(t testing.TB, path string) bool {
	t.Helper()
	_, err := os.Lstat(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return err == nil
}

// peerGetStatus asks the peer API for key the way a sibling proxy would.
func peerGetStatus(store *DiskCache, endpoint, key string) int {
	proxy := NewCacheProxy(store, nil, nil)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/cache/"+endpoint+"?key="+key, nil)
	if endpoint == "has" {
		proxy.HandlePeerHas(rec, req)
	} else {
		proxy.HandlePeerGet(rec, req)
	}
	return rec.Code
}

// TestStartupRemovesEntriesOfAnotherCacheFormat: a cache directory with no
// marker, an older marker, a newer marker or a damaged one holds entries
// this version must not index or serve. They are deleted at startup and the
// peer API answers 404 for their keys. Files the cache does not own stay.
func TestStartupRemovesEntriesOfAnotherCacheFormat(t *testing.T) {
	cases := []struct {
		name   string
		marker string // "" writes no marker
	}{
		{"no marker", ""},
		{"older marker", "1\n"},
		{"newer marker", strconv.Itoa(cacheFormatVersion+1) + "\n"},
		{"damaged marker", "two"},
		{"empty marker", "\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.marker != "" {
				writeTestCacheFormatMarker(t, dir, tc.marker)
			}
			entryKey := strings.Repeat("a", 64)
			secondKey := strings.Repeat("b", 64)
			seedCacheFile(t, dir, entryKey, "written under another format")
			seedCacheFile(t, dir, secondKey, "written under another format")

			// Not cache-owned: an unrelated file, a directory and a symlink
			// that happen to be named like a key, and a subdirectory.
			seedCacheFile(t, dir, "operator-notes.txt", "keep")
			keyNamedDir := filepath.Join(dir, strings.Repeat("c", 64))
			if err := os.Mkdir(keyNamedDir, 0o750); err != nil {
				t.Fatal(err)
			}
			outside := filepath.Join(t.TempDir(), "outside")
			if err := os.WriteFile(outside, []byte("outside the cache"), 0o600); err != nil {
				t.Fatal(err)
			}
			keyNamedLink := filepath.Join(dir, strings.Repeat("d", 64))
			if err := os.Symlink(outside, keyNamedLink); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o750); err != nil {
				t.Fatal(err)
			}

			store, err := NewDiskCache(dir, 100)
			if err != nil {
				t.Fatalf("NewDiskCache: %v", err)
			}

			for _, key := range []string{entryKey, secondKey} {
				if fileExists(t, filepath.Join(dir, key)) {
					t.Errorf("entry %s of another format is still on disk", key[:8])
				}
				if store.Has(key) {
					t.Errorf("entry %s of another format is indexed", key[:8])
				}
				if got := peerGetStatus(store, "get", key); got != http.StatusNotFound {
					t.Errorf("/cache/get for entry %s of another format: status %d, want 404", key[:8], got)
				}
				if got := peerGetStatus(store, "has", key); got != http.StatusNotFound {
					t.Errorf("/cache/has for entry %s of another format: status %d, want 404", key[:8], got)
				}
			}
			for _, kept := range []string{filepath.Join(dir, "operator-notes.txt"), keyNamedDir, keyNamedLink, outside, filepath.Join(dir, "lost+found")} {
				if !fileExists(t, kept) {
					t.Errorf("%s is not a cache entry and was removed", filepath.Base(kept))
				}
			}
			if got, want := readTestCacheFormatMarker(t, dir), strconv.Itoa(cacheFormatVersion)+"\n"; got != want {
				t.Errorf("marker = %q, want %q", got, want)
			}
			if store.Has(cacheFormatMarkerName) || IsValidCacheKey(cacheFormatMarkerName) {
				t.Error("the marker must never be an entry")
			}
			if leftovers, err := os.ReadDir(filepath.Join(dir, tmpSubdir)); err != nil || len(leftovers) != 0 {
				t.Errorf("staging directory holds %d files after startup (err %v)", len(leftovers), err)
			}
		})
	}
}

// TestRestartKeepsEntriesOfTheCurrentCacheFormat: with the marker present a
// restart keeps and serves the entries, including a second restart.
func TestRestartKeepsEntriesOfTheCurrentCacheFormat(t *testing.T) {
	dir := t.TempDir()
	key := CacheKey(anonymousScope, "http://s3/bucket/object", "bytes=0-9")

	first, err := NewDiskCache(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.PutStream(key, strings.NewReader("0123456789")); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	marker := readTestCacheFormatMarker(t, dir)
	if marker != strconv.Itoa(cacheFormatVersion)+"\n" {
		t.Fatalf("marker after first start = %q", marker)
	}

	for restart := 1; restart <= 2; restart++ {
		store, err := NewDiskCache(dir, 100)
		if err != nil {
			t.Fatalf("restart %d: %v", restart, err)
		}
		if !store.Has(key) {
			t.Fatalf("restart %d: entry of the current format was dropped", restart)
		}
		if got := peerGetStatus(store, "get", key); got != http.StatusOK {
			t.Fatalf("restart %d: /cache/get status %d, want 200", restart, got)
		}
		if got := readTestCacheFormatMarker(t, dir); got != marker {
			t.Fatalf("restart %d: marker changed to %q", restart, got)
		}
		if err := store.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// TestInterruptedCacheFormatResetIsFinishedOnTheNextStart: the marker is
// written only after every entry is gone. A reset that fails part way fails
// startup and leaves no marker, and the next start removes the rest.
func TestInterruptedCacheFormatResetIsFinishedOnTheNextStart(t *testing.T) {
	dir := t.TempDir()
	keys := []string{strings.Repeat("1", 64), strings.Repeat("2", 64), strings.Repeat("3", 64)}
	for _, key := range keys {
		seedCacheFile(t, dir, key, "written under another format")
	}

	removals := 0
	_, err := NewDiskCache(dir, 100, DiskCacheOptions{removeFile: func(path string) error {
		removals++
		if removals == 2 {
			return &fs.PathError{Op: "remove", Path: path, Err: syscall.EACCES}
		}
		return os.Remove(path)
	}})
	if err == nil {
		t.Fatal("startup succeeded although an entry of another format could not be removed")
	}
	for _, key := range keys {
		if strings.Contains(err.Error(), key) {
			t.Errorf("startup error names a full cache key: %v", err)
		}
	}
	if got := readTestCacheFormatMarker(t, dir); got != "" {
		t.Fatalf("marker %q was written by an incomplete reset", got)
	}

	store, err := NewDiskCache(dir, 100)
	if err != nil {
		t.Fatalf("second start: %v", err)
	}
	for _, key := range keys {
		if fileExists(t, filepath.Join(dir, key)) || store.Has(key) {
			t.Errorf("entry %s survived the second start", key[:8])
		}
	}
	if got := readTestCacheFormatMarker(t, dir); got != strconv.Itoa(cacheFormatVersion)+"\n" {
		t.Fatalf("marker after the second start = %q", got)
	}
}

// TestCanceledStartupLeavesAnotherCacheFormatUntouched: a start that is
// canceled before the reset deletes nothing and writes no marker.
func TestCanceledStartupLeavesAnotherCacheFormatUntouched(t *testing.T) {
	dir := t.TempDir()
	key := strings.Repeat("e", 64)
	seedCacheFile(t, dir, key, "written under another format")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewDiskCache(dir, 100, DiskCacheOptions{startupContext: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewDiskCache error = %v, want context.Canceled", err)
	}
	if !fileExists(t, filepath.Join(dir, key)) {
		t.Error("a canceled start removed an entry")
	}
	if got := readTestCacheFormatMarker(t, dir); got != "" {
		t.Errorf("a canceled start wrote the marker %q", got)
	}
}

// TestCacheFormatResetStopsWhenCanceledPartWay: cancellation during the
// reset stops it and writes no marker.
func TestCacheFormatResetStopsWhenCanceledPartWay(t *testing.T) {
	dir := t.TempDir()
	keys := []string{strings.Repeat("4", 64), strings.Repeat("5", 64)}
	for _, key := range keys {
		seedCacheFile(t, dir, key, "written under another format")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := NewDiskCache(dir, 100, DiskCacheOptions{
		startupContext: ctx,
		removeFile: func(path string) error {
			cancel()
			return os.Remove(path)
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("NewDiskCache error = %v, want context.Canceled", err)
	}
	if got := readTestCacheFormatMarker(t, dir); got != "" {
		t.Fatalf("a canceled reset wrote the marker %q", got)
	}
}

// TestCacheFormatResetCanceledWhileListingDeletesNothing: cancellation that
// arrives while the reset is still listing the directory removes no file
// and writes no marker.
func TestCacheFormatResetCanceledWhileListingDeletesNothing(t *testing.T) {
	dir := t.TempDir()
	keys := []string{strings.Repeat("7", 64), strings.Repeat("8", 64)}
	for _, key := range keys {
		seedCacheFile(t, dir, key, "written under another format")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	removals := 0
	_, err = NewDiskCache(dir, 100, DiskCacheOptions{
		startupContext: ctx,
		openScanDirectory: func(string) (cacheDirectory, error) {
			return &cancelAfterReadDirectory{entries: entries, cancel: cancel}, nil
		},
		removeFile: func(path string) error {
			removals++
			return os.Remove(path)
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("NewDiskCache error = %v, want context.Canceled", err)
	}
	if removals != 0 {
		t.Fatalf("a reset canceled while listing made %d removals, want 0", removals)
	}
	for _, key := range keys {
		if !fileExists(t, filepath.Join(dir, key)) {
			t.Errorf("entry %s was removed", key[:8])
		}
	}
	if got := readTestCacheFormatMarker(t, dir); got != "" {
		t.Fatalf("a canceled reset wrote the marker %q", got)
	}
}

// TestCacheFormatResetFailsWhenDirectoryCannotBeListed: a directory that
// needs a reset and cannot be listed fails startup and gets no marker.
func TestCacheFormatResetFailsWhenDirectoryCannotBeListed(t *testing.T) {
	dir := t.TempDir()
	openErr := errors.New("forced directory open failure")
	store, err := NewDiskCache(dir, 100, DiskCacheOptions{
		openScanDirectory: func(string) (cacheDirectory, error) { return nil, openErr },
	})
	if store != nil || !errors.Is(err, openErr) {
		t.Fatalf("NewDiskCache = %v, %v; want the directory open error", store, err)
	}
	if got := readTestCacheFormatMarker(t, dir); got != "" {
		t.Fatalf("a failed reset wrote the marker %q", got)
	}
}

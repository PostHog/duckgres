package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// On-disk cache format.
//
// An entry is a plain file named by its cache key. Startup indexes every
// such file and the peer API serves a file by its name, so the name is all
// that protects an entry. Whenever the derivation of a key changes (CacheKey,
// BlockKey, or the scope from classifyRequest), entries written under the
// earlier derivation must not be indexed or served again.
//
// A marker file in the cache directory records the format its entries were
// written under. When the marker is missing or names any other version,
// every cache-owned file is deleted before the directory is scanned, and
// only then is the marker written. The process serves nothing until that is
// done, and a failure to delete a file fails startup.
const (
	// cacheFormatVersion must be raised whenever a change makes existing
	// entries unsafe or meaningless to serve. Version 2 is the first one
	// with a marker; a directory without a marker is treated as older.
	cacheFormatVersion = 2

	// cacheFormatMarkerName is not a valid cache key, so it can never be
	// indexed or requested as an entry.
	cacheFormatMarkerName = ".cache-format"

	cacheFormatMarkerMaxBytes = 32
)

var cacheFormatResetFilesRemovedTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "cache_proxy_cache_format_reset_files_removed_total",
	Help: "Cache entry files removed at startup because the cache directory held a different on-disk cache format",
})

// ensureCacheFormat leaves the cache directory holding entries of the
// current format only. The staging directory has already been reset by the
// caller, so the committed entry files are all that is left to remove.
func (c *DiskCache) ensureCacheFormat(ctx context.Context) error {
	found := readCacheFormatMarker(c.dir)
	if found == strconv.Itoa(cacheFormatVersion) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	removed, err := c.removeCommittedEntryFiles(ctx)
	cacheFormatResetFilesRemovedTotal.Add(float64(removed))
	if err != nil {
		return err
	}
	// The marker is written last. A run interrupted before this point leaves
	// no marker, so the next start removes whatever is left.
	if err := writeCacheFormatMarker(c.dir); err != nil {
		return fmt.Errorf("write cache format marker: %w", withoutPath(err))
	}
	if found == "" {
		found = "none"
	}
	slog.Info("Cache directory reset for the current cache format.",
		"dir", c.dir, "found_format", found, "format", cacheFormatVersion, "removed_files", removed)
	return nil
}

// readCacheFormatMarker returns the marker's content, or "" when there is no
// readable marker. Anything but the exact current version leads to a reset,
// so an unreadable or damaged marker is not an error.
func readCacheFormatMarker(dir string) string {
	f, err := os.Open(filepath.Join(dir, cacheFormatMarkerName))
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	content, err := io.ReadAll(io.LimitReader(f, cacheFormatMarkerMaxBytes))
	if err != nil {
		return ""
	}
	found := strings.TrimSpace(string(content))
	if _, err := strconv.Atoi(found); err != nil {
		return "unreadable"
	}
	return found
}

// writeCacheFormatMarker writes the marker through the staging directory and
// renames it into place, so a marker is either absent or complete.
func writeCacheFormatMarker(dir string) error {
	tmp, err := os.CreateTemp(filepath.Join(dir, tmpSubdir), "cache-format-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	_, writeErr := tmp.WriteString(strconv.Itoa(cacheFormatVersion) + "\n")
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(dir, cacheFormatMarkerName)); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	// Best effort: if the rename is lost in a crash, the marker is missing
	// and the next start resets the directory again.
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// removeCommittedEntryFiles deletes every committed entry in the cache
// directory and returns how many it removed. It deletes only what the cache
// owns: regular files in the directory itself whose name is a valid cache
// key. Other files, directories and symlinks are left alone.
//
// Removing files while reading a directory can make the listing skip
// entries, so it repeats whole passes until one finds nothing to remove.
func (c *DiskCache) removeCommittedEntryFiles(ctx context.Context) (int, error) {
	total := 0
	for {
		removed, err := c.removeCommittedEntryFilesPass(ctx)
		total += removed
		if err != nil {
			return total, err
		}
		if removed == 0 {
			return total, nil
		}
	}
}

func (c *DiskCache) removeCommittedEntryFilesPass(ctx context.Context) (removed int, passErr error) {
	openDir := c.openScanDirectory
	if openDir == nil {
		openDir = openDirectory
	}
	removeFile := c.removeFile
	if removeFile == nil {
		removeFile = os.Remove
	}
	dir, err := openDir(c.dir)
	if err != nil {
		return 0, fmt.Errorf("open cache directory %s: %w", c.dir, err)
	}
	defer func() {
		if err := dir.Close(); err != nil && passErr == nil {
			passErr = fmt.Errorf("close cache directory %s: %w", c.dir, err)
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return removed, err
		}
		entries, readErr := dir.ReadDir(startupScanChunkSize)
		for i, entry := range entries {
			if i%256 == 0 {
				if err := ctx.Err(); err != nil {
					return removed, err
				}
			}
			name := entry.Name()
			if !IsValidCacheKey(name) || !entry.Type().IsRegular() {
				continue
			}
			err := removeFile(filepath.Join(c.dir, name))
			switch {
			case err == nil:
				removed++
			case errors.Is(err, fs.ErrNotExist):
			default:
				return removed, fmt.Errorf("remove cache entry %s of another cache format: %w", cacheKeyLogID(name), withoutPath(err))
			}
		}
		if readErr == io.EOF {
			return removed, nil
		}
		if readErr != nil {
			return removed, fmt.Errorf("read cache directory %s: %w", c.dir, withoutPath(readErr))
		}
		if len(entries) == 0 {
			return removed, nil
		}
	}
}

// withoutPath drops the path from a filesystem error. A cache file is named
// by its cache key, and a staged file starts with it, so the path in an
// *fs.PathError or *os.LinkError is a full key; the key is the only thing
// the peer API asks for and must not reach a log or a span.
func withoutPath(err error) error {
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return fmt.Errorf("%s: %w", pathErr.Op, pathErr.Err)
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return fmt.Errorf("%s: %w", linkErr.Op, linkErr.Err)
	}
	return err
}

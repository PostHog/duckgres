package main

import (
	"crypto/sha256"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
)

// parseDecimal parses a non-negative decimal integer of digits only, as
// range fields require; strconv.ParseInt alone also accepts a sign.
func parseDecimal(s string) (int64, error) {
	if s == "" || strings.TrimLeft(s, "0123456789") != "" {
		return 0, strconv.ErrSyntax
	}
	return strconv.ParseInt(s, 10, 64)
}

// parseAbsoluteRange parses a Range header of the exact form "bytes=start-end"
// (both bounds present, start <= end < MaxInt64). Every other shape — suffix ("bytes=-N"),
// open-ended ("bytes=N-"), multi-range, empty — returns ok=false, and
// HandleProxy forwards such a request uncached in both cache modes. DuckDB
// httpfs knows file sizes up front (it HEADs first) and only issues absolute
// ranges, so the bypass is expected to be cold-path only.
func parseAbsoluteRange(rangeHeader string) (start, end int64, ok bool) {
	// Range unit names are case-insensitive (RFC 9110 section 14.1).
	const unit = "bytes="
	if len(rangeHeader) < len(unit) || !strings.EqualFold(rangeHeader[:len(unit)], unit) {
		return 0, 0, false
	}
	spec := rangeHeader[len(unit):]
	lo, hi, found := strings.Cut(spec, "-")
	if !found || lo == "" || hi == "" || strings.Contains(hi, ",") {
		return 0, 0, false
	}
	start, err := parseDecimal(lo)
	if err != nil || start < 0 {
		return 0, 0, false
	}
	// The largest int64 end is refused so end+1 and span lengths never wrap.
	end, err = parseDecimal(hi)
	if err != nil || end < start || end == math.MaxInt64 {
		return 0, 0, false
	}
	return start, end, true
}

// singleContentRange returns the response's Content-Range, or "" (which no
// parser accepts) when there are several: they would not say which bytes the
// body holds.
func singleContentRange(h http.Header) string {
	if v := h.Values("Content-Range"); len(v) == 1 {
		return v[0]
	}
	return ""
}

// cutBytesUnit strips the "bytes " unit from a Content-Range value. Range
// unit names are case-insensitive (RFC 9110 section 14.1).
func cutBytesUnit(header string) (string, bool) {
	const unit = "bytes "
	if len(header) < len(unit) || !strings.EqualFold(header[:len(unit)], unit) {
		return "", false
	}
	return header[len(unit):], true
}

// parsePartialContentRange parses the response form
// "bytes start-end/completeLength". Block mode requires a known complete
// length so it can distinguish a legitimate short tail from a truncated body.
func parsePartialContentRange(header string) (start, end, completeLength int64, ok bool) {
	spec, found := cutBytesUnit(header)
	if !found {
		return 0, 0, 0, false
	}
	selected, total, found := strings.Cut(spec, "/")
	if !found || total == "" || total == "*" {
		return 0, 0, 0, false
	}
	lo, hi, found := strings.Cut(selected, "-")
	if !found || lo == "" || hi == "" {
		return 0, 0, 0, false
	}
	start, err := parseDecimal(lo)
	if err != nil || start < 0 {
		return 0, 0, 0, false
	}
	end, err = parseDecimal(hi)
	if err != nil || end < start {
		return 0, 0, 0, false
	}
	completeLength, err = parseDecimal(total)
	if err != nil || completeLength <= end {
		return 0, 0, 0, false
	}
	return start, end, completeLength, true
}

// parseUnsatisfiedContentRange parses the 416 response form "bytes */N".
func parseUnsatisfiedContentRange(header string) (completeLength int64, ok bool) {
	spec, found := cutBytesUnit(header)
	total, isUnsatisfied := strings.CutPrefix(spec, "*/")
	if !found || !isUnsatisfied || total == "" {
		return 0, false
	}
	completeLength, err := parseDecimal(total)
	if err != nil || completeLength < 0 {
		return 0, false
	}
	return completeLength, true
}

// blockSpan returns the inclusive index range of blocks covering [start, end].
func blockSpan(start, end, blockSize int64) (firstIdx, lastIdx int64) {
	return start / blockSize, end / blockSize
}

// BlockKey computes the cache key for one block of an object. blockSize is
// part of the key so a block-size config change can never serve a
// wrong-sized entry — old-size entries simply become unreachable and age out.
// scope binds the requester's STS credentials (see TenantScope), so two
// tenants reading the same object URL never share a block.
//
// Hash input format: generation + "\x00" + scope + "\x00block\x00" + url +
// "\x00" + idx + "\x00" + blockSize. The NUL separators and the "block" tag
// keep it distinct from every CacheKey, same as CacheKey's "exact" tag.
func BlockKey(scope, url string, blockIdx, blockSize int64) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00block\x00%s\x00%d\x00%d", cacheGeneration, scope, url, blockIdx, blockSize)
	return fmt.Sprintf("%x", h.Sum(nil))
}

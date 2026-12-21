package configresolve

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/posthog/duckgres/server"
	"github.com/posthog/duckgres/server/wire"
)

// parseByteSize parses a byte size: a plain integer number of bytes, or a
// number followed by B, KB/KiB, MB/MiB, GB/GiB (case-insensitive). Units are
// binary (1 MB = 1 MiB = 1048576 bytes), matching memory_limit parsing.
func parseByteSize(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("empty size")
	}
	split := len(s)
	for i, r := range s {
		if (r < '0' || r > '9') && r != '.' {
			split = i
			break
		}
	}
	number := strings.TrimSpace(s[:split])
	unit := strings.ToUpper(strings.TrimSpace(s[split:]))
	value, err := strconv.ParseFloat(number, 64)
	if err != nil || number == "" {
		return 0, fmt.Errorf("invalid size %q", raw)
	}
	var multiplier float64
	switch unit {
	case "", "B":
		multiplier = 1
	case "K", "KB", "KIB":
		multiplier = 1 << 10
	case "M", "MB", "MIB":
		multiplier = 1 << 20
	case "G", "GB", "GIB":
		multiplier = 1 << 30
	default:
		return 0, fmt.Errorf("invalid size unit in %q (use B, KiB, MiB or GiB)", raw)
	}
	bytes := value * multiplier
	if bytes < 0 || bytes > math.MaxInt64/2 {
		return 0, fmt.Errorf("size %q out of range", raw)
	}
	return int64(bytes), nil
}

// minMaxWireMessageSize is the smallest accepted --max-wire-message-size.
const minMaxWireMessageSize int64 = 64 << 10

// validateProtocolLimits clamps the protocol memory budget and the maximum
// wire message size to workable values and keeps them consistent: one
// maximum-size message must fit in a single organization's share (half the
// budget). 0 means "use the default" for both and is returned unchanged
// when the default is consistent.
func validateProtocolLimits(budget, maxMessage int64, warn func(string)) (int64, int64) {
	if budget < 0 {
		warn("protocol memory budget must not be negative; using the default")
		budget = 0
	}
	if budget > 0 && budget < server.MinProtocolMemoryBudget {
		warn(fmt.Sprintf("protocol memory budget %d is below the minimum %d; using the minimum", budget, server.MinProtocolMemoryBudget))
		budget = server.MinProtocolMemoryBudget
	}
	if maxMessage < 0 {
		warn("max wire message size must not be negative; using the default")
		maxMessage = 0
	}
	if maxMessage > 0 && maxMessage < minMaxWireMessageSize {
		warn(fmt.Sprintf("max wire message size %d is below the minimum %d; using the minimum", maxMessage, minMaxWireMessageSize))
		maxMessage = minMaxWireMessageSize
	}
	if maxMessage > wire.MaxMessageLength {
		warn(fmt.Sprintf("max wire message size %d exceeds the protocol ceiling %d; using the ceiling", maxMessage, int64(wire.MaxMessageLength)))
		maxMessage = wire.MaxMessageLength
	}

	effectiveBudget := budget
	if effectiveBudget == 0 {
		effectiveBudget = server.DefaultProtocolMemoryBudget
	}
	effectiveMessage := maxMessage
	if effectiveMessage == 0 {
		effectiveMessage = server.DefaultMaxWireMessageSize
	}
	if share := effectiveBudget / 2; effectiveMessage > share {
		warn(fmt.Sprintf("max wire message size %d exceeds half the protocol memory budget (%d); using %d", effectiveMessage, effectiveBudget, share))
		maxMessage = share
	}
	return budget, maxMessage
}

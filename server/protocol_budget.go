package server

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// Protocol memory budget defaults. The budget bounds the memory the wire
// protocol layer holds on behalf of clients in one process: message bodies
// being handled, retained per-session state (prepared statements, portals,
// cursors) and COPY FROM STDIN fallback buffers. It does not cover the query
// engine, which has its own memory limit.
const (
	// DefaultProtocolMemoryBudget is the process-wide protocol memory budget
	// when none is configured.
	DefaultProtocolMemoryBudget int64 = 128 << 20

	// MinProtocolMemoryBudget is the smallest accepted budget. It still fits
	// a default-sized message for one organization (half the budget).
	MinProtocolMemoryBudget int64 = 2 << 20

	// protocolBudgetOrgShareDivisor caps one organization at 1/2 of the
	// process budget in multi-tenant mode.
	protocolBudgetOrgShareDivisor = 2
)

// protocolLimitError is a refused protocol memory or object-count admission.
// Code is 54000 (per-session or per-message limit) or 53200 (shared budget).
type protocolLimitError struct {
	Code    string
	Message string
}

func (e *protocolLimitError) Error() string { return e.Message }

// ProtocolMemoryBudget is the process-wide protocol memory accounting with a
// per-organization ceiling. All methods are safe for concurrent use and a nil
// *ProtocolMemoryBudget admits everything (tests and minimal servers).
type ProtocolMemoryBudget struct {
	limit    int64
	orgLimit int64
	used     atomic.Int64

	mu   sync.Mutex
	orgs map[string]*orgProtocolUsage
}

// orgProtocolUsage is one organization's share of the budget. holders counts
// the connections bound to it (guarded by ProtocolMemoryBudget.mu); the entry
// is evicted once it has no holders and no bytes charged.
type orgProtocolUsage struct {
	id      string
	used    atomic.Int64
	holders int
}

// NewProtocolMemoryBudget builds a budget of limit bytes; limit <= 0 selects
// DefaultProtocolMemoryBudget.
func NewProtocolMemoryBudget(limit int64) *ProtocolMemoryBudget {
	if limit <= 0 {
		limit = DefaultProtocolMemoryBudget
	}
	return &ProtocolMemoryBudget{
		limit:    limit,
		orgLimit: limit / protocolBudgetOrgShareDivisor,
		orgs:     make(map[string]*orgProtocolUsage),
	}
}

// Limit returns the process-wide limit in bytes (0 for a nil budget).
func (b *ProtocolMemoryBudget) Limit() int64 {
	if b == nil {
		return 0
	}
	return b.limit
}

// Used returns the bytes currently charged process-wide.
func (b *ProtocolMemoryBudget) Used() int64 {
	if b == nil {
		return 0
	}
	return b.used.Load()
}

// OrgUsed returns the bytes charged to an organization (0 if not tracked).
func (b *ProtocolMemoryBudget) OrgUsed(orgID string) int64 {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if o, ok := b.orgs[orgID]; ok {
		return o.used.Load()
	}
	return 0
}

// trackedOrgs returns the number of organization entries held.
func (b *ProtocolMemoryBudget) trackedOrgs() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.orgs)
}

// acquireOrg binds a connection to its organization's share. An empty orgID
// (single-tenant deployments) returns nil: only the process limit applies.
func (b *ProtocolMemoryBudget) acquireOrg(orgID string) *orgProtocolUsage {
	if b == nil || orgID == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.orgs[orgID]
	if !ok {
		o = &orgProtocolUsage{id: orgID}
		b.orgs[orgID] = o
	}
	o.holders++
	return o
}

// releaseOrg drops a connection's hold on its organization entry and evicts
// the entry once nothing holds it and nothing is charged to it.
func (b *ProtocolMemoryBudget) releaseOrg(o *orgProtocolUsage) {
	if b == nil || o == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if o.holders > 0 {
		o.holders--
	}
	if o.holders == 0 && o.used.Load() == 0 && b.orgs[o.id] == o {
		delete(b.orgs, o.id)
	}
}

// addBounded adds n to a if the result stays within limit.
func addBounded(a *atomic.Int64, n, limit int64) bool {
	for {
		cur := a.Load()
		if cur+n > limit {
			return false
		}
		if a.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// reserve charges n bytes to the organization (if any) and the process,
// refusing with SQLSTATE 53200 if either would exceed its limit. A refused
// reservation leaves no partial charge behind.
func (b *ProtocolMemoryBudget) reserve(o *orgProtocolUsage, n int64) error {
	if b == nil || n <= 0 {
		return nil
	}
	if o != nil && !addBounded(&o.used, n, b.orgLimit) {
		return &protocolLimitError{
			Code:    "53200",
			Message: fmt.Sprintf("out of memory: organization protocol memory limit of %d bytes reached (request of %d bytes)", b.orgLimit, n),
		}
	}
	if !addBounded(&b.used, n, b.limit) {
		if o != nil {
			o.used.Add(-n)
		}
		return &protocolLimitError{
			Code:    "53200",
			Message: fmt.Sprintf("out of memory: server protocol memory limit of %d bytes reached (request of %d bytes)", b.limit, n),
		}
	}
	return nil
}

// forceReserve charges n bytes without refusing. Used only for small
// control frames and the recovery allowance for small unnamed statements
// and portals (see admitSessionBytes), so a full budget can still be
// relieved by Close, ROLLBACK, Sync or Terminate.
func (b *ProtocolMemoryBudget) forceReserve(o *orgProtocolUsage, n int64) {
	if b == nil || n <= 0 {
		return
	}
	if o != nil {
		o.used.Add(n)
	}
	b.used.Add(n)
}

// release returns n bytes charged by reserve or forceReserve.
func (b *ProtocolMemoryBudget) release(o *orgProtocolUsage, n int64) {
	if b == nil || n <= 0 {
		return
	}
	b.used.Add(-n)
	if o != nil {
		o.used.Add(-n)
	}
}

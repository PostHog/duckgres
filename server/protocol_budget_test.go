package server

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestProtocolMemoryBudgetDefaultsAndNil(t *testing.T) {
	if got := NewProtocolMemoryBudget(0).Limit(); got != DefaultProtocolMemoryBudget {
		t.Fatalf("default limit = %d, want %d", got, DefaultProtocolMemoryBudget)
	}
	var nilBudget *ProtocolMemoryBudget
	if err := nilBudget.reserve(nil, 1<<40); err != nil {
		t.Fatalf("nil budget refused: %v", err)
	}
	nilBudget.forceReserve(nil, 1)
	nilBudget.release(nil, 1)
	if o := nilBudget.acquireOrg("org"); o != nil {
		t.Fatalf("nil budget returned an org entry")
	}
}

func TestProtocolMemoryBudgetProcessAndOrgCeilings(t *testing.T) {
	b := NewProtocolMemoryBudget(1000) // org share 500
	a := b.acquireOrg("a")
	other := b.acquireOrg("b")

	if err := b.reserve(a, 500); err != nil {
		t.Fatalf("reserve within the org share: %v", err)
	}
	var limitErr *protocolLimitError
	if err := b.reserve(a, 1); !errors.As(err, &limitErr) || limitErr.Code != "53200" {
		t.Fatalf("over the org share: %v, want 53200", err)
	}
	if b.Used() != 500 || b.OrgUsed("a") != 500 {
		t.Fatalf("refused reservation left a charge: used=%d org=%d", b.Used(), b.OrgUsed("a"))
	}
	if err := b.reserve(other, 500); err != nil {
		t.Fatalf("second org within its share: %v", err)
	}
	// Process budget is now full; a single-tenant (no org) charge is refused
	// and leaves nothing behind on either level.
	if err := b.reserve(nil, 1); !errors.As(err, &limitErr) || limitErr.Code != "53200" {
		t.Fatalf("over the process budget: %v, want 53200", err)
	}
	b.release(a, 500)
	if err := b.reserve(nil, 400); err != nil {
		t.Fatalf("reserve after release: %v", err)
	}
	// Forced charges are counted, never refused.
	b.forceReserve(a, 10_000)
	if b.Used() != 500+400+10_000 || b.OrgUsed("a") != 10_000 {
		t.Fatalf("forced charge not counted: used=%d org=%d", b.Used(), b.OrgUsed("a"))
	}
	b.release(a, 10_000)
	b.release(other, 500)
	b.release(nil, 400)
	if b.Used() != 0 {
		t.Fatalf("used after releases = %d, want 0", b.Used())
	}
}

func TestProtocolMemoryBudgetEvictsIdleOrgs(t *testing.T) {
	b := NewProtocolMemoryBudget(1 << 20)
	first := b.acquireOrg("org")
	second := b.acquireOrg("org")
	if first != second {
		t.Fatal("connections of one org got different entries")
	}
	if err := b.reserve(first, 100); err != nil {
		t.Fatal(err)
	}
	b.releaseOrg(first)
	b.release(second, 100)
	b.releaseOrg(second)
	if n := b.trackedOrgs(); n != 0 {
		t.Fatalf("tracked orgs after every holder left = %d, want 0", n)
	}
	if b.acquireOrg("") != nil {
		t.Fatal("empty org id must not create an entry")
	}
}

// Concurrent admission never lets either level exceed its limit, and every
// charge comes back.
func TestProtocolMemoryBudgetConcurrentAdmission(t *testing.T) {
	const (
		limit   = 64 << 10
		workers = 32
		rounds  = 2000
		chunk   = 1 << 10
	)
	b := NewProtocolMemoryBudget(limit)
	var peakProcess, peakOrg atomic.Int64
	observe := func(v int64, peak *atomic.Int64) {
		for {
			cur := peak.Load()
			if v <= cur || peak.CompareAndSwap(cur, v) {
				return
			}
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			org := b.acquireOrg(fmt.Sprintf("org-%d", w%4))
			defer b.releaseOrg(org)
			for i := 0; i < rounds; i++ {
				if err := b.reserve(org, chunk); err != nil {
					continue
				}
				observe(b.Used(), &peakProcess)
				observe(org.used.Load(), &peakOrg)
				b.release(org, chunk)
			}
		}(w)
	}
	wg.Wait()

	if peakProcess.Load() > limit {
		t.Fatalf("process usage peaked at %d, above the %d limit", peakProcess.Load(), limit)
	}
	if peakOrg.Load() > limit/2 {
		t.Fatalf("org usage peaked at %d, above the %d share", peakOrg.Load(), limit/2)
	}
	if b.Used() != 0 || b.trackedOrgs() != 0 {
		t.Fatalf("after all workers: used=%d orgs=%d, want 0/0", b.Used(), b.trackedOrgs())
	}
}

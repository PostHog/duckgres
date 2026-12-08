//go:build kubernetes

package controlplane

import (
	"reflect"
	"strings"
	"testing"

	"github.com/posthog/duckgres/controlplane/admin"
	"github.com/posthog/duckgres/controlplane/configstore"
)

func TestAggregateWorkerFleetPreservesExistingOrgAgnosticContract(t *testing.T) {
	stats := []configstore.WorkerLifecycleStats{
		{Image: "duckgres:v1", State: configstore.WorkerStateHot, Binding: "org_bound", Org: "org-a", Count: 2, CPUCores: 4, MemoryBytes: 8},
		{Image: "duckgres:v1", State: configstore.WorkerStateHot, Binding: "org_bound", Org: "org-b", Count: 3, CPUCores: 6, MemoryBytes: 12},
		{Image: "duckgres:v2", State: configstore.WorkerStateHotIdle, Binding: "org_bound", Org: "org-a", Count: 1, CPUCores: 2, MemoryBytes: 4},
	}

	want := []admin.FleetStat{
		{Image: "duckgres:v1", State: "hot", Binding: "org_bound", Count: 5, CPUCores: 10, MemoryBytes: 20},
		{Image: "duckgres:v2", State: "hot_idle", Binding: "org_bound", Count: 1, CPUCores: 2, MemoryBytes: 4},
	}
	if got := aggregateWorkerFleet(stats); !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregateWorkerFleet() = %#v, want %#v", got, want)
	}
}

// Impersonation runs on the org's own worker, so it gets the client
// HTTP-proxy guard too, before any org lookup or worker acquisition.
func TestImpersonateRefusesHTTPProxyStatements(t *testing.T) {
	im := &impersonator{} // nil router: the guard must answer before using it
	for _, sql := range []string{
		"SET http_proxy = ''",
		`SET U&"http\005Fproxy" = ''`,
		"CREATE SECRET p (TYPE http, HTTP_PROXY '10.0.0.5:3128')",
	} {
		if _, err := im.Impersonate(nil, "org", "root", sql, true); err == nil || !strings.Contains(err.Error(), "HTTP proxy") {
			t.Errorf("Impersonate(%q) = %v, want the HTTP proxy refusal", sql, err)
		}
	}
}

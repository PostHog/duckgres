package duckdbservice

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/posthog/duckgres/server/pgfederation"
)

const federationProbeTimeout = 5 * time.Second

// federationState records the federated Postgres catalogs that tenant
// activation tried to attach before the runtime lockdown. It is written once,
// at activation, and never changes: the lockdown refuses a new attach, so a
// worker whose state is out of date has to be replaced, not repaired.
type federationState struct {
	// fingerprints maps a lower-cased catalog name to the fingerprint of the
	// secret parameters activation used for it.
	fingerprints map[string]string
	// attached holds the catalogs that were present after activation. A
	// catalog missing from it failed to attach (for example, the customer
	// database was unreachable); replacing the worker would not help.
	attached map[string]struct{}
	names    []string
}

func newFederationState(catalogs []pgfederation.Catalog, db *sql.DB) *federationState {
	if len(catalogs) == 0 {
		return nil
	}
	st := &federationState{
		fingerprints: make(map[string]string, len(catalogs)),
		attached:     make(map[string]struct{}, len(catalogs)),
	}
	for _, c := range catalogs {
		st.fingerprints[strings.ToLower(c.Name)] = c.Fingerprint
		st.names = append(st.names, c.Name)
	}
	present, err := listPostgresCatalogs(db)
	if err != nil {
		slog.Warn("Postgres federation: could not list attached catalogs after activation.", "error", err)
		return st
	}
	for name := range st.fingerprints {
		if _, ok := present[name]; ok {
			st.attached[name] = struct{}{}
		}
	}
	return st
}

// listPostgresCatalogs returns the lower-cased names of the attached databases
// of type postgres.
func listPostgresCatalogs(db *sql.DB) (map[string]struct{}, error) {
	if db == nil {
		return nil, errors.New("no database handle")
	}
	ctx, cancel := context.WithTimeout(context.Background(), federationProbeTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT database_name FROM system.main.duckdb_databases() WHERE type = 'postgres'")
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]struct{}{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out[strings.ToLower(name)] = struct{}{}
	}
	return out, rows.Err()
}

// federatedCatalogNames returns the names of the worker's federated catalogs:
// every catalog activation tried to attach, attached or not. Session cleanup
// uses it to keep those names (detachUserCatalogs).
func (p *SessionPool) federatedCatalogNames() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.federation == nil {
		return nil
	}
	return p.federation.names
}

// queryableFederatedCatalogNames returns the federated catalogs that
// postgres_query may name on this worker: only those activation actually
// attached (read-only, before the lockdown). A catalog whose attach failed is
// not authorized.
func (p *SessionPool) queryableFederatedCatalogNames() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.federation == nil {
		return nil
	}
	var out []string
	for _, name := range p.federation.names {
		if _, ok := p.federation.attached[strings.ToLower(name)]; ok {
			out = append(out, name)
		}
	}
	return out
}

// checkExpectedFederation compares the catalogs a new session's user relies on
// with what this worker attached at activation. It returns an error that
// carries pgfederation.ErrStaleWorker when the worker has to be replaced:
//
//   - the worker never attached the catalog, or attached it from a secret with
//     a different fingerprint (the user's secret changed after activation);
//   - the catalog was attached at activation and is gone now (a previous
//     session detached it).
//
// A catalog whose attach failed at activation is not stale: a new worker would
// fail the same way.
func (p *SessionPool) checkExpectedFederation(expected []pgfederation.Expected) error {
	if len(expected) == 0 {
		return nil
	}
	p.mu.RLock()
	st := p.federation
	var probeDB *sql.DB
	if p.controlDB != nil {
		probeDB = p.controlDB
	} else if p.activation != nil {
		probeDB = p.activation.db
	}
	p.mu.RUnlock()

	stale := errors.New(pgfederation.ErrStaleWorker)
	if st == nil {
		return stale
	}
	needProbe := false
	for _, e := range expected {
		name := strings.ToLower(e.Name)
		if st.fingerprints[name] != e.Fingerprint {
			return stale
		}
		if _, ok := st.attached[name]; ok {
			needProbe = true
		}
	}
	if !needProbe {
		return nil
	}
	present, err := listPostgresCatalogs(probeDB)
	if err != nil {
		// Do not recycle a worker because a probe failed; the session's own
		// queries will report a real problem.
		slog.Warn("Postgres federation: could not verify attached catalogs before session start.", "error", err)
		return nil
	}
	for _, e := range expected {
		name := strings.ToLower(e.Name)
		if _, wasAttached := st.attached[name]; !wasAttached {
			continue
		}
		if _, ok := present[name]; !ok {
			return stale
		}
	}
	return nil
}

package server

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/posthog/duckgres/server/usersecrets"
)

// PostgresFederationManager is the control plane's hook for operator-enabled
// Postgres federation (see server/pgfederation).
type PostgresFederationManager interface {
	// FederatedCatalogs names the read-only Postgres catalogs the org's
	// workers attach before their runtime lockdown.
	FederatedCatalogs(orgID string) []string
	// ObserveSecret is offered every single-statement CREATE SECRET. It
	// reports changed=true when the statement is an opted-in user's
	// federation secret and its parameters differ from the stored ones.
	ObserveSecret(ctx context.Context, orgID, username, secretName, statement string) (changed bool, err error)
}

// federatedCatalogs returns the catalogs postgres_query may name on this
// connection's org.
func (c *clientConn) federatedCatalogs() []string {
	if c.server == nil || c.server.cfg.PostgresFederationManager == nil {
		return nil
	}
	mgr := c.server.cfg.PostgresFederationManager
	return mgr.FederatedCatalogs(c.orgID)
}

// observeFederationSecret offers a client's CREATE SECRET to the federation
// manager. It returns an error for the client only when the federation secret
// was just stored or changed: the worker serving this session was activated
// before that, so it holds no catalog (or an outdated one) and the runtime
// lockdown stops it attaching one. The next connection gets a worker that
// attached the catalog from the stored secret.
//
// Every other outcome returns nil and the statement takes its normal path.
func (c *clientConn) observeFederationSecret(st usersecrets.Statement, query string) *secretDDLError {
	if c.server == nil || c.server.cfg.PostgresFederationManager == nil {
		return nil
	}
	mgr := c.server.cfg.PostgresFederationManager
	if st.Kind != usersecrets.KindCreate || st.Name == "" {
		return nil
	}
	if st.MultiStatement || hasParameterPlaceholders(query) {
		return nil
	}
	changed, err := mgr.ObserveSecret(context.Background(), c.orgID, c.username, st.Name, query)
	if err != nil {
		// Do not fail the client's statement for a store problem; without the
		// stored secret the session behaves as it did before the feature.
		slog.Error("Postgres federation: failed to record the user's secret.",
			"org", c.orgID, "user", c.username, "secret", st.Name, "error", err)
		return nil
	}
	if !changed {
		return nil
	}
	return &secretDDLError{"55000", fmt.Sprintf(
		"the Postgres connection for secret %q was just registered for this warehouse; reconnect to use the attached catalog", st.Name)}
}

package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"

	"github.com/posthog/duckgres/server/usersecrets"
)

// PostgresFederationManager is the control plane's hook for operator-enabled
// Postgres federation (see server/pgfederation).
type PostgresFederationManager interface {
	// FederatedCatalogs names the read-only Postgres catalogs the org's
	// workers attach before their runtime lockdown.
	FederatedCatalogs(orgID string) []string
	// ObserveSecret is offered every top-level CREATE SECRET, alone or in a
	// batch. It reports changed=true when the statement is an opted-in user's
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

// federationSecretCandidate is one CREATE SECRET statement of a query that the
// federation manager may want to store.
type federationSecretCandidate struct {
	name string
	text string
}

// federationSecretCandidates returns the CREATE SECRET statements of a query,
// at most one per secret name. The Postgres lexer splits the batch. DuckDB's
// lexer derives from it, so text inside a literal never counts as a statement.
func federationSecretCandidates(query string) []federationSecretCandidate {
	segments, err := pg_query.SplitWithScanner(query, true)
	if err != nil {
		return nil
	}
	var out []federationSecretCandidate
	index := make(map[string]int)
	for _, seg := range segments {
		st := usersecrets.Classify(seg)
		if st.Kind != usersecrets.KindCreate || st.Name == "" || hasParameterPlaceholders(seg) {
			continue
		}
		// A batch can create one name twice. Offering both would store each in
		// turn on alternate sessions, so every session would answer 55000.
		if i, ok := index[st.Name]; ok {
			out[i].text = seg
			continue
		}
		index[st.Name] = len(out)
		out = append(out, federationSecretCandidate{name: st.Name, text: seg})
	}
	return out
}

// containsFoldASCII reports whether s contains sub, ignoring ASCII case.
func containsFoldASCII(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if strings.EqualFold(s[i:i+len(sub)], sub) {
			return true
		}
	}
	return false
}

// observeFederationSecret offers each top-level CREATE SECRET of a client's
// query, alone or in a batch, to the federation manager. It returns an error
// for the client only when a federation secret was just stored or changed: the
// worker serving this session was activated before that, so it holds no
// catalog (or an outdated one) and the runtime lockdown stops it attaching
// one. The whole batch then answers the error and does not run. The next
// connection gets a worker that attached the catalog from the stored secret.
//
// Every other outcome returns nil and the query takes its normal path.
func (c *clientConn) observeFederationSecret(query string) *secretDDLError {
	if c.server == nil || c.server.cfg.PostgresFederationManager == nil {
		return nil
	}
	mgr := c.server.cfg.PostgresFederationManager
	// The lexer pass scans the whole query, so only orgs with a rule and
	// queries that mention a secret pay for it.
	if len(mgr.FederatedCatalogs(c.orgID)) == 0 || !containsFoldASCII(query, "secret") {
		return nil
	}
	creates := federationSecretCandidates(query)
	if len(creates) == 0 {
		return nil
	}
	changedName := ""
	for _, cs := range creates {
		changed, err := mgr.ObserveSecret(context.Background(), c.orgID, c.username, cs.name, cs.text)
		if err != nil {
			// Do not fail the client's statement for a store problem; without the
			// stored secret the session behaves as it did before the feature.
			slog.Error("Postgres federation: failed to record the user's secret.",
				"org", c.orgID, "user", c.username, "secret", cs.name, "error", err)
			continue
		}
		if changed && changedName == "" {
			changedName = cs.name
		}
	}
	if changedName == "" {
		return nil
	}
	return &secretDDLError{"55000", fmt.Sprintf(
		"the Postgres connection for secret %q was just registered for this warehouse; reconnect to use the attached catalog", changedName)}
}

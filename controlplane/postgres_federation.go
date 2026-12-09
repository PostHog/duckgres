package controlplane

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/posthog/duckgres/server/pgfederation"
	"github.com/posthog/duckgres/server/usersecrets"
)

const postgresFederationOpTimeout = 10 * time.Second

// postgresFederationSecretStore is the subset of CPUserSecretManager that
// PostgresFederation needs.
type postgresFederationSecretStore interface {
	Ready() error
	PutSecret(ctx context.Context, orgID, username, secretName, statement string, ifNotExists bool) error
	LoadStatements(ctx context.Context, orgID, username string) ([]string, error)
}

// PostgresFederation is the control-plane half of operator-enabled Postgres
// federation (see server/pgfederation for the model).
//
// An opted-in user's client sends CREATE SECRET <name> (TYPE postgres, ...) on
// every session. The control plane stores that statement, encrypted, with the
// user's persistent secrets. From then on:
//
//   - tenant activation sends the parsed parameters to each new worker of the
//     org, and the worker attaches the catalog before its runtime lockdown;
//   - session creation tells the worker which fingerprint the user expects, so
//     a worker activated from an older secret refuses the session and is
//     recycled.
type PostgresFederation struct {
	rules    []pgfederation.Rule
	secrets  postgresFederationSecretStore
	resolver pgfederation.Resolver
}

// NewPostgresFederationFromEnv reads pgfederation.EnvRules. It returns nil when
// no rule is configured. A malformed value is an error: starting without the
// rules would silently turn the feature off.
func NewPostgresFederationFromEnv(secrets postgresFederationSecretStore) (*PostgresFederation, error) {
	rules, err := pgfederation.ParseRules(os.Getenv(pgfederation.EnvRules))
	if err != nil {
		return nil, err
	}
	if len(rules) == 0 {
		return nil, nil
	}
	if secrets == nil {
		return nil, fmt.Errorf("%s is set but no user secret manager is available", pgfederation.EnvRules)
	}
	if err := secrets.Ready(); err != nil {
		return nil, fmt.Errorf("%s needs the user secret store: %w", pgfederation.EnvRules, err)
	}
	for _, r := range rules {
		slog.Info("Postgres federation enabled.", "org", r.OrgID, "user", r.User, "secret", r.Secret, "catalog", r.Catalog)
	}
	return &PostgresFederation{rules: rules, secrets: secrets}, nil
}

// FederatedCatalogs implements server.PostgresFederationManager. It names the
// catalogs the org's workers attach, so the blocked-function gate can allow
// postgres_query against exactly those.
func (f *PostgresFederation) FederatedCatalogs(orgID string) []string {
	if f == nil {
		return nil
	}
	var names []string
	for _, r := range f.rules {
		if r.OrgID == orgID {
			names = append(names, r.Catalog)
		}
	}
	return names
}

// findSecret returns the parsed parameters of the stored statement that
// creates secretName, if one exists and is usable.
func findSecret(statements []string, secretName string) (pgfederation.Params, bool) {
	for _, stmt := range statements {
		if !strings.EqualFold(usersecrets.Classify(stmt).Name, secretName) {
			continue
		}
		_, params, err := pgfederation.ParseCreateSecret(stmt)
		if err != nil {
			return pgfederation.Params{}, false
		}
		return params, true
	}
	return pgfederation.Params{}, false
}

// ObserveSecret implements server.PostgresFederationManager. It is called for
// each top-level CREATE SECRET of a client's query, alone or in a batch. When
// the statement is the secret a rule names, and its parameters differ from the
// stored ones, it stores the statement and reports changed=true: workers
// activated before this moment hold no catalog, or one built from the old
// parameters.
func (f *PostgresFederation) ObserveSecret(ctx context.Context, orgID, username, secretName, statement string) (bool, error) {
	if f == nil {
		return false, nil
	}
	rule, ok := pgfederation.MatchSecret(f.rules, orgID, username, secretName)
	if !ok {
		return false, nil
	}
	parsedName, params, err := pgfederation.ParseCreateSecret(statement)
	reason := ""
	switch {
	case err != nil:
		reason = err.Error()
	case !strings.EqualFold(parsedName, rule.Secret):
		// The caller found secretName with another scanner, whose comment
		// rules differ. Store the statement only when the strict parse agrees.
		reason = "the statement creates a different secret"
	}
	if reason != "" {
		// The reason never contains parameter values.
		slog.Warn("Postgres federation: the user's secret cannot drive a federated catalog.",
			"org", orgID, "user", username, "secret", rule.Secret, "reason", reason)
		return false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, postgresFederationOpTimeout)
	defer cancel()
	stored, err := f.secrets.LoadStatements(ctx, orgID, username)
	if err != nil {
		return false, fmt.Errorf("load stored federation secret: %w", err)
	}
	if current, found := findSecret(stored, rule.Secret); found && current.Fingerprint() == params.Fingerprint() {
		return false, nil
	}
	if err := f.secrets.PutSecret(ctx, orgID, username, rule.Secret, statement, false); err != nil {
		return false, fmt.Errorf("store federation secret: %w", err)
	}
	slog.Info("Postgres federation: stored the user's secret; new workers will attach the catalog.",
		"org", orgID, "user", username, "secret", rule.Secret, "catalog", rule.Catalog, "fingerprint", params.Fingerprint())
	return true, nil
}

// ExpectedForUser returns the catalogs that username relies on, with the
// fingerprint of the stored secret, given the user's stored statements.
//
// It also returns the statements to replay on the session: the input without
// the federation secrets. The store holds those for activation only. The
// client never asked for a persistent secret, so its session must start, as it
// always did, without one; replaying it would make a plain CREATE SECRET of
// the same name fail.
func (f *PostgresFederation) ExpectedForUser(orgID, username string, statements []string) ([]pgfederation.Expected, []string) {
	if f == nil {
		return nil, statements
	}
	var out []pgfederation.Expected
	replay := statements
	for _, r := range f.rules {
		if r.OrgID != orgID || r.User != username {
			continue
		}
		if params, ok := findSecret(statements, r.Secret); ok {
			out = append(out, pgfederation.Expected{Name: r.Catalog, Fingerprint: params.Fingerprint()})
		}
		kept := make([]string, 0, len(replay))
		for _, stmt := range replay {
			if !strings.EqualFold(usersecrets.Classify(stmt).Name, r.Secret) {
				kept = append(kept, stmt)
			}
		}
		replay = kept
	}
	return out, replay
}

// CatalogsForActivation builds the catalogs a new worker of orgID attaches.
// A rule whose secret is missing or unusable is skipped. A rule whose host
// resolves to a refused address yields a catalog without parameters, which the
// worker cannot attach. Neither fails the activation.
func (f *PostgresFederation) CatalogsForActivation(ctx context.Context, orgID string) []pgfederation.Catalog {
	if f == nil {
		return nil
	}
	var out []pgfederation.Catalog
	for _, r := range f.rules {
		if r.OrgID != orgID {
			continue
		}
		opCtx, cancel := context.WithTimeout(ctx, postgresFederationOpTimeout)
		statements, err := f.secrets.LoadStatements(opCtx, orgID, r.User)
		if err != nil {
			cancel()
			slog.Warn("Postgres federation: could not load the stored secret; activating without the catalog.",
				"org", orgID, "catalog", r.Catalog, "error", err)
			continue
		}
		params, ok := findSecret(statements, r.Secret)
		if !ok {
			cancel()
			continue // not captured yet, or no longer usable
		}
		addr, err := pgfederation.ResolveHost(opCtx, f.resolver, params.Host, r.AllowedCIDRs)
		cancel()
		if err != nil {
			// Send the name and fingerprint without parameters. The worker
			// attaches nothing and records a failed attach, so the user's
			// sessions do not treat every new worker as stale and recycle it.
			slog.Warn("Postgres federation: destination refused; activating without the catalog.",
				"org", orgID, "catalog", r.Catalog, "error", err)
			out = append(out, pgfederation.Catalog{Name: r.Catalog, Fingerprint: params.Fingerprint()})
			continue
		}
		out = append(out, pgfederation.Catalog{
			Name:        r.Catalog,
			Fingerprint: params.Fingerprint(),
			Params:      params,
			HostAddr:    addr,
		})
	}
	return out
}

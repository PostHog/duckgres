package controlplane

import (
	"context"
	"errors"
	"net/netip"
	"testing"

	"github.com/posthog/duckgres/server/pgfederation"
)

type fakeFederationStore struct {
	statements map[string][]string // org/user -> statements
	puts       int
}

func (s *fakeFederationStore) Ready() error { return nil }

func (s *fakeFederationStore) PutSecret(_ context.Context, orgID, username, _ string, statement string, _ bool) error {
	if s.statements == nil {
		s.statements = map[string][]string{}
	}
	s.statements[orgID+"/"+username] = []string{statement}
	s.puts++
	return nil
}

func (s *fakeFederationStore) LoadStatements(_ context.Context, orgID, username string) ([]string, error) {
	return s.statements[orgID+"/"+username], nil
}

type fakeFederationResolver map[string]string

func (r fakeFederationResolver) LookupNetIP(_ context.Context, _ string, host string) ([]netip.Addr, error) {
	addr, ok := r[host]
	if !ok {
		return nil, errors.New("no such host")
	}
	return []netip.Addr{netip.MustParseAddr(addr)}, nil
}

func newTestFederation(store *fakeFederationStore, resolver fakeFederationResolver) *PostgresFederation {
	return &PostgresFederation{
		rules:    []pgfederation.Rule{{OrgID: "org1", User: "analyst", Secret: "app_db", Catalog: "db"}},
		secrets:  store,
		resolver: resolver,
	}
}

const federationSecretV1 = `CREATE OR REPLACE SECRET app_db (TYPE postgres, HOST 'pg.example.com', PORT 5432, DATABASE 'app', USER 'reader', PASSWORD 'one')`
const federationSecretV2 = `CREATE OR REPLACE SECRET app_db (TYPE postgres, HOST 'pg.example.com', PORT 5432, DATABASE 'app', USER 'reader', PASSWORD 'two')`

func TestPostgresFederationObserveSecret(t *testing.T) {
	store := &fakeFederationStore{}
	fed := newTestFederation(store, nil)
	ctx := context.Background()

	// Only the user and secret the rule names are captured.
	for _, c := range []struct{ org, user, secret string }{
		{"org1", "other", "app_db"}, {"org2", "analyst", "app_db"}, {"org1", "analyst", "other_secret"},
	} {
		changed, err := fed.ObserveSecret(ctx, c.org, c.user, c.secret, federationSecretV1)
		if changed || err != nil || store.puts != 0 {
			t.Fatalf("ObserveSecret(%+v) = %v, %v with %d put(s); want no capture", c, changed, err, store.puts)
		}
	}
	// An unusable statement is not captured.
	changed, err := fed.ObserveSecret(ctx, "org1", "analyst", "app_db", `CREATE SECRET app_db (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u', PASSFILE '/x')`)
	if changed || err != nil || store.puts != 0 {
		t.Fatalf("unusable statement: %v, %v, %d put(s)", changed, err, store.puts)
	}
	// The strict parse must name the rule's secret too.
	changed, err = fed.ObserveSecret(ctx, "org1", "analyst", "app_db", `CREATE SECRET other (TYPE postgres, HOST 'h', DATABASE 'd', USER 'u')`)
	if changed || err != nil || store.puts != 0 {
		t.Fatalf("statement naming another secret: %v, %v, %d put(s)", changed, err, store.puts)
	}

	changed, err = fed.ObserveSecret(ctx, "org1", "analyst", "APP_DB", federationSecretV1)
	if !changed || err != nil || store.puts != 1 {
		t.Fatalf("first capture: %v, %v, %d put(s)", changed, err, store.puts)
	}
	// The client repeats the statement on every session: no change, no write.
	changed, err = fed.ObserveSecret(ctx, "org1", "analyst", "app_db", federationSecretV1)
	if changed || err != nil || store.puts != 1 {
		t.Fatalf("repeat: %v, %v, %d put(s)", changed, err, store.puts)
	}
	changed, err = fed.ObserveSecret(ctx, "org1", "analyst", "app_db", federationSecretV2)
	if !changed || err != nil || store.puts != 2 {
		t.Fatalf("rotation: %v, %v, %d put(s)", changed, err, store.puts)
	}

	var nilFed *PostgresFederation
	if changed, err := nilFed.ObserveSecret(ctx, "org1", "analyst", "app_db", federationSecretV1); changed || err != nil {
		t.Fatalf("nil manager: %v, %v", changed, err)
	}
}

func TestPostgresFederationActivationAndExpectation(t *testing.T) {
	store := &fakeFederationStore{}
	fed := newTestFederation(store, fakeFederationResolver{"pg.example.com": "52.1.2.3"})
	ctx := context.Background()

	if got := fed.CatalogsForActivation(ctx, "org1"); len(got) != 0 {
		t.Fatalf("nothing captured yet, got %+v", got)
	}
	if _, err := fed.ObserveSecret(ctx, "org1", "analyst", "app_db", federationSecretV1); err != nil {
		t.Fatal(err)
	}
	catalogs := fed.CatalogsForActivation(ctx, "org1")
	if len(catalogs) != 1 {
		t.Fatalf("CatalogsForActivation = %+v, want one catalog", catalogs)
	}
	c := catalogs[0]
	if c.Name != "db" || c.HostAddr != "52.1.2.3" || c.Host != "pg.example.com" || c.Password != "one" {
		t.Fatalf("catalog = %+v", c)
	}
	if got := fed.CatalogsForActivation(ctx, "org2"); len(got) != 0 {
		t.Fatalf("another org received catalogs: %+v", got)
	}

	stored, _ := store.LoadStatements(ctx, "org1", "analyst")
	other := `CREATE PERSISTENT SECRET s3_logs (TYPE s3, KEY_ID 'k', SECRET 's')`
	expected, replay := fed.ExpectedForUser("org1", "analyst", append([]string{other}, stored...))
	if len(expected) != 1 || expected[0].Name != "db" || expected[0].Fingerprint != c.Fingerprint {
		t.Fatalf("ExpectedForUser = %+v, want db with the activation fingerprint", expected)
	}
	// The federation secret is stored for activation only. Replaying it would
	// put a secret in the session that the client did not make persistent.
	if len(replay) != 1 || replay[0] != other {
		t.Fatalf("replay = %q, want only the user's own persistent secret", replay)
	}
	// Other users of the org do not pin workers to the catalog.
	if got, replay := fed.ExpectedForUser("org1", "other", stored); len(got) != 0 || len(replay) != len(stored) {
		t.Fatalf("ExpectedForUser for another user = %+v, replay %q", got, replay)
	}
	if got := fed.FederatedCatalogs("org1"); len(got) != 1 || got[0] != "db" {
		t.Fatalf("FederatedCatalogs = %v", got)
	}
	if got := fed.FederatedCatalogs("org2"); len(got) != 0 {
		t.Fatalf("FederatedCatalogs for another org = %v", got)
	}
}

// The destination is validated when the catalog is built, so a secret that
// names an internal host never reaches a worker.
func TestPostgresFederationRefusesInternalDestination(t *testing.T) {
	store := &fakeFederationStore{}
	fed := newTestFederation(store, fakeFederationResolver{"pg.example.com": "10.62.4.9"})
	ctx := context.Background()
	if _, err := fed.ObserveSecret(ctx, "org1", "analyst", "app_db", federationSecretV1); err != nil {
		t.Fatal(err)
	}
	// The worker still learns the name and fingerprint, so it records a failed
	// attach instead of looking stale to every session. It gets no parameters.
	got := fed.CatalogsForActivation(ctx, "org1")
	if len(got) != 1 || got[0].HostAddr != "" || got[0].Host != "" || got[0].Password != "" || got[0].Fingerprint == "" {
		t.Fatalf("internal destination: got %+v, want a catalog with a fingerprint and no parameters", got)
	}
	if _, err := got[0].AttachSQL("s"); err == nil {
		t.Fatal("a catalog without a validated address must not produce an ATTACH")
	}
	fed.rules[0].AllowedCIDRs = []string{"10.62.0.0/16"}
	if got := fed.CatalogsForActivation(ctx, "org1"); len(got) != 1 || got[0].HostAddr != "10.62.4.9" {
		t.Fatalf("operator-allowed range: %+v", got)
	}
}

func TestIsWorkerFederationStaleError(t *testing.T) {
	if !isWorkerFederationStaleError(errors.New("create session on worker 7: rpc error: code = FailedPrecondition desc = " + pgfederation.ErrStaleWorker)) {
		t.Fatal("worker refusal not recognised")
	}
	if isWorkerFederationStaleError(errors.New("max sessions reached (1)")) || isWorkerFederationStaleError(nil) {
		t.Fatal("unrelated error recognised as stale federation")
	}
}

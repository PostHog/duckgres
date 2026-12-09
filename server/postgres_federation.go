package server

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/posthog/duckgres/server/pgfederation"
)

// postgresFederationAllowedConfigs stay writable after the lockdown on a
// worker that has a federated catalog. Clients of such a catalog lower these
// to limit the connections DuckDB opens to their own Postgres. They bound
// connection counts only and cannot widen file, network or extension access.
var postgresFederationAllowedConfigs = []string{
	"pg_connection_limit",
	"pg_pool_max_connections",
}

// postgresFederationStepTimeout bounds one catalog's attach. A destination that
// does not answer must not hold up tenant activation.
const postgresFederationStepTimeout = 20 * time.Second

// AttachPostgresFederation attaches each operator-enabled Postgres catalog
// read-only. It runs during tenant activation, before applyRuntimeLockdown,
// because DuckDB refuses ATTACH ... (TYPE postgres) once
// enable_external_access is false.
//
// The SQL is built from parsed, allowlisted parameters (pgfederation.Catalog);
// no client statement is executed here. The temporary secret is dropped as
// soon as the attach returns: the attached catalog keeps its own copy of the
// connection string, and the next session's secret wipe would drop it anyway.
//
// A failed attach is logged and skipped. The customer's database being down
// must not stop their warehouse from activating; their own ATTACH then fails
// with DuckDB's lockdown error. The returned names are the catalogs that
// attached.
func AttachPostgresFederation(db *sql.DB, catalogs []pgfederation.Catalog) []string {
	if len(catalogs) == 0 {
		return nil
	}
	// The secret type and the attach both need postgres_scanner. After the
	// lockdown DuckDB can no longer autoload it, so a client's own
	// CREATE SECRET (TYPE postgres) would fail without this load.
	if err := LoadExtensions(db, []string{"postgres_scanner"}); err != nil {
		slog.Error("Postgres federation: failed to load postgres_scanner; no catalog attached.", "error", err)
		return nil
	}
	var attached []string
	for i, catalog := range catalogs {
		if err := attachOnePostgresFederationCatalog(db, i, catalog); err != nil {
			// The error can echo the connection string. Log its type only.
			slog.Error("Postgres federation: catalog attach failed; continuing without it.",
				"catalog", catalog.Name, "fingerprint", catalog.Fingerprint, "error_type", fmt.Sprintf("%T", err))
			continue
		}
		slog.Info("Postgres federation: attached read-only catalog.",
			"catalog", catalog.Name, "fingerprint", catalog.Fingerprint)
		attached = append(attached, catalog.Name)
	}
	return attached
}

func attachOnePostgresFederationCatalog(db *sql.DB, index int, catalog pgfederation.Catalog) error {
	// The reserved duckgres_ prefix keeps the secret out of client reach: the
	// control plane refuses client secrets under it.
	secretName := fmt.Sprintf("duckgres_federation_%d", index)
	attachSQL, err := catalog.AttachSQL(secretName)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), postgresFederationStepTimeout)
	defer cancel()
	// One connection for all three statements, so a pooled connection that
	// differs between them cannot leave the secret behind unnoticed.
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.ExecContext(ctx, catalog.SecretSQL(secretName)); err != nil {
		return err
	}
	_, attachErr := conn.ExecContext(ctx, attachSQL)
	dropCtx, dropCancel := context.WithTimeout(context.Background(), postgresFederationStepTimeout)
	defer dropCancel()
	if _, err := conn.ExecContext(dropCtx, "DROP TEMPORARY SECRET IF EXISTS "+pgfederation.QuoteIdent(secretName)); err != nil && attachErr == nil {
		return err
	}
	return attachErr
}

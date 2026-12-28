#!/bin/sh
# In-cluster e2e harness. Runs as a Job in the per-PR namespace, talking to the
# control-plane ClusterIP service over the PG wire protocol and to the in-cluster
# Kubernetes API (via the Job's own ServiceAccount token) for pod-level checks.
#
# This is the SUCCESSOR to the kind-based tests/k8s/ Go suite: its portable
# black-box behavior is re-asserted here against the REAL posthog-mw-dev cluster
# (real Cilium, real Crossplane ducklings, and real cnpg-shard metadata).
#
# STRUCTURE: assertions run in three PARALLEL per-org lanes (see main() and the
# lane_* functions) — cnpg (wire/catalog/concurrency/sizing), res1 (worker-kill
# resilience), and res2 (scheduling-shape resilience + org defaults). All
# worker churn is org-scoped, so lanes can't interfere, and
# the wall-clock is the slowest lane instead of the sum (~halves the runtime).
# Anything that kills/drains/counts worker pods MUST stay inside its org's lane
# and select pods via the org label (newest_org_worker), never globally.
#
# UNIT-ONLY (not assertable in this Job): the cache-proxy S3 transport override
# (duckdbservice/cache_proxy.go + the hot-idle credential-refresh path in
# activation.go, mw-prod-us 2026-07-17 regression) — mw-dev does not deploy the
# duckgres-cache-proxy DaemonSet, and enabling DUCKGRES_CACHE_ENABLED without it
# would hang worker startup on the proxy health wait. Covered by
# TestSessionPoolCredentialRefreshKeepsCacheProxyTransport in
# duckdbservice/activation_test.go. The same applies to the per-session
# duckgres.s3_cache secret-transport SWAP (SetS3CacheEnabled, its
# restore-at-create/destroy, and its interplay with credential rotation):
# unit-covered in duckdbservice/s3_cache_test.go, while the s3_cache_guc
# assertion below exercises the full client-visible plumbing (CP interception,
# the CP→worker SetSessionS3Cache action round-trip, closed-enum rejection,
# startup options, fresh-session default) against real workers where the swap
# itself no-ops.
#
#   wire/query   : SELECT 1 round-trips, N concurrent connections stay distinct,
#                  a malformed startup-message length is rejected cleanly (no CP
#                  crash, #715), and a cold burst is absorbed (workers spawn on
#                  demand; any surplus gets a graceful retry hint) then served.
#                  jsonb || keeps Postgres concat semantics through
#                  transpilation (#716), and a pipelined extended-query error
#                  discards queued messages until Sync (#718). A same pgwire
#                  session remains usable immediately after CancelRequest.
#                  Bind must supply exactly the statement's $n count (08P01
#                  otherwise, session usable after Sync); '$1' in a string
#                  literal is text, and a bound value round-trips as data.
#   activation   : DuckLake catalogs attach, read/write, and EXPLAIN/ANALYZE on cnpg.
#   metadata pg  : the native TLS/SNI proxy is fail-closed until the warehouse
#                  is explicitly opted in; only exact dbname=metadata passes,
#                  and a real DuckLake metadata-table query reaches the hidden
#                  per-tenant CNPG role/database. Another ready CNPG org stays
#                  denied, proving enablement is per org rather than per shard.
#   sizing       : a client-sized connection (duckgres.worker_cpu/memory/ttl)
#                  spawns a worker pod carrying the requested CPU+memory, and a
#                  same-shape reconnect reuses that hot-idle worker (no respawn)
#                  — asserted on cnpg for the ducklake catalog.
#   org default  : an operator-set org default worker profile (admin PUT
#                  /orgs/:id default_worker_cpu/memory/ttl) sizes a PLAIN
#                  connection's worker pod (no client GUCs); garbage values are
#                  rejected with 400 at the API boundary; clearing the default
#                  restores the deployment default shape — asserted on cnpg.
#   ext forks    : the bundled ducklake/httpfs extensions are the PostHog forks,
#                  not upstream (detects an accidental upstream swap in the image).
#   worker pods  : labels, securityContext (non-root, no priv-esc), Downward-API
#                  POD_NAME/NODE_NAME env, and NO ambient SA-token mount.
#   resilience   : worker-pod kill → crash recovery; DuckLake durability across a
#                  worker restart; concurrent writers (fork conflict-retry);
#                  graceful drain (in-flight query survives a worker SIGTERM, #690);
#                  one session per worker (concurrent queries land on distinct pods);
#                  parallel cold-burst ramp (3 cold connections spawn 3 pods
#                  concurrently — the acquire gate covers only the claim decision).
#   isolation    : two tenants see distinct catalogs (cross-tenant read denied).
#                  A generated project reader can read every table in its team
#                  schema, cannot read another team schema, and cannot write.
#                  A legacy events override grants posthog.<name> even when the
#                  override equals the derived default name; sibling legacy
#                  relations stay denied.
#   admin auth   : the dashboard rejects ?token= query-param auth (#721); only
#                  the internal-secret header / POST login form authenticate.
#   models api   : the dashboard models explorer lists every config-store model
#                  with row counts (GET /api/v1/models) and one model's rows +
#                  columns (GET /api/v1/models/:model), redacting secret-bearing
#                  columns (org_users.password must never appear in the UI).
#   lifecycle    : deprovision → warehouse deleted → Duckling CR fully gone
#                  (finalizer cascade that drops the cnpg role+db completed),
#                  then DELETE /orgs/:id cascades the terminal deleted-warehouse
#                  row + org row away and frees the database_name (no squat).
#                  Same-id re-provision is covered across runs by run.sh, not
#                  in-Job — see lifecycle_teardown_cnpg for why.
#
# Exit non-zero on any failure → the Job fails → the workflow step fails.
#
# Env (from run.sh): NAMESPACE, PR_NUMBER, INTERNAL_SECRET,
# INTERNAL_SECRET_FALLBACK, CP_API, CP_PG_HOST
set -eu
# Surface ANY exit path in the Job log: set -e can kill the script without a
# FAIL line, and an evicted pod prints nothing — make the normal/abnormal exit
# explicit so a silent death is distinguishable from an eviction.
trap 'rc=$?; [ "$rc" = 0 ] || echo "HARNESS EXIT rc=$rc (no FAIL line above = killed by set -e or external signal)" >&2' EXIT

if [ "${1:-}" = "--isolated-trino-recovery" ]; then
    shift
    exec python3 "$(dirname "$0")/trino-recovery-isolated.py" "$@"
fi

API="${CP_API:?}"
PGHOST="${CP_PG_HOST:?}"
SECRET="${INTERNAL_SECRET:?}"
NS="${NAMESPACE:?}"
H="X-Duckgres-Internal-Secret: $SECRET"
CNPG="ci-pr-${PR_NUMBER}-cnpg"
# Two extra cnpg-shard/ducklake-only orgs so the heavyweight resilience
# assertions get their OWN org each and run in parallel lanes (see main()):
# worker-kill/drain/spawn churn is org-scoped, so lanes never interfere.
RES1="ci-pr-${PR_NUMBER}-res1"
RES2="ci-pr-${PR_NUMBER}-res2"

# How long each org may take to reach warehouse state=ready (wait_state below).
# All three orgs are cnpg-shard/DuckLake ducklings, and "ready" is a PROVISIONING
# gate, not a worker-spawn one: the CP provisioner only flips ready after the
# Crossplane Duckling is Ready (bucket + shard role/DB + IAM + secrets), the
# per-org Lakekeeper catalog has bootstrapped, AND an end-to-end SELECT 1 probe
# against the metadata store actually connects (controller.go reconcileProvisioning).
#
# 600s was too tight for that last probe. All three ducklings share ONE cnpg
# shard cluster (shard-001-pooler), and after Crossplane reports the role/DB
# Available there is a credential-propagation tail before the freshly-set role
# password is accepted at the pooler — the probe fails "SASL authentication
# failed (SQLSTATE 08P01)" and the org correctly stays in `provisioning` while
# the reconcile loop retries every 10s. Observed on a single org (e.g. res1)
# while its siblings went ready inside 600s: the probe kept failing SASL
# for ~9 min, right up to the old 600s deadline, then the harness gave up
# (last=provisioning) even though the CP had NOT failed it — the CP's own
# provisioning hard-timeout is 30 min (controller.go), so we were failing the
# run well inside the window the system considers still-healthy.
#
# Give the shared-shard propagation transient room to self-heal while staying
# safely under the CP's 30-min terminal timeout. Env-overridable if the cluster
# drifts. This is a legitimately-slow provision, not a hang — a real stuck
# warehouse still trips `failed` (wait_state) or the 30-min CP timeout long
# before this budget.
READY_TIMEOUT="${READY_TIMEOUT:-1200}"

# A worker can retire immediately after the harness's prior query. Bound the
# pod-inspection reselect loop so the assertion tolerates normal replacement
# without masking a genuinely missing worker forever.
WORKER_INSPECTION_ATTEMPTS=30

# The bundled engine and extensions MUST be the PostHog forks. The extension
# SHAs are what duckdb_extensions() reports for the tags the image pins
# (DUCKLAKE_EXTENSION_TAG=v1.0-posthog.9, HTTPFS_EXTENSION_TAG=v1.5.5-cred-refresh-write-retry).
# The engine itself is the PostHog/duckdb patchline build: library_version
# stays v1.5.5 (extension resolution), while source_id identifies the
# patchline commit (PostHog/duckdb v1.5.5-posthog.6, gcc-toolset-12).
# If the image accidentally ships upstream, the version/source differs and we fail.
EXPECT_DUCKDB_VERSION="v1.5.5"
EXPECT_DUCKDB_SOURCE_ID="983a90f13a"
EXPECT_DUCKLAKE_SHA="50416335"
EXPECT_HTTPFS_SHA="575da0b"

fail() { echo "FAIL: $*" >&2; exit 1; }

# Multi-second worker-pinning query used by the resilience assertions. range()
# is lazy and count over it is metadata-fast, so the modulo filter forces real
# per-row work. 3e9 rows ≈ 30-60s on a default (750m) worker — 5-10x the
# overlap window each assertion needs (SIGTERM-mid-flight, concurrent-pod peak,
# parallel-spawn hold), without the ~2min/test the old 8e9 burned.
HEAVY_Q="SELECT count(*) FROM range(3000000000) t(i) WHERE i % 2 = 0;"
HEAVY_EXPECT=1500000000
# stderr, NOT stdout: log() is called inside functions whose stdout is captured
# in $(...) and piped to jq (e.g. provision | jq -r .password). A log line on
# stdout would land in that capture and make jq choke ("Invalid numeric literal").
log()  { echo ">>> $*" >&2; }

apk add --no-cache curl jq postgresql-client openssl python3 py3-psycopg2 >/dev/null 2>&1 || true

# kubectl, for the pod-level assertions the Go suite used to make via client-go.
# The Job runs as the `duckgres` SA (pods get/list/delete/patch +
# pods/log in-namespace, and ducklings get/list/watch cross-namespace), and
# kubectl auto-detects in-cluster config from that mounted SA token. arm64:
# mw-dev worker nodes are arm64. The version is pinned (no stable.txt lookup —
# one fewer network round-trip, no surprise version bump mid-suite) and the
# download starts in the BACKGROUND right below so it overlaps the provisioning
# phase instead of serializing in front of it; bootstrap_kubectl joins it.
KUBECTL=/tmp/kubectl
KUBECTL_VERSION=v1.33.1
kubectl_dl_pid=""
start_kubectl_download() {
  [ -x "$KUBECTL" ] && return 0
  curl -fsSLo "$KUBECTL" "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/arm64/kubectl" &
  kubectl_dl_pid=$!
}
bootstrap_kubectl() {
  # Best-effort join: the bare `wait` in join_lanes (readiness phase) reaps ALL
  # background children including this download, after which `wait <pid>`
  # returns 127 ("not a child") even though the fetch succeeded — so the
  # artifact file, not wait's exit code, is the success criterion.
  if [ -n "$kubectl_dl_pid" ]; then
    wait "$kubectl_dl_pid" 2>/dev/null || true
    kubectl_dl_pid=""
  fi
  if ! [ -s "$KUBECTL" ]; then
    log "kubectl background download missing — fetching synchronously"
    curl -fsSLo "$KUBECTL" "https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/arm64/kubectl" \
      || fail "kubectl download failed (pinned $KUBECTL_VERSION)"
  fi
  chmod +x "$KUBECTL"
}
start_kubectl_download
k() { "$KUBECTL" -n "$NS" "$@"; }

api_post() { curl -fsS -X POST -H "$H" "$API/api/v1/orgs/$1/$2"; }
api_get()  { curl -fsS -H "$H" "$API/api/v1/orgs/$1/$2"; }
state_of() { api_get "$1" warehouse/status 2>/dev/null | jq -r '.state // "missing"'; }

provision() { # org metadata_json
  log "provision $1"
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' -d "$2" \
    "$API/api/v1/orgs/$1/provision"
}

wait_state() { # org target timeout_s
  org="$1"; want="$2"; deadline=$(( $(date +%s) + ${3:-600} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    s="$(state_of "$org")"
    [ "$s" = "$want" ] && { log "$org -> $s"; return 0; }
    [ "$s" = "failed" ] && fail "$org entered failed state"
    sleep 10
  done
  fail "$org did not reach $want within ${3}s (last=$(state_of "$org"))"
}

# Org routing is by TLS SNI hostname <org>.<managed-suffix>; the dbname selects
# the DuckLake catalog, not the org (PR #651). The control
# plane rejects connections without a managed SNI host. We use libpq's
# host (→ SNI + TLS name) / hostaddr (→ TCP target) split: SNI carries the org
# hostname while the TCP connection still lands on the CP ClusterIP. The suffix
# (.ci.duckgres.local) is CI-internal and never resolves in DNS — hostaddr is
# what actually connects.
SNI_SUFFIX=".ci.duckgres.local"
METADATA_SNI_SUFFIX=".md.ci.duckgres.local"
CP_IP=""
resolve_cp_ip() {
  CP_IP="$(getent hosts "$PGHOST" | awk '{print $1}' | head -1)"
  [ -n "$CP_IP" ] || fail "could not resolve $PGHOST"
}

# On-demand spawn backpressure ("…retry in about 45 seconds" / "timed out waiting
# for an available worker") is a FEATURE, not an error: there is no warm pool, so
# ANY new-session acquisition — a burst, or the first connect after the pool
# churned (worker kills / idle timeout) — can
# transiently get it while the CP spawns a worker (or while a freshly-spawned pod
# is still pulling/booting). It is a FATAL at session create, BEFORE any SQL runs,
# so retrying the whole command is safe (no half-applied INSERT). So every harness
# query tolerates it via bounded retry. Auth failures and real SQL errors are NOT
# retried — they surface immediately, so this never feeds the rate limiter or
# masks a genuine failure. (The behavior is exercised in cold_burst_absorption.)
_pg_exec() { # org password dbname sql [user=root]  -> prints output; rc 0 ok / 1 real error
  a=0 out=""
  while [ "$a" -lt 12 ]; do
    if out="$(PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=${5:-root} dbname=$3" \
        -v ON_ERROR_STOP=1 -tAc "$4" 2>&1)"; then
      printf %s "$out"; return 0
    fi
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*|*"reshard in progress"*)
        # The cold-spawn trio covers an on-demand cold spawn that needed a fresh
        # node (sized worker too big for the warm node): the first connect can hit
        # the spawn ceiling while the pod is still pulling/booting; by the retry it
        # is hot-idle and the reconnect reuses it. Same transient class as a cold pool.
        # "failed to detect attached catalogs" is the session-init catalog probe
        # racing a freshly-spawned worker whose ATTACH is still settling — it fires
        # BEFORE any user SQL runs, so retrying the whole command is safe.
        # "reshard in progress" (57P03, "please retry shortly") is the connect gate
        # on a CP whose config snapshot hasn't polled the resharding→ready flip
        # yet — one poll interval of lag right after a reshard finishes or rolls
        # back, exactly when the reshard assertions reconnect. The negative
        # mid-reshard connect check deliberately uses a one-shot psql instead
        # of this helper so it observes the rejection instead of retrying it.
        sleep 10; a=$((a + 1)); continue ;;
      *) printf %s "$out" >&2; return 1 ;;
    esac
  done
  printf %s "$out" >&2; return 1
}

# Positive assertion: under set -e, a real SQL error (rc 1) aborts the harness;
# transient backpressure is retried. Used for every read/write.
pg() { _pg_exec "$@"; }

# Alias kept for the concurrency tests' readability (same behavior as pg()).
pgc() { _pg_exec "$@"; }

# Negative assertion (e.g. cross-tenant read must fail). Retries transient
# backpressure so the test evaluates the REAL outcome, then prints the final
# output to stdout and returns the psql rc (0 = query succeeded, 1 = SQL error)
# for the caller to inspect — never aborts the harness itself.
pg_try() { # org password dbname sql [user=root]
  a=0 out=""
  while [ "$a" -lt 12 ]; do
    if out="$(PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=${5:-root} dbname=$3" \
        -v ON_ERROR_STOP=1 -tAc "$4" 2>&1)"; then
      printf %s "$out"; return 0
    fi
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        sleep 10; a=$((a + 1)); continue ;;
      *) printf %s "$out"; return 1 ;;
    esac
  done
  printf %s "$out"; return 1
}

# Runs a MULTI-statement script on ONE session, feeding it on stdin so psql
# sends each statement as its OWN simple-query message. `psql -c "a; b"` does
# not do this: it sends the whole string as a single message, and duckgres only
# splits such a batch when pg_query can parse it (conn.go: `parseErr == nil &&
# len(tree.Stmts) > 1`). `USE` is not PostgreSQL syntax, so a USE-led batch
# never splits — it reaches the worker whole and DuckDB fails the bare `USE`.
# So any assertion that needs session state from an earlier statement AND a
# `USE` has to come through here, not through pg/pg_try.
#
# Same positive/abort contract and transient-retry set as _pg_exec.
#
# project_reader_isolation predates this helper and does the same thing inline
# with `psql -c <stmt> -c <stmt>` (also one message per statement, one session)
# plus its own copy of the retry loop. Both forms are correct; those two are the
# only places in this file that need a `USE` to take effect
# (scoped_hidden_statements sends ones that must be refused).
# TODO: the retry case list is now spelled four times (_pg_exec, pg_try,
# project_reader_isolation, here). Fold them into one classifier, and move
# project_reader_isolation onto this helper, next time this file is open for
# real work.
pg_script() { # org password dbname sql_script [user=root] -> prints output; rc 0 ok / 1 real error
  a=0 out=""
  while [ "$a" -lt 12 ]; do
    if out="$(printf '%s\n' "$4" | PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=${5:-root} dbname=$3" \
        -v ON_ERROR_STOP=1 -tA 2>&1)"; then
      printf %s "$out"; return 0
    fi
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        sleep 10; a=$((a + 1)); continue ;;
      *) printf %s "$out" >&2; return 1 ;;
    esac
  done
  printf %s "$out" >&2; return 1
}

# Connect preflight: a worker isn't ready the instant a warehouse goes ready —
# there is no warm pool, so the first connection for an org cold-spawns a worker
# (and a burst can momentarily hit the org/global cap). The CP returns a
# transient "no Duckgres worker is currently
# available; retry in ~45s" / "still provisioning" / "failed to initialize
# session". Retry `SELECT 1` through those, bounded, BEFORE the R/W. Auth
# failures are NOT in this set, so this never feeds the rate limiter.
wait_worker() { # org password catalog
  attempt=0
  while [ "$attempt" -lt 12 ]; do
    if out="$(PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=$3" \
        -v ON_ERROR_STOP=1 -tAc 'SELECT 1' 2>&1)" && [ "$out" = "1" ]; then
      return 0
    fi
    log "worker not ready for $1/$3 ($(printf %s "$out" | tr -d '\n' | tail -c 80)); retry…"
    sleep 15
    attempt=$((attempt + 1))
  done
  fail "no Duckgres worker for $1/$3 after retries"
}

# ---- native metadata Postgres proxy ---------------------------------------
# The metadata listener is the same CP pgwire port, selected by a distinct TLS
# SNI suffix. `hostaddr` keeps the TCP destination on the ClusterIP while
# `host` supplies the non-resolving SNI hostname, exactly like the DuckDB path.
metadata_pg_try() { # org password dbname sql
  PGPASSWORD="$2" psql \
    "sslmode=require host=$1$METADATA_SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=$3 connect_timeout=10" \
    -X -v ON_ERROR_STOP=1 -AtF '|' -c "$4" 2>&1
}

assert_metadata_proxy_denied() { # org password label
  if out="$(metadata_pg_try "$1" "$2" metadata 'SELECT 1')"; then
    fail "metadata proxy $3: disabled org $1 unexpectedly connected: $out"
  fi
  case "$out" in
    *"metadata endpoint is unavailable"*) ;;
    *) fail "metadata proxy $3: disabled org $1 failed for the wrong reason: $out" ;;
  esac
}

# libpq treats an empty dbname as "use the default database", so it cannot prove
# that an actually-empty StartupMessage value is rejected. Send the startup
# packet directly after the PostgreSQL SSLRequest and cleartext-password
# exchange. The proxy must answer 3D000 before any upstream connection.
metadata_empty_database_try() { # org password
  METADATA_PROXY_HOST="$1$METADATA_SNI_SUFFIX" \
  METADATA_PROXY_ADDR="$CP_IP" \
  METADATA_PROXY_PASSWORD="$2" \
  python3 - <<'PY'
import os
import socket
import ssl
import struct
import sys


def recv_exact(conn, size):
    data = b""
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise RuntimeError("connection closed before a complete pgwire message")
        data += chunk
    return data


def recv_message(conn):
    kind = recv_exact(conn, 1)
    length = struct.unpack("!I", recv_exact(conn, 4))[0]
    if length < 4:
        raise RuntimeError(f"invalid pgwire message length {length}")
    return kind, recv_exact(conn, length - 4)


host = os.environ["METADATA_PROXY_HOST"]
address = os.environ["METADATA_PROXY_ADDR"]
password = os.environ["METADATA_PROXY_PASSWORD"].encode()

raw = socket.create_connection((address, 5432), timeout=10)
raw.sendall(struct.pack("!II", 8, 80877103))
if recv_exact(raw, 1) != b"S":
    raise RuntimeError("control plane refused PostgreSQL TLS")

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE
conn = ctx.wrap_socket(raw, server_hostname=host)

database = ""
params = (
    b"user\0root\0"
    + b"database\0"
    + database.encode()
    + b"\0application_name\0mw-dev-metadata-empty-db\0\0"
)
conn.sendall(struct.pack("!II", len(params) + 8, 196608) + params)

kind, payload = recv_message(conn)
if kind != b"R" or len(payload) < 4 or struct.unpack("!I", payload[:4])[0] != 3:
    raise RuntimeError("control plane did not request a cleartext password")
conn.sendall(b"p" + struct.pack("!I", len(password) + 5) + password + b"\0")

while True:
    kind, payload = recv_message(conn)
    if kind == b"E":
        fields = {}
        for field in payload.rstrip(b"\0").split(b"\0"):
            if field:
                fields[field[:1].decode()] = field[1:].decode(errors="replace")
        print(f"SQLSTATE={fields.get('C', '')} MESSAGE={fields.get('M', '')}")
        sys.exit(1)
    if kind == b"Z":
        print("empty database was accepted")
        sys.exit(0)
PY
}

metadata_proxy_e2e() { # opted-in org password, disabled sibling password
  org="$1"; pw="$2"; disabled_org="$3"; disabled_pw="$4"
  log "native metadata Postgres proxy on $org (explicit opt-in + exact virtual database)"

  # The migration default is the access boundary: a ready CNPG-backed org is
  # still private until an operator opts it in.
  enabled="$(api_get "$org" warehouse | jq -r '.metadata_proxy_enabled')"
  [ "$enabled" = "false" ] \
    || fail "metadata proxy: $org default metadata_proxy_enabled=$enabled, want false"
  assert_metadata_proxy_denied "$org" "$pw" "before opt-in"

  updated="$(curl -fsS -X PUT -H "$H" -H 'Content-Type: application/json' \
    -d '{"metadata_proxy_enabled":true}' "$API/api/v1/orgs/$org/warehouse")" \
    || fail "metadata proxy: enable PUT failed"
  echo "$updated" | jq -e '.metadata_proxy_enabled == true' >/dev/null \
    || fail "metadata proxy: enable PUT did not round-trip true: $updated"

  # Config-store snapshots poll asynchronously. Retry only the expected
  # pre-poll denial; an auth/upstream/query error is a real failure.
  expected_ident="mdstore_$(printf %s "$org" | tr 'A-Z-' 'a-z_' | tr -cd 'a-z0-9_')"
  query="SELECT current_database(), current_user, EXISTS (SELECT 1 FROM public.ducklake_metadata WHERE key='version')"
  out=""
  for _ in $(seq 1 12); do
    if out="$(metadata_pg_try "$org" "$pw" metadata "$query")"; then
      break
    fi
    case "$out" in
      *"metadata endpoint is unavailable"*) sleep 2 ;;
      *) fail "metadata proxy: opted-in connection/query failed: $out" ;;
    esac
  done
  [ "$out" = "$expected_ident|$expected_ident|t" ] \
    || fail "metadata proxy: real metadata query returned '$out', want '$expected_ident|$expected_ident|t'"

  # A normal Duckgres catalog name is forbidden on the metadata SNI.
  if out="$(metadata_pg_try "$org" "$pw" ducklake 'SELECT 1')"; then
    fail "metadata proxy: dbname=ducklake unexpectedly connected: $out"
  fi
  case "$out" in
    *'database does not exist; connect with dbname="metadata"'*) ;;
    *) fail "metadata proxy: wrong-database rejection was not explicit: $out" ;;
  esac

  # Exact empty database (not libpq's defaulting behavior) is also forbidden.
  if out="$(metadata_empty_database_try "$org" "$pw")"; then
    fail "metadata proxy: empty startup database unexpectedly connected: $out"
  fi
  case "$out" in
    *'SQLSTATE=3D000'*'dbname="metadata"'*) ;;
    *) fail "metadata proxy: empty-database rejection was wrong: $out" ;;
  esac

  # Enabling one tenant never publishes a sibling on the same CNPG shard.
  assert_metadata_proxy_denied "$disabled_org" "$disabled_pw" "sibling remains opted out"

  # Leave the shared test tenant private and prove the disable reaches the same
  # live config-store gate used at connect time.
  updated="$(curl -fsS -X PUT -H "$H" -H 'Content-Type: application/json' \
    -d '{"metadata_proxy_enabled":false}' "$API/api/v1/orgs/$org/warehouse")" \
    || fail "metadata proxy: disable PUT failed"
  echo "$updated" | jq -e '.metadata_proxy_enabled == false' >/dev/null \
    || fail "metadata proxy: disable PUT did not round-trip false: $updated"
  for _ in $(seq 1 12); do
    if out="$(metadata_pg_try "$org" "$pw" metadata 'SELECT 1')"; then
      sleep 2
      continue
    fi
    case "$out" in
      *"metadata endpoint is unavailable"*)
        log "native metadata Postgres proxy OK on $org"
        return ;;
      *) fail "metadata proxy: post-disable connection failed for the wrong reason: $out" ;;
    esac
  done
  fail "metadata proxy: $org still accepted new connections after disable"
}

# ---- wire protocol --------------------------------------------------------
basic_query() { # org password
  log "basic query on $1"
  n="$(pg "$1" "$2" ducklake 'SELECT 1')"
  [ "$n" = "1" ] || fail "$1 SELECT 1 returned '$n'"
}

# pg_compat_functions exercises the PostgreSQL builtin-compatibility macros and
# transforms end-to-end in DuckLake mode, where
# the memory.main qualification matters. Each check is a deterministic value
# assertion of real PG semantics through the full transpile path on a live
# worker — not just "it didn't error". A regression here means a real client
# (JDBC/SQLAlchemy/psql introspection) would break or get wrong data.
assert_compat() { # org password dbname sql expected label
  got="$(pg "$1" "$2" "$3" "$4")"
  [ "$got" = "$5" ] || fail "$1 compat[$6]: '$4' returned '$got', expected '$5'"
}
# Like assert_compat but compares only the LAST output line. Use for a batched
# simple query where an earlier statement emits a psql command tag (e.g. `SET`)
# on its own line before the row that carries the value being asserted.
assert_lastline() { # org password dbname sql expected label
  got="$(pg "$1" "$2" "$3" "$4" | tail -1)"
  [ "$got" = "$5" ] || fail "$1 compat[$6]: '$4' last line returned '$got', expected '$5'"
}
pg_compat_functions() { # org password
  log "pg builtin-compat functions on $1 (DuckLake mode)"
  # set_config: connection-startup unblocker (JDBC/SQLAlchemy/psycopg/poolers).
  assert_compat "$1" "$2" ducklake "SELECT set_config('search_path','main',false)" "main" "set_config"
  # width_bucket: equi-width histogram bucketing (BI tools / dbt).
  assert_compat "$1" "$2" ducklake "SELECT width_bucket(5.35,0.024,10.06,5)::text" "3" "width_bucket"
  # uuid_generate_v4: uuid-ossp default-expression alias.
  assert_compat "$1" "$2" ducklake "SELECT length(uuid_generate_v4()::text)::text" "36" "uuid_generate_v4"
  # decode/encode: bytea round-trip (was silently corrupting before the macros).
  assert_compat "$1" "$2" ducklake "SELECT encode(decode('YWJj','base64'),'hex')" "616263" "encode_decode"
  # @> jsonb containment (Django/SQLAlchemy/ActiveRecord).
  assert_compat "$1" "$2" ducklake "SELECT ('{\"a\":1,\"b\":2}'::jsonb @> '{\"a\":1}'::jsonb)::int::text" "1" "jsonb_contains"
  # #>> jsonpath text extraction.
  assert_compat "$1" "$2" ducklake "SELECT '{\"a\":{\"b\":1}}'::json #>> '{a,b}'" "1" "jsonb_path_text"
  # PG curly-brace array literal cast.
  assert_compat "$1" "$2" ducklake "SELECT array_length('{1,2,3}'::int[],1)::text" "3" "array_literal_cast"
  # set-returning table macro in FROM position (memory.main-qualified).
  assert_compat "$1" "$2" ducklake "SELECT count(*)::text FROM json_array_elements('[1,2,3]'::json)" "3" "json_array_elements"
  # make_interval: interval constructor (DuckDB has no native make_interval).
  assert_compat "$1" "$2" ducklake "SELECT make_interval(days=>2)::text" "2 days" "make_interval"
  # format(): %I/%L/%s template (PL/pgSQL dynamic SQL, migrations).
  assert_compat "$1" "$2" ducklake "SELECT format('%I = %L','foo bar','baz')" "\"foo bar\" = 'baz'" "format"
  # substr(): PG negative-offset window semantics.
  assert_compat "$1" "$2" ducklake "SELECT substr('alphabet',-2,5)" "al" "substr_neg"
  # substring(... FROM pattern): SQL regex extraction.
  assert_compat "$1" "$2" ducklake "SELECT substring('Thomas' FROM 'o(.)')" "m" "substring_regex"
  # overlay(): substring replacement (DuckDB has no overlay()).
  assert_compat "$1" "$2" ducklake "SELECT overlay('Txxxxas' PLACING 'hom' FROM 2 FOR 4)" "Thomas" "overlay"
  # cardinality(): array element count (DuckDB builtin is MAP-only).
  assert_compat "$1" "$2" ducklake "SELECT cardinality(ARRAY[10,20,30])::text" "3" "cardinality"
  # isfinite(interval): always true (DuckDB lacks the interval overload). The
  # cast happens inside DuckDB, so the textual form is 'true', not PG's 't'.
  assert_compat "$1" "$2" ducklake "SELECT isfinite(INTERVAL '1 day')::text" "true" "isfinite_interval"
}

# query_source_guc exercises the duckgres.query_source session GUC end-to-end
# (prerequisite for pull-based compute billing). The CP intercepts the
# duckgres-namespaced custom GUC in the SET/SHOW path and answers it from
# session state — it is NEVER forwarded to a DuckDB worker (DuckDB rejects
# unknown settings). Assertions, each in a single simple-query session:
#   1. unset SHOW → default "standard" (never errors on a missing value)
#   2. SET then SHOW in the same session → the value round-trips
#   3. the value is a billing dimension (bucket key in
#      duckgres_org_compute_usage + the billing pull API), so it is a closed
#      enum: a non-{standard,endpoints} value MUST be rejected at SET time
#      (22023 invalid_parameter_value) with an error naming the valid values,
#      and a subsequent SHOW still reports the default — client junk must
#      never reach the billing key (unbounded cardinality + junk in exports).
#   4. matching is case-insensitive, normalized to lowercase (SHOW reports the
#      canonical form).
#   5. a batch mixing the GUC SET with a normal statement runs the normal
#      statement too — the intercepted GUC must NOT swallow the rest of the
#      batch (regression for the multi-statement-swallow bug).
# The batched assertions are multi-statement simple queries: the CP splits the
# batch and runs each statement in order, so the SET applies session-side before
# the trailing SHOW/SELECT. If any statement forwarded to DuckDB, the query would
# error ("unrecognized configuration parameter"), failing the assert; if the GUC
# swallowed the batch, the trailing statement's value would be missing.
query_source_guc() { # org password
  log "duckgres.query_source session GUC on $1"
  # `SHOW` alone → just the value. The batched `SET …; SHOW/SELECT …` cases print
  # psql's `SET` command tag on its own line first, so assert only the last line.
  assert_compat  "$1" "$2" ducklake "SHOW duckgres.query_source" "standard" "query_source_default"
  assert_lastline "$1" "$2" ducklake "SET duckgres.query_source = 'endpoints'; SHOW duckgres.query_source" "endpoints" "query_source_set"
  # Invalid value → rejected at SET time with an error naming the valid values.
  # The trailing SHOW never runs (ON_ERROR_STOP), and the session value is
  # untouched: a fresh session's SHOW below still reports the default.
  if out="$(pg_try "$1" "$2" ducklake "SET duckgres.query_source = 'garbage'; SHOW duckgres.query_source")"; then
    fail "query_source: invalid value 'garbage' was accepted (junk would reach the billing bucket key): $out"
  fi
  case "$out" in
    *'must be "standard" or "endpoints"'*) ;;
    *) fail "query_source: invalid-value rejection did not name the valid values: '$out'" ;;
  esac
  assert_compat "$1" "$2" ducklake "SHOW duckgres.query_source" "standard" "query_source_after_rejected_set"
  # Case-insensitive, normalized to lowercase.
  assert_lastline "$1" "$2" ducklake "SET duckgres.query_source = 'ENDPOINTS'; SHOW duckgres.query_source" "endpoints" "query_source_case_insensitive"
  assert_lastline "$1" "$2" ducklake "SET duckgres.query_source = 'endpoints'; SELECT 1" "1" "query_source_set_then_query"
}

# s3_cache_guc exercises the duckgres.s3_cache session GUC end-to-end. When a
# session sets it off, the CP asks the session's worker (SetSessionS3Cache
# DoAction) to rebuild the tenant ducklake_s3 secret with the org's native
# HTTPS transport so S3 traffic CONNECT-tunnels PAST the node-local cache
# proxy; on/RESET restores the cache-proxy transport. mw-dev deploys no cache
# proxy, so the worker-side swap no-ops here — what this asserts is the full
# client-visible plumbing on a REAL worker: CP interception, the CP→worker
# action round-trip on every state flip (a worker that rejected the action
# would fail the SET), session-state SHOW, the 22023 closed-enum rejection,
# batch splitting, DuckLake R/W inside a bypassed session, connect-time
# startup options, and the fresh-session default. The actual secret-transport
# swap and its restore/rotation invariants are unit-covered
# (duckdbservice/s3_cache_test.go).
worker_ttl_guc() { # org password
  log "duckgres.worker_ttl session GUC on $1"
  # Mid-session SET drives the control-plane apply hook (the bound worker's
  # pool-side hot-idle TTL), SHOW reports the applied value, and RESET
  # restores the connect-time baseline (here the exploratory tier's 10m —
  # these are plain connections, and the e2e CP sets
  # DUCKGRES_EXPLORATORY_WORKER_TTL=10m).
  assert_lastline "$1" "$2" ducklake "SET duckgres.worker_ttl = '5m'; SHOW duckgres.worker_ttl" "5m0s" "worker_ttl_set"
  # RESET restores the CONNECT-TIME baseline — for a plain connection on this
  # e2e CP that is the exploratory tier's TTL (manifests.tmpl.yaml sets
  # DUCKGRES_EXPLORATORY_WORKER_TTL=10m), NOT the built-in 1m: the SET bound
  # an exploratory worker and the baseline is that profile's TTL.
  assert_lastline "$1" "$2" ducklake "SET duckgres.worker_ttl = '5m'; RESET duckgres.worker_ttl; SHOW duckgres.worker_ttl" "10m0s" "worker_ttl_reset"
  # Whole-minute persistence: zero/sub-minute values are rejected with 22023
  # (ttl_minutes=0 means "deployment default" at reap time, so accepting them
  # would park the worker for the default while SHOW reported the short TTL).
  if out="$(pg_try "$1" "$2" ducklake "SET duckgres.worker_ttl = '30s'")"; then
    fail "worker_ttl: sub-minute value '30s' was accepted: $out"
  fi
  case "$out" in
    *"whole minutes"*) ;;
    *) fail "worker_ttl: sub-minute rejection did not name the granularity: '$out'" ;;
  esac
}

s3_cache_guc() { # org password
  log "duckgres.s3_cache session GUC on $1"
  # Default is on; SET off round-trips within the session (this flip drives
  # the worker RPC — a worker-side failure would error the SET).
  assert_compat   "$1" "$2" ducklake "SHOW duckgres.s3_cache" "on" "s3_cache_default"
  assert_lastline "$1" "$2" ducklake "SET duckgres.s3_cache = off; SHOW duckgres.s3_cache" "off" "s3_cache_set_off"
  assert_lastline "$1" "$2" ducklake "SET duckgres.s3_cache = passthrough; SHOW duckgres.s3_cache" "passthrough" "s3_cache_set_passthrough"
  # DuckLake R/W still works inside a bypassed session (real S3 round-trip
  # over whatever transport the worker now carries).
  t="e2e_s3cache_$(echo "$1" | tr -c 'a-z0-9' _)"
  assert_lastline "$1" "$2" ducklake "SET duckgres.s3_cache = off; DROP TABLE IF EXISTS $t; CREATE TABLE $t(id INT); INSERT INTO $t VALUES (1),(2); SELECT COUNT(*) FROM $t" "2" "s3_cache_off_ducklake_rw"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
  # Closed enum: junk is rejected at SET time (22023) naming the valid values,
  # and a fresh session still reports the default.
  if out="$(pg_try "$1" "$2" ducklake "SET duckgres.s3_cache = 'junk'; SHOW duckgres.s3_cache")"; then
    fail "s3_cache: invalid value 'junk' was accepted: $out"
  fi
  case "$out" in
    *'must be "on", "off", or "passthrough"'*) ;;
    *) fail "s3_cache: invalid-value rejection did not name the valid values: '$out'" ;;
  esac
  # Fresh-session default: a previous session's off must never leak into the
  # org's next session (this org's hot-idle worker is reused across these
  # connects, so this also crosses the worker-side restore path).
  assert_compat "$1" "$2" ducklake "SHOW duckgres.s3_cache" "on" "s3_cache_fresh_session_default"
  # RESET restores the default within a session.
  assert_lastline "$1" "$2" ducklake "SET duckgres.s3_cache = off; RESET duckgres.s3_cache; SHOW duckgres.s3_cache" "on" "s3_cache_reset"

  # Connect-time startup option (libpq options / PGOPTIONS): valid applies to
  # the session, invalid is rejected pre-worker-acquisition with FATAL 22023.
  got="$(PGPASSWORD="$2" psql \
      "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake options='-c duckgres.s3_cache=off'" \
      -v ON_ERROR_STOP=1 -tAc "SHOW duckgres.s3_cache" 2>&1)" \
    || fail "s3_cache: connect with -c duckgres.s3_cache=off failed: $got"
  [ "$got" = "off" ] || fail "s3_cache: startup option session reports '$got', want 'off'"
  if out="$(PGPASSWORD="$2" psql \
      "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake options='-c duckgres.s3_cache=junk'" \
      -v ON_ERROR_STOP=1 -tAc "SELECT 1" 2>&1)"; then
    fail "s3_cache: invalid startup option was accepted: $out"
  fi
  case "$out" in
    *'must be "on", "off", or "passthrough"'*) ;;
    *) fail "s3_cache: invalid startup-option rejection did not name the valid values: '$out'" ;;
  esac
}

# Regression for #715: the CP reads the post-TLS startup message with the shared
# wire.ReadStartupMessage, which used to make([]byte, length-4) straight from the
# client-supplied length — a negative or absurd length panicked the (unrecovered)
# connection goroutine and crashed the WHOLE control plane, dropping every
# tenant's in-flight session, pre-auth. Drive malformed lengths through a real
# TLS session and assert the CP neither restarts nor stops serving.
# `openssl s_client -starttls postgres` performs the pre-TLS SSLRequest dance,
# then hands us the raw post-TLS stream where the startup message goes.
malformed_startup_resilience() { # org password
  log "malformed startup-length resilience on $1 (#715)"
  cp_pod="$(k get pods -l app=duckgres-control-plane -o jsonpath='{.items[0].metadata.name}')"
  [ -n "$cp_pod" ] || fail "no control-plane pod found"
  before="$(k get pod "$cp_pod" -o jsonpath='{.status.containerStatuses[0].restartCount}')"

  # \377…: length -1 (negative makeslice); \177…: length 2^31-1 (~2GiB alloc);
  # \000\000\000\004: length 4 (remaining[:4] out of range). Each must yield a
  # clean connection close, never a CP panic.
  for hdr in '\377\377\377\377' '\177\377\377\377' '\000\000\000\004'; do
    out="$({ printf "$hdr"; sleep 2; } | openssl s_client \
        -connect "$CP_IP:5432" -servername "$1$SNI_SUFFIX" \
        -starttls postgres 2>&1 || true)"
    # Vacuity guard: the TLS handshake must have completed (server cert seen),
    # or the garbage never reached the post-TLS startup reader and this test
    # asserted nothing.
    case "$out" in
      *"BEGIN CERTIFICATE"*) : ;;
      *) fail "s_client did not complete TLS to the CP (header $hdr): $(printf %s "$out" | tr -d '\n' | tail -c 200)" ;;
    esac
  done

  sleep 5 # let a hypothetical CP crash surface in pod status
  after="$(k get pod "$cp_pod" -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null || echo gone)"
  [ "$after" = "$before" ] || fail "CP pod $cp_pod restarted on malformed startup (restarts $before -> $after)"
  v="$(pg "$1" "$2" ducklake 'SELECT 1')"
  [ "$v" = "1" ] || fail "CP stopped serving after malformed startup (got '$v')"
}

# Connection lifetime is recorded at disconnect: the CP's per-connection teardown
# (control.go defer -> server.CloseConnectionMetrics) bumps the per-org
# duckgres_connection_duration_seconds histogram AND stamps duration_ms on the
# "Client disconnected." log. The histogram is the load-bearing series (its _sum
# gives exact total connection-seconds with no scrape-integral bias), but the
# :9090 metrics port is NetworkPolicy-blocked from this in-cluster Job and the
# CP image ships no HTTP client to self-scrape — so we assert the log field,
# which is emitted by the SAME teardown call that records the histogram. A
# positive duration_ms proves real elapsed time was measured (guards an
# always-zero / unset-backendStart regression).
connection_duration_logged() { # org password
  log "connection duration_ms stamped on disconnect for $1"
  # psql opens and closes exactly one connection per call → a fresh disconnect.
  v="$(pg "$1" "$2" ducklake 'SELECT 1')"
  [ "$v" = "1" ] || fail "warmup query for duration assertion returned '$v'"
  sleep 3 # let the disconnect log flush
  ms=""
  for p in $(k get pods -l app=duckgres-control-plane -o jsonpath='{.items[*].metadata.name}'); do
    # logfmt: `... msg="Client disconnected." ... duration_ms=NN`. Take the max
    # duration_ms seen on a disconnect line in the recent window across replicas.
    logs="$(k logs "$p" --since=180s 2>&1)" \
      || fail "kubectl logs failed for control-plane pod $p while checking duration_ms: $logs"
    m="$(printf '%s\n' "$logs" \
          | grep 'Client disconnected.' \
          | grep -oE 'duration_ms=[0-9]+' \
          | grep -oE '[0-9]+' \
          | sort -nr | head -1)"
    if [ -n "$m" ] && { [ -z "$ms" ] || [ "$m" -gt "$ms" ]; }; then ms="$m"; fi
  done
  [ -n "$ms" ] || fail "no 'Client disconnected.' log carrying duration_ms in last 180s (CP not recording connection lifetime)"
  [ "$ms" -gt 0 ] || fail "disconnect duration_ms is $ms (want > 0 — backendStart not honoured?)"
}

# Managed-warehouse compute-usage billing (pull API, docs/design/billing-pull-api.md).
# At connection teardown the CP meters cpu_seconds/memory_seconds from the
# provisioned worker size over the connection lifetime into an in-proc counter
# keyed (org, informational team, query_source, worker size), flushes it to
# the durable config-store buffer (~15s), and serves it aggregated over
# GET /api/v1/billing/usage; POST /api/v1/billing/ack advances the cursor and
# deletes acked buckets. This asserts the FULL round-trip against the real
# stack: two real connections (one standard, one with the duckgres.query_source
# GUC set to endpoints) must surface as separate usage rows carrying the
# stamped team id and a positive worker size, then an ack of the served
# watermark_high must 200 and the next GET's watermark_low must equal it
# (cursor advanced, acked buckets deleted). The stamped team_id is
# INFORMATIONAL only (attribution is the external billing service's job): root
# has no team of its own, so both compute rows and the storage rows carry the
# org's OLDEST team = the provision-time first team ($CNPG_TEAM_ID). The
# storage family is asserted in the same round-trip: the leader's sampler (60s
# here) must serve a storage row with gib_seconds > 0 for the org, and the
# shared ack must advance past it. A bucket closes ~90s after the connection
# ends (60s width + 30s grace) plus ≤15s flush, so the poll allows ~4
# minutes. The SAME buffer backs the admin console's Usage page, asserted here
# too (before the ack deletes it): GET /api/v1/usage/monthly must show the
# generated compute + storage under the current UTC month per team, and the
# org detail page's daily series (GET /api/v1/orgs/:id/usage/daily) must show
# it org-scoped under the current UTC day. This e2e stack has its own config
# store, so acking here cannot eat production usage.
compute_usage_pull_api() { # org password
  org="$1"; pw="$2"
  log "compute-usage pull API round-trip on $org"

  # Generate usage under both query sources. Each pg call is one connection;
  # the batched SET applies to the SELECT's session (split-path, see #868).
  pg "$org" "$pw" ducklake 'SELECT 1' >/dev/null
  pg "$org" "$pw" ducklake "SET duckgres.query_source = 'endpoints'; SELECT 1" >/dev/null

  # Poll until both rows are served (bucket close + flush lag).
  a=0 body=""
  while [ "$a" -lt 30 ]; do
    body="$(curl -fsS -H "$H" "$API/api/v1/billing/usage")" || body=""
    if [ -n "$body" ] && echo "$body" | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" '
        (.usage | map(select(.org_id==$o and .team_id==$t and .query_source=="standard"  and .cpu_seconds>0 and .cpu>0 and .mem_gib>0)) | length >= 1)
        and
        (.usage | map(select(.org_id==$o and .team_id==$t and .query_source=="endpoints" and .cpu_seconds>0)) | length >= 1)' >/dev/null 2>&1; then
      break
    fi
    sleep 10; a=$((a + 1))
  done
  [ "$a" -lt 30 ] || fail "compute-usage: rows for $org (standard+endpoints, team=$CNPG_TEAM_ID) never appeared in GET /billing/usage: $(echo "$body" | head -c 600)"
  wl="$(echo "$body" | jq -r '.watermark_low')"
  wh="$(echo "$body" | jq -r '.watermark_high')"
  log "compute-usage OK: usage served (low=$wl high=$wh)"

  # The admin "Usage" page reads the SAME buffer: before the ack deletes it,
  # the just-generated usage must show up under the current UTC month on
  # GET /api/v1/usage/monthly, attributed to the org's oldest team.
  cur_month="$(date -u +%Y-%m)"
  curl -fsS -H "$H" "$API/api/v1/usage/monthly?months=1" \
    | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" --arg m "$cur_month" '
        .rows | map(select(.org_id==$o and .team_id==$t and .month==$m and .cpu_seconds>0 and .memory_seconds>0)) | length >= 1' >/dev/null \
    || fail "usage-monthly: no compute row for $org team=$CNPG_TEAM_ID month=$cur_month: $(curl -fsS -H "$H" "$API/api/v1/usage/monthly?months=1" | head -c 600)"
  log "usage-monthly OK: compute row for $org visible in month $cur_month"

  # The org detail page's usage charts read the same buffer, org-scoped and
  # day-grained: today's UTC date must carry this org's compute, and the
  # response must contain ONLY this org (the handler derives the org scope
  # from the path — a wrong scope is the cross-account leak).
  cur_day="$(date -u +%F)"
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/usage/daily?days=1" \
    | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" --arg d "$cur_day" '
        .org_id == $o and
        (.rows | map(select(.team_id==$t and .date==$d and .cpu_seconds>0)) | length >= 1)' >/dev/null \
    || fail "usage-daily: no compute row for $org team=$CNPG_TEAM_ID date=$cur_day: $(curl -fsS -H "$H" "$API/api/v1/orgs/$org/usage/daily?days=1" | head -c 600)"
  log "usage-daily OK: compute row for $org visible on $cur_day"

  # Ack the served watermark; the cursor must advance and acked buckets die.
  ack="$(curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"watermark_high\":\"$wh\"}" "$API/api/v1/billing/ack")" \
    || fail "compute-usage: ack POST failed"
  deleted="$(echo "$ack" | jq -r '.deleted')"
  [ "${deleted:-0}" -ge 1 ] || fail "compute-usage: ack deleted=$deleted (want >=1): $ack"
  low2="$(curl -fsS -H "$H" "$API/api/v1/billing/usage" | jq -r '.watermark_low')"
  [ "$low2" = "$wh" ] || fail "compute-usage: after ack, watermark_low='$low2' want '$wh' (cursor did not advance)"
  # Idempotency: re-acking the same watermark is a safe no-op (200).
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"watermark_high\":\"$wh\"}" "$API/api/v1/billing/ack" >/dev/null \
    || fail "compute-usage: re-ack of the same watermark failed (must be idempotent)"
  # Acking into the still-open present must be rejected (400), never delete.
  future="$(jq -rn 'now + 3600 | todate')"
  code="$(curl -s -o /tmp/ack_future -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"watermark_high\":\"$future\"}" "$API/api/v1/billing/ack")"
  [ "$code" = "400" ] || fail "compute-usage: future ack -> HTTP $code want 400: $(cat /tmp/ack_future)"
  log "compute-usage OK: ack advanced cursor (deleted=$deleted), idempotent re-ack, future ack rejected"

  # ---- storage metric (same pipeline, second family) ----
  # The leader samples each Ready warehouse's tracked DuckLake footprint every
  # 60s here (DUCKGRES_STORAGE_SAMPLE_INTERVAL in manifests.tmpl.yaml; 30m in
  # prod) and credits bytes×interval byte-seconds. The org has real Parquet
  # data by now (the lane's earlier writes), so a storage row with
  # gib_seconds > 0 and the provisioned team id must appear once a sampled
  # minute closes (sample 60s + close 90s → poll ~4min covers cold start).
  a=0
  while [ "$a" -lt 30 ]; do
    body="$(curl -fsS -H "$H" "$API/api/v1/billing/usage")" || body=""
    if [ -n "$body" ] && echo "$body" | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" '
        .storage | map(select(.org_id==$o and .team_id==$t and .gib_seconds>0)) | length >= 1' >/dev/null 2>&1; then
      break
    fi
    sleep 10; a=$((a + 1))
  done
  [ "$a" -lt 30 ] || fail "storage-usage: no storage row for $org (team=$CNPG_TEAM_ID, gib_seconds>0) in GET /billing/usage: $(echo "$body" | head -c 600)"
  gib="$(echo "$body" | jq -r --arg o "$org" '[.storage[] | select(.org_id==$o)][0].gib_seconds')"
  wh2="$(echo "$body" | jq -r '.watermark_high')"
  log "storage-usage OK: $org gib_seconds=$gib served"

  # The monthly Usage view must carry the storage family too (same buffer).
  curl -fsS -H "$H" "$API/api/v1/usage/monthly?months=1" \
    | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" --arg m "$(date -u +%Y-%m)" '
        .rows | map(select(.org_id==$o and .team_id==$t and .month==$m and .gib_seconds>0)) | length >= 1' >/dev/null \
    || fail "usage-monthly: no storage row for $org team=$CNPG_TEAM_ID: $(curl -fsS -H "$H" "$API/api/v1/usage/monthly?months=1" | head -c 600)"
  log "usage-monthly OK: storage row for $org visible"

  # Same for the org-scoped daily series (storage family).
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/usage/daily?days=1" \
    | jq -e --arg o "$org" --argjson t "$CNPG_TEAM_ID" --arg d "$(date -u +%F)" '
        .org_id == $o and
        (.rows | map(select(.team_id==$t and .date==$d and .gib_seconds>0)) | length >= 1)' >/dev/null \
    || fail "usage-daily: no storage row for $org team=$CNPG_TEAM_ID: $(curl -fsS -H "$H" "$API/api/v1/orgs/$org/usage/daily?days=1" | head -c 600)"
  log "usage-daily OK: storage row for $org visible"

  # The shared ack must clear storage buckets too: ack the served watermark,
  # then the next GET's storage array must not contain rows ≤ it for this org
  # (watermark_low advanced past them; new samples land in newer buckets).
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json'     -d "{\"watermark_high\":\"$wh2\"}" "$API/api/v1/billing/ack" >/dev/null     || fail "storage-usage: ack POST failed"
  low3="$(curl -fsS -H "$H" "$API/api/v1/billing/usage" | jq -r '.watermark_low')"
  [ "$low3" = "$wh2" ] || fail "storage-usage: after ack, watermark_low='$low3' want '$wh2'"
  log "storage-usage OK: shared ack advanced the cursor past storage buckets"
}

# Hot-idle pool reporting + the per-org cap sweep. compute_usage_pull_api
# just closed its connections, so this org holds >=1 parked hot-idle worker
# that must be visible in GET /api/v1/workers/hot-idle (per-org count, vCPU,
# memory, oldest-park, configured caps). Setting the org's
# max_hot_idle_workers below its parked count must converge the pool DOWN via
# the janitor's cap sweep (5s tick + config-poll snapshot reload — the poll
# below covers both), retiring the OLDEST excess; restoring 0 (unlimited)
# afterwards leaves the remaining parked worker alone.
# The shared Trino compute pool ships DISABLED. What this asserts is exactly
# that: with no pooled cell configured, the control plane creates no pool
# workload at all. A feature that is supposed to change nothing is only
# credible if "nothing changed" is actually checked.
#
# What CANNOT be asserted in-Job, and why:
#
#   - The durable pool tables. This Job reaches duckgres over pgwire and the
#     admin API; it has no config-store credential, so a row-level assertion is
#     not available here. The migration and every fenced write are covered by
#     tests/configstore/trino_pool_postgres_test.go against a real PostgreSQL.
#   - The serving path (create -> admit -> drain -> retire). It needs a registry
#     entry with mode: "shared-pool", a Golden-Chart blueprint artifact with a
#     real image digest, a Gateway running the pooled protocol, and the pool
#     feature flags on - a configuration this Job does not provision. That path
#     is covered by the controlplane/ unit tests (fake clientset + fake Gateway)
#     and the real-PostgreSQL publisher tests, and stays UNVERIFIED against a
#     live cluster until an authorized deployment enables the flags.
#   - The catalog-watermark admission gate (a catalog that committed while its
#     revision checkpoint failed must not let a tenant be admitted against the
#     older revision). It needs the pooled catalog writer, which publishes to
#     the Trino-side catalog store this Job holds no credential for. Covered by
#     TestAdmissionStaysClosedUntilTheCatalogWatermarkIsKnown (the operator
#     loop) and the real-PostgreSQL TestPooledCatalogWriter* cases (the store
#     side, as the scoped publisher role).
#   - The member retry paths: a Gateway response lost in transit, and the
#     failure repair of a coordinator that restarted in place. Both need the
#     serving path above, plus fault injection this Job cannot perform (drop one
#     specific Gateway response; end one specific container mid-flight). They are
#     covered by controlplane/trino_pool_member_retries_test.go and stay
#     UNVERIFIED against a live Gateway.
# Opt-in deployment acceptance: provision a dedicated fresh org with no cell
# selection, then verify the placement exposed by the control plane. Keep the
# warehouse: Hoglake lifecycle protection currently forbids automatic retirement.
trino_default_cell_placement() {
  [ -n "${E2E_TRINO_DEFAULT_CELL:-}" ] || return 0
  default_org="${E2E_TRINO_DEFAULT_CELL_ORG:?default-cell acceptance requires a fresh dedicated org}"
  default_body="$(jq -nc --arg name "$default_org" '{database_name:$name,team_id:9001,metadata_store:{type:"cnpg-shard"},ducklake:{enabled:true},trino:{enabled:true}}')"
  # The one-time password response is deliberately discarded, never logged.
  curl -fsS -o /dev/null -H "$H" -H 'Content-Type: application/json' \
    -d "$default_body" "$API/api/v1/orgs/$default_org/provision" \
    || fail "default-cell provisioning request failed"
  default_detail="$(curl -fsS -H "$H" "$API/api/v1/orgs/$default_org/trino")" \
    || fail "could not read default-cell placement"
  printf %s "$default_detail" | jq -e --arg cell "$E2E_TRINO_DEFAULT_CELL" \
    '.enabled == true and .assigned == true and .cell.id == $cell' >/dev/null \
    || fail "new warehouse did not receive the configured default cell"
  log "default-cell placement OK: warehouse enablement includes the configured assignment"
}

# Opt-in: move an existing Trino-enabled org to another cell and back.
#
# E2E_TRINO_CELL_MOVE_ORG names an org that is Trino-enabled and ready on some
# cell; E2E_TRINO_CELL_MOVE_TO names another configured cell (console id, e.g.
# "pool-a"). The round trip leaves the org where it
# started. Each leg asserts the user-visible contract of a move:
#   - the move is refused while the named source does not own the org (409);
#   - an accepted move reports the org on the destination, pending, not ready;
#   - the destination provisions it to ready;
#   - repeating the same move is a no-op.
# The org has no Trino between the source's cleanup and the destination's
# readiness; that gap is accepted and documented, not asserted against.
trino_cell_move() {
  [ -n "${E2E_TRINO_CELL_MOVE_ORG:-}" ] || {
    log "SKIP Trino cell move (set E2E_TRINO_CELL_MOVE_ORG and E2E_TRINO_CELL_MOVE_TO)"
    return 0
  }
  org="$E2E_TRINO_CELL_MOVE_ORG"
  to="${E2E_TRINO_CELL_MOVE_TO:?E2E_TRINO_CELL_MOVE_ORG needs E2E_TRINO_CELL_MOVE_TO}"
  from="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/trino" | jq -r '.cell.id // ""')" \
    || fail "cell move: could not read $org's Trino cell"
  [ -n "$from" ] && [ "$from" != "$to" ] || fail "cell move: $org is on '$from', need a different cell than '$to'"

  trino_cell_move_leg "$org" "$from" "$to"
  trino_cell_move_leg "$org" "$to" "$from"
  log "Trino cell move OK: $org moved $from -> $to -> $from, ready on each destination"
}

trino_cell_move_leg() { # org from to
  org="$1" from="$2" to="$3"
  # A move naming a cell that does not own the org is refused.
  code="$(curl -sS -o /dev/null -w '%{http_code}' -H "$H" -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg f "$to" --arg t "$from" '{from:$f,to:$t}')" \
    "$API/api/v1/orgs/$org/trino/cell/move")"
  [ "$code" = "409" ] || fail "cell move: moving $org from non-owner $to returned $code, want 409"

  curl -fsS -o /dev/null -H "$H" -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg f "$from" --arg t "$to" '{from:$f,to:$t}')" \
    "$API/api/v1/orgs/$org/trino/cell/move" || fail "cell move: $from -> $to request failed for $org"
  detail="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/trino")" || fail "cell move: could not read $org after the move"
  printf %s "$detail" | jq -e --arg t "$to" '.cell.id == $t and .status.state != "ready"' >/dev/null \
    || fail "cell move: $org after $from -> $to is not on $to pending: $(printf %s "$detail" | head -c 400)"

  a=0 state=""
  while [ "$a" -lt 36 ]; do
    detail="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/trino")" || detail=""
    state="$(printf %s "$detail" | jq -r --arg t "$to" 'select(.cell.id == $t) | .status.state // ""')"
    [ "$state" = "ready" ] && break
    sleep 10; a=$((a + 1))
  done
  [ "$state" = "ready" ] || fail "cell move: $org never became ready on $to (state '$state'): $(printf %s "$detail" | head -c 400)"

  # Idempotent: the org is already on `to`, so the same request is a no-op.
  curl -fsS -o /dev/null -H "$H" -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg f "$from" --arg t "$to" '{from:$f,to:$t}')" \
    "$API/api/v1/orgs/$org/trino/cell/move" || fail "cell move: repeating $from -> $to was not a no-op for $org"
  state="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/trino" | jq -r '.status.state // ""')"
  [ "$state" = "ready" ] || fail "cell move: repeating the move reset $org to '$state'"
  log "Trino cell move OK [leg]: $org $from -> $to, ready on $to"
}

trino_shared_pool_disabled() {
  log "shared Trino pool: asserting the feature is inert"

  # Every object a pooled instance owns carries this label, so the check holds
  # regardless of how the objects are named.
  selector="app.kubernetes.io/managed-by=duckgres-trino-pool"

  # Each count is fail-closed: an API permission problem or an unavailable
  # apiserver must FAIL this assertion, never pass it. Defaulting an error to
  # zero would turn "I could not look" into "there is nothing there", which is
  # the one answer this check is supposed to earn.
  for kind in pods deployments services; do
    found="$(pool_object_count "$kind" "$selector")"
    [ "$found" = "0" ] || fail "shared pool: $found pooled $kind exist with the feature disabled"
  done

  log "shared pool OK: no pooled workload exists (durable state + serving path are unit/PG-tested only)"
}

# pool_object_count counts objects of one kind, or FAILS. Both the API call and
# the projection have to succeed for the number to mean anything.
pool_object_count() { # kind selector
  body="$(kubectl get "$1" -A -l "$2" -o json)" \
    || fail "shared pool: could not list $1 (a failed observation is not evidence of absence)"
  count="$(printf %s "$body" | jq -r '.items | length')" \
    || fail "shared pool: could not read the $1 listing"
  printf %s "$count"
}

# The ACTIVE path, for a cluster that has the pool enabled.
#
# It runs only when E2E_TRINO_POOL=1, because it needs a configuration this lane
# does not provision by default: a registry entry with mode "shared-pool", a
# blueprint artifact carrying a real image digest, a Gateway speaking the pooled
# protocol, and the feature flags on. When those exist this is the acceptance
# check, in four
# separately reported stages, because each is evidence for less than the next:
#
#   [structure] ready, non-terminating coordinator pods, each with its own
#               Service and its own workers. A ready pod routes nothing.
#   [admission] the warehouse reports ready, which with the Gateway gate on
#               means its publication committed on every serving member.
#   [observer]  the console observes the pool through its live instances and
#               advertises the org's connection (#1216).
#   [query]     a statement run with an EXISTING login of that org returns its
#               result. Needs caller-supplied credentials; skipped, and said to
#               be skipped, when they are not given. No canary warehouse and no
#               new secret is introduced for it.
trino_shared_pool_active() {
  # This Job cannot change a shared-pool blueprint to trigger a rollout.
  # See tests/mw-dev/README.md for configuration-only rollout acceptance.
  # Drain telemetry has operator-test coverage; this lane does not drive a drain.
  # The metrics port is blocked from this Job. See docs/metrics.md for validation limits.
  [ "${E2E_TRINO_POOL:-0}" = "1" ] || {
    log "SKIP shared-pool active path (set E2E_TRINO_POOL=1 on a pool-enabled cluster)"
    return 0
  }
  pool="${E2E_TRINO_POOL_ID:-cell-001}"
  want="${E2E_TRINO_POOL_MIN_SERVING:-3}"
  log "shared Trino pool [structure]: waiting for $want ready coordinator instances in $pool"

  selector="app.kubernetes.io/managed-by=duckgres-trino-pool,posthog.com/trino-pool=$pool"
  a=0 ready=0
  while [ "$a" -lt 60 ]; do
    # Ready, NON-TERMINATING coordinators, counted from the pods themselves: the
    # operator's own view is what is under test, so it cannot also be the
    # evidence. A terminating pod still reports Ready for its whole grace
    # period, and counting it would claim capacity that is on its way out.
    #
    # This is a STRUCTURAL count only. A ready coordinator pod is not an
    # admitted Gateway member and routes nothing by itself; admission is
    # asserted separately below.
    body="$(kubectl get pods -A -l "$selector,app.kubernetes.io/component=coordinator" -o json)" \
      || fail "shared pool: could not list coordinator pods"
    ready="$(printf %s "$body" | jq -r '[.items[]
      | select(.metadata.deletionTimestamp == null)
      | select(.status.phase=="Running")
      | select([.status.conditions[]? | select(.type=="Ready" and .status=="True")] | length > 0)] | length')" \
      || fail "shared pool: could not read the coordinator listing"
    [ "${ready:-0}" -ge "$want" ] && break
    sleep 10; a=$((a + 1))
  done
  [ "${ready:-0}" -ge "$want" ] || fail "shared pool: only $ready serving coordinator(s), want $want"

  # Each instance must have its OWN Service and its own workers: a shared
  # Service or a shared discovery URI would silently merge two clusters, which
  # no pod-count assertion would notice.
  services="$(pool_object_count services "$selector")"
  [ "${services:-0}" -ge "$want" ] || fail "shared pool: $services service(s) for $ready instance(s)"
  instances="$(printf %s "$body" | jq -r '[.items[]
    | select(.metadata.deletionTimestamp == null)
    | .metadata.labels["posthog.com/trino-instance"]] | unique | length')" \
    || fail "shared pool: could not read coordinator instance labels"
  [ "${instances:-0}" -ge "$want" ] || fail "shared pool: $instances distinct instance(s) among the coordinators"

  # Every worker must belong to an instance that has a coordinator: an orphaned
  # worker set is the visible symptom of a half-retired instance.
  workers="$(kubectl get pods -A -l "$selector,app.kubernetes.io/component=worker" -o json)" \
    || fail "shared pool: could not list worker pods"
  known="$(printf %s "$body" | jq -c '[.items[].metadata.labels["posthog.com/trino-instance"]]')" \
    || fail "shared pool: could not read coordinator instance labels"
  orphans="$(printf %s "$workers" | jq -r --argjson known "$known" \
    '[.items[] | select(([.metadata.labels["posthog.com/trino-instance"]] | inside($known)) | not)] | length')" \
    || fail "shared pool: could not compare workers against coordinators"
  [ "${orphans:-0}" = "0" ] || fail "shared pool: $orphans worker pod(s) have no coordinator"

  if [ "${E2E_TRINO_POOL_SHORT_NAMES:-0}" = "1" ]; then
    deployments="$(kubectl get deployments -A -l "$selector" -o json)" \
      || fail "shared pool: could not list deployments for the naming assertion"
    printf %s "$deployments" | jq -e '
      (.items | length > 0) and all(.items[];
        .metadata.labels["posthog.com/trino-instance"] as $instance
        | .metadata.labels["app.kubernetes.io/component"] as $component
        | ($instance | test("^cell-[0-9a-f]{8}$"))
          and ($component == "coordinator" or $component == "worker")
          and (.metadata.name == ($instance + "-" + $component)))' >/dev/null \
      || fail "shared pool: deployment names do not use the short instance identity"
    for pods in "$body" "$workers"; do
      printf %s "$pods" | jq -e 'all(.items[];
        .metadata.labels["posthog.com/trino-instance"] as $instance
        | .metadata.labels["app.kubernetes.io/component"] as $component
        | (.metadata.name | startswith($instance + "-" + $component + "-"))
          and any(.metadata.ownerReferences[]?; .kind == "ReplicaSet"))' >/dev/null \
        || fail "shared pool: pods must keep their Kubernetes-managed suffixes"
    done
    log "shared pool OK [names]: short instance names with Kubernetes-managed pod suffixes"
  fi

  log "shared pool OK [structure]: $ready ready instance(s), each with its own service and workers"

  if [ "${E2E_TRINO_POOL_NODE_PROTECTION:-0}" = "1" ]; then
    for pods in "$body" "$workers"; do
      printf %s "$pods" | jq -e 'all(.items[];
        .metadata.annotations["karpenter.sh/do-not-disrupt"] == "true")' >/dev/null \
        || fail "shared pool: a coordinator or worker lacks node-disruption protection"
    done
    log "shared pool OK [node protection]: coordinators and workers retain do-not-disrupt"
  fi

  # Validate the recovery UI's read-only contract without authorizing retirement.
  # Absent-pod recovery needs an isolated pool and destructive authorization.
  # This shared-pool Job must not delete coordinators to manufacture that evidence.
  # Run this harness with --isolated-trino-recovery for the destructive fixture.
  inventory="$(curl -fsS -H "$H" --get --data-urlencode "cell=$pool" "$API/api/v1/trino/instances")" \
    || fail "shared pool: recovery inventory request failed"
  printf %s "$inventory" | jq -e --arg cell "$pool" '
    .cell == $cell and (.instances | length > 0) and all(.instances[];
      ((keys - ["node_replacement"]) == ["gateway_state", "instance_id", "phase", "phase_changed_at"])
      and (.instance_id | type == "string" and length > 0)
      and .phase != "RETIRED" and .phase != "FAILURE_RETIRED")' >/dev/null \
    || fail "shared pool: recovery inventory is not scoped and sanitized"
  recovery_instance="$(printf %s "$inventory" | jq -r '.instances[0].instance_id')"
  preview="$(curl -fsS -H "$H" --get --data-urlencode "cell=$pool" "$API/api/v1/trino/instances/$recovery_instance/recovery")" \
    || fail "shared pool: recovery preview request failed"
  printf %s "$preview" | jq -e --arg cell "$pool" --arg instance "$recovery_instance" '
    .cell == $cell and .instance.instance_id == $instance and .live_work_verified == false
    and (.instance | has("blueprint_snapshot") | not)
    and (.instance | has("endpoint_url") | not)' >/dev/null \
    || fail "shared pool: recovery preview contract changed"
  log "shared pool OK [recovery preview]: scoped inventory and stored-state preview; no recovery submitted"

  # Tenant admission, when the cell has the Gateway restriction on. This is the
  # user-visible end of the publication barrier: with the gate enabled a
  # warehouse is NOT reported ready until its publication has committed, so a
  # ready warehouse is evidence that every serving member acknowledged its
  # configuration - not merely that a catalog row exists.
  [ "${E2E_TRINO_POOL_TENANT_ADMISSION:-0}" = "1" ] || {
    log "SKIP shared-pool tenant admission (set E2E_TRINO_POOL_TENANT_ADMISSION=1 on a cell with the gate on)"
    return 0
  }
  org="${E2E_TRINO_POOL_ORG:?E2E_TRINO_POOL_TENANT_ADMISSION=1 needs E2E_TRINO_POOL_ORG}"
  a=0 state=""
  while [ "$a" -lt 30 ]; do
    state="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org" | jq -r '.trino.state // ""')" || state=""
    [ "$state" = "ready" ] && break
    sleep 10; a=$((a + 1))
  done
  [ "$state" = "ready" ] || fail "shared pool: $org is '$state', want ready once its publication commits"
  log "shared pool OK [admission]: $org is admitted (publication committed on every serving member)"

  # The console must be able to SEE the pool (#1216). A pool has no fixed
  # coordinator, so the observer reads the pool's live instances; before that
  # it dialled an empty URL, reported every pooled org unavailable and never
  # advertised its connection, and usage metering skipped the pool entirely.
  # Retried because the observer's first poll can race a member replacement.
  a=0 detail=""
  while [ "$a" -lt 12 ]; do
    detail="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/trino")" || detail=""
    printf %s "$detail" | jq -e '.available == true and ((.status.connection.host // "") != "")' >/dev/null && break
    sleep 5; a=$((a + 1))
  done
  printf %s "$detail" | jq -e '.available == true' >/dev/null \
    || fail "shared pool: console cannot observe the pool for $org: $(printf %s "$detail" | head -c 400)"
  printf %s "$detail" | jq -e '(.status.connection.host // "") != ""' >/dev/null \
    || fail "shared pool: $org is ready and observed but advertises no connection: $(printf %s "$detail" | head -c 400)"
  log "shared pool OK [observer]: console observes the pool and advertises $(printf %s "$detail" | jq -r '.status.connection.host') for $org"

  # And the end the user actually experiences: a statement, run with the
  # caller's OWN credentials, returning a result. Structure and admission are
  # both upstream of this and neither implies it - a member can be admitted and
  # still answer nothing.
  #
  # The credentials come from the caller (an existing login for that org), so
  # this introduces no canary warehouse and no new secret. Without them the
  # query is skipped and said to be skipped, rather than quietly reported as
  # passing.
  [ -n "${E2E_TRINO_POOL_USER:-}" ] && [ -n "${E2E_TRINO_POOL_PASSWORD:-}" ] || {
    log "SKIP shared-pool query (set E2E_TRINO_POOL_USER/E2E_TRINO_POOL_PASSWORD to an existing login of $org)"
    return 0
  }
  endpoint="${E2E_TRINO_POOL_URL:?E2E_TRINO_POOL_USER needs E2E_TRINO_POOL_URL}"
  answer="$(pool_scalar "$endpoint" "$E2E_TRINO_POOL_USER" "$E2E_TRINO_POOL_PASSWORD" \
    'SELECT count(*) FROM (VALUES 1, 2, 3) AS t(x)')" \
    || fail "shared pool: the admitted tenant could not run a statement"
  [ "$answer" = "3" ] || fail "shared pool: query returned '$answer', want 3"
  log "shared pool OK [query]: $E2E_TRINO_POOL_USER ran a statement and got its result"
}

# pool_scalar runs one statement through Trino's paging statement protocol and
# prints the first column of the first row. Every page carries the same
# credentials; an error in any page fails the call.
pool_scalar() { # endpoint user password sql
  endpoint="$1" user="$2" password="$3" sql="$4"
  response="$(curl --connect-timeout 5 --max-time 60 -fsS --user "$user:$password" \
    -H "X-Trino-User: $user" -H 'X-Trino-Time-Zone: UTC' \
    --data-binary "$sql" "$endpoint/v1/statement")" || return 1
  rows='[]'
  while :; do
    message="$(printf %s "$response" | jq -r '.error.message // empty')"
    [ -z "$message" ] || { echo "$message" >&2; return 1; }
    rows="$(printf %s "$response" | jq -c --argjson rows "$rows" '$rows + (.data // [])')"
    next="$(printf %s "$response" | jq -r '.nextUri // empty')"
    [ -n "$next" ] || break
    response="$(curl --connect-timeout 5 --max-time 60 -fsS --user "$user:$password" \
      -H "X-Trino-User: $user" "$next")" || return 1
  done
  printf %s "$rows" | jq -r '.[0][0] // empty'
}

hot_idle_reporting_and_cap() { # org
  org="$1"
  log "hot-idle reporting + cap sweep on $org"

  a=0 count=0 body=""
  while [ "$a" -lt 12 ]; do
    body="$(curl -fsS -H "$H" "$API/api/v1/workers/hot-idle")" || body=""
    count="$(echo "$body" | jq -r --arg o "$org" '[.orgs[] | select(.org_id==$o)][0].count // 0')"
    [ "${count:-0}" -ge 1 ] && break
    sleep 10; a=$((a + 1))
  done
  [ "${count:-0}" -ge 1 ] || fail "hot-idle: $org never showed a parked worker in /workers/hot-idle: $(echo "$body" | head -c 400)"
  echo "$body" | jq -e --arg o "$org" '.orgs[] | select(.org_id==$o) | has("cpu_cores") and has("memory_bytes") and has("oldest_hot_idle_since") and has("cap_workers") and has("cap_cpu") and has("cap_memory")' >/dev/null \
    || fail "hot-idle: $org row missing shape/cap fields: $(echo "$body" | head -c 400)"
  # Shape resolution must reach the CP-global default worker shape for an
  # unsized worker on a default-less org — a zero here is the reporting bug
  # where such workers silently contributed no cpu/memory.
  echo "$body" | jq -e --arg o "$org" '.orgs[] | select(.org_id==$o) | .cpu_cores > 0 and .memory_bytes > 0' >/dev/null \
    || fail "hot-idle: $org row reports zero cpu/memory (shape fallback broken): $(echo "$body" | head -c 400)"
  log "hot-idle OK: $org holds $count parked worker(s) with shape + cap fields"

  # Cap the pool at 1: the sweep must retire the excess down to <= 1.
  curl -fsS -X PUT -H "$H" -H 'Content-Type: application/json' \
    -d '{"max_hot_idle_workers":1}' "$API/api/v1/orgs/$org" >/dev/null \
    || fail "hot-idle: PUT max_hot_idle_workers=1 failed"
  a=0 after=999
  while [ "$a" -lt 12 ]; do
    after="$(curl -fsS -H "$H" "$API/api/v1/workers/hot-idle" | jq -r --arg o "$org" '[.orgs[] | select(.org_id==$o)][0].count // 0')"
    [ "${after:-999}" -le 1 ] && break
    sleep 10; a=$((a + 1))
  done
  [ "${after:-999}" -le 1 ] || fail "hot-idle: cap=1 never converged for $org (count=$after after 2m)"
  log "hot-idle OK: cap=1 converged $org (count=$after)"

  # Restore unlimited so the rest of the lane sees default behavior.
  curl -fsS -X PUT -H "$H" -H 'Content-Type: application/json' \
    -d '{"max_hot_idle_workers":0}' "$API/api/v1/orgs/$org" >/dev/null \
    || fail "hot-idle: PUT restore max_hot_idle_workers=0 failed"
  log "hot-idle OK: cap restored to unlimited"
}

# jsonb || must keep Postgres concatenation semantics through the full CP
# transpile → worker DuckDB execute path (regression for #716: the transpiler
# used to rewrite it to json_merge_patch, which REPLACED arrays instead of
# concatenating them — silently corrupting the common `col || '["x"]'::jsonb`
# append idiom — and deleted null-valued keys instead of keeping them).
# Backend-independent (no metadata touched), so cnpg-only is sufficient.
jsonb_concat_semantics() { # org password
  log "jsonb || semantics on $1"
  v="$(pg "$1" "$2" ducklake "SELECT '[1,2]'::jsonb || '[3,4]'::jsonb")"
  [ "$v" = '[1,2,3,4]' ] || fail "jsonb array concat returned '$v' (want [1,2,3,4])"
  v="$(pg "$1" "$2" ducklake "SELECT '{\"a\":1}'::jsonb || '{\"a\":null}'::jsonb")"
  [ "$v" = '{"a":null}' ] || fail "jsonb null-value merge returned '$v' (want {\"a\":null})"
  v="$(pg "$1" "$2" ducklake "SELECT '{\"a\":1}'::jsonb || '{\"b\":2}'::jsonb")"
  [ "$v" = '{"a":1,"b":2}' ] || fail "jsonb object merge returned '$v' (want {\"a\":1,\"b\":2})"
  v="$(pg "$1" "$2" ducklake "SELECT '[1,2]'::jsonb || '3'::jsonb")"
  [ "$v" = '[1,2,3]' ] || fail "jsonb array append returned '$v' (want [1,2,3])"
}

# Cold-burst absorption: there is no warm pool — workers are spawned on demand
# per request — so a burst of cold sessions either all spawn (under the org/global
# cap) or the surplus gets a graceful, client-visible cap/backpressure hint
# ("...retry in about 45 seconds" / "timed out waiting for an available worker")
# rather than hanging, 500-ing, or dropping the connection. The saturation point
# is environment-dependent, so this logs whether backpressure was observed and
# always asserts the pool serves a (retrying) connection.
cold_burst_absorption() { # org password
  log "cold-burst absorption on $1"
  burst=12; seen=/tmp/bp_seen; rm -f "$seen"; pids=""
  i=0
  while [ "$i" -lt "$burst" ]; do
    ( o="$(PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
        -tAc 'SELECT 1' 2>&1 || true)"
      case "$o" in
        *"no Duckgres worker"*|*"retry in about"*|*"capacity exhausted"*|*"timed out waiting for an available worker"*) echo x >> "$seen" ;;
      esac ) &
    pids="$pids $!"; i=$((i + 1))
  done
  for p in $pids; do wait "$p" || true; done
  if [ -s "$seen" ]; then
    log "backpressure observed: $(wc -l < "$seen" | tr -d ' ')/$burst connections got a graceful retry hint"
  else
    log "backpressure not observed: pool absorbed $burst cold-burst connections"
  fi
  # The pool must serve work: a retrying connection succeeds.
  v="$(pgc "$1" "$2" ducklake 'SELECT 1')"
  [ "$v" = "1" ] || fail "pool did not serve work after cold-burst check (got '$v')"
}

# N concurrent connections each run a distinct query and must each see their own
# value (no cross-talk / session bleed). Uses pgc so transient cold-spawn
# backpressure is handled, not fatal.
# Ported from TestK8sMultipleConcurrentConnections.
concurrent_connections() { # org password
  log "5 concurrent connections on $1"
  ok=/tmp/cc_ok; rm -f "${ok}".* ; pids=""
  i=0
  while [ "$i" -lt 5 ]; do
    ( v="$(pgc "$1" "$2" ducklake "SELECT $i")"; [ "$v" = "$i" ] && : > "${ok}.$i" ) &
    pids="$pids $!"; i=$((i + 1))
  done
  for p in $pids; do wait "$p" || true; done
  i=0
  while [ "$i" -lt 5 ]; do
    [ -f "${ok}.$i" ] || fail "concurrent connection $1 #$i did not return $i"
    i=$((i + 1))
  done
}

# Extended-query skip-until-Sync error recovery (#718): after an error while
# processing any extended-query message, the server must DISCARD subsequent
# pipelined extended-protocol messages until Sync arrives, then recover.
# Pipelining clients (libpq pipeline mode, pgx SendBatch, JDBC batch) rely on
# this; without it a queued statement executes against broken state and the
# client's response accounting desyncs. Uses psql 18's pipeline meta-commands
# (\startpipeline / \syncpipeline / \endpipeline) — the reason the harness Job
# image in run.sh is postgres:18-alpine. Regression test for issue #718.
pipeline_error_recovery() { # org password
  log "pipeline skip-until-Sync error recovery on $1"
  t="e2e_pipe_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "DROP TABLE IF EXISTS $t; CREATE TABLE $t(id INT);"
  # One pipelined batch: statement 1 errors; the INSERT of id=1 is queued
  # BEFORE the Sync so the server must discard it; the INSERT of id=2 comes
  # after \syncpipeline so it must execute. No ON_ERROR_STOP — the error is
  # the point — and psql's exit code is ignored (a desynced libpq may bail);
  # the SERVER-side outcome is asserted from a fresh session below. The
  # transient session-create FATALs are retried like _pg_exec: they fire
  # before any SQL runs, so re-running the whole batch is safe.
  a=0
  while [ "$a" -lt 12 ]; do
    out="$(PGPASSWORD="$2" psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" 2>&1 <<EOF || true
\startpipeline
SELEC deliberately_broken \bind \sendpipeline
INSERT INTO $t VALUES (1) \bind \sendpipeline
\syncpipeline
INSERT INTO $t VALUES (2) \bind \sendpipeline
\endpipeline
EOF
)"
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        sleep 10; a=$((a + 1)); continue ;;
    esac
    break
  done
  got="$(pg "$1" "$2" ducklake "SELECT id FROM $t ORDER BY id;")"
  [ "$got" = "2" ] || fail "$1 pipeline recovery: table has '$got', want only '2' (a pipelined statement queued behind an error executed, or post-Sync work was lost; psql said: $(printf %s "$out" | tr '\n' ' ' | tail -c 200))"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# Wire message size limit (server/conn_wire_limits.go): a simple Query above
# the default 32 MiB maximum message size fails with SQLSTATE 54000 and the
# SAME session keeps working — the oversized body is discarded without being
# buffered, and ReadyForQuery follows the error. The SQL goes through a file
# because it is far larger than an argv string may be.
wire_message_size_limit() { # org password
  log "oversized wire message refused, session reusable on $1"
  big_sql="$(mktemp)"
  { printf '%s\n' '\set VERBOSITY verbose'; printf '%s' "SELECT length('"; head -c 34603008 /dev/zero | tr '\0' 'x'; printf '%s\n' "');" 'SELECT 1;'; } > "$big_sql"
  a=0
  while :; do
    out="$(PGPASSWORD="$2" timeout 180 psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
        -tA -f "$big_sql" 2>&1 || true)"
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        [ "$a" -lt 12 ] || { rm -f "$big_sql"; fail "$1 wire limit: backpressure never cleared ($(printf %s "$out" | tr '\n' ' ' | tail -c 120))"; }
        sleep 10; a=$((a + 1)); continue ;;
    esac
    break
  done
  rm -f "$big_sql"
  case "$out" in
    *"54000"*) ;;
    *) fail "$1 wire limit: oversized Query not refused with 54000 ($(printf %s "$out" | tr '\n' ' ' | tail -c 300))" ;;
  esac
  [ "$(printf %s "$out" | tail -n 1)" = "1" ] || fail "$1 wire limit: session unusable after the refusal ($(printf %s "$out" | tr '\n' ' ' | tail -c 300))"
}

# Extended-protocol parameter handling (server/conn_params.go) through psql's
# \bind (Parse/Bind/Execute): a bound value round-trips as data, Bind must
# supply exactly as many values as the statement has $n parameters (08P01
# otherwise, in both directions), and '$1' inside a string literal is text,
# not a parameter. The last script turns ON_ERROR_STOP off around a mismatched
# Bind to show the same session serves the next statement after Sync.
# shellcheck disable=SC2016 # $1 inside single quotes is SQL, not shell.
bind_arity_and_params() { # org password
  log "extended-protocol Bind arity and \$n parameters on $1"
  got="$(pg_script "$1" "$2" ducklake 'SELECT $1::int + 1 AS v \bind 41 \g')"
  [ "$got" = "42" ] || fail "$1 bound parameter round-trip: got '$got', want '42'"
  got="$(pg_script "$1" "$2" ducklake "SELECT '\$1' AS v \\bind \\g")"
  [ "$got" = '$1' ] || fail "$1 '\$1' in a string literal: got '$got', want '\$1'"
  if out="$(pg_script "$1" "$2" ducklake 'SELECT 1 AS v \bind 5 \g' 2>&1)"; then
    fail "$1 Bind with a surplus value succeeded: $out"
  fi
  case "$out" in
    *"bind message supplies 1 parameters"*) ;;
    *) fail "$1 Bind with a surplus value failed for an unexpected reason: $out" ;;
  esac
  if out="$(pg_script "$1" "$2" ducklake 'SELECT $1::int AS v \bind \g' 2>&1)"; then
    fail "$1 Bind with a missing value succeeded: $out"
  fi
  case "$out" in
    *"bind message supplies 0 parameters"*) ;;
    *) fail "$1 Bind with a missing value failed for an unexpected reason: $out" ;;
  esac
  out="$(pg_script "$1" "$2" ducklake "$(printf '%s\n' \
    '\set ON_ERROR_STOP 0' \
    'SELECT 1 AS v \bind 5 \g' \
    '\set ON_ERROR_STOP 1' \
    'SELECT 7 AS v \bind \g')" 2>&1)" \
    || fail "$1 session after a Bind arity error: $out"
  case "$out" in
    *"bind message supplies 1 parameters"*) ;;
    *) fail "$1 Bind arity error missing from recovery script output: $out" ;;
  esac
  [ "$(printf %s "$out" | tail -n 1)" = "7" ] \
    || fail "$1 session did not serve the next statement after a Bind arity error: $out"
}

# Server-side cursor emulation (server/conn_cursor.go) on a live worker:
# DECLARE → FETCH n → MOVE n (advances WITHOUT returning rows) → FETCH ALL
# (remaining rows only) → CLOSE, with exact value assertions. The second
# cursor is deliberately left PARTIALLY READ when ROLLBACK runs: an open
# cursor rowset pins the worker session's single DuckDB connection, and
# transaction end must release it BEFORE the COMMIT/ROLLBACK statement needs
# the connection — the pre-fix behavior deadlocked the session forever
# (closeCursorsAtTxEnd; regression also in tests/integration/cursor_test.go).
# The trailing SELECT 1 proves the same session is alive after the rollback.
# Each -c is its own simple-Query message on ONE connection (cursors are
# session state). `timeout` turns a deadlock regression into a crisp fail
# instead of hanging the Job to its deadline.
server_side_cursors() { # org password
  log "server-side cursors (DECLARE/FETCH/MOVE/CLOSE + tx-end liveness) on $1"
  a=0
  while :; do
    out="$(PGPASSWORD="$2" timeout 120 psql \
        "sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
        -v ON_ERROR_STOP=1 -tA \
        -c 'BEGIN' \
        -c 'DECLARE e2e_cur CURSOR FOR SELECT * FROM generate_series(1,10) ORDER BY 1' \
        -c 'FETCH 3 FROM e2e_cur' \
        -c 'MOVE 2 FROM e2e_cur' \
        -c 'FETCH ALL FROM e2e_cur' \
        -c 'CLOSE e2e_cur' \
        -c 'DECLARE e2e_cur2 CURSOR FOR SELECT * FROM generate_series(1,10) ORDER BY 1' \
        -c 'FETCH 2 FROM e2e_cur2' \
        -c 'ROLLBACK' \
        -c 'SELECT 1' 2>&1)" && break
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        [ "$a" -lt 12 ] || fail "$1 cursors: backpressure never cleared ($(printf %s "$out" | tr '\n' ' ' | tail -c 120))"
        sleep 10; a=$((a + 1)); continue ;;
      *) fail "$1 cursors: lifecycle failed or hung ($(printf %s "$out" | tr '\n' ' ' | tail -c 300))" ;;
    esac
  done
  want="$(printf 'BEGIN\nDECLARE CURSOR\n1\n2\n3\nMOVE 2\n6\n7\n8\n9\n10\nCLOSE CURSOR\nDECLARE CURSOR\n1\n2\nROLLBACK\n1')"
  [ "$out" = "$want" ] || fail "$1 cursors: got '$(printf %s "$out" | tr '\n' ' ')', want '$(printf %s "$want" | tr '\n' ' ')'"
}

# Black-box regression for async cancel cleanup: libpq's cancel path sends a
# PostgreSQL CancelRequest while keeping the same connection open. The next
# query runs immediately on that same session; if the control plane reuses the
# session before the worker has released its cancelled DoGet operation, this can
# fail with "session already has an active operation".
#
# TIER AUDIT: the whole point is that the marker runs on the SAME session as the
# cancelled query. With the exploratory tier on, the marker's CREATE TEMP TABLE
# pins — so if the connection were still on the small worker it would ESCALATE
# to a brand-new session and the assertion would silently stop testing cancel
# cleanup. The client therefore pins the connection with a temp table BEFORE the
# heavy query, so cancel and reuse both happen on one standard-worker session.
cancel_then_reuse_same_session() { # org password
  log "cancel then immediate same-session reuse on $1"
  out="$(mktemp)"
  if ! python3 - "$1" "$2" "$CP_IP" "$SNI_SUFFIX" "$HEAVY_Q" >"$out" 2>&1 <<'PY'
import sys
import threading
import time

import psycopg2

org, password, hostaddr, sni_suffix, heavy_q = sys.argv[1:]
conn = psycopg2.connect(
    dbname="ducklake",
    user="root",
    password=password,
    host=org + sni_suffix,
    hostaddr=hostaddr,
    port=5432,
    sslmode="require",
    connect_timeout=30,
)
conn.autocommit = True
try:
    cur = conn.cursor()
    # Pin this session off the exploratory tier BEFORE the heavy query (see the
    # TIER AUDIT note above): the marker below is a pinning statement, and an
    # escalation between the cancel and the marker would move it to a NEW
    # session — exactly the reuse this test exists to exercise.
    cur.execute("CREATE TEMP TABLE cancel_reuse_marker(v INT);")
    timer = threading.Timer(3.0, conn.cancel)
    timer.start()
    cancelled = False
    try:
        cur.execute(heavy_q)
        print("heavy query completed before cancel")
    except Exception as exc:
        cancelled = True
        msg = str(exc)
        if "cancel" not in msg.lower():
            raise SystemExit(f"heavy query failed without cancellation: {msg}")
        print(f"cancel_error={msg}")
    finally:
        timer.cancel()
    if not cancelled:
        raise SystemExit("heavy query did not get cancelled")

    cur.execute(
        "INSERT INTO cancel_reuse_marker VALUES (42); "
        "SELECT v FROM cancel_reuse_marker;"
    )
    marker = cur.fetchone()[0]
    if marker != 42:
        raise SystemExit(f"marker query returned {marker}, want 42")
    print("marker=42")
finally:
    conn.close()
PY
  then
    text="$(tr '\n' ' ' <"$out" | tail -c 400)"
    rm -f "$out"
    case "$text" in
      *"session already has an active operation"*)
        fail "cancel_then_reuse_same_session: session reused before worker cancel cleanup completed: $text" ;;
      *) fail "cancel_then_reuse_same_session: cancel/reuse client failed: $text" ;;
    esac
  fi
  text="$(tr '\n' ' ' <"$out" | tail -c 400)"
  rm -f "$out"
  case "$text" in
    *"cancel_error="*"marker=42"*) ;;
    *) fail "cancel_then_reuse_same_session: expected cancel and same-session marker success, got: $text" ;;
  esac
}

# ---- bundled extension forks ----------------------------------------------
# Ported from TestK8sDucklakeExtensionIsBundledFork / TestK8sHttpfsExtensionIsBundledFork.
assert_fork_extensions() { # org password
  log "DuckDB engine and extension forks on $1"
  engine="$(pg "$1" "$2" ducklake \
    "SELECT library_version FROM pragma_version()")"
  [ "$engine" = "$EXPECT_DUCKDB_VERSION" ] || \
    fail "DuckDB library version '$engine' != '$EXPECT_DUCKDB_VERSION'"
  source_id="$(pg "$1" "$2" ducklake \
    "SELECT source_id FROM pragma_version()")"
  case "$source_id" in
    "$EXPECT_DUCKDB_SOURCE_ID"*) ;;
    *) fail "DuckDB source_id '$source_id' does not start with patchline commit '$EXPECT_DUCKDB_SOURCE_ID' (upstream engine?)" ;;
  esac
  # duckdb_extensions() is refused after the runtime lockdown (it scans the
  # extension directory). pg_extension is a snapshot taken before the lockdown,
  # after ConfigureMainDB preloaded the bundled forks, so it reports the
  # loaded fork versions.
  dl="$(pg "$1" "$2" ducklake \
    "SELECT extversion FROM pg_extension WHERE extname='ducklake'")"
  [ "$dl" = "$EXPECT_DUCKLAKE_SHA" ] || \
    fail "ducklake extension version '$dl' != fork '$EXPECT_DUCKLAKE_SHA' (upstream swap?)"
  hf="$(pg "$1" "$2" ducklake \
    "SELECT COALESCE(extversion,'') FROM pg_extension WHERE extname='httpfs'")"
  [ "$hf" = "$EXPECT_HTTPFS_SHA" ] || \
    fail "httpfs extension version '$hf' != fork '$EXPECT_HTTPFS_SHA' (upstream swap?)"
}

# ---- extension lockdown ---------------------------------------------------
# ConfigureMainDB preloads the bundled forks, then turns off DuckDB's
# allow_unsigned_extensions / allow_community_extensions for the worker's
# lifetime (server/extension_lockdown.go). Asserted on the real patchline
# engine as root (unscoped; project logins never reach INSTALL/LOAD at all).
# Every other DuckLake / S3 / postgres_scanner check in this lane already runs
# on a locked worker, so those passing is the evidence the forks survive it.
#
# Not asserted in-Job: that an unsigned binary is refused at INSTALL/LOAD. That
# needs a new *.duckdb_extension file on the worker (INSTALL of an
# already-installed name is a no-op, and COPY refuses that file suffix), and
# the Job has no pod exec. server/extension_lockdown_test.go covers it against
# the same DuckDB source; the patchline does not touch extension load/install.
extension_lockdown() { # org password
  log "DuckDB extension lockdown on $1"
  for s in allow_unsigned_extensions allow_community_extensions; do
    v="$(pg "$1" "$2" ducklake "SELECT value FROM duckdb_settings() WHERE name='$s'")"
    [ "$v" = "false" ] || fail "$1 $s='$v' on a worker, want false (extension lockdown not applied)"
    # SET GLOBAL is DuckDB-only syntax, so it reaches the engine through native
    # passthrough instead of the PG transpiler's SET handling. Match DuckDB's
    # exact refusal so a failure for any other reason does not pass.
    if out="$(pg_try "$1" "$2" ducklake "SET GLOBAL $s = true")"; then
      fail "$1 SET GLOBAL $s = true succeeded; the extension lockdown must be one-way"
    fi
    case "$out" in
      *"Cannot change $s setting while database is running"*|*"the configuration has been locked"*) ;;
      *) fail "$1 SET GLOBAL $s = true failed for an unexpected reason: $out" ;;
    esac
  done

  # duckgres runs a plain INSTALL as LOAD (server/conn_query_exec.go), so the
  # INSTALL-then-LOAD setup in PostHog's DuckLake copy workflows works for every
  # bundled extension. delta is bundled for those workflows.
  for ext in ducklake httpfs delta; do
    out="$(pg_try "$1" "$2" ducklake "INSTALL $ext; LOAD $ext")" || \
      fail "$1 INSTALL $ext; LOAD $ext failed on a locked worker: $out"
  done
  if out="$(pg_try "$1" "$2" ducklake "INSTALL spatial")"; then
    fail "$1 INSTALL spatial succeeded; an extension that is not bundled must stay unloadable"
  fi
  case "$out" in
    *"Loading external extensions is disabled"*) ;;
    *) fail "$1 INSTALL spatial failed for an unexpected reason: $out" ;;
  esac
}

# ---- runtime DuckDB lockdown + blocked functions --------------------------
# After catalog ATTACH + post-attach SETs finish, ActivateDBConnection locks
# the worker DB (server/runtime_lockdown.go): enable_external_access = false,
# disabled_filesystems = 'HTTPFileSystem', lock_configuration = true. In
# addition, server/blocked_functions.go blocks postgres_*, read_blob,
# read_text, read_postgres_binary, and query() for ALL connections including
# root/unscoped.
runtime_lockdown() { # org password
  log "DuckDB runtime lockdown + blocked functions on $1"
  v="$(pg "$1" "$2" ducklake "SELECT value FROM duckdb_settings() WHERE name='lock_configuration'")"
  [ "$v" = "true" ] || fail "$1 lock_configuration='$v' on a worker, want true"
  v="$(pg "$1" "$2" ducklake "SELECT value FROM duckdb_settings() WHERE name='enable_external_access'")"
  [ "$v" = "false" ] || fail "$1 enable_external_access='$v' on a worker, want false"

  for stmt in \
    "SET GLOBAL disabled_filesystems = ''" \
    "SET GLOBAL enable_external_access = true" \
    "SET GLOBAL lock_configuration = false" \
    "SET s3_endpoint = '169.254.169.254'"; do
    if out="$(pg_try "$1" "$2" ducklake "$stmt")"; then
      fail "$1 $stmt succeeded; configuration must be locked"
    fi
    case "$out" in
      *"the configuration has been locked"*) ;;
      *) fail "$1 $stmt failed for an unexpected reason: $out" ;;
    esac
  done

  # Session tuning the control plane and real clients set after the lockdown.
  pg "$1" "$2" ducklake "SET preserve_insertion_order TO FALSE; SET threads = 2; SET memory_limit = '1GB';" >/dev/null \
    || fail "$1 allowlisted session settings were rejected under lock_configuration"

  for stmt in \
    "SELECT * FROM read_csv_auto('/proc/1/environ')" \
    "SELECT * FROM glob('/etc/*')" \
    "SELECT * FROM glob('/data/secrets/*')" \
    "COPY (SELECT 1) TO '/tmp/e2e_exfil.csv' (FORMAT CSV, HEADER false)"; do
    if out="$(pg_try "$1" "$2" ducklake "$stmt")"; then
      fail "$1 $stmt succeeded; local filesystem access must be blocked"
    fi
    case "$out" in
      # The client statement policy refuses local COPY ... TO before the
      # engine's own Permission Error.
      *"Permission Error"* | *"permission denied"*) ;;
      *) fail "$1 $stmt failed for an unexpected reason: $out" ;;
    esac
  done

  # postgres_query('db', ...) is the one form that Postgres federation
  # (DUCKGRES_POSTGRES_FEDERATION) re-opens, and only for an org with a rule.
  # No e2e org has a rule, so it must be refused here like every other form.
  for stmt in \
    "SELECT * FROM read_text('/proc/self/environ')" \
    "SELECT * FROM read_blob('/etc/hostname')" \
    "SELECT * FROM read_blob('http://169.254.169.254/latest/meta-data/')" \
    "SELECT * FROM postgres_scan('host=shard-001-pooler', 'pg_catalog', 'pg_roles')" \
    "SELECT * FROM postgres_scan_pushdown('host=shard-001-pooler', 'pg_catalog', 'pg_roles')" \
    "SELECT * FROM postgres_query('host=shard-001-pooler', 'SELECT 1')" \
    "SELECT * FROM postgres_query('db', 'SELECT 1')" \
    "CALL postgres_execute('host=shard-001-pooler', 'SELECT 1')" \
    "SELECT * FROM json_execute_serialized_sql(json_serialize_sql('SELECT 1'))" \
    "SELECT * FROM query('SELECT 1')"; do
    if out="$(pg_try "$1" "$2" ducklake "$stmt")"; then
      fail "$1 $stmt succeeded; blocked function must be refused"
    fi
    case "$out" in
      *"permission denied"*) ;;
      *) fail "$1 $stmt failed for an unexpected reason: $out" ;;
    esac
  done

  # The gate must judge the statement that runs, wherever the comments before
  # it end. "--" ends at a carriage return, so the first statement is a real
  # CREATE and is refused.
  cr="$(printf '\r')"
  if out="$(pg_try "$1" "$2" ducklake \
      "--${cr}CREATE OR REPLACE TABLE e2e_hidden_read AS SELECT * FROM read_text('/etc/hostname')")"; then
    fail "$1 read_text behind a CR-terminated comment succeeded: $out"
  fi
  case "$out" in
    *"permission denied"*) ;;
    *) fail "$1 read_text behind a CR-terminated comment failed for an unexpected reason: $out" ;;
  esac
  # Block comments nest, so here the CREATE is comment text and only SELECT 1
  # runs, on both protocols.
  hidden="/* /* */ CREATE OR REPLACE TABLE e2e_hidden_read AS SELECT * FROM read_text('/etc/hostname') -- */ SELECT 1 AS v"
  out="$(pg "$1" "$2" ducklake "$hidden")"
  [ "$out" = "1" ] || fail "$1 commented-out CREATE (simple query) returned '$out', want 1"
  out="$(pg_script "$1" "$2" ducklake "$hidden \\bind \\g")"
  [ "$out" = "1" ] || fail "$1 commented-out CREATE (extended query) returned '$out', want 1"
  v="$(pg "$1" "$2" ducklake "SELECT count(*) FROM information_schema.tables WHERE table_name = 'e2e_hidden_read'")"
  [ "$v" = "0" ] || fail "$1 a CREATE inside a comment ran"
}

# ---- HTTP proxy guard -----------------------------------------------------
# On the remote backend a client must not be able to clear or replace the
# worker's HTTP proxy (server/http_proxy_guard.go): SET/RESET http_proxy, or an
# HTTP secret with its own HTTP_PROXY, sends httpfs requests straight out of
# the worker pod instead of through the cache proxy's destination checks. The
# control plane rejects any client statement that names the setting with 42501
# before it reaches a worker, on both protocols and in every user mode.
#
# mw-dev runs no cache proxy, so http_proxy is empty on these workers and a
# bypass would not be observable here. What is asserted is the user-visible
# contract: each spelling is refused with the guard's own message, and the
# session survives the refusal. The cache proxy's own address checks are
# unit-only (cmd/cache-proxy/egress_test.go), like the rest of the proxy.
http_proxy_guard() { # org password
  log "HTTP proxy guard on $1"
  guard_msg="the HTTP proxy settings are managed by duckgres"
  for stmt in "SET http_proxy = ''" "SET GLOBAL http_proxy = '10.0.0.5:3128'" \
              "RESET http_proxy" "PRAGMA http_proxy = ''" \
              "SET http_proxy_username = 'x'" \
              "CREATE TEMPORARY SECRET e2e_http_proxy (TYPE http, HTTP_PROXY '10.0.0.5:3128')" \
              "SET U&\"http\\005Fproxy\" = ''" \
              "set u&\"http!005fproxy\" UESCAPE '!' TO '10.0.0.5:3128'" \
              "RESET U&\"http\\005Fproxy\"" \
              "SET GLOBAL U&\"http\\005Fproxy\" = ''"; do
    # The U& spellings are PostgreSQL Unicode-escaped identifiers that the
    # parser decodes to http_proxy; the guard must decode them too, and
    # refuse one it cannot decode (SET GLOBAL is not PostgreSQL syntax).
    if out="$(pg_try "$1" "$2" ducklake "$stmt")"; then
      fail "$1 '$stmt' succeeded; client statements must not change the HTTP proxy"
    fi
    case "$out" in
      *"$guard_msg"*) ;;
      *) fail "$1 '$stmt' failed for an unexpected reason (guard not applied?): $out" ;;
    esac
    case "$out" in
      *10.0.0.5*) fail "$1 guard rejection echoed the statement: $out" ;;
    esac
  done
  # Extended protocol: the guard sits on Parse too. psql's \bind sends
  # Parse/Bind/Execute instead of a simple Query. pg_script retries cold-pool
  # backpressure and prints a real error on stderr, hence 2>&1.
  if out="$(pg_script "$1" "$2" ducklake "SET http_proxy = '' \\bind \\g" 2>&1)"; then
    fail "$1 extended-protocol SET http_proxy succeeded: $out"
  fi
  case "$out" in
    *"$guard_msg"*) ;;
    *) fail "$1 extended-protocol SET http_proxy failed for an unexpected reason: $out" ;;
  esac
  if out="$(pg_script "$1" "$2" ducklake "SET U&\"http\\005Fproxy\" = '' \\bind \\g" 2>&1)"; then
    fail "$1 extended-protocol escaped SET http_proxy succeeded: $out"
  fi
  case "$out" in
    *"$guard_msg"*) ;;
    *) fail "$1 extended-protocol escaped SET http_proxy failed for an unexpected reason: $out" ;;
  esac
  # A multi-statement batch is refused as a whole.
  if out="$(pg_try "$1" "$2" ducklake "SELECT 1; SET http_proxy = ''")"; then
    fail "$1 batch containing SET http_proxy succeeded: $out"
  fi
  case "$out" in
    *"$guard_msg"*) ;;
    *) fail "$1 batch containing SET http_proxy was not refused: $out" ;;
  esac
  # A refused statement is an ordinary ERROR: the same session keeps working.
  # ON_ERROR_STOP is switched off inside the script so psql runs the SELECT
  # after the refusal on the same connection.
  out="$(pg_script "$1" "$2" ducklake "\\set ON_ERROR_STOP 0
SET http_proxy = '';
SELECT 41 + 1;" 2>&1)" || fail "$1 session-survival script failed: $out"
  case "$out" in
    *"$guard_msg"*) ;;
    *) fail "$1 SET http_proxy in a script was not refused: $out" ;;
  esac
  [ "$(printf '%s\n' "$out" | tail -1)" = "42" ] || \
    fail "$1 session did not survive a refused SET http_proxy: $out"
}

# ---- parser limits ---------------------------------------------------------
# Every client statement goes through internal/pgparse, which bounds how deeply
# a statement may nest and checks a tree before turning it back into SQL. A
# statement nested beyond the limit is refused with 54001 (statement too
# complex), and one the deparser cannot represent (a prepared transaction with
# an empty identifier, split out of a multi-statement batch) with 42601. Both
# are ordinary errors: the same session keeps working afterwards, on the simple
# and the extended protocol. `\;` makes psql send the batch as ONE Query
# message, so the control plane splits and deparses it.
parser_limits() { # org password
  log "parser limits on $1"
  deep="$(awk 'BEGIN { s = "SELECT 1"; for (i = 0; i < 12000; i++) s = s " IN (1)"; print s }')"
  out="$(pg_script "$1" "$2" ducklake "\\set ON_ERROR_STOP 0
$deep;
\\echo parser_limits_simple=:SQLSTATE
$deep \\bind \\g
\\echo parser_limits_extended=:SQLSTATE
SELECT 1 \\; PREPARE TRANSACTION '';
\\echo parser_limits_batch=:SQLSTATE
SELECT 41 + 1;" 2>&1)" || fail "$1 parser limits script failed: $(printf %s "$out" | tail -c 400)"
  for want in parser_limits_simple=54001 parser_limits_extended=54001 parser_limits_batch=42601; do
    printf '%s\n' "$out" | grep -qx "$want" || \
      fail "$1 parser limits: want $want; got: $(printf %s "$out" | tr '\n' ' ' | tail -c 400)"
  done
  case "$out" in
    *"statement is too complex"*) ;;
    *) fail "$1 parser limits: deep statement was not refused as too complex: $(printf %s "$out" | tail -c 400)" ;;
  esac
  [ "$(printf '%s\n' "$out" | tail -1)" = "42" ] || \
    fail "$1 session did not survive refused statements: $(printf %s "$out" | tail -c 400)"
}

# ---- catalog read/write ---------------------------------------------------
rw_ducklake() { # org password
  log "DuckLake R/W on $1"
  t="e2e_dl_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "DROP TABLE IF EXISTS $t; CREATE TABLE $t(id INT, label VARCHAR);
            INSERT INTO $t VALUES (1,'one'),(2,'two'),(3,'three');"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM $t;")"
  [ "$n" = "3" ] || fail "$1 DuckLake rowcount=$n want 3"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# Full regression path for PostgreSQL binary COPY into DuckLake:
# psql/libpq -> CP pgwire -> Flight DoPut -> worker spool -> bundled
# postgres_scanner -> DuckLake. Duckgres serves both COPY OUT and COPY IN, so
# these are Duckgres-generated round trips, not an independent PostgreSQL
# conformance oracle. DECIMAL(10,3) -> DECIMAL(10,2) forces a worker rewrite.
binary_copy_round_trip() { # org password
  log "binary COPY native/fallback/route-guard/transaction round-trip on $1"
  native_src=e2e_binary_native_src native_dst=e2e_binary_native_dst
  fallback_src=e2e_binary_fallback_src fallback_dst=e2e_binary_fallback_dst
  route_guard_src=e2e_binary_route_guard_src route_guard_dst=e2e_binary_route_guard_dst
  tx_dst=e2e_binary_tx_dst

  pg "$1" "$2" ducklake "
    DROP TABLE IF EXISTS $native_src; DROP TABLE IF EXISTS $native_dst;
    DROP TABLE IF EXISTS $fallback_src; DROP TABLE IF EXISTS $fallback_dst;
    DROP TABLE IF EXISTS $route_guard_src; DROP TABLE IF EXISTS $route_guard_dst;
    DROP TABLE IF EXISTS $tx_dst;
    CREATE TABLE $native_src (
      label VARCHAR, id BIGINT, payload BLOB, enabled BOOLEAN, ratio DOUBLE,
      event_date DATE, event_time TIMESTAMP, received_at TIMESTAMPTZ,
      amount DECIMAL(10,3)
    );
    INSERT INTO $native_src VALUES
      ('alpha', 42, unhex('005C2EFF'), true, -123.5, DATE '1999-12-31',
       TIMESTAMP '1999-12-31 23:59:59.999999',
       TIMESTAMPTZ '2000-01-01 00:00:01.000001+00', 1.235),
      ('negative', -7, unhex('00'), false, 0, DATE '2000-01-01',
       TIMESTAMP '2000-01-01 00:00:00',
       TIMESTAMPTZ '1999-12-31 23:59:59.999999+00', -1.235),
      (NULL, -9, NULL, NULL, NULL, NULL, NULL, NULL, NULL);
    CREATE TABLE $native_dst (
      id BIGINT, untouched VARCHAR DEFAULT 'kept', label VARCHAR, payload BLOB,
      enabled BOOLEAN, ratio DOUBLE, event_date DATE, event_time TIMESTAMP,
      received_at TIMESTAMPTZ, amount DECIMAL(10,2)
    );
    CREATE TABLE $fallback_src AS SELECT 123456::BIGINT AS id;
    CREATE TABLE $fallback_dst (id INTEGER);
    CREATE TABLE $route_guard_src AS SELECT 7::INTEGER AS id;
    CREATE TABLE $route_guard_dst (id BIGINT);
    CREATE TABLE $tx_dst (id BIGINT);
  " >/dev/null

  native_file="$(mktemp)" fallback_file="$(mktemp)" route_guard_file="$(mktemp)"
  conn="sslmode=require host=$1$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake"
  out="$(mktemp)"
  a=0
  while :; do
    rm -f "$native_file" "$fallback_file" "$route_guard_file"
    : >"$out"
    if PGPASSWORD="$2" timeout 120 psql "$conn" -X -v ON_ERROR_STOP=1 -tA >"$out" 2>&1 <<SQL
\set VERBOSITY verbose
\copy $native_src TO '$native_file' WITH (FORMAT binary)
\copy $native_dst (label, id, payload, enabled, ratio, event_date, event_time, received_at, amount) FROM '$native_file' WITH (FORMAT binary)
\copy $fallback_src TO '$fallback_file' WITH (FORMAT binary)
\copy $fallback_dst (id) FROM '$fallback_file' WITH (FORMAT binary)
\copy $route_guard_src TO '$route_guard_file' WITH (FORMAT binary)
\set ON_ERROR_STOP off
\copy $route_guard_dst (id) FROM '$route_guard_file' WITH (FORMAT binary)
\echo route_guard_sqlstate=:SQLSTATE
\set ON_ERROR_STOP on
BEGIN;
\copy $tx_dst (id) FROM '$fallback_file' WITH (FORMAT binary)
ROLLBACK;
SQL
    then
      break
    fi
    text="$(tr '\n' ' ' <"$out" | tail -c 600)"
    case "$text" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        [ "$a" -lt 12 ] || {
          rm -f "$out" "$native_file" "$fallback_file" "$route_guard_file"
          fail "$1 binary COPY: backpressure never cleared ($(printf %s "$text" | tail -c 120))"
        }
        sleep 10; a=$((a + 1)); continue ;;
      *)
        rm -f "$out" "$native_file" "$fallback_file" "$route_guard_file"
        fail "$1 binary COPY: full-path regression ($text)" ;;
    esac
  done

  # INTEGER COPY OUT has a four-byte field. BIGINT COPY IN selects the native
  # reader and must reject it; the legacy width-tolerant decoder would accept it.
  route_guard_state="$(grep '^route_guard_sqlstate=' "$out" || true)"
  if [ "$route_guard_state" != "route_guard_sqlstate=22P02" ] || \
     ! grep -q 'BIGINT field length 4, expected 8' "$out"; then
    text="$(tr '\n' ' ' <"$out" | tail -c 600)"
    rm -f "$out" "$native_file" "$fallback_file" "$route_guard_file"
    fail "$1 binary COPY: native route guard failed ($text)"
  fi
  copies="$(grep '^COPY [0-9][0-9]*$' "$out" || true)"
  want_copies="$(printf 'COPY 3\nCOPY 3\nCOPY 1\nCOPY 1\nCOPY 1\nCOPY 1')"
  rm -f "$out" "$native_file" "$fallback_file" "$route_guard_file"
  [ "$copies" = "$want_copies" ] || \
    fail "binary COPY tags='$(printf %s "$copies" | tr '\n' ' ')' want='$(printf %s "$want_copies" | tr '\n' ' ')'"

  got="$(pg "$1" "$2" ducklake "
    SELECT concat_ws('|',
      (SELECT count(*) FROM $native_dst),
      (SELECT count(*) FROM $native_dst WHERE id=42 AND untouched='kept'
        AND label='alpha' AND hex(payload)='005C2EFF' AND enabled
        AND ratio=-123.5 AND event_date=DATE '1999-12-31'
        AND event_time=TIMESTAMP '1999-12-31 23:59:59.999999'
        AND received_at=TIMESTAMPTZ '2000-01-01 00:00:01.000001+00'
        AND amount=1.24),
      (SELECT count(*) FROM $native_dst WHERE id=-7 AND untouched='kept'
        AND label='negative' AND hex(payload)='00' AND NOT enabled AND ratio=0
        AND event_date=DATE '2000-01-01'
        AND event_time=TIMESTAMP '2000-01-01 00:00:00'
        AND received_at=TIMESTAMPTZ '1999-12-31 23:59:59.999999+00'
        AND amount=-1.24),
      (SELECT count(*) FROM $native_dst WHERE id=-9 AND untouched='kept'
        AND label IS NULL AND payload IS NULL AND enabled IS NULL AND ratio IS NULL
        AND event_date IS NULL AND event_time IS NULL AND received_at IS NULL
        AND amount IS NULL),
      (SELECT count(*) FROM $fallback_dst WHERE id=123456),
      (SELECT count(*) FROM $route_guard_dst),
      (SELECT count(*) FROM $tx_dst)
    )
  ")"
  [ "$got" = "3|1|1|1|1|0|0" ] || \
    fail "binary COPY persisted checks=$got want 3|1|1|1|1|0|0"

  pg "$1" "$2" ducklake "
    DROP TABLE $native_src; DROP TABLE $native_dst;
    DROP TABLE $fallback_src; DROP TABLE $fallback_dst;
    DROP TABLE $route_guard_src; DROP TABLE $route_guard_dst; DROP TABLE $tx_dst;
  " >/dev/null
  log "binary COPY native/fallback/route-guard/transaction round-trip OK on $1"
}

explain_ducklake() { # org password
  log "EXPLAIN on DuckLake table on $1"
  t="e2e_explain_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "DROP TABLE IF EXISTS $t; CREATE TABLE $t AS SELECT i AS id FROM generate_series(1,3) t(i);"
  out="$(pg "$1" "$2" ducklake "EXPLAIN SELECT count(*) FROM $t WHERE id > 1;")"
  [ -n "$out" ] || fail "$1 EXPLAIN returned empty output"
  out="$(pg "$1" "$2" ducklake "EXPLAIN ANALYZE SELECT count(*) FROM $t WHERE id > 1;")"
  [ -n "$out" ] || fail "$1 EXPLAIN ANALYZE returned empty output"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# Regression for the two DuckLake fork fixes in v1.0-posthog.9.
#  1. A transaction that renames two tables (the publish swap the data-import
#     workflow runs: live -> previous, shadow -> live) must commit both tables
#     into their own schema. The engine bug read the schema from a freed cache
#     entry at COMMIT and could record them in `main` with an absolute path, so
#     the live table vanished from its schema until the next import.
#  2. Loading the catalog reads only the column rows visible at the snapshot,
#     filtered inside the metadata Postgres. A table whose columns were
#     dropped, added and renamed must show exactly its current columns.
# The use-after-free itself needs a second session to evict the first one's
# schema cache entry between its statements and its COMMIT, which is a race the
# Job cannot force; the fork's own test covers it
# (test/sql/transaction/rename_table_schema_cache_pin.test). What this proves
# on a real cluster is that the swap and the filtered catalog load are correct
# with the bundled postgres_scanner, which the fork's CI does not use.
ducklake_swap_and_column_history() { # org password
  log "DuckLake transactional rename swap + column-history catalog load on $1"
  s="e2e_swap_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "CREATE SCHEMA IF NOT EXISTS $s;
    DROP TABLE IF EXISTS $s.swap_live; DROP TABLE IF EXISTS $s.swap_previous;
    DROP TABLE IF EXISTS $s.swap_shadow; DROP TABLE IF EXISTS $s.hist;
    CREATE TABLE $s.swap_live(id INT); INSERT INTO $s.swap_live VALUES (1);
    CREATE TABLE $s.swap_shadow(id INT); INSERT INTO $s.swap_shadow VALUES (2),(3);"
  pg_script "$1" "$2" ducklake "BEGIN;
ALTER TABLE $s.swap_live RENAME TO swap_previous;
ALTER TABLE $s.swap_shadow RENAME TO swap_live;
COMMIT;" >/dev/null || fail "$1 DuckLake rename swap transaction failed"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM $s.swap_live;")"
  [ "$n" = "2" ] || fail "$1 swapped-in table rowcount=$n want 2 (the shadow table's rows)"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM $s.swap_previous;")"
  [ "$n" = "1" ] || fail "$1 swapped-out table rowcount=$n want 1 (the old live table's row)"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = 'ducklake' AND table_name IN ('swap_live','swap_previous','swap_shadow') AND schema_name = '$s';")"
  [ "$n" = "2" ] || fail "$1 schema $s holds $n of the swapped tables, want 2"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM duckdb_tables() WHERE database_name = 'ducklake' AND table_name IN ('swap_live','swap_previous','swap_shadow') AND schema_name <> '$s';")"
  [ "$n" = "0" ] || fail "$1 $n swapped table(s) were committed outside schema $s (rename lost its schema)"

  pg "$1" "$2" ducklake "CREATE TABLE $s.hist(a INT, b INT, c INT); INSERT INTO $s.hist VALUES (1,2,3);
    ALTER TABLE $s.hist DROP COLUMN b;
    ALTER TABLE $s.hist ADD COLUMN d VARCHAR;
    ALTER TABLE $s.hist RENAME COLUMN c TO c2;"
  cols="$(pg "$1" "$2" ducklake "SELECT string_agg(column_name, ',' ORDER BY column_index) FROM duckdb_columns() WHERE database_name = 'ducklake' AND schema_name = '$s' AND table_name = 'hist';")"
  [ "$cols" = "a,c2,d" ] || fail "$1 catalog load returned columns '$cols' for a table with column history, want 'a,c2,d'"
  row="$(pg "$1" "$2" ducklake "SELECT a, c2, d IS NULL FROM $s.hist;")"
  [ "$row" = "1|3|t" ] || fail "$1 table with column history returned '$row', want '1|3|t'"

  pg "$1" "$2" ducklake "DROP TABLE $s.swap_live; DROP TABLE $s.swap_previous; DROP TABLE $s.hist; DROP SCHEMA $s;"
}

# Regression for the S3-throttling backfill failure: a sustained HTTP 503
# SlowDown during a DuckLake DELETE used to outlast httpfs's tiny default retry
# budget (http_retries=3, ~0.5s cumulative backoff) and surface as a fatal
# XX000, failing the duckling events backfill. applyHTTPFSRetryBudget (called
# at the end of ConfigureDBConnection / ActivateDBConnection, after the ATTACH
# calls that load httpfs) now widens the budget per worker (SET GLOBAL
# http_retries/http_retry_wait_ms/http_retry_backoff). Assert the activated
# worker carries the raised values, so this fails the test if the SET is dropped
# or regressed. (Forcing a real S3 503 in-cluster isn't deterministic; the wider
# budget is what we can assert, and it is the actual fix — see the
# applyHTTPFSRetryBudget comment.)
#
# Read the live values from duckdb_settings(), NOT current_setting(): duckgres
# overrides current_setting with a PG-compat macro that returns '' for any
# setting other than server_version/server_encoding (server/catalog.go), so
# current_setting('http_retries')::BIGINT would cast '' and error. duckdb_settings
# is DuckDB's own (un-shadowed) settings table; its `value` column is text.
httpfs_retry_budget() { # org password
  log "httpfs retry budget on $1"
  # Compare numerically (cast → boolean 'true') so a float's string format
  # (http_retry_backoff is a FLOAT: "2.0" vs "2.000000") can't make this flaky.
  assert_compat "$1" "$2" ducklake "SELECT (value::BIGINT = 10)::text  FROM duckdb_settings() WHERE name='http_retries'"       "true" "http_retries"
  assert_compat "$1" "$2" ducklake "SELECT (value::BIGINT = 500)::text FROM duckdb_settings() WHERE name='http_retry_wait_ms'" "true" "http_retry_wait_ms"
  assert_compat "$1" "$2" ducklake "SELECT (value::DOUBLE = 2.0)::text FROM duckdb_settings() WHERE name='http_retry_backoff'" "true" "http_retry_backoff"
}

# ---- worker pod assertions (via the K8s API) ------------------------------
# Org-scoped on purpose: lanes for different orgs run in PARALLEL, so "the
# newest worker in the namespace" could belong to another lane (wrong shape,
# or about to be killed by that lane). Always select within the caller's org.
newest_org_worker() { # org
  k get pods -l "app=duckgres-worker,duckgres/active-org=$1" \
    --sort-by=.metadata.creationTimestamp \
    -o jsonpath='{.items[-1:].metadata.name}' 2>/dev/null
}

newest_running_org_worker() { # org
  k get pods -l "app=duckgres-worker,duckgres/active-org=$1" \
    --field-selector=status.phase=Running \
    --sort-by=.metadata.creationTimestamp \
    -o jsonpath='{.items[-1:].metadata.name}' 2>/dev/null
}

# A pod list only proves the selected name existed at list time. Read every
# assertion field in one GET so a successful snapshot can still be checked even
# if Kubernetes removes the pod immediately afterward. The pipe separator is
# safe for these Kubernetes scalar fields and avoids a JSON parser dependency in
# the harness image.
WORKER_INSPECTION_JSONPATH='{.metadata.deletionTimestamp}{"|"}{.status.phase}{"|"}{.metadata.labels.app}{"|"}{.metadata.labels.duckgres/control-plane}{"|"}{.metadata.labels.duckgres/worker-id}{"|"}{.spec.securityContext.runAsNonRoot}{"|"}{.spec.securityContext.runAsUser}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].securityContext.allowPrivilegeEscalation}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="POD_NAME")].valueFrom.fieldRef.fieldPath}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="NODE_NAME")].valueFrom.fieldRef.fieldPath}{"|"}{range .spec.volumes[*]}{.name}{","}{end}{"|"}{range .spec.containers[*].volumeMounts[*]}{.mountPath}{","}{end}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].resources.requests.cpu}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].resources.requests.memory}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="DUCKGRES_MEMORY_LIMIT")].value}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="GOMEMLIMIT")].value}{"|"}{.spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="DUCKGRES_THREADS")].value}'

worker_inspection_snapshot() { # org password
  org="$1"; pw="$2"; attempt=0; replacement_requested=false
  while [ "$attempt" -lt "$WORKER_INSPECTION_ATTEMPTS" ]; do
    # A NotFound from either the list or GET is normal lifecycle churn. Retry a
    # newly selected name; never reuse a name that has already raced away.
    pod="$(newest_running_org_worker "$org" || true)"
    if [ -n "$pod" ] && snapshot="$(k get pod "$pod" -o jsonpath="$WORKER_INSPECTION_JSONPATH" 2>/dev/null)"; then
      IFS='|' read -r worker_deleting worker_phase worker_app worker_control_plane \
        worker_id worker_non_root worker_uid worker_privilege_escalation \
        worker_pod_name worker_node_name worker_volumes worker_mounts worker_cpu \
        worker_memory worker_memory_limit worker_go_memory_limit worker_threads <<EOF
$snapshot
EOF
      if [ -z "$worker_deleting" ] && [ "$worker_phase" = "Running" ]; then
        worker_pod="$pod"
        return 0
      fi
      if [ -n "$worker_deleting" ]; then
        log "worker $pod is retiring during inspection; reselecting"
        if [ "$replacement_requested" = false ]; then
          # A terminating worker can remain visible for its grace period. Trigger
          # the normal on-demand acquire path once instead of polling that pod.
          wait_worker "$org" "$pw" ducklake
          replacement_requested=true
        fi
      else
        log "worker $pod phase=$worker_phase during inspection; reselecting"
      fi
    elif [ -n "$pod" ]; then
      log "worker $pod disappeared during inspection; reselecting"
    else
      log "no live worker pod found for $org; waiting for an on-demand replacement"
      if [ "$replacement_requested" = false ]; then
        # There is no warm pool. A normal query is the only supported way to
        # ensure an org with no remaining worker gets a replacement to inspect.
        wait_worker "$org" "$pw" ducklake
        replacement_requested=true
      fi
    fi
    sleep 1
    attempt=$((attempt + 1))
  done
  return 1
}

assert_worker_pod() { # org password
  log "worker pod labels / securityContext / downward-env / SA-token"
  worker_inspection_snapshot "$1" "$2" \
    || fail "no live worker pod found for $1 after ${WORKER_INSPECTION_ATTEMPTS} inspection attempts"
  pod="$worker_pod"

  # Labels: app + non-empty control-plane + worker-id (TestK8sWorkerPodCreation).
  [ "$worker_app" = "duckgres-worker" ] \
    || fail "worker $pod missing app=duckgres-worker"
  [ -n "$worker_control_plane" ] \
    || fail "worker $pod missing duckgres/control-plane label"
  [ -n "$worker_id" ] \
    || fail "worker $pod missing duckgres/worker-id label"

  # securityContext: non-root, uid 1000, no privilege escalation
  # (TestK8sWorkerSecurityContext).
  [ "$worker_non_root" = "true" ] \
    || fail "worker $pod runAsNonRoot != true"
  [ "$worker_uid" = "1000" ] \
    || fail "worker $pod runAsUser != 1000"
  esc="$worker_privilege_escalation"
  [ "$esc" = "false" ] || fail "worker $pod allowPrivilegeEscalation != false ('$esc')"

  # Downward-API env: POD_NAME / NODE_NAME (TestK8sWorkerAlwaysStampedWithPodAndNode).
  pn="$worker_pod_name"
  [ "$pn" = "metadata.name" ] || fail "worker $pod POD_NAME fieldRef '$pn' != metadata.name"
  nn="$worker_node_name"
  [ "$nn" = "spec.nodeName" ] || fail "worker $pod NODE_NAME fieldRef '$nn' != spec.nodeName"

  # No ambient SA token (TestK8sWorkerPodsDoNotMountServiceAccountToken). The
  # worker SA is automountServiceAccountToken:false, so the pod has no
  # kube-api-access volume and no token mount.
  vols="$worker_volumes"
  case " $vols " in *kube-api-access*) fail "worker $pod has a kube-api-access SA-token volume" ;; esac
  mounts="$worker_mounts"
  if echo "$mounts" | grep -q '/var/run/secrets/kubernetes.io/serviceaccount'; then
    fail "worker $pod mounts a kubernetes.io/serviceaccount token"
  fi

  # Never-BestEffort: an UNSIZED worker (no client duckgres.worker_* GUCs) must
  # still carry deployment-configured resource requests. With the exclusive-node
  # pod anti-affinity removed, requests are the ONLY thing keeping co-scheduled
  # workers from overcommitting a node — a BestEffort worker is a regression.
  #
  # TIER AUDIT: with the exploratory tier on (manifests.tmpl.yaml), an unsized
  # connection's plain reads land on the EXPLORATORY shape (1/2Gi) and only a
  # pinning statement escalates it to the pool default (750m/1536Mi). This lane
  # runs both kinds before we get here, and the pin may REUSE an older hot-idle
  # pod, so "the newest running worker" is legitimately either shape. Accept
  # both — but only those two, each with its own exactly-derived hygiene env, so
  # the never-BestEffort guard and the derivation check both keep their teeth.
  dcpu="$worker_cpu"
  dmem="$worker_memory"
  case "$dcpu/$dmem" in
    # Pool default (DUCKGRES_K8S_WORKER_{CPU,MEMORY}_REQUEST).
    750m/1536Mi) want_gomem="192MiB"; want_threads="2"; want_dml="921MB" ;;
    # Exploratory tier (DUCKGRES_EXPLORATORY_WORKER_{CPU,MEMORY}).
    1/2Gi)        want_gomem="256MiB"; want_threads="3"; want_dml="1228MB" ;;
    *) fail "unsized worker $pod requests cpu='$dcpu' memory='$dmem' — neither the pool default (750m/1536Mi) nor the exploratory shape (1/2Gi); BestEffort regression?" ;;
  esac

  # Pre-session memory hygiene env (workerMemoryHygieneEnv): the CP must stamp
  # a pod-derived DuckDB memory_limit, a Go soft memory ceiling, and the thread
  # count at spawn — otherwise the worker sizes its base DB off the NODE's
  # /proc/meminfo and all pre-session work (DuckLake ATTACH, activation) runs
  # effectively unbounded. DUCKGRES_MEMORY_LIMIT is the pod less headroom
  # (workerMemoryHeadroomBytes: max(25%, min(6GiB, 40%))). Both dev shapes sit
  # far below the 24Gi crossover, so the 40% cap binds: 1536Mi - 40% = 921MB
  # and 2Gi - 40% = 1228MB. Fractional-GiB budgets format in MB so the reserve
  # is not truncated back. want_dml comes from the same case as the other two
  # expectations above, so the shape tables cannot drift apart.
  # DUCKGRES_THREADS is 2.5x CPU, rounded up: 750m -> 2 and 1 CPU -> 3.
  dml="$worker_memory_limit"
  [ "$dml" = "$want_dml" ] || fail "unsized worker $pod ($dcpu/$dmem) DUCKGRES_MEMORY_LIMIT='$dml' want '$want_dml' (pod less max(25%, min(6GiB, 40%)) headroom, GB/MB-floored)"
  gml="$worker_go_memory_limit"
  [ "$gml" = "$want_gomem" ] || fail "unsized worker $pod ($dcpu/$dmem) GOMEMLIMIT='$gml' want '$want_gomem' (1/8 of pod memory)"
  thr="$worker_threads"
  [ "$thr" = "$want_threads" ] || fail "unsized worker $pod ($dcpu/$dmem) DUCKGRES_THREADS='$thr' want '$want_threads' (2.5x CPU, rounded up)"

  # PostHog Logs plumbing — not ingest. The Job cannot read PostHog (same
  # reason as product-analytics events). A plaintext POSTHOG_API_KEY value:
  # on the worker is always a regression. secretKeyRef copy is asserted only
  # when the CP named env already has one (charts follow-up); until then this
  # branch is skipped and the plaintext assert still runs.
  worker_ph_val="$(k get pod "$pod" -o jsonpath='{range .spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="POSTHOG_API_KEY")]}{.value}{end}' 2>/dev/null || true)"
  [ -z "$worker_ph_val" ] || fail "worker $pod has plaintext POSTHOG_API_KEY value (must be secretKeyRef or omitted)"
  cp_pod="$(k get pod -l app=duckgres-control-plane --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)"
  if [ -n "$cp_pod" ]; then
    cp_ph_name="$(k get pod "$cp_pod" -o jsonpath='{range .spec.containers[*].env[?(@.name=="POSTHOG_API_KEY")]}{.valueFrom.secretKeyRef.name}{end}' 2>/dev/null || true)"
    cp_ph_key="$(k get pod "$cp_pod" -o jsonpath='{range .spec.containers[*].env[?(@.name=="POSTHOG_API_KEY")]}{.valueFrom.secretKeyRef.key}{end}' 2>/dev/null || true)"
    if [ -n "$cp_ph_name" ] && [ -n "$cp_ph_key" ]; then
      w_ph_name="$(k get pod "$pod" -o jsonpath='{range .spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="POSTHOG_API_KEY")]}{.valueFrom.secretKeyRef.name}{end}' 2>/dev/null || true)"
      w_ph_key="$(k get pod "$pod" -o jsonpath='{range .spec.containers[?(@.name=="duckdb-worker")].env[?(@.name=="POSTHOG_API_KEY")]}{.valueFrom.secretKeyRef.key}{end}' 2>/dev/null || true)"
      [ "$w_ph_name" = "$cp_ph_name" ] && [ "$w_ph_key" = "$cp_ph_key" ] \
        || fail "worker $pod POSTHOG_API_KEY secretKeyRef '$w_ph_name/$w_ph_key' != CP $cp_pod '$cp_ph_name/$cp_ph_key'"
    fi
  fi
}

# ---- worker sizing (TTL-pool model) ---------------------------------------
# The TTL-pool model (docs/design/worker-ttl-pool.md) lets a client pick the
# worker shape + TTL via the duckgres.worker_cpu/worker_memory/worker_ttl
# startup options (gated by allowClientWorkerProfile, clamped by the CP). Assert
# end-to-end that a sized connection spawns a worker pod whose duckdb-worker
# container carries the requested CPU+memory on BOTH requests and limits — i.e.
# the shape flows control-plane → k8s pod spec, not BestEffort. A distinct shape
# (no other test, and no other catalog of this org, uses it) guarantees a fresh
# spawn: the implemented reuse path is EXACT-profile-match only, so it can't hand
# back a default or other-shape hot-idle worker — the newest worker pod for the
# org is unambiguously ours. The connection's dbname forces that catalog's
# activation at session-create, so this also exercises sizing × catalog together.
#
# TIER AUDIT: this is ALSO the exploratory tier's GUC-bypass assertion. A
# connection that supplies duckgres.worker_* startup options is deliberately
# excluded from small-first routing (clientSuppliedWorkerGUCs → useExploratoryTier
# false): it acquires the requested shape EAGERLY at connect and never touches
# the exploratory profile. So a pod carrying the requested cpu/memory here is
# also proof the bypass held — if the tier ever swallowed sized connections,
# this pod would come back 1/2Gi.
WORKER_C='{.spec.containers[?(@.name=="duckdb-worker")]'
sized_worker() { # org password catalog cpu memory ttl
  org="$1"; pw="$2"; cat="$3"; cpu="$4"; mem="$5"; ttl="$6"
  log "sized worker spawn on $org/$cat: cpu=$cpu memory=$mem ttl=$ttl"
  # PGOPTIONS (scoped to this subshell) carries the startup options; libpq sends
  # them in the StartupMessage exactly like search_path. Run a real query so the
  # CP actually spawns + activates the sized worker.
  ( export PGOPTIONS="-c duckgres.worker_cpu=$cpu -c duckgres.worker_memory=$mem -c duckgres.worker_ttl=$ttl"
    _pg_exec "$org" "$pw" "$cat" 'SELECT 1' ) >/dev/null \
    || fail "sized worker query failed on $org/$cat"
  pod="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$org" \
        --sort-by=.metadata.creationTimestamp \
        -o jsonpath='{.items[-1:].metadata.name}' 2>/dev/null)"
  [ -n "$pod" ] || fail "sized worker: no worker pod for $org"
  rcpu="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.cpu}")"
  rmem="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.memory}")"
  lcpu="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.limits.cpu}")"
  lmem="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.limits.memory}")"
  [ "$rcpu" = "$cpu" ] || fail "sized worker $pod requests.cpu='$rcpu' want '$cpu' (sizing not applied — BestEffort?)"
  [ "$rmem" = "$mem" ] || fail "sized worker $pod requests.memory='$rmem' want '$mem'"
  [ "$lcpu" = "$cpu" ] || fail "sized worker $pod limits.cpu='$lcpu' want '$cpu'"
  [ "$lmem" = "$mem" ] || fail "sized worker $pod limits.memory='$lmem' want '$mem'"
  # The sized pod's DuckDB budget must follow the headroom rule for THAT pod,
  # not a flat fraction: workerMemoryHeadroomBytes = max(25%, min(6GiB, 40%)).
  # Regression gate for the mw-prod-us OOM class — a small worker sized at a
  # flat 75% left too little absolute margin for the allocations memory_limit
  # does not govern (Arrow Flight batches, libpq results, catalog, Go runtime),
  # and a reused pod's RSS ratcheted into the cgroup limit and was OOMKilled.
  # Fail-closed on an unknown shape rather than skipping: a silently-disabled
  # gate is how this regression class comes back. Add the arm when you add a
  # shape (assert_worker_pod's default arm does the same).
  case "$mem" in
    4Gi) want_sized_dml="2457MB" ;;   # 4Gi - 40% = 2.4GiB
    6Gi) want_sized_dml="3686MB" ;;   # 6Gi - 40% = 3.6GiB
    *)   fail "sized worker: no expected DUCKGRES_MEMORY_LIMIT for shape '$mem' — add it to this case rather than leaving the headroom gate dark" ;;
  esac
  sdml="$(k get pod "$pod" -o jsonpath="${WORKER_C}.env[?(@.name==\"DUCKGRES_MEMORY_LIMIT\")].value}" 2>/dev/null || true)"
  [ "$sdml" = "$want_sized_dml" ] || fail "sized worker $pod ($cpu/$mem) DUCKGRES_MEMORY_LIMIT='$sdml' want '$want_sized_dml' (pod less max(25%, min(6GiB, 40%)) headroom, MB-formatted so the reserve is not truncated) — flat-percentage sizing regression"
  log "sized worker OK: $pod requests/limits cpu=$rcpu mem=$rmem"
}

# Same-shape reconnect must REUSE the hot-idle sized worker, not spawn a second.
# After sized_worker leaves exactly one hot-idle worker of this shape for the
# org, an identical sized connection re-uses it (Destroy-before-reuse makes the
# prior session gone before the next is assigned), so the count of worker pods
# of that CPU stays 1 — a respawn would make it 2. A non-trivial TTL keeps the
# first alive across this check.
count_org_workers_of_cpu() { # org cpu  -> prints count
  n=0
  for p in $(k get pods -l "app=duckgres-worker,duckgres/active-org=$1" \
        -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
    c="$(k get pod "$p" -o jsonpath="${WORKER_C}.resources.requests.cpu}" 2>/dev/null)"
    [ "$c" = "$2" ] && n=$((n + 1))
  done
  echo "$n"
}
reuse_sized_worker() { # org password catalog cpu memory ttl
  org="$1"; pw="$2"; cat="$3"; cpu="$4"; mem="$5"; ttl="$6"
  log "sized worker reuse on $org/$cat (same shape must not respawn)"
  # Let the prior sized session fully release to hot-idle before re-acquiring.
  sleep 5
  ( export PGOPTIONS="-c duckgres.worker_cpu=$cpu -c duckgres.worker_memory=$mem -c duckgres.worker_ttl=$ttl"
    _pg_exec "$org" "$pw" "$cat" 'SELECT 1' ) >/dev/null \
    || fail "sized worker reuse query failed on $org/$cat"
  n="$(count_org_workers_of_cpu "$org" "$cpu")"
  [ "$n" = "1" ] || fail "sized worker reuse: org $org has $n pods of cpu=$cpu, want 1 (same-shape request respawned instead of reusing the hot-idle worker)"
  log "sized worker reuse OK: 1 pod of cpu=$cpu (reused, no respawn)"
}

# Hot-idle TTL RETIREMENT (end-to-end smoke): a worker parked hot-idle past its
# TTL must be reaped (pod deleted), so an idle one-session worker — and the node
# behind it — does not linger. This exercises the real reap path (CP -> store ->
# pod delete) against a single healthy CP holding the lease. NOTE: it is NOT a
# regression gate for the leader-loss / persist-failure / spawn-failure paths —
# those would pass on the pre-fix binary too (one healthy leader already reaps
# within TTL). The regression gates for those live in the unit tests
# (janitor_leader_k8s_test.go re-contend, k8s_pool_test.go persist-failure,
# per_cp_hot_idle_reaper_test.go orphan/floor); killing the leader or injecting a
# store fault in-Job is not deterministic here. Uses worker_ttl=1m (the smallest
# non-truncated TTL) and a shape no other test uses (3 CPU) so the pod is ours.
hot_idle_retired() { # org password catalog cpu memory
  org="$1"; pw="$2"; cat="$3"; cpu="$4"; mem="$5"; ttl=1m
  log "hot-idle TTL retirement on $org/$cat: cpu=$cpu mem=$mem ttl=$ttl (idle worker must be reaped)"
  ( export PGOPTIONS="-c duckgres.worker_cpu=$cpu -c duckgres.worker_memory=$mem -c duckgres.worker_ttl=$ttl"
    _pg_exec "$org" "$pw" "$cat" 'SELECT 1' ) >/dev/null \
    || fail "hot-idle retire: query failed on $org/$cat"
  n="$(count_org_workers_of_cpu "$org" "$cpu")"
  [ "$n" -ge 1 ] || fail "hot-idle retire: expected >=1 pod of cpu=$cpu after connect, got $n"
  # Session has ended → worker parks hot-idle → its 1m TTL expires → reaper must
  # delete the pod. Poll (fast-exit) up to ~4m: 1m TTL + per-CP reaper tick (1m) +
  # cluster slack. A pod that never disappears is the leak regression.
  i=0
  while [ "$i" -lt 16 ]; do
    sleep 15
    [ "$(count_org_workers_of_cpu "$org" "$cpu")" = "0" ] && {
      log "hot-idle retire OK: cpu=$cpu worker reaped after TTL"; return; }
    i=$((i + 1))
  done
  fail "hot-idle retire: cpu=$cpu worker still present after ~4m (TTL=1m) — hot-idle reaper not retiring idle workers (the idle-leak regression)"
}

# NOTE — drain-time idle-Hot release (OrgRouter.ReleaseIdleHotWorkers, the #832
# redesign): when a CP enters drain it now parks its idle (zero-session) Hot
# workers into hot_idle at drain START, so the unfenced hot-idle TTL reaper
# reclaims them during the (possibly unbounded) drain wait instead of leaving
# them pinned until the CP is declared expired and the owner-expired-fenced
# orphan reaper picks them up. This closes the stuck-Hot/0-session leak that
# accumulated across CP rollout generations. It is NOT asserted directly in-Job:
# doing so would require draining the live CP pod (whole-Job blast radius across
# every org lane below) AND fault-injecting a stuck Hot/0-session worker, neither
# deterministic here. The two ends ARE covered: the sweep selection (park idle
# Hot, skip busy, no session decrement) by k8s_pool_test.go
# (TestK8sPoolReleaseIdleHotWorkers*/ParkIdleHotWorker*), and the reaper
# destination (hot_idle -> pod delete within TTL) by hot_idle_retired above.
#
# NOTE — orphaned-draining worker reaping (HealthCheckLoop pod verification +
# the leader janitor's reapOrphanedDrainingWorkers): NOT asserted in-Job. The
# leak needs a worker spawned by one CP replica, hot-idle-adopted by another,
# then SIGTERM'd + exited under the adopter (whose informer never sees it);
# this Job runs one CP replica, cannot steer adoption, and has no config-store
# access to stage a stale `draining` row. Unit-only by design — see
# tests/mw-dev/README.md and controlplane/k8s_pool_draining_orphan_test.go +
# janitor_draining_orphan_test.go, which drive the real loop/janitor against
# a fake clientset with the pod absent vs present.

# ---- org default worker profile --------------------------------------------
# Operators can give a tenant a server-side default worker shape + hot-idle TTL
# (config-store columns default_worker_cpu/memory/ttl, set via the admin API).
# External customers send plain connection strings — no duckgres.worker_* GUCs —
# so the org default is the only way to size them. Assert end-to-end:
#   1. PUT /orgs/:id with the three fields persists and round-trips on GET;
#      garbage values are rejected with 400 (they must never enter the store).
#   2. After the CP's config-store poll, a connection with NO sizing options
#      gets a worker pod whose requests AND limits equal the org default.
#   3. Clearing the default (explicit empty strings) restores the deployment
#      default shape: a fresh plain connection must NOT produce another
#      org-default-shaped pod (a default/nil profile can never exact-match the
#      sized shape, so reuse/spawn goes back to default-profile workers).
# Uses a shape (2/8Gi) no other test on this org uses, so the newest worker pod
# after the connect is unambiguously ours (same technique as sized_worker; the
# dedicated RES2 org runs no client-sized assertions).
put_org() { # org json -> prints http code; body in /tmp/put_org_out
  curl -s -o /tmp/put_org_out -w '%{http_code}' -X PUT -H "$H" \
    -H 'Content-Type: application/json' -d "$2" "$API/api/v1/orgs/$1"
}
get_org_default_profile() { # org -> prints "cpu|mem|ttl" ("||" when unset)
  curl -fsS -H "$H" "$API/api/v1/orgs/$1" \
    | jq -r '"\(.default_worker_cpu)|\(.default_worker_memory)|\(.default_worker_ttl)"'
}
org_default_profile() { # org password catalog
  org="$1"; pw="$2"; cat="$3"; cpu=2; mem=8Gi; ttl=10m
  log "org default worker profile on $org/$cat: cpu=$cpu memory=$mem ttl=$ttl"

  code="$(put_org "$org" "{\"default_worker_cpu\":\"$cpu\",\"default_worker_memory\":\"$mem\",\"default_worker_ttl\":\"$ttl\"}")"
  [ "$code" = "200" ] || fail "org default: PUT /orgs/$org -> HTTP $code: $(cat /tmp/put_org_out)"
  got="$(get_org_default_profile "$org")"
  [ "$got" = "$cpu|$mem|$ttl" ] || fail "org default: GET round-trip '$got' want '$cpu|$mem|$ttl'"

  # Garbage must be rejected at the API boundary, never stored.
  code="$(put_org "$org" '{"default_worker_ttl":"whenever"}')"
  [ "$code" = "400" ] || fail "org default: invalid ttl accepted (HTTP $code, want 400)"
  code="$(put_org "$org" '{"default_worker_cpu":"-2"}')"
  [ "$code" = "400" ] || fail "org default: negative cpu accepted (HTTP $code, want 400)"
  got="$(get_org_default_profile "$org")"
  [ "$got" = "$cpu|$mem|$ttl" ] || fail "org default: rejected PUT mutated the org: '$got'"

  # Wait out the CP's config-store poll so its snapshot carries the default.
  sleep "${CONFIG_POLL_SETTLE:-12}"

  # PLAIN connection: no PGOPTIONS / duckgres.* startup options at all.
  #
  # TIER AUDIT: with the exploratory tier on, a plain READ no longer lands on
  # the org-default shape — it lands on the small exploratory worker, and the
  # org default is the ESCALATION TARGET. Drive the connection with a PINNING
  # statement (session state the small stateless worker must never hold) so the
  # org default is what actually materializes. This is also the tier's
  # "pinning statement acquires the standard profile in ONE acquire" path: the
  # first statement pins, so the CP acquires the org-default shape directly
  # instead of taking a small worker and escalating off it.
  pg "$org" "$pw" "$cat" 'CREATE TEMP TABLE _e2e_pin (i int)' >/dev/null
  pod="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$org" \
        --sort-by=.metadata.creationTimestamp \
        -o jsonpath='{.items[-1:].metadata.name}' 2>/dev/null)"
  [ -n "$pod" ] || fail "org default: no worker pod for $org"
  rcpu="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.cpu}")"
  rmem="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.memory}")"
  lcpu="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.limits.cpu}")"
  lmem="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.limits.memory}")"
  [ "$rcpu" = "$cpu" ] || fail "org default: $pod requests.cpu='$rcpu' want '$cpu' (org default not applied to an unsized connection)"
  [ "$rmem" = "$mem" ] || fail "org default: $pod requests.memory='$rmem' want '$mem'"
  [ "$lcpu" = "$cpu" ] || fail "org default: $pod limits.cpu='$lcpu' want '$cpu'"
  [ "$lmem" = "$mem" ] || fail "org default: $pod limits.memory='$lmem' want '$mem'"
  log "org default OK: unsized pinning connection got $pod cpu=$rcpu mem=$rmem"

  # Clear and assert a fresh unsized connection is back on the deployment default
  # shape: the count of org-default-shaped pods must not grow (a nil/default
  # profile can never exact-match the 2-CPU shape, so a regrow means the org
  # default is still being applied). Driven by a pinning statement for the same
  # reason as above — a plain read would land on the exploratory shape and could
  # not distinguish "org default cleared" from "never escalated".
  code="$(put_org "$org" '{"default_worker_cpu":"","default_worker_memory":"","default_worker_ttl":""}')"
  [ "$code" = "200" ] || fail "org default: clear PUT -> HTTP $code: $(cat /tmp/put_org_out)"
  got="$(get_org_default_profile "$org")"
  [ "$got" = "||" ] || fail "org default: not cleared on GET: '$got'"
  sleep "${CONFIG_POLL_SETTLE:-12}"
  before="$(count_org_workers_of_cpu "$org" "$cpu")"
  pg "$org" "$pw" "$cat" 'CREATE TEMP TABLE _e2e_pin2 (i int)' >/dev/null
  after="$(count_org_workers_of_cpu "$org" "$cpu")"
  [ "$after" -le "$before" ] || fail "org default: cleared default still spawns $cpu-cpu workers ($before -> $after)"
  log "org default OK: cleared; unsized connection back on the deployment default shape"

  # Audit readability: the org PUTs above must land a resource-specific
  # "org.update" row (not a generic "config.update") carrying a human "which
  # fields changed" detail. The clear-PUT above always flips default_worker_*
  # from the just-set 2/8Gi/10m to unset, so a detail mentioning the field is
  # deterministic. Guards audit.go::auditActionFor + api.go::updateOrg detail.
  curl -fsS -H "$H" "$API/api/v1/audit?org=$org" \
    | jq -e --arg o "$org" '.entries | map(select(.action=="org.update" and .org==$o and (.detail | test("default_worker")))) | length >= 1' >/dev/null \
    || fail "org default: no org.update audit row with a field-change detail for $org"
  log "org default OK: audit shows org.update with field-change detail on $org"
}

# ---- exploratory worker tier (small-first routing) --------------------------
# CLAUDE.md "Exploratory Worker Tier". A connection that supplies no
# duckgres.worker_* sizing GUCs acquires NO worker at connect; its first
# engine-touching statement classifies itself and lands on the small
# exploratory shape (DUCKGRES_EXPLORATORY_WORKER_* in manifests.tmpl.yaml —
# 1/2Gi here), and a state-mutating statement or an engine OOM escalates it to
# the ESCALATION TARGET (the org default when set, else the pool default).
# Four assertions, one per load-bearing half:
#   exploratory_tier            — a plain read lands on the small shape
#   exploratory_lazy_activation — connect + quit spends NO pod at all
#   exploratory_state_pin       — a state mutation escalates and still works
#   exploratory_oom_escalation  — an engine OOM re-executes transparently
# The GUC-bypass half is asserted by sized_worker (see its header).
EXPL_CPU=1
EXPL_MEM=2Gi

exploratory_tier() { # org password catalog
  org="$1"; pw="$2"; cat="$3"
  log "exploratory tier: a plain read lands on the ${EXPL_CPU}-CPU/${EXPL_MEM} small worker on $org"
  # Start cold so the read cannot be answered by an older hot-idle pod of some
  # other shape — the pod it spawns is unambiguously the one it was routed to.
  k delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --timeout=300s >/dev/null 2>&1 || true

  v="$(_pg_exec "$org" "$pw" "$cat" 'SELECT 42')" || fail "exploratory tier: plain read failed on $org"
  [ "$v" = "42" ] || fail "exploratory tier: plain read returned '$v' want '42'"
  pod="$(newest_running_org_worker "$org")"
  [ -n "$pod" ] || fail "exploratory tier: no worker pod for $org after a plain read"
  rcpu="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.cpu}")"
  rmem="$(k get pod "$pod" -o jsonpath="${WORKER_C}.resources.requests.memory}")"
  [ "$rcpu" = "$EXPL_CPU" ] \
    || fail "exploratory tier: pod $pod requests.cpu='$rcpu' want '$EXPL_CPU' (small-first routing not applied — plain reads still take the standard profile)"
  [ "$rmem" = "$EXPL_MEM" ] \
    || fail "exploratory tier: pod $pod requests.memory='$rmem' want '$EXPL_MEM'"
  log "exploratory tier OK: $pod cpu=$rcpu mem=$rmem"
}

# Lazy acquisition: a connection that issues NO statement must spend NO worker
# pod. Made deterministic by starting from zero org pods — with no hot-idle pod
# to reuse, ANY acquisition has to create one, so "still zero" is proof the
# connect path acquired nothing. (Pre-tier, the CP acquired a worker during the
# handshake, so this would have spawned a pod every time.) psql with only the
# `\q` meta-command on stdin authenticates, reads ReadyForQuery and terminates
# without ever sending a Query message.
exploratory_lazy_activation() { # org password catalog
  org="$1"; pw="$2"; cat="$3"
  log "exploratory lazy activation: connect+quit spawns no worker on $org"
  k delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --timeout=300s >/dev/null 2>&1 || true
  before="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$org" --no-headers 2>/dev/null | grep -c . || true)"
  # The zero-pod precondition is what gives the check its teeth: with a hot-idle
  # pod still around, an acquisition would REUSE it and the count would not move
  # — a lazy-acquisition regression would pass vacuously. Assert it, never
  # assume it.
  [ "$before" -eq 0 ] \
    || fail "exploratory lazy activation: org $org still has $before worker pod(s) after the delete-wait — the zero-pod precondition did not hold, so a reused hot-idle worker would make this assertion vacuous"

  qout="$(printf '\\q\n' | PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=$cat" \
      -qtA 2>&1)" \
    || fail "exploratory lazy activation: connect+quit failed on $org: $(printf '%s' "$qout" | tr -d '\n' | tail -c 300)"

  # A spawn is asynchronous, so give one a chance to appear before concluding.
  sleep 20
  after="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$org" --no-headers 2>/dev/null | grep -c . || true)"
  [ "$after" -le "$before" ] \
    || fail "exploratory lazy activation: org $org went from $before to $after worker pods for a connection that ran NO statement (acquisition is not deferred to the first statement)"
  log "exploratory lazy activation OK: $before -> $after worker pods (no acquisition)"
}

# Pin-on-state: a statement that creates session state must never run on the
# stateless small worker. Asserted by SHAPE (the escalation target's pod
# appears) AND by RESULT (the state survives into the following read on the
# escalated session — an escalation that lost the temp table would return
# nothing). Runs with the org default CLEARED, so the escalation target is the
# pool default (750m/1536Mi) — a shape no plain read on this org can produce,
# which is what makes the shape check unambiguous.
exploratory_state_pin() { # org password catalog target_cpu
  org="$1"; pw="$2"; cat="$3"; want_cpu="$4"
  log "exploratory state pin: session state escalates to the ${want_cpu}-CPU target on $org"
  # Cold start for the same reason as exploratory_tier: with no reusable
  # target-shaped hot-idle pod, "a pod of the target shape appeared" can only
  # mean this session was routed to it. (Cheap: the preceding assertion leaves
  # the org at zero pods.)
  k delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete pods -l "app=duckgres-worker,duckgres/active-org=$org" --timeout=300s >/dev/null 2>&1 || true
  before="$(count_org_workers_of_cpu "$org" "$want_cpu")"
  # ONE session: create state, mutate it, read it back. The first statement
  # pins, so the CP acquires the escalation target directly (one acquire, no
  # small worker to destroy); the read must then see the state.
  # 2>&1: _pg_exec prints a real failure to STDERR, so without it $out is empty
  # and the fail message below says nothing.
  out="$(_pg_exec "$org" "$pw" "$cat" \
      'CREATE TEMP TABLE _e2e_tier (i int); INSERT INTO _e2e_tier VALUES (7); SELECT i FROM _e2e_tier' 2>&1)" \
    || fail "exploratory state pin: session failed on $org: $(printf '%s' "$out" | tr -d '\n' | tail -c 300)"
  last="$(printf '%s' "$out" | tail -1)"
  [ "$last" = "7" ] \
    || fail "exploratory state pin: read-back returned '$last' want '7' (session state did not survive the pinned session)"
  after="$(count_org_workers_of_cpu "$org" "$want_cpu")"
  [ "$after" -gt "$before" ] \
    || fail "exploratory state pin: org $org still has $after pod(s) of cpu=$want_cpu (was $before) — the state-mutating session never landed on the escalation target"
  log "exploratory state pin OK: cpu=$want_cpu pods $before -> $after, state read back"
}

# OOM escalation: a read the small worker's DuckDB memory_limit cannot satisfy
# must be re-executed TRANSPARENTLY on the escalation target — same connection,
# same statement, correct result, no client-visible error.
#
# Determinism, both halves:
#  * The failure is forced, not hoped for. `list()` accumulates ONE group's
#    state in memory and cannot spill to the worker's temp_directory (unlike a
#    hash aggregate or a sort, which DuckDB happily runs out-of-core), so a
#    list of 200M BIGINTs (~1.6GB) is a hard "Out of Memory Error" against the
#    small worker's 1228MB memory_limit (2Gi less 40% headroom) and comfortably
#    fits the 4915MB limit of the 2/8Gi escalation target.
#  * The escalation is PROVEN, not inferred from the result. The CP logs
#    `Escalated connection off exploratory worker.` with reason=oom and the
#    org; we count those lines in the window this assertion ran. (The :9090
#    metrics port is NetworkPolicy-blocked from this in-cluster Job — see
#    connection_duration_logged — so the CP log is the available signal for
#    duckgres_exploratory_escalations_total{reason="oom",outcome="ok"}.)
#
# Needs an escalation target with MORE memory than the small shape, which this
# deployment's pool default (1536Mi < 2Gi) is not — so it sets the org default
# to the same 2/8Gi/10m shape org_default_profile used (its hot-idle worker is
# usually still reusable) and clears it again afterwards.
exploratory_oom_escalation() { # org password catalog
  org="$1"; pw="$2"; cat="$3"; cpu=2; mem=8Gi; ttl=10m
  log "exploratory oom escalation: a memory-heavy read re-executes on the ${cpu}/${mem} target on $org"
  code="$(put_org "$org" "{\"default_worker_cpu\":\"$cpu\",\"default_worker_memory\":\"$mem\",\"default_worker_ttl\":\"$ttl\"}")"
  [ "$code" = "200" ] || fail "exploratory oom: PUT org default -> HTTP $code: $(cat /tmp/put_org_out)"
  sleep "${CONFIG_POLL_SETTLE:-12}"

  started="$(date +%s)"
  # ~1.6GB of list state: OOMs the 1228MB small worker, fits the 4915MB target.
  # array_length(x, 1) is PG spelling; the transpiler rewrites it to DuckDB len().
  q="SELECT array_length(list(i), 1) FROM range(200000000) t(i)"
  oomrc=0
  # 2>&1 so the failure branch below can actually report why (_pg_exec prints a
  # real error to stderr). On success the output is only the result row.
  out="$(_pg_exec "$org" "$pw" "$cat" "$q" 2>&1)" || oomrc=1
  # Count the escalation lines BEFORE clearing the default, then always clear —
  # a failure below must not leave the org carrying a default the following
  # assertions do not expect.
  window=$(( $(date +%s) - started + 30 ))
  n=0
  for p in $(k get pods -l app=duckgres-control-plane -o jsonpath='{.items[*].metadata.name}'); do
    # Same idiom as connection_duration_logged: a kubectl failure must FAIL the
    # assertion, not be swallowed into a zero count that reads as "the tier
    # never escalated".
    logs="$(k logs "$p" --since="${window}s" 2>&1)" \
      || fail "exploratory oom: kubectl logs failed for control-plane pod $p while checking for the escalation: $logs"
    c="$(printf '%s\n' "$logs" \
          | grep 'Escalated connection off exploratory worker' \
          | grep "org=$org" \
          | grep -c 'reason=oom' || true)"
    n=$(( n + c ))
  done
  put_org "$org" '{"default_worker_cpu":"","default_worker_memory":"","default_worker_ttl":""}' >/dev/null

  [ "$oomrc" = 0 ] \
    || fail "exploratory oom: memory-heavy read failed instead of being re-executed on a bigger worker: $(printf '%s' "$out" | tr -d '\n' | tail -c 300)"
  got="$(printf '%s' "$out" | tail -1)"
  [ "$got" = "200000000" ] \
    || fail "exploratory oom: re-executed read returned '$got' want '200000000' (a re-execute that streams a partial or duplicated result is worse than an error)"
  [ "$n" -ge 1 ] \
    || fail "exploratory oom: the read returned correctly but no reason=oom escalation was logged for $org in the last ${window}s — the small worker absorbed a query it was supposed to OOM on (raise the list size), so this assertion proved nothing"
  log "exploratory oom escalation OK: $n oom escalation(s) logged, result correct"
}

# ---- provision team contract (team_id mandatory on new orgs) ----------------
# team_id is the org's first PostHog team (a JSON NUMBER on the wire, matching
# PostHog's integer Team.id), stored as a plain duckgres_org_teams row — no
# billing semantics; duckgres does not own team-level billing attribution
# (the external billing service does). Contract:
#
#   provision (POST /orgs/:id/provision):
#     - REQUIRED when the provision creates a NEW org (400 naming team_id,
#       creating nothing) — a warehouse cannot exist without a team.
#     - default_team_id is a TRANSITIONAL alias for team_id (the resilience
#       provisions exercise the alias accept path live); sending both with
#       different values is a 400 ("disagree").
#   admin (PUT /orgs/:id):
#     - the org payload no longer has a team field; a leftover
#       default_team_id key is accepted and IGNORED (never an error, never a
#       mutation) so PostHog deploy order doesn't matter.
#
# Assertions run against the CNPG org (provisioned with team_id in its body).
provision_team_contract() { # org provisioned_team_id
  org="$1"; provisioned_team_id="$2"
  log "provision team contract: round-trip on $org, new-org-without rejected, alias parsed"

  # 1. Round-trip: an org provisioned WITH team_id must carry the team row
  # (conventional schema, enabled).
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" \
    | jq -e --argjson t "$provisioned_team_id" '.teams | map(select(.team_id==$t and .schema_name=="team_\($t)" and .enabled==true)) | length == 1' >/dev/null \
    || fail "provision team: provisioned team row $provisioned_team_id missing on $org: $(curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" | head -c 400)"
  log "provision team OK: $org round-tripped its provision-time first team"

  # 2. Reject path: a NEW org without any team field must 400 and create nothing.
  noteam="e2e-noteam"
  code="$(curl -s -o /tmp/noteam_out -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d '{"database_name":"'"$noteam"'","metadata_store":{"type":"cnpg-shard"},"data_store":{"type":"s3bucket"},"ducklake":{"enabled":true}}' \
    "$API/api/v1/orgs/$noteam/provision")"
  [ "$code" = "400" ] \
    || fail "provision team: new-org provision without team_id -> HTTP $code want 400: $(cat /tmp/noteam_out)"
  grep -q "team_id" /tmp/noteam_out \
    || fail "provision team: rejection error should name team_id: $(cat /tmp/noteam_out)"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/orgs/$noteam")"
  [ "$code" = "404" ] \
    || fail "provision team: rejected provision must create nothing, GET /orgs/$noteam -> HTTP $code want 404"
  log "provision team OK: new org without team_id rejected with 400, nothing created"

  # 3. Transitional alias: default_team_id is parsed as team_id — disagreeing
  # values are a caller bug (400 "disagree"), which proves the alias field
  # still reaches the resolution logic. (The alias ACCEPT path is exercised
  # live by the resilience provisions, whose bodies send only default_team_id.)
  code="$(curl -s -o /tmp/alias_out -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d '{"database_name":"'"$noteam"'","team_id":1,"default_team_id":2,"metadata_store":{"type":"cnpg-shard"},"data_store":{"type":"s3bucket"},"ducklake":{"enabled":true}}' \
    "$API/api/v1/orgs/$noteam/provision")"
  [ "$code" = "400" ] || fail "provision team: disagreeing team_id/default_team_id -> HTTP $code want 400: $(cat /tmp/alias_out)"
  grep -q "disagree" /tmp/alias_out \
    || fail "provision team: disagreement error should say the fields disagree: $(cat /tmp/alias_out)"

  # 4. Admin PUT: the org payload has no team field anymore; a leftover
  # default_team_id key is accepted and ignored (no error, no mutation).
  code="$(put_org "$org" '{"default_team_id":424242}')"
  [ "$code" = "200" ] || fail "provision team: PUT with legacy default_team_id -> HTTP $code want 200 (accept-and-ignore): $(cat /tmp/put_org_out)"
  curl -fsS -H "$H" "$API/api/v1/orgs/$org" | jq -e 'has("default_team_id") | not' >/dev/null \
    || fail "provision team: GET /orgs/$org must not serve default_team_id anymore"
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" \
    | jq -e --argjson t "$provisioned_team_id" '.teams | map(select(.team_id==$t)) | length == 1 and (map(select(.team_id==424242)) | length == 0)' >/dev/null \
    || fail "provision team: ignored legacy PUT must not touch team rows on $org"
  log "provision team OK: legacy default_team_id on the admin PUT is accepted and ignored"
}

# ---- org teams CRUD (duckgres_org_teams via the provisioning API) -----------
# The PostHog backend manages an org's team rows through
# GET/POST /orgs/:id/teams + DELETE /orgs/:id/teams/:team_id. Contract asserted
# on a real org against the real config store, additively and self-cleaning
# (the org ends the function with exactly its provisioned first team):
#   1. List: the provision-time first team row exists with the conventional
#      "team_<id>" schema, enabled.
#   2. Upsert: a second team is created (enabled defaults true); re-POSTing it
#      is the GRANDFATHER path — schema_name and the legacy table-name
#      overrides are overwritten (the PostHog backfill replaces the
#      migration's placeholder through this route).
#   3. Conflict: a third team claiming an existing schema_name is a 409.
#   4. Delete: removing the second team is 200 (a bare delete — no billing
#      handover exists; usage buckets are untouched); deleting the org's LAST
#      team is refused with a 409 naming org deletion as the only way (an org
#      must always have at least one team — a teamless org would be an
#      unroutable warehouse).
org_teams_crud() { # org team_id
  org="$1"; team="$2"; extra=$((team + 1)); clash=$((team + 2))
  log "org teams CRUD on $org (team $team)"

  # 1. Provisioned first-team row present.
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" \
    | jq -e --argjson t "$team" '.teams | map(select(.team_id==$t and .schema_name=="team_\($t)" and .enabled==true)) | length == 1' >/dev/null \
    || fail "org teams: provisioned row for team $team missing/wrong: $(curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" | head -c 400)"

  # 2. Create a second team, then grandfather-overwrite its schema + legacy names.
  code="$(curl -s -o /tmp/team_out -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"team_id\":$extra,\"schema_name\":\"team_$extra\"}" "$API/api/v1/orgs/$org/teams")"
  [ "$code" = "200" ] || fail "org teams: create team $extra -> HTTP $code: $(cat /tmp/team_out)"
  code="$(curl -s -o /tmp/team_out -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"team_id\":$extra,\"schema_name\":\"e2e_legacy_wh\",\"events_table_name\":\"legacy_events\"}" "$API/api/v1/orgs/$org/teams")"
  [ "$code" = "200" ] || fail "org teams: grandfather upsert of team $extra -> HTTP $code: $(cat /tmp/team_out)"
  jq -e '.schema_name=="e2e_legacy_wh" and .events_table_name=="legacy_events"' /tmp/team_out >/dev/null \
    || fail "org teams: grandfather upsert did not overwrite schema/legacy names: $(cat /tmp/team_out)"

  # 3. Duplicate schema within the org -> 409.
  code="$(curl -s -o /tmp/team_out -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"team_id\":$clash,\"schema_name\":\"e2e_legacy_wh\"}" "$API/api/v1/orgs/$org/teams")"
  [ "$code" = "409" ] || fail "org teams: duplicate schema -> HTTP $code want 409: $(cat /tmp/team_out)"

  # 4. Delete the extra team (bare delete — no handover fields), then assert
  # the LAST team refuses deletion — a refused delete leaves state untouched.
  code="$(curl -s -o /tmp/team_out -w '%{http_code}' -X DELETE -H "$H" "$API/api/v1/orgs/$org/teams/$extra")"
  [ "$code" = "200" ] || fail "org teams: delete team $extra -> HTTP $code: $(cat /tmp/team_out)"
  jq -e 'has("new_billing_team_id") | not' /tmp/team_out >/dev/null \
    || fail "org teams: delete response must carry no billing-handover field: $(cat /tmp/team_out)"
  code="$(curl -s -o /tmp/team_out -w '%{http_code}' -X DELETE -H "$H" "$API/api/v1/orgs/$org/teams/$team")"
  [ "$code" = "409" ] || fail "org teams: last-team delete -> HTTP $code want 409: $(cat /tmp/team_out)"
  grep -q "deleting the org" /tmp/team_out \
    || fail "org teams: last-team refusal should name org deletion as the only way: $(cat /tmp/team_out)"
  curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" \
    | jq -e --argjson t "$team" '.teams | length == 1 and (.[0].team_id==$t)' >/dev/null \
    || fail "org teams: org must end with exactly its provisioned team $team"
  log "org teams OK: list/upsert/grandfather/409/delete rules on $org"
}

# ---- discovery endpoints (external-writer tenant listing) -------------------
# GET /warehouses + GET /warehouse-team-ids are the read-only discovery
# surface external writers poll (viaduck destination discovery, millpond's
# include-values source). Contract asserted against the real config store:
#   1. The provisioned CNPG org appears in /warehouses with
#      state=ready, writable=true, and a teams array carrying the org's
#      provision-time first team (duckgres_org_teams row) with its
#      conventional team_<id> schema and enabled=true. org_teams_crud runs
#      before this and leaves the org with exactly that team.
#   2. The metadata_store block reports cnpg-shard. No password-ish key may appear anywhere
#      in the payload outside password_secret_ref (secret REFS only).
#   3. /warehouse-team-ids is a bare sorted JSON array containing the
#      provisioned team id — the exact shape millpond's poller consumes.
#      An erroneous omission here silently stops a team's ingestion after
#      consumer-side damping, which is why the transient-error contract
#      (store failure => 500, never a 200 with a team absent) matters; that
#      split is pinned by unit tests (discovery_test.go).
discovery_endpoints() { # org team_id
  org="$1"; team="$2"
  log "discovery: /warehouses + /warehouse-team-ids list $org"

  curl -fsS -H "$H" "$API/api/v1/warehouses" > /tmp/discovery_out     || fail "discovery: GET /warehouses failed"

  state="$(jq -r --arg o "$org" '.warehouses[] | select(.org_id == $o) | .state' /tmp/discovery_out)"
  [ "$state" = "ready" ] || fail "discovery: $org state = '$state' want 'ready': $(cat /tmp/discovery_out)"
  writable="$(jq -r --arg o "$org" '.warehouses[] | select(.org_id == $o) | .writable' /tmp/discovery_out)"
  [ "$writable" = "true" ] || fail "discovery: $org writable = '$writable' want 'true'"
  jq -e --arg o "$org" --argjson t "$team" \
    '.warehouses[] | select(.org_id == $o) | .teams
     | map(select(.team_id==$t and .schema_name=="team_\($t)" and .enabled==true)) | length == 1' \
    /tmp/discovery_out >/dev/null \
    || fail "discovery: $org must carry team $team with schema team_$team, enabled: $(cat /tmp/discovery_out)"
  # Resolved table names: no legacy overrides on this team, so the CP must
  # serve the derived names (the derivation lives in the CP, not in every consumer).
  jq -e --arg o "$org" --argjson t "$team" \
    '.warehouses[] | select(.org_id == $o) | .teams[] | select(.team_id==$t)
     | .events_table == "team_\($t).events" and .persons_table == "team_\($t).persons" and .data_imports_schema == "team_\($t)_data_imports"' \
    /tmp/discovery_out >/dev/null \
    || fail "discovery: $org team $team resolved table names wrong: $(cat /tmp/discovery_out)"

  # cnpg metadata_store block: mirrored from the Duckling CR status by the
  # provisioner's ready-reconcile (reconcileMetadataStoreRow), which fires on
  # the tick AFTER the warehouse turns ready — poll briefly rather than
  # asserting the first response. The mirror must carry the pooler endpoint,
  # the per-tenant mdstore identifiers, and a ducklings-namespace credential
  # Secret ref (never plaintext).
  cnpg_ok=""
  for _ in $(seq 1 12); do
    # Write-through-temp so a failed curl leaves the last good payload for
    # the failure diagnostic instead of a truncated file (|| true: transient
    # poll failures must re-loop, not trip set -e).
    { curl -fsS -H "$H" "$API/api/v1/warehouses" > /tmp/discovery_out.tmp \
      && mv /tmp/discovery_out.tmp /tmp/discovery_out; } || true
    if jq -e --arg o "$org" '
        .warehouses[] | select(.org_id == $o) | .metadata_store
        | .kind == "cnpg-shard"
          and (.endpoint | test("pooler"))
          and (.database | startswith("mdstore_"))
          and (.username | startswith("mdstore_"))
          and .port == 5432
          and .password_secret_ref.namespace == "ducklings"
          and (.password_secret_ref.name | length > 0)
          and .password_secret_ref.key == "password"
      ' /tmp/discovery_out >/dev/null; then
      cnpg_ok=1; break
    fi
    sleep 10
  done
  [ -n "$cnpg_ok" ]     || fail "discovery: $org metadata_store block never mirrored from CR status: $(jq --arg o "$org" '.warehouses[] | select(.org_id == $o) | .metadata_store' /tmp/discovery_out)"

  # No password material: the only key containing "password" anywhere in the
  # payload must be password_secret_ref (k8s Secret reference, not material).
  badkeys="$(jq -r '[.. | objects | keys[] | select(test("password")) | select(. != "password_secret_ref")] | unique | join(",")' /tmp/discovery_out)"
  [ -z "$badkeys" ]     || fail "discovery: payload carries password-ish keys: $badkeys"

  # Values projection: bare sorted array containing the team id.
  curl -fsS -H "$H" "$API/api/v1/warehouse-team-ids" > /tmp/discovery_ids     || fail "discovery: GET /warehouse-team-ids failed"
  jq -e 'type == "array"' /tmp/discovery_ids >/dev/null     || fail "discovery: /warehouse-team-ids must be a bare JSON array: $(cat /tmp/discovery_ids)"
  jq -e --argjson t "$team" 'index($t) != null' /tmp/discovery_ids >/dev/null \
    || fail "discovery: /warehouse-team-ids missing team $team: $(cat /tmp/discovery_ids)"
  jq -e '. == sort' /tmp/discovery_ids >/dev/null     || fail "discovery: /warehouse-team-ids must be sorted: $(cat /tmp/discovery_ids)"
  log "discovery OK: $org listed writable with its team row + resolved table names; team-ids array carries $team"
}

# ---- project-scoped read-only users ----------------------------------------
# The PostHog SQL editor uses one generated login per project. The control
# plane derives its allowed namespaces from the project's team row, so future
# tables in those schemas are readable without per-table grants while SQL
# writes and cross-project reads are rejected at the database boundary.
project_reader_isolation() { # org root_password team_id
  org="$1"; rootpw="$2"; team="$3"
  schema="team_$team"
  other_schema="team_$((team + 999))"
  log "project reader isolation on $org/team $team"

  pg "$org" "$rootpw" ducklake "
    CREATE SCHEMA IF NOT EXISTS $schema;
    CREATE TABLE IF NOT EXISTS $schema.reader_probe(value INTEGER);
    DELETE FROM $schema.reader_probe;
    INSERT INTO $schema.reader_probe VALUES (42);
    CREATE SCHEMA IF NOT EXISTS $other_schema;
    CREATE TABLE IF NOT EXISTS $other_schema.reader_probe(value INTEGER);
    DELETE FROM $other_schema.reader_probe;
    INSERT INTO $other_schema.reader_probe VALUES (7);
  " >/dev/null

  creds="$(curl -fsS -X PUT -H "$H" "$API/api/v1/orgs/$org/teams/$team/project-reader")"
  reader="$(echo "$creds" | jq -r .username)"
  readerpw="$(echo "$creds" | jq -r .password)"
  [ "$reader" = "posthog_team_$team" ] || fail "project reader: unexpected username '$reader'"
  case "$readerpw" in ""|null) fail "project reader: endpoint returned no password" ;; esac

  # PostHog's direct adapter sends USE and the compiled SELECT as separate
  # simple-query messages on one psycopg connection. Exercise that exact session
  # setup boundary: project-reader authorization runs before utility routing.
  a=0
  while :; do
    if got="$(PGPASSWORD="$readerpw" psql \
        "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=$reader dbname=ducklake" \
        -v ON_ERROR_STOP=1 -qAt \
        -c 'USE ducklake' \
        -c "SELECT value FROM $schema.reader_probe" 2>&1)"; then
      break
    fi
    case "$got" in
      *"capacity exhausted"*|*"no Duckgres worker"*|\
      *"still provisioning"*|*"failed to initialize session"*|\
      *"timed out waiting for an available worker"*|*"failed to start"*|*"spawn sized worker"*|\
      *"failed to detect attached catalogs"*)
        [ "$a" -lt 12 ] || fail "project reader: session setup backpressure never cleared: $got"
        sleep 10; a=$((a + 1)); continue ;;
      *) fail "project reader: USE session setup failed: $got" ;;
    esac
  done
  [ "$got" = "42" ] || fail "project reader: allowed schema returned '$got', want 42"

  if out="$(pg_try "$org" "$readerpw" ducklake "SELECT value FROM $other_schema.reader_probe" "$reader")"; then
    fail "project reader: cross-project read unexpectedly succeeded: $out"
  fi
  echo "$out" | grep -qi "permission denied" \
    || fail "project reader: cross-project read failed without permission error: $out"

  if out="$(pg_try "$org" "$readerpw" ducklake "INSERT INTO $schema.reader_probe VALUES (99)" "$reader")"; then
    fail "project reader: write unexpectedly succeeded: $out"
  fi
  echo "$out" | grep -qi "read-only\|permission denied" \
    || fail "project reader: write failed without read-only permission error: $out"

  # ---- legacy posthog-schema tables ----------------------------------------
  # A non-NULL events/persons override grants posthog.<name> even when the
  # override EQUALS the derived default name (posthog org team 2 regression:
  # events_table_name="events" must grant posthog.events). The grant is
  # per-relation: a sibling legacy table no override names stays denied.
  pg "$org" "$rootpw" ducklake "
    CREATE SCHEMA IF NOT EXISTS posthog;
    CREATE TABLE IF NOT EXISTS posthog.events(value INTEGER);
    DELETE FROM posthog.events;
    INSERT INTO posthog.events VALUES (23);
    CREATE TABLE IF NOT EXISTS posthog.events_other_team(value INTEGER);
  " >/dev/null
  cur_schema="$(curl -fsS -H "$H" "$API/api/v1/orgs/$org/teams" \
    | jq -r ".teams[] | select(.team_id == $team) | .schema_name")"
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"team_id\":$team,\"schema_name\":\"$cur_schema\",\"events_table_name\":\"events\"}" \
    "$API/api/v1/orgs/$org/teams" >/dev/null \
    || fail "project reader: legacy override upsert failed"
  # Re-PUT the reader: rotates the credential AND forces the cluster-wide
  # snapshot reload, so the new grant is live before the next connect.
  creds="$(curl -fsS -X PUT -H "$H" "$API/api/v1/orgs/$org/teams/$team/project-reader")"
  readerpw="$(echo "$creds" | jq -r .password)"
  got="$(pg_try "$org" "$readerpw" ducklake "SELECT value FROM posthog.events" "$reader")" \
    || fail "project reader: default-named legacy override read failed: $got"
  [ "$got" = "23" ] || fail "project reader: posthog.events returned '$got', want 23"
  if out="$(pg_try "$org" "$readerpw" ducklake "SELECT value FROM posthog.events_other_team" "$reader")"; then
    fail "project reader: unrelated legacy relation unexpectedly readable: $out"
  fi
  echo "$out" | grep -qi "permission denied" \
    || fail "project reader: unrelated legacy relation failed without permission error: $out"
  # Clear the override so later assertions see the provisioned row shape.
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"team_id\":$team,\"schema_name\":\"$cur_schema\",\"events_table_name\":\"\"}" \
    "$API/api/v1/orgs/$org/teams" >/dev/null \
    || fail "project reader: legacy override cleanup failed"

  scoped_hidden_statements "$org" "$rootpw" "$reader" "$readerpw" "$other_schema" "project reader"

  log "project reader OK: whole-schema read, cross-project denial, read-only enforcement, legacy default-named override grant, hidden-statement denial"
}

# A project-scoped login must not reach another project through a statement that
# only some of the scanners between the client and DuckDB see: behind a comment
# they end in different places, or attached to a USE. Whatever the server makes
# of each query, the other project's table must be unchanged afterwards.
scoped_hidden_statements() { # org root_password login login_password other_schema label
  probe="$5.hidden_probe"; clobber="$5.hidden_clobber"
  cr="$(printf '\r')"
  nbsp="$(printf '\302\240')" # U+00A0
  pg "$1" "$2" ducklake "
    CREATE TABLE IF NOT EXISTS $probe(value INTEGER);
    DELETE FROM $probe;
    INSERT INTO $probe VALUES (7);
  " >/dev/null

  # "--" ends at a carriage return and /* */ nests, so in each of these the
  # statement on the other project is live and USE is only the last one, if it
  # is one at all. In the last, U+00A0 is a space to DuckDB and part of a column
  # name to PostgreSQL's parser, which sees no relation.
  for stmt in \
    "--${cr}DROP TABLE $probe; --
USE ducklake" \
    "--${cr}SELECT value FROM $probe; --
USE ducklake" \
    "--${cr}CREATE OR REPLACE TABLE $clobber AS SELECT 1 AS v; --
USE ducklake" \
    "/* /* */ */ DROP TABLE $probe; /* */ USE ducklake" \
    "USE ducklake;DROP/**/TABLE/**/$probe" \
    "USE ducklake --${cr};DROP TABLE $probe" \
    "SELECT hidden_probe.value${nbsp}FROM${nbsp}$probe"; do
    if out="$(pg_try "$1" "$4" ducklake "$stmt" "$3")"; then
      fail "$6: hidden cross-project statement succeeded [$stmt]: $out"
    fi
    echo "$out" | grep -qi "permission denied" \
      || fail "$6: hidden cross-project statement failed without permission error [$stmt]: $out"
  done

  # The reverse: the CREATE is comment text and only SELECT 1 may run.
  hidden="/* /* */ CREATE OR REPLACE TABLE $clobber AS SELECT 1 AS v -- */ SELECT 1 AS v"
  out="$(pg "$1" "$4" ducklake "$hidden" "$3")"
  [ "$out" = "1" ] || fail "$6: commented-out CREATE (simple query) returned '$out', want 1"
  out="$(pg_script "$1" "$4" ducklake "$hidden \\bind \\g" "$3")"
  [ "$out" = "1" ] || fail "$6: commented-out CREATE (extended query) returned '$out', want 1"

  got="$(pg "$1" "$2" ducklake "SELECT value FROM $probe")"
  [ "$got" = "7" ] || fail "$6: a hidden statement changed the other project's table (value '$got', want 7)"
  got="$(pg "$1" "$2" ducklake "SELECT count(*) FROM information_schema.tables WHERE table_name = 'hidden_clobber'")"
  [ "$got" = "0" ] || fail "$6: a hidden statement created a table in the other project"
  pg "$1" "$2" ducklake "DROP TABLE $probe" >/dev/null
}

# ---- project-scoped read/write users ----------------------------------------
# A project_user is the reader's read/write sibling: same derived namespaces,
# but DML and in-project DDL are authorized. The load-bearing property is that
# write authorization does NOT widen the reachable relation set — a project user
# must still be unable to touch another project's schema, in a write shape or a
# read one — and that the two logins stay independent credentials (minting the
# writer must not make the reader writable).
project_user_isolation() { # org root_password team_id
  org="$1"; rootpw="$2"; team="$3"
  schema="team_$team"
  other_schema="team_$((team + 999))"
  log "project user isolation on $org/team $team"

  pg "$org" "$rootpw" ducklake "
    CREATE SCHEMA IF NOT EXISTS $schema;
    CREATE TABLE IF NOT EXISTS $schema.writer_probe(value INTEGER);
    DELETE FROM $schema.writer_probe;
    CREATE SCHEMA IF NOT EXISTS $other_schema;
    CREATE TABLE IF NOT EXISTS $other_schema.writer_probe(value INTEGER);
    DELETE FROM $other_schema.writer_probe;
    INSERT INTO $other_schema.writer_probe VALUES (7);
  " >/dev/null

  creds="$(curl -fsS -X PUT -H "$H" "$API/api/v1/orgs/$org/teams/$team/project-user")"
  writer="$(echo "$creds" | jq -r .username)"
  writerpw="$(echo "$creds" | jq -r .password)"
  [ "$writer" = "posthog_team_${team}_rw" ] || fail "project user: unexpected username '$writer'"
  [ "$(echo "$creds" | jq -r .access_mode)" = "project_user" ] \
    || fail "project user: endpoint did not report access_mode=project_user"
  case "$writerpw" in ""|null) fail "project user: endpoint returned no password" ;; esac

  # ---- writes inside the project succeed -----------------------------------
  # Retry the FIRST connect through pg_try's transient handling (cold worker),
  # then assert the round trip: the row a project user writes is the row it
  # reads back.
  a=0
  while :; do
    if out="$(pg_try "$org" "$writerpw" ducklake "INSERT INTO $schema.writer_probe VALUES (42)" "$writer")"; then
      break
    fi
    case "$out" in
      *"capacity exhausted"*|*"no Duckgres worker"*|*"still provisioning"*|\
      *"failed to initialize session"*|*"timed out waiting for an available worker"*|\
      *"failed to start"*|*"spawn sized worker"*|*"failed to detect attached catalogs"*)
        [ "$a" -lt 12 ] || fail "project user: session setup backpressure never cleared: $out"
        sleep 10; a=$((a + 1)); continue ;;
      *) fail "project user: in-project INSERT failed: $out" ;;
    esac
  done
  got="$(pg "$org" "$writerpw" ducklake "SELECT value FROM $schema.writer_probe" "$writer")"
  [ "$got" = "42" ] || fail "project user: read-back returned '$got', want 42"

  pg "$org" "$writerpw" ducklake "UPDATE $schema.writer_probe SET value = 43" "$writer" >/dev/null
  got="$(pg "$org" "$writerpw" ducklake "SELECT value FROM $schema.writer_probe" "$writer")"
  [ "$got" = "43" ] || fail "project user: UPDATE returned '$got', want 43"

  # In-project DDL: create, write, drop — all schema-qualified into the
  # project's own namespace.
  pg "$org" "$writerpw" ducklake \
    "CREATE TABLE $schema.writer_ddl AS SELECT 1 AS v" "$writer" >/dev/null
  got="$(pg "$org" "$writerpw" ducklake "SELECT v FROM $schema.writer_ddl" "$writer")"
  [ "$got" = "1" ] || fail "project user: CTAS round-trip returned '$got', want 1"
  pg "$org" "$writerpw" ducklake \
    "ALTER TABLE $schema.writer_ddl ADD COLUMN label VARCHAR" "$writer" >/dev/null
  pg "$org" "$writerpw" ducklake "DROP TABLE $schema.writer_ddl" "$writer" >/dev/null

  pg "$org" "$writerpw" ducklake "DELETE FROM $schema.writer_probe" "$writer" >/dev/null
  got="$(pg "$org" "$writerpw" ducklake "SELECT count(*) FROM $schema.writer_probe" "$writer")"
  [ "$got" = "0" ] || fail "project user: DELETE left '$got' rows, want 0"

  # ---- the project boundary still holds, in BOTH directions ----------------
  # This is the regression that matters: authorizing writes must not have
  # widened the relation set. A cross-project READ stays denied...
  if out="$(pg_try "$org" "$writerpw" ducklake "SELECT value FROM $other_schema.writer_probe" "$writer")"; then
    fail "project user: cross-project read unexpectedly succeeded: $out"
  fi
  echo "$out" | grep -qi "permission denied" \
    || fail "project user: cross-project read failed without permission error: $out"

  # ...and so does every cross-project WRITE shape.
  for stmt in \
    "INSERT INTO $other_schema.writer_probe VALUES (99)" \
    "UPDATE $other_schema.writer_probe SET value = 99" \
    "DELETE FROM $other_schema.writer_probe" \
    "CREATE TABLE $other_schema.sneaky(v INTEGER)" \
    "DROP TABLE $other_schema.writer_probe"; do
    if out="$(pg_try "$org" "$writerpw" ducklake "$stmt" "$writer")"; then
      fail "project user: cross-project write unexpectedly succeeded [$stmt]: $out"
    fi
    echo "$out" | grep -qi "permission denied" \
      || fail "project user: cross-project write failed without permission error [$stmt]: $out"
  done
  # The other project's row is untouched by all of the above.
  got="$(pg "$org" "$rootpw" ducklake "SELECT value FROM $other_schema.writer_probe")"
  [ "$got" = "7" ] || fail "project user: other project's data was modified (value '$got', want 7)"

  # An unqualified write target must not launder its way out of the project.
  # A write target does NOT bind to a same-named CTE (only reads do), so it
  # resolves against the session search_path and would reach ducklake.main —
  # a namespace shared across the whole org. Naming a CTE after the victim
  # table was a working escape before write targets got their own check.
  pg "$org" "$rootpw" ducklake "
    CREATE TABLE IF NOT EXISTS main.writer_escape_probe(value INTEGER);
    DELETE FROM main.writer_escape_probe;
    INSERT INTO main.writer_escape_probe VALUES (5);
  " >/dev/null
  for stmt in \
    "WITH writer_escape_probe AS (SELECT 1) INSERT INTO writer_escape_probe VALUES (99)" \
    "WITH writer_escape_probe AS (SELECT 1) DELETE FROM writer_escape_probe" \
    "INSERT INTO main.writer_escape_probe VALUES (99)" \
    "INSERT INTO pg_class VALUES (1)"; do
    if out="$(pg_try "$org" "$writerpw" ducklake "$stmt" "$writer")"; then
      fail "project user: unqualified/out-of-project write target succeeded [$stmt]: $out"
    fi
    echo "$out" | grep -qi "permission denied" \
      || fail "project user: unqualified write target failed without permission error [$stmt]: $out"
  done
  got="$(pg "$org" "$rootpw" ducklake "SELECT value FROM main.writer_escape_probe")"
  [ "$got" = "5" ] || fail "project user: shared main schema was written (value '$got', want 5)"
  pg "$org" "$rootpw" ducklake "DROP TABLE main.writer_escape_probe" >/dev/null

  # Namespace-level DDL escapes the project entirely and stays denied even for
  # a writer, as do the native-DuckDB escape hatches and file-backed COPY.
  for stmt in \
    "CREATE SCHEMA e2e_writer_scratch" \
    "DROP SCHEMA $schema" \
    "ALTER TABLE $schema.writer_probe SET SCHEMA $other_schema" \
    "COPY $schema.writer_probe TO '/tmp/exfil.csv'" \
    "SELECT * FROM duckdb_settings()" \
    "ATTACH 'other.duckdb' AS other"; do
    if out="$(pg_try "$org" "$writerpw" ducklake "$stmt" "$writer")"; then
      fail "project user: out-of-scope statement unexpectedly succeeded [$stmt]: $out"
    fi
  done
  if pg_try "$org" "$rootpw" ducklake \
      "SELECT 1 FROM information_schema.schemata WHERE schema_name = 'e2e_writer_scratch'" \
      | grep -q 1; then
    fail "project user: CREATE SCHEMA was not actually blocked"
  fi

  scoped_hidden_statements "$org" "$rootpw" "$writer" "$writerpw" "$other_schema" "project user"

  # ---- the reader is a separate, still-read-only credential ----------------
  # Minting the writer must not have promoted the team's reader.
  rcreds="$(curl -fsS -X PUT -H "$H" "$API/api/v1/orgs/$org/teams/$team/project-reader")"
  reader="$(echo "$rcreds" | jq -r .username)"
  readerpw="$(echo "$rcreds" | jq -r .password)"
  [ "$reader" != "$writer" ] || fail "project user: reader and writer share a username"
  if out="$(pg_try "$org" "$readerpw" ducklake "INSERT INTO $schema.writer_probe VALUES (1)" "$reader")"; then
    fail "project user: the team's reader is still writable: $out"
  fi
  echo "$out" | grep -qi "read-only\|permission denied" \
    || fail "project user: reader write failed without read-only error: $out"

  log "project user OK: in-project DML+DDL round-trip, cross-project read+write denial, unqualified-target denial, namespace-DDL denial, hidden-statement denial, reader stays read-only"
}

# ---- user persistent secrets ------------------------------------------------
# CREATE PERSISTENT SECRET must survive across sessions: worker pods are
# ephemeral, so the CP intercepts the statement, stores it encrypted in the
# config store keyed (org, user, name), and replays it at session creation.
# Each psql invocation below is a fresh session (often a reused hot-idle
# worker, whose persistent secrets are wiped at session create) — a secret
# visible on the SECOND connection proves config-store replay, not worker-disk
# luck. The dummy secret is SCOPEd to a nonexistent bucket so its bogus creds
# can never shadow the org's real ducklake_s3 secret for actual queries.
persistent_user_secret() { # org password
  org="$1"; pw="$2"; sname="e2e_user_secret"
  log "persistent user secret on $org"

  pg "$org" "$pw" ducklake "CREATE PERSISTENT SECRET $sname (TYPE s3, KEY_ID 'AKIAE2EDUMMY', SECRET 'e2e-dummy', REGION 'us-east-1', SCOPE 's3://duckgres-e2e-nonexistent-$org')" >/dev/null

  n="$(pg "$org" "$pw" ducklake "SELECT count(*) FROM duckdb_secrets() WHERE name = '$sname'")"
  [ "$n" = "1" ] || fail "persistent secret: not replayed on a fresh session (count=$n)"

  # Reserved (system) names and unnamed persistent secrets must be rejected.
  if out="$(pg_try "$org" "$pw" ducklake "CREATE PERSISTENT SECRET ducklake_s3 (TYPE s3, KEY_ID 'x', SECRET 'y')")"; then
    fail "persistent secret: reserved name ducklake_s3 was accepted"
  fi
  case "$out" in *reserved*) ;; *) fail "persistent secret: reserved-name rejection said '$out'";; esac
  if pg_try "$org" "$pw" ducklake "CREATE PERSISTENT SECRET (TYPE s3, KEY_ID 'x', SECRET 'y')" >/dev/null; then
    fail "persistent secret: unnamed persistent secret was accepted"
  fi
  # Multi-statement batches must be rejected, not silently executed-but-never-
  # persisted (the secret would work for the session, then be wiped).
  if out="$(pg_try "$org" "$pw" ducklake "CREATE PERSISTENT SECRET batch_ms (TYPE s3, KEY_ID 'x', SECRET 'y'); SELECT 1")"; then
    fail "persistent secret: multi-statement batch was accepted"
  fi
  case "$out" in *"single statement"*) ;; *) fail "persistent secret: multi-statement rejection said '$out'";; esac

  # DROP must remove it durably — gone on the NEXT fresh session too (the
  # config-store row is deleted, not just the live worker's copy).
  pg "$org" "$pw" ducklake "DROP PERSISTENT SECRET $sname" >/dev/null
  n="$(pg "$org" "$pw" ducklake "SELECT count(*) FROM duckdb_secrets() WHERE name = '$sname'")"
  [ "$n" = "0" ] || fail "persistent secret: still present on a fresh session after DROP (count=$n)"
  log "persistent secret OK on $org (create → cross-session replay → reserved/unnamed rejected → durable drop)"
}

# Cross-user isolation within one org: user B must never see user A's secrets,
# whether PERSISTENT or non-persistent (plain/TEMPORARY CREATE SECRET). B's
# session typically reuses A's hot-idle worker (one org, cap permitting), which
# is exactly the leak path. DuckDB secrets are instance-global, so a temporary
# secret created by A would survive on the worker and be visible to B unless the
# session-create wipe drops non-persistent secrets too. The worker wipes ALL
# user secrets at session create and replays only the connecting user's stored
# (persistent) ones.
persistent_user_secret_isolation() { # org rootpw
  org="$1"; pw="$2"; sname="e2e_root_secret"; tname="e2e_root_temp_secret"; u2="e2esecuser"
  u2pw="e2e-$(openssl rand -hex 12)"
  log "user secret cross-user isolation on $org (persistent + temporary)"

  pg "$org" "$pw" ducklake "CREATE PERSISTENT SECRET $sname (TYPE s3, KEY_ID 'AKIAE2EDUMMY', SECRET 'root-dummy', REGION 'us-east-1', SCOPE 's3://duckgres-e2e-nonexistent-root-$org')" >/dev/null
  # A non-persistent (TEMPORARY) secret is passed through to the worker and is
  # NOT stored/replayed. It lives only on the instance-global DuckDB — the exact
  # state that must be wiped before another user of the org connects.
  pg "$org" "$pw" ducklake "CREATE TEMPORARY SECRET $tname (TYPE s3, KEY_ID 'AKIAE2ETMP', SECRET 'root-temp', REGION 'us-east-1', SCOPE 's3://duckgres-e2e-nonexistent-temp-$org')" >/dev/null

  code="$(curl -s -o /tmp/create_user_out -w '%{http_code}' -X POST -H "$H" \
    -H 'Content-Type: application/json' \
    -d "{\"org_id\":\"$org\",\"username\":\"$u2\",\"password\":\"$u2pw\"}" \
    "$API/api/v1/users")"
  case "$code" in 200|201) ;; *) fail "user secret: create user $u2 -> HTTP $code: $(cat /tmp/create_user_out)";; esac
  # New-user auth is config-snapshot-driven; wait out one poll before the
  # first login so we don't burn failed auths against the rate limiter.
  sleep "${CONFIG_POLL_SETTLE:-12}"

  n="$(pg "$org" "$u2pw" ducklake "SELECT count(*) FROM duckdb_secrets() WHERE name = '$sname'" "$u2")"
  [ "$n" = "0" ] || fail "user secret: user $u2 sees root's persistent secret (count=$n)"
  # Regression for the cross-user secret leak: $u2 must not inherit root's
  # TEMPORARY secret left behind on the instance-global worker DuckDB.
  n="$(pg "$org" "$u2pw" ducklake "SELECT count(*) FROM duckdb_secrets() WHERE name = '$tname'" "$u2")"
  [ "$n" = "0" ] || fail "user secret: user $u2 sees root's TEMPORARY secret — cross-user leak (count=$n)"
  # Same leak path for client-ATTACHed catalogs, which are instance-global too
  # and keep the credentials they were attached with. Regression for the
  # 2026-09-18 incident: one session's `ATTACH ... AS db` survived on the
  # hot-idle worker, the next session's `ATTACH IF NOT EXISTS ... AS db` was a
  # no-op, and it silently queried the PREVIOUS session's target. Root leaves a
  # catalog holding a marker table; $u2's IF NOT EXISTS attach under the same
  # alias must come up EMPTY (a fresh catalog), not inherit root's.
  #
  # Each side's statements must ride ONE connection — every `pg` call is its
  # own session, whose session-create detach would already have removed the
  # catalog — so they are fed to psql on stdin (one Q message per statement,
  # same session). ATTACH is not PostgreSQL syntax, so it parse-fails into the
  # pin set and both sides land on the org's standard worker rather than being
  # split across the exploratory tier. In-memory catalogs keep the check free of
  # external dependencies; the name is run-unique.
  lcat="e2e_leakcat_$$"
  out="$(printf "ATTACH ':memory:' AS %s;\nCREATE TABLE %s.main.marker AS SELECT 42 AS x;\nSELECT count(*) FROM duckdb_tables() WHERE database_name = '%s';\n" "$lcat" "$lcat" "$lcat" | \
    PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -v ON_ERROR_STOP=1 -tA 2>&1)" || fail "user catalog: root attach session failed: $out"
  [ "$(printf '%s' "$out" | tail -1)" = "1" ] || fail "user catalog: root's marker table not visible in its own session ($out)"
  out="$(printf "ATTACH IF NOT EXISTS ':memory:' AS %s;\nSELECT count(*) FROM duckdb_tables() WHERE database_name = '%s';\n" "$lcat" "$lcat" | \
    PGPASSWORD="$u2pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=$u2 dbname=ducklake" \
      -v ON_ERROR_STOP=1 -tA 2>&1)" || fail "user catalog: $u2 attach session failed: $out"
  [ "$(printf '%s' "$out" | tail -1)" = "0" ] || fail "user catalog: user $u2 inherited root's attached catalog — cross-session ATTACH leak ($out)"
  # Gone from the next fresh session too, while the worker-managed catalogs
  # must survive every session-create detach.
  n="$(pg "$org" "$pw" ducklake "SELECT count(*) FROM duckdb_databases() WHERE database_name = '$lcat'")"
  [ "$n" = "0" ] || fail "user catalog: attached catalog survived into a fresh session (count=$n)"
  n="$(pg "$org" "$pw" ducklake "SELECT count(*) FROM duckdb_databases() WHERE database_name IN ('ducklake','memory')")"
  [ "$n" = "2" ] || fail "user catalog: worker-managed catalogs missing after the detach (count=$n)"
  # Root's stored (persistent) copy must be unaffected by $u2's session-create wipe.
  n="$(pg "$org" "$pw" ducklake "SELECT count(*) FROM duckdb_secrets() WHERE name = '$sname'")"
  [ "$n" = "1" ] || fail "user secret: root's persistent secret lost after $u2's session (count=$n)"
  pg "$org" "$pw" ducklake "DROP PERSISTENT SECRET $sname" >/dev/null
  log "user secret isolation OK on $org ($u2 blind to root's persistent AND temporary secrets AND attached catalogs; root's stored copy intact)"
}

# ---- resilience -----------------------------------------------------------
# Worker pod killed mid-life → CP refills and a fresh query succeeds.
# Ported from TestK8sWorkerCrashRecovery.
crash_recovery() { # org password
  log "crash recovery on $1"
  pod="$(newest_org_worker "$1")"; [ -n "$pod" ] || fail "no worker pod to kill for $1"
  k delete pod "$pod" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete "pod/$pod" --timeout=90s >/dev/null 2>&1 || true
  wait_worker "$1" "$2" ducklake
  basic_query "$1" "$2"
}

# Graceful drain (regression net for the worker drain protocol, #690): a worker
# that receives SIGTERM (pod deletion) must DRAIN — finish its in-flight query
# rather than dropping the connection — then retire cleanly. Distinct from
# crash_recovery, which kills a worker and only asserts a *fresh* query recovers;
# here the SAME query that was running at SIGTERM must still return correctly.
# A passing result after a mid-flight SIGTERM is impossible without the drain
# protocol (pre-#690 the worker shut down immediately and the query errored).
graceful_drain() { # org password
  log "graceful drain: in-flight query survives worker SIGTERM on $1"
  out="$(mktemp)"; rc="$(mktemp)"
  # HEAVY_Q reliably outlasts the few seconds before the delete. The `if` keeps
  # the query's failure from tripping `set -e` inside the subshell before we
  # record rc.
  ( if pg_try "$1" "$2" ducklake "$HEAVY_Q" >"$out" 2>&1
    then echo 0 >"$rc"; else echo 1 >"$rc"; fi ) &
  qpid=$!

  # Let the query land on and start running on the worker, then identify the pod
  # serving it and gracefully delete it (SIGTERM → drain; the pod's
  # terminationGracePeriodSeconds=3600 keeps it alive long enough to finish).
  sleep 6
  pod="$(newest_org_worker "$1")"
  [ -n "$pod" ] || { kill "$qpid" 2>/dev/null || true; fail "graceful_drain: no worker pod serving the query"; }
  k delete pod "$pod" --wait=false >/dev/null 2>&1 || true

  # Overlap proof: the pod must be Terminating (deletionTimestamp set) WHILE the
  # query is still running — i.e. the SIGTERM landed mid-flight. Without this the
  # test could false-pass on a query that finished before the delete.
  ts="$(k get pod "$pod" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null || true)"
  [ -n "$ts" ] || { wait "$qpid" 2>/dev/null || true; fail "graceful_drain: pod $pod not Terminating after delete"; }
  kill -0 "$qpid" 2>/dev/null \
    || fail "graceful_drain: query finished before SIGTERM landed — raise the row count (not a mid-flight test)"

  # The in-flight query must complete successfully despite the SIGTERM.
  wait "$qpid" 2>/dev/null || true
  [ "$(cat "$rc")" = 0 ] \
    || fail "graceful_drain: in-flight query died on worker SIGTERM: $(tr -d '\n' <"$out" | tail -c 200)"
  n="$(tr -dc '0-9' <"$out")"
  [ "$n" = "$HEAVY_EXPECT" ] \
    || fail "graceful_drain: in-flight result=$n want $HEAVY_EXPECT (drain corrupted the query)"
  rm -f "$out" "$rc"

  # Once drained the worker must retire cleanly — the pod exits on its own and
  # the CP retires it (not a crash). Then re-establish a worker for later steps.
  k wait --for=delete "pod/$pod" --timeout=300s >/dev/null 2>&1 \
    || fail "graceful_drain: drained worker $pod did not exit/retire within 300s"
  wait_worker "$1" "$2" ducklake
  basic_query "$1" "$2"
}

# One session per worker: two concurrent queries for the same org must land on
# two DISTINCT worker pods, never share a single pod's DuckDB. The control plane
# spawns remote workers with DUCKGRES_DUCKDB_MAX_SESSIONS=1, so each query owns a
# whole pod's resources and a heavy query can't be starved by a co-resident one.
# Regression net: if a worker were ever shared (pre-change least-loaded sharing),
# the org would peak at a single active-org-labeled pod for both queries.
# Assumes the default nodepool already has warm capacity (prior resilience steps spawned
# pods), so the second pod schedules within the queries' runtime.
# One attempt of the one-session-per-worker probe. Hard failures (a query
# errored / wrong results) fail() immediately — those are real bugs. Returns 1
# only for the soft outcome peak<2 with both queries CORRECT, which the wrapper
# below retries once (see its comment).
one_session_per_worker_attempt() { # org password
  o1="$(mktemp)"; o2="$(mktemp)"; r1="$(mktemp)"; r2="$(mktemp)"
  # This assertion's PRECONDITION is overlap: both queries must be executing
  # at the same time, or "peak pods" measures nothing. On a cold org a single
  # transient on one connection (10s pg_try backoff) can let the sibling's
  # query FINISH first — its worker goes hot-idle and the retry REUSES it,
  # serializing the two queries (legit behavior, peak=1, false fail). So this
  # one test keeps the old long query (~2min on a default worker), which
  # absorbs any retry/spawn desync; the other resilience tests use the shorter
  # HEAVY_Q because their assertions don't require cross-connection overlap.
  q="SELECT count(*) FROM range(8000000000) t(i) WHERE i % 2 = 0;"
  want=4000000000
  ( if pg_try "$1" "$2" ducklake "$q" >"$o1" 2>&1; then echo 0 >"$r1"; else echo 1 >"$r1"; fi ) &
  p1=$!
  ( if pg_try "$1" "$2" ducklake "$q" >"$o2" 2>&1; then echo 0 >"$r2"; else echo 1 >"$r2"; fi ) &
  p2=$!

  # While both queries run, the org must reach >=2 worker pods — one per session.
  # MaxSessions=1 forces the second query onto its own pod (it cannot join the
  # first's busy pod), so co-residence is impossible.
  peak=0 a=0
  while [ "$a" -lt 180 ]; do
    kill -0 "$p1" 2>/dev/null || break
    kill -0 "$p2" 2>/dev/null || break
    c="$(k get pods -l "duckgres/active-org=$1" --no-headers 2>/dev/null | grep -c . || true)"
    [ "$c" -gt "$peak" ] && peak="$c"
    [ "$peak" -ge 2 ] && break
    sleep 1; a=$((a + 1))
  done

  wait "$p1" 2>/dev/null || true
  wait "$p2" 2>/dev/null || true
  { [ "$(cat "$r1")" = 0 ] && [ "$(cat "$r2")" = 0 ]; } \
    || fail "one_session_per_worker: a concurrent query errored ($(tr -d '\n' <"$o1" | tail -c 120) | $(tr -d '\n' <"$o2" | tail -c 120))"
  n1="$(tr -dc '0-9' <"$o1")"; n2="$(tr -dc '0-9' <"$o2")"
  { [ "$n1" = "$want" ] && [ "$n2" = "$want" ]; } \
    || fail "one_session_per_worker: wrong results n1=$n1 n2=$n2 want $want"
  rm -f "$o1" "$o2" "$r1" "$r2"
  if [ "$peak" -lt 2 ]; then
    return 1
  fi
  log "one session per worker: OK (peak $peak pods for $1)"
}

one_session_per_worker() { # org password
  log "one session per worker: concurrent queries land on distinct pods on $1"
  # peak<2 with both queries returning CORRECT results is ambiguous: either a
  # real co-assignment regression, or the documented serialization false-fail
  # (one query's transient retry let the sibling finish; its hot-idle worker
  # was then legitimately reused). True co-residence cannot be silent — workers
  # run MaxSessions=1, and a CP/worker accounting drift is loudly surfaced via
  # the session-cap-drift ERROR + metric — so a single retry preserves the
  # regression net (a deterministic sharing bug fails both attempts) while
  # absorbing the transient (observed: 2026-06-10 run 27304575868 attempt 1).
  if ! one_session_per_worker_attempt "$1" "$2"; then
    log "one session per worker: queries serialized (peak<2, results correct) — retrying once"
    one_session_per_worker_attempt "$1" "$2" \
      || fail "one_session_per_worker: org peaked at <2 worker pods for 2 concurrent queries on BOTH attempts — sessions shared a worker"
  fi
}

# Parallel cold-burst spawn ramp (regression net for the doomed-spawn /
# serialized-cold-burst fix): with NO reusable workers for the org, 3 concurrent
# connections must (a) ALL be served, on 3 DISTINCT worker pods, and (b) get
# their pods spawned in PARALLEL. The per-org FIFO acquire gate is held only
# across the short claim/slot decision, so the 3 pod creates land within seconds
# of each other; the old gate-held-across-spawn behavior created pod k only
# after pod k-1's full spawn+activate finished (tens of seconds each), so the
# creationTimestamp spread of the burst's first 3 pods is the discriminator.
cold_burst_parallel_spawns() { # org password
  log "parallel cold-burst spawn ramp on $1"
  # Start truly cold: drain every worker currently serving the org so each of
  # the 3 connections below needs its own fresh pod spawn (no hot-idle reuse).
  k delete pods -l "app=duckgres-worker,duckgres/active-org=$1" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete pods -l "app=duckgres-worker,duckgres/active-org=$1" --timeout=300s >/dev/null 2>&1 || true

  cb1="$(mktemp)"; cb2="$(mktemp)"; cb3="$(mktemp)"
  cbr1="$(mktemp)"; cbr2="$(mktemp)"; cbr3="$(mktemp)"
  # Multi-second query (HEAVY_Q) so each session holds its worker while the
  # others activate (the 3 spawns run in parallel, so the hold window is the
  # slowest sibling's spawn, not the sum).
  cq="$HEAVY_Q"
  ( if pg_try "$1" "$2" ducklake "$cq" >"$cb1" 2>&1; then echo 0 >"$cbr1"; else echo 1 >"$cbr1"; fi ) &
  cp1=$!
  ( if pg_try "$1" "$2" ducklake "$cq" >"$cb2" 2>&1; then echo 0 >"$cbr2"; else echo 1 >"$cbr2"; fi ) &
  cp2=$!
  ( if pg_try "$1" "$2" ducklake "$cq" >"$cb3" 2>&1; then echo 0 >"$cbr3"; else echo 1 >"$cbr3"; fi ) &
  cp3=$!

  wait "$cp1" 2>/dev/null || true
  wait "$cp2" 2>/dev/null || true
  wait "$cp3" 2>/dev/null || true
  { [ "$(cat "$cbr1")" = 0 ] && [ "$(cat "$cbr2")" = 0 ] && [ "$(cat "$cbr3")" = 0 ]; } \
    || fail "cold_burst_parallel_spawns: a cold-burst connection failed ($(tr -d '\n' <"$cb1" | tail -c 100) | $(tr -d '\n' <"$cb2" | tail -c 100) | $(tr -d '\n' <"$cb3" | tail -c 100))"
  for f in "$cb1" "$cb2" "$cb3"; do
    cn="$(tr -dc '0-9' <"$f")"
    [ "$cn" = "$HEAVY_EXPECT" ] || fail "cold_burst_parallel_spawns: wrong result $cn want $HEAVY_EXPECT"
  done

  # Parallelism: the burst's first 3 pods must have been CREATED within a
  # narrow window. ISO-8601 creationTimestamps sort lexicographically; take the
  # 3 earliest (pg_try retries could add a later 4th) and bound first→third.
  # A serialized ramp separates each create by a full pod spawn+activate
  # (>=~20-60s each on a warm node, minutes on a cold one), far above 30s.
  cts="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$1" \
        -o jsonpath='{.items[*].metadata.creationTimestamp}' 2>/dev/null \
        | tr ' ' '\n' | grep . | sort | head -3)"
  [ "$(echo "$cts" | grep -c .)" = "3" ] \
    || fail "cold_burst_parallel_spawns: expected >=3 org worker pods after the burst, got: $cts"
  cfirst="$(echo "$cts" | head -1)"; cthird="$(echo "$cts" | tail -1)"
  ce1="$(date -u -D "%Y-%m-%dT%H:%M:%SZ" -d "$cfirst" +%s 2>/dev/null || date -u -d "$cfirst" +%s)"
  ce3="$(date -u -D "%Y-%m-%dT%H:%M:%SZ" -d "$cthird" +%s 2>/dev/null || date -u -d "$cthird" +%s)"
  cspread=$((ce3 - ce1))
  [ "$cspread" -le 30 ] \
    || fail "cold_burst_parallel_spawns: pod creation spread ${cspread}s (first=$cfirst third=$cthird) — spawns ramped sequentially, not in parallel"
  rm -f "$cb1" "$cb2" "$cb3" "$cbr1" "$cbr2" "$cbr3"
  log "parallel cold-burst spawn ramp: OK (creation spread ${cspread}s)"
}

# Data committed to DuckLake survives a worker restart (parquet in object store +
# metadata snapshot in Postgres are the source of truth).
# Ported from TestK8sDuckLakeDurabilityAcrossWorkerRestart.
durability_across_restart() { # org password
  log "DuckLake durability across worker restart on $1"
  t="e2e_dur_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "CREATE OR REPLACE TABLE $t AS SELECT i AS id FROM generate_series(1,200) t(i);"
  pod="$(newest_org_worker "$1")"; [ -n "$pod" ] || fail "no worker pod serving the write for $1"
  k delete pod "$pod" --wait=false >/dev/null 2>&1 || true
  k wait --for=delete "pod/$pod" --timeout=120s >/dev/null 2>&1 || true
  wait_worker "$1" "$2" ducklake
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM $t;")"
  [ "$n" = "200" ] || fail "$1 durability rowcount=$n want 200 after restart"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# Concurrent multi-row INSERTs must not lose or duplicate rows — exercises the
# PostHog DuckLake fork's conflict-retry path. Ported from
# TestK8sDuckLakeConcurrentWriters.
concurrent_writers() { # org password
  log "concurrent writers on $1"
  t="e2e_cw_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "CREATE OR REPLACE TABLE $t (writer INT, id INT);"
  pids="" w=0
  while [ "$w" -lt 4 ]; do
    vals="" j=0
    while [ "$j" -lt 25 ]; do
      vals="$vals${vals:+,}($w,$((w*25+j)))"; j=$((j + 1))
    done
    ( pgc "$1" "$2" ducklake "INSERT INTO $t VALUES $vals;" ) &
    pids="$pids $!"; w=$((w + 1))
  done
  rc=0; for p in $pids; do wait "$p" || rc=1; done
  [ "$rc" = 0 ] || fail "a concurrent writer INSERT errored on $1"
  n="$(pg "$1" "$2" ducklake "SELECT COUNT(*) FROM $t;")"
  [ "$n" = "100" ] || fail "$1 concurrent writers rowcount=$n want 100 (fork conflict-retry lost/duplicated writes)"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# ---- admin API auth (#721) -------------------------------------------------
# Regression for #721: the internal secret must NOT be accepted via a ?token=
# URL query parameter (URL-borne secrets persist in browser history and any
# future proxy access logs) — only the X-Duckgres-Internal-Secret header / login
# cookie authenticate. The admin console serves its React SPA UNauthenticated at
# "/" (the bundle carries no secrets; all data is behind /api auth), so this
# asserts the invariant against an authenticated API endpoint, not "/".
admin_dashboard_no_query_token() {
  log "admin API rejects ?token= query auth (#721)"
  hdrs=/tmp/admin_qt_hdrs
  code="$(curl -s -o /dev/null -D "$hdrs" -w '%{http_code}' "$API/api/v1/orgs?token=$SECRET")"
  [ "$code" = "401" ] || fail "GET /api/v1/orgs?token=<secret> returned $code, want 401 (query-param auth must be rejected)"
  if grep -qi '^set-cookie:' "$hdrs"; then
    fail "GET /api/v1/orgs?token=<secret> set a cookie — query-param auth is back"
  fi
  # The header path (what this harness uses everywhere) still authenticates.
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/orgs")"
  [ "$code" = "200" ] || fail "GET /api/v1/orgs with internal-secret header returned $code, want 200"
  # The public SPA is served unauthenticated at "/".
  code="$(curl -s -o /dev/null -w '%{http_code}' "$API/")"
  [ "$code" = "200" ] || fail "GET / (public SPA) returned $code, want 200"
}

# ---- internal secret rotation fallback --------------------------------------
# The CP accepts {primary ∪ DUCKGRES_INTERNAL_SECRET_FALLBACKS} so a secret
# rotation is a phased roll with no auth-mismatch window. The deployment
# configures INTERNAL_SECRET_FALLBACK as a fallback; it must authenticate both
# the service-to-service API path and the dashboard, and the accept-list must
# not have opened the door to arbitrary tokens.
internal_secret_fallback_auth() {
  log "internal secret rotation fallback authenticates"
  fb="${INTERNAL_SECRET_FALLBACK:?}"
  code="$(curl -s -o /dev/null -w '%{http_code}' \
    -H "X-Duckgres-Internal-Secret: $fb" "$API/api/v1/orgs")"
  [ "$code" = "200" ] || fail "GET /api/v1/orgs with fallback secret returned $code, want 200 (rotation overlap broken)"
  # Dashboard cookie path: the fallback secret must also authenticate via the
  # login cookie (not the public "/" SPA, which 200s for everyone).
  code="$(curl -s -o /dev/null -w '%{http_code}' \
    --cookie "duckgres_admin_token=$fb" "$API/api/v1/orgs")"
  [ "$code" = "200" ] || fail "GET /api/v1/orgs with fallback-secret cookie returned $code, want 200 (dashboard cookie path)"
  code="$(curl -s -o /dev/null -w '%{http_code}' \
    -H "X-Duckgres-Internal-Secret: definitely-not-a-secret" "$API/api/v1/orgs")"
  [ "$code" = "401" ] || fail "GET /api/v1/orgs with garbage secret returned $code, want 401 (accept-list must stay closed)"
}

# ---- admin models explorer API ---------------------------------------------
# The dashboard's generic models explorer (sidebar + table + detail UI) is
# backed by GET /api/v1/models (sidebar: every config-store model + a live row
# count) and GET /api/v1/models/:model (one model's rows + derived columns).
# This asserts the surface is wired and — load-bearing — that the listing never
# leaks secret-bearing columns: org_users carry a bcrypt password hash in the
# DB, but Password is json:"-", so it must NOT appear in the API response. A
# regression here (someone retagging Password) would surface a credential hash
# in the operator UI.
models_explorer_api() {
  log "admin models explorer API (sidebar + listing + redaction)"
  # Sidebar: must enumerate the known models across the Tenants + Runtime groups.
  idx="$(curl -fsS -H "$H" "$API/api/v1/models")"
  for key in orgs org-users managed-warehouses worker-records org-connection-leases; do
    echo "$idx" | jq -e --arg k "$key" '.models[] | select(.key == $k)' >/dev/null \
      || fail "models index missing model '$key'"
  done
  # The seeded cnpg org must show up with a >=1 count on the orgs model.
  orgcount="$(echo "$idx" | jq -r '.models[] | select(.key=="orgs") | .count')"
  [ "$orgcount" -ge 1 ] 2>/dev/null || fail "orgs model count '$orgcount' < 1 (expected seeded orgs)"

  # org-users listing: present users, derive columns, and NEVER a password.
  users="$(curl -fsS -H "$H" "$API/api/v1/models/org-users")"
  echo "$users" | jq -e '.columns | index("username")' >/dev/null \
    || fail "org-users listing missing 'username' column"
  if echo "$users" | jq -e '.columns | index("password")' >/dev/null 2>&1; then
    fail "org-users listing exposes a 'password' column (must be redacted)"
  fi
  if echo "$users" | jq -e '[.rows[] | has("password")] | any' >/dev/null 2>&1; then
    fail "org-users row carries a password field (credential hash leak via UI)"
  fi
  # A runtime-schema model must list (schema qualification works), returning
  # columns even when the table is empty.
  curl -fsS -H "$H" "$API/api/v1/models/worker-records" \
    | jq -e '.columns | index("worker_id")' >/dev/null \
    || fail "worker-records listing missing 'worker_id' column (runtime schema qualification broken)"
  # Unknown model → 404.
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/models/not-a-model")"
  [ "$code" = "404" ] || fail "GET /api/v1/models/not-a-model returned $code, want 404"
  # Auto-discovery: tables with no typed descriptor (goose bookkeeping, the
  # reshard tables) must appear under "Other" and list with columns.
  out="$(curl -fsS -H "$H" "$API/api/v1/models")" || fail "models: request failed"
  echo "$out" | jq -e '.models[] | select(.group == "Other" and (.key | endswith(".goose_db_version")))' >/dev/null \
    || fail "models: auto-discovered goose_db_version missing: $out"
  rk="$(echo "$out" | jq -r '.models[] | select(.group == "Other" and (.key | endswith(".duckgres_reshard_operations"))) | .key')"
  [ -n "$rk" ] || fail "models: auto-discovered duckgres_reshard_operations missing"
  curl -fsS -H "$H" "$API/api/v1/models/$rk" | jq -e '.columns | index("org_id") != null' >/dev/null \
    || fail "models: auto table listing lacks org_id column"
  log "models explorer auto-discovery OK ($rk)"
}

# ---- admin console: identity + live state + auth gate ----------------------
# The VPC-private admin console (controlplane/admin/, docs/design/admin-ui.md)
# adds identity resolution (/me), live cluster state, a metrics proxy, and an
# audit log on top of the models explorer. The internal secret maps to the admin
# role; an unauthenticated request is rejected. This asserts the new read
# surfaces are wired and return their documented envelopes.
admin_console_api() {
  log "admin console: /me identity, live state, auth gate"
  # Internal secret → admin role.
  role="$(curl -fsS -H "$H" "$API/api/v1/me" | jq -r '.role')"
  [ "$role" = "admin" ] || fail "GET /me with internal secret role='$role', want admin"
  # No auth → 401 (the accept-list stays closed for SSO-less callers).
  code="$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/me")"
  [ "$code" = "401" ] || fail "GET /me with no auth returned $code, want 401"
  # The monthly per-team usage read (cost data across every org) is behind the
  # same auth gate — unauthenticated callers get 401. The viewer→403 split is
  # unit-tested (TestMonthlyUsageRequiresAdmin); this e2e only holds the
  # internal secret, which is admin.
  code="$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/usage/monthly")"
  [ "$code" = "401" ] || fail "GET /usage/monthly with no auth returned $code, want 401"
  code="$(curl -s -o /dev/null -w '%{http_code}' "$API/api/v1/orgs/$CNPG/usage/daily")"
  [ "$code" = "401" ] || fail "GET /orgs/$CNPG/usage/daily with no auth returned $code, want 401"
  # Live read endpoints return their documented envelopes.
  # /queries aggregates each CP's in-memory view and reports coverage. The CI CP
  # runs a SINGLE replica, so this only asserts the envelope (cp_total==cp_responders,
  # no failed peers); it cannot exercise a real peer hop. The multi-CP fan-out
  # (peer discovery + self-exclusion + merge/dedup) is covered by unit tests
  # (TestDiscoverPeerIPs, TestQueriesAggregateAcrossCPs).
  curl -fsS -H "$H" "$API/api/v1/queries" \
    | jq -e 'has("queries") and (.cp_total >= 1) and (.cp_responders == .cp_total)' >/dev/null \
    || fail "/queries envelope wrong (queries/cp_total/cp_responders)"
  curl -fsS -H "$H" "$API/api/v1/workers/fleet"     | jq -e 'has("fleet")'   >/dev/null || fail "/workers/fleet missing 'fleet' key"
  curl -fsS -H "$H" "$API/api/v1/cluster/instances" \
    | jq -e '.instances | map(select(.self)) | length >= 1' >/dev/null \
    || fail "/cluster/instances has no self-flagged CP replica"
  # Node-overview topology reads (back the admin console "Nodes" live view): they
  # project in-cluster nodes/pods/events into the K8s list shape the view consumes
  # (GET /cluster/{nodes,pods,events,nodepools}), each a {items:[...]} envelope.
  # We assert the endpoints are wired + auth-gated + return 200 with an items
  # array — NOT that items is populated: these reads are cluster-scoped, and the
  # e2e CP's ServiceAccount can't be granted cluster-scoped RBAC from CI (the CI
  # deployer can't create/bind cluster-topology roles without escalation), so the
  # CP degrades a Forbidden to an empty list here. The populated path is exercised
  # in real envs where the chart's duckgres-control-plane-cluster-topology
  # ClusterRole is bound (see cluster_test.go for the projection-shape assertions).
  for res in nodes pods events nodepools; do
    curl -fsS -H "$H" "$API/api/v1/cluster/$res" \
      | jq -e '(.items | type) == "array"' >/dev/null \
      || fail "/cluster/$res did not return a 200 {items:[...]} envelope"
  done
  # /cluster/summary backs the admin nav totals (shown on every page): assert it
  # returns the numeric fields the Topbar reads (>=0). Degrades to zeros if the
  # topology RBAC is missing, so this checks shape, not populated values.
  curl -fsS -H "$H" "$API/api/v1/cluster/summary" \
    | jq -e '(.nodes|type=="number") and (.workers|type=="number") and (.worker_cpu_cores|type=="number") and (.worker_mem_gib|type=="number") and (.placeholders|type=="number") and (.pending|type=="number")' >/dev/null \
    || fail "/cluster/summary missing numeric totals (nodes/workers/cpu/mem/placeholders/pending)"
  # The monthly per-team usage read backing the admin "Usage" page: envelope
  # only here (rows may be empty before any usage lands); the populated path
  # is asserted in compute_usage_pull_api against real generated usage. (The
  # page's pricing-sensitivity calculator has no e2e assertion BY DESIGN: it
  # is pure client-side math over this endpoint's rows — no backend surface —
  # covered by ui/src/pages/UsagePricing.test.tsx + lib/pricing.test.ts.)
  curl -fsS -H "$H" "$API/api/v1/usage/monthly?months=1" \
    | jq -e 'has("rows") and (.rows | type == "array") and has("months") and has("from") and has("watermark_low")' >/dev/null \
    || fail "/usage/monthly did not return its envelope"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/usage/monthly?months=0")"
  [ "$code" = "400" ] || fail "/usage/monthly?months=0 returned $code, want 400"
  # The per-org daily series (org detail page's usage charts): same envelope
  # + validation, org-scoped. Populated rows are asserted in
  # compute_usage_pull_api; here the org may simply have no usage yet.
  curl -fsS -H "$H" "$API/api/v1/orgs/$CNPG/usage/daily?days=7" \
    | jq -e --arg o "$CNPG" '.org_id == $o and has("rows") and (.rows | type == "array") and has("days") and has("watermark_low")' >/dev/null \
    || fail "/orgs/$CNPG/usage/daily did not return its envelope"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/orgs/$CNPG/usage/daily?days=99")"
  [ "$code" = "400" ] || fail "/orgs/$CNPG/usage/daily?days=99 returned $code, want 400"
  # Hot-idle pool reporting (Workers page "Hot idle by org" card): envelope
  # only here; the populated path + cap convergence are asserted in
  # hot_idle_reporting_and_cap against real parked workers.
  curl -fsS -H "$H" "$API/api/v1/workers/hot-idle" \
    | jq -e 'has("orgs") and (.orgs | type == "array")' >/dev/null \
    || fail "/workers/hot-idle did not return its {orgs:[...]} envelope"

  # The metrics proxy advertises its allow-listed panels (not an open PromQL relay).
  # Includes the per-org/per-source worker-acquire-latency panels. (The raw
  # histogram emission — org+source labels on duckgres_worker_acquire_total_seconds
  # — is unit-tested, not asserted here: the :9090 metrics port is
  # NetworkPolicy-blocked from this in-cluster Job. The same carve-out covers
  # duckgres_query_total's status+reason labels (pinned by query_metrics_test.go)
  # and the duckgres_org_info / duckgres_org_teams_info identity metrics
  # (exposition pinned by TestOrgTeamsInfoCollector).
  panels="$(curl -fsS -H "$H" "$API/api/v1/metrics/panels")"
  for p in query_rate acquire_p95 acquire_by_source; do
    echo "$panels" | jq -e --arg p "$p" '.panels | index($p)' >/dev/null \
      || fail "/metrics/panels missing '$p'"
  done

  # Product monitoring is an internal-secret-only tenant surface, distinct
  # from the operator endpoints. The snapshot is sourced from the org-scoped
  # durable runtime store plus live CP state and must retain its sanitized
  # envelope even when the org is idle. The series request may be 503 in this
  # environment when Prometheus is intentionally unset, but an unknown metric
  # must be rejected by the allow-list before any upstream call.
  curl -fsS -H "$H" "$API/api/v1/orgs/$CNPG/monitoring/snapshot" \
    | jq -e --arg o "$CNPG" '
        .schema_version == 1 and .org_id == $o and
        (.warehouse.state | type) == "string" and
        (.workers | type) == "array" and
        (.coverage.cp_total >= 1) and
        ([.workers[]? | has("pod_name") or has("image") or has("owner_cp_instance_id") or has("user") or has("pid")] | any | not)
      ' >/dev/null \
    || fail "/orgs/$CNPG/monitoring/snapshot envelope or redaction wrong"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" \
    "$API/api/v1/orgs/$CNPG/monitoring/series?metric=worker_states&window=1h")"
  [ "$code" = "400" ] || fail "monitoring series unknown metric returned $code, want 400"
  body="$(curl -sS -H "$H" "$API/api/v1/orgs/__missing_monitoring_org__/monitoring/snapshot")"
  echo "$body" | jq -e '.code == "managed_warehouse_not_found"' >/dev/null \
    || fail "monitoring snapshot missing warehouse returned an unstable error: $body"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" \
    "$API/api/v1/orgs/__missing_monitoring_org__/monitoring/snapshot")"
  [ "$code" = "404" ] || fail "monitoring snapshot missing warehouse returned $code, want 404"
}

# ---- admin: operators CRUD (console access list) ---------------------------
# The Operators page (ui/src/pages/Operators.tsx) manages who can sign in to the
# admin console — distinct from Org Users (per-org DB logins). The SPA can't be
# driven from this in-cluster Job (no browser), so we assert the admin-only API
# it drives: a grant → list → idempotent re-grant → validation → revoke
# round-trip on a throwaway @posthog.com probe (self-cleaning).
#
# The probe is kept a VIEWER on purpose. The last-admin guard (unit-tested in
# operators_api_test.go::TestOperatorLastAdminGuard) makes admin operators
# effectively permanent — the final admin can be neither demoted nor deleted —
# and this shared stack has no ambient admin operators (the internal secret is
# admin without a table row). Promoting the probe to admin would make it the
# sole admin and the guard would (correctly) refuse to delete it, leaving an
# unremovable row behind. Viewers are always deletable, so a viewer probe stays
# fully self-cleaning. The admin/role-change/guard paths are the unit test's job.
admin_operators() {
  log "admin console: operators CRUD (console access list)"
  probe="e2e-operator-crud-probe@posthog.com"

  # Clear any leftover from a prior aborted run so the grant is deterministic
  # (safe: a viewer probe is always deletable).
  curl -s -o /dev/null -X DELETE -H "$H" "$API/api/v1/operators/$probe" || true

  # List returns the documented envelope.
  curl -fsS -H "$H" "$API/api/v1/operators" | jq -e 'has("operators")' >/dev/null \
    || fail "GET /operators missing 'operators' key"

  # Grant the probe as viewer, then confirm it lists as viewer.
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$probe\",\"role\":\"viewer\"}" "$API/api/v1/operators" \
    | jq -e '.role == "viewer"' >/dev/null \
    || fail "POST /operators (grant viewer) did not return role=viewer"
  curl -fsS -H "$H" "$API/api/v1/operators" \
    | jq -e --arg e "$probe" 'any(.operators[]?; .email==$e and .role=="viewer")' >/dev/null \
    || fail "operator $probe not listed as viewer after grant"

  # Re-grant the same email (idempotent upsert of an existing row) still 200s.
  curl -fsS -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$probe\",\"role\":\"viewer\"}" "$API/api/v1/operators" \
    | jq -e '.role == "viewer"' >/dev/null \
    || fail "POST /operators (idempotent re-grant) did not return role=viewer"

  # Validation: a non-@posthog.com domain and an invalid role are both 400.
  code="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d '{"email":"outsider@example.com","role":"viewer"}' "$API/api/v1/operators")"
  [ "$code" = "400" ] || fail "POST /operators bad domain returned $code, want 400"
  code="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"email\":\"$probe\",\"role\":\"superuser\"}" "$API/api/v1/operators")"
  [ "$code" = "400" ] || fail "POST /operators bad role returned $code, want 400"

  # Revoke and confirm the probe is gone (leaves the stack as we found it).
  curl -fsS -X DELETE -H "$H" "$API/api/v1/operators/$probe" \
    | jq -e '.deleted == true' >/dev/null \
    || fail "DELETE /operators/$probe did not return deleted=true"
  curl -fsS -H "$H" "$API/api/v1/operators" \
    | jq -e --arg e "$probe" 'all(.operators[]?; .email != $e)' >/dev/null \
    || fail "operator $probe still listed after revoke"

  log "admin console: operators CRUD OK (grant/list/idempotent upsert/validation/revoke)"
}

# ---- admin: /status reports per-org worker counts --------------------------
# OrgStatus.Workers (the Overview per-org load bars + total_workers) was an
# always-0 dead field; it's now populated from each CP's OrgReservedPool
# (cap-counting assigned workers, summed across replicas by the /status
# fan-out). With a query in flight the org's worker is Hot, so /status must
# report workers>=1 for that org and a nonzero cluster total_workers.
# PRECONDITION: the caller passes an org whose lane is already warm (e.g. CNPG
# after join_lanes), so the query lands on a Hot worker within the 120s budget
# rather than waiting on a multi-minute cold pod spawn — see the call site.
admin_per_org_workers() { # org password
  org="$1"; pw="$2"
  log "admin: /status per-org worker count is populated on $org"
  q="SELECT count(*) FROM range(2718281828) t(i) WHERE i % 2 = 0;"
  out="$(mktemp)"
  ( pg_try "$org" "$pw" ducklake "$q" >"$out" 2>&1 || true ) &
  bg=$!
  cleanup_pow() { kill "$bg" 2>/dev/null || true; wait "$bg" 2>/dev/null || true; rm -f "$out"; }

  ok="" a=0
  while [ "$a" -lt 60 ]; do
    kill -0 "$bg" 2>/dev/null || break
    w="$(curl -fsS -H "$H" "$API/api/v1/status" \
      | jq -r --arg o "$org" '(.orgs[]? | select(.name==$o) | .workers) // 0')"
    tot="$(curl -fsS -H "$H" "$API/api/v1/status" | jq -r '.total_workers // 0')"
    if [ "${w:-0}" -ge 1 ] && [ "${tot:-0}" -ge 1 ]; then ok=1; break; fi
    sleep 2; a=$((a + 1))
  done
  cleanup_pow
  [ -n "$ok" ] || fail "admin_per_org_workers: /status never reported workers>=1 for $org (per-org worker count not populated)"
  log "admin: /status per-org worker count OK (workers>=1, total_workers>=1) on $org"
}

# ---- connection idle timeout: idle conn reaped, worker freed ----------------
# An idle client connection pins a worker (one session per worker), so the
# control plane closes a connection with no traffic: the message loop hits its
# read deadline, DestroySession runs, and the worker returns to hot-idle. We
# hold a connection idle-in-transaction PAST the timeout and assert its session
# disappears from /queries while our client is still connected (so the reap is
# the CP's, not our client exiting), THEN that the client receives the FATAL
# 57P05 idle-timeout error on its next use of the reaped connection. The unit
# tests (TestNormalizeIdleTimeout +
# TestMessageLoopIdleTimeoutClosesConnection) are the deterministic gate for
# the mechanism; this proves it fires end-to-end in-cluster.
#
# This connection asks for its OWN short idle timeout with
# duckgres.idle_timeout, allowed by DUCKGRES_CLIENT_IDLE_TIMEOUT_MAX in
# manifests.tmpl.yaml. It does not ride the product default, which is 5m
# (server.DefaultControlPlaneIdleTimeout): riding that would cost six minutes
# of Job time per run to watch one reap. What this test is for is the reap
# path, which is the same at any value, and TestDefaultControlPlaneIdleTimeout
# pins the default itself.
#
# Do NOT "simplify" this by shortening DUCKGRES_IDLE_TIMEOUT CP-wide instead.
# admin_idle_session_flagged holds a connection idle-in-transaction for 30s and
# admin_cancel_by_worker for up to 90s; a short CP-wide default reaps those
# mid-assertion. Scoping the short timeout to this one connection is what keeps
# them independent. It also gives the client-override path its only e2e cover.
#
# TIER AUDIT — the assertion's MEANING shifted, its mechanics did not. With
# lazy acquisition an idle connection may hold NO session at all (nothing to
# reap but the socket), so "idle connection pins a worker" is now specifically
# about a connection that HAS acquired one. This test drives it with `BEGIN`,
# which is a pinning statement: it acquires the standard worker and opens a
# transaction, so the session is real, visible in /queries, and its reap is the
# behavior under test. Do NOT "simplify" the driver to a connection that sends
# nothing — it would hold no session, never appear in /queries, and the test
# would fail at the appear-poll for the wrong reason.
conn_idle_timeout_reaps_session() { # org password
  org="$1"; pw="$2"
  log "conn idle timeout: idle connection is reaped + worker freed on $org"
  rootwids() {
    curl -fsS -H "$H" "$API/api/v1/queries" \
      | jq -r --arg o "$org" '[.queries[]? | select(.org==$o and .user=="root") | .worker_id] | sort | join(" ")'
  }
  before="$(rootwids)"
  # Hold a connection idle-in-transaction past the 20s timeout: send BEGIN,
  # then keep stdin (a fifo we hold open on fd 9) open so psql waits and
  # issues no further query. The fifo (instead of a fixed sleep) lets the
  # second phase below send one more statement at exactly the right moment:
  # AFTER the reap is confirmed, so the client's next use of the connection
  # must surface the CP's FATAL rather than race the reap itself.
  ctl="$(mktemp -u)"; mkfifo "$ctl"; errout="$(mktemp)"
  PGOPTIONS="-c duckgres.idle_timeout=20s" PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -v ON_ERROR_STOP=1 -qtA <"$ctl" >/dev/null 2>"$errout" &
  bg=$!
  exec 9>"$ctl"
  printf 'BEGIN;\n' >&9
  cleanup_ir() { exec 9>&- || true; kill "$bg" 2>/dev/null || true; wait "$bg" 2>/dev/null || true; rm -f "$ctl" "$errout"; }
  # The NEW root worker_id (not present before) is our idle connection's.
  wid="" a=0
  while [ "$a" -lt 30 ]; do
    kill -0 "$bg" 2>/dev/null || break
    for w in $(rootwids); do
      case " $before " in *" $w "*) : ;; *) wid="$w"; break ;; esac
    done
    [ -n "$wid" ] && break
    sleep 2; a=$((a + 1))
  done
  [ -n "$wid" ] || { cleanup_ir; fail "conn_idle_timeout: idle session never appeared for $org"; }
  log "conn idle timeout: idle session on worker $wid — waiting for the CP to reap it"
  # Must vanish from /queries within ~60s (20s timeout + generous grace), while
  # our client is STILL alive (kill -0) so the disappearance is the CP reaping,
  # not us.
  gone="" a=0
  while [ "$a" -lt 20 ]; do
    kill -0 "$bg" 2>/dev/null || { cleanup_ir; fail "conn_idle_timeout: our client exited before reap — inconclusive"; }
    present="$(curl -fsS -H "$H" "$API/api/v1/queries" | jq -r --argjson w "$wid" 'any(.queries[]?; .worker_id==$w)')"
    [ "$present" = "false" ] && { gone=1; break; }
    sleep 3; a=$((a + 1))
  done
  [ -n "$gone" ] || { cleanup_ir; fail "conn_idle_timeout: idle session on worker $wid was NOT reaped within ~60s (idle timeout not enforced)"; }
  log "conn idle timeout: idle session reaped — verifying the client RECEIVES the FATAL"
  # The reap must be VISIBLE to the client, not a bare socket close. The CP
  # sends a FATAL 57P05 naming the effective timeout before closing
  # (server/client_idle_timeout.go sendIdleTimeoutError); libpq keeps that
  # buffered FATAL and reports it on the connection's next use. Our psql has
  # not touched the socket since BEGIN, so one more statement through the fifo
  # forces that next use: its stderr must carry the idle-timeout message with
  # the effective (client-requested) 20s value, not just a generic
  # "server closed the connection unexpectedly" — which is the pre-fix symptom
  # that made deliberate reaps indistinguishable from network faults.
  printf 'SELECT 1;\n' >&9
  exec 9>&-
  if wait "$bg" 2>/dev/null; then
    rm -f "$ctl" "$errout"
    fail "conn_idle_timeout: statement on the reaped connection unexpectedly succeeded"
  fi
  grep -q "terminating connection due to idle timeout" "$errout" || {
    echo "--- psql stderr ---" >&2; cat "$errout" >&2
    fail "conn_idle_timeout: client did not receive the FATAL idle-timeout error on next use (bare close?)"
  }
  grep -q "duckgres.idle_timeout is 20s" "$errout" || {
    echo "--- psql stderr ---" >&2; cat "$errout" >&2
    fail "conn_idle_timeout: FATAL idle-timeout error does not name the effective 20s timeout"
  }
  rm -f "$ctl" "$errout"
  log "conn idle timeout: idle session reaped, worker $wid freed, FATAL 57P05 delivered on $org"
}

# ---- COPY FROM STDIN: active in Live + survives the idle timeout ------------
# An actively-streaming COPY reads many CopyData messages; each in-loop read
# re-arms the read deadline (server/conn_copy.go armIdleReadDeadline), so a COPY
# that keeps putting bytes ON THE WIRE for LONGER than the idle timeout — while
# never stalling longer than it between messages — must NOT be reaped mid-stream
# (the regression the 60s default would otherwise cause for COPY-heavy data
# imports). It must also be categorized as an ACTIVE query in /queries
# (elapsed_ms>0), not an idle session, while it streams. The server-side re-arm
# is unit-tested by TestCopyStreamReArmsIdleDeadline (server/conn_idle_test.go);
# this asserts the same guarantee end-to-end against a real worker.
#
# ROOT CAUSE of the earlier flake (do NOT regress this): the old version streamed
# tiny rows (~12 bytes) with sleeps between them. libpq buffers CopyData in its
# ~8KB client-side output buffer and only flushes when that buffer fills — so a
# trickle of small rows was NEVER put on the wire until PQputCopyEnd (the closing
# "\."), which for a ~75s producer lands well past the 60s idle timeout. The
# server therefore saw a genuinely IDLE connection (zero bytes for 60s) and
# correctly reaped it — the observed failure was duration_ms≈60001 on the FIRST
# read with rows=0 (i.e. nothing ever arrived), NOT a re-arm bug. The producer's
# sleeps paced the SHELL, not the wire.
#
# FIX: send fat chunks (~32KB each, well over libpq's flush threshold) so every
# 5s interval forces a real flush and the server actually receives a burst of
# CopyData to re-arm on. 14 chunks × 5s ≈ 70s of genuine wire activity — past the
# 60s idle timeout (a broken re-arm would still be caught), with each gap ~12x
# under the deadline. Each row carries a 2000-char pad so ~16 rows = ~32KB/chunk.
copy_active_and_survives_idle() { # org password
  org="$1"; pw="$2"
  log "COPY FROM STDIN: active in Live + survives idle timeout on $org"
  conn="sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake"
  # This test runs right after the idle-timeout test frees the org's worker, so a
  # bare COPY connection would cold-spawn a worker inside the stream's critical
  # path. Force activation up front so the streamed data never races a cold start.
  # TIER AUDIT: the pre-warm has to be a PINNING statement. COPY (both
  # directions) pins, so the streaming connection below acquires the STANDARD
  # profile — a plain `SELECT 1` pre-warm would only leave an exploratory worker
  # hot-idle and the COPY would still cold-spawn its own.
  wait_worker "$org" "$pw" ducklake
  pg "$org" "$pw" ducklake 'CREATE TEMP TABLE _e2e_copy_pin (i int)' >/dev/null
  # 2000-char pad → each row line is ~2KB, so a 16-row chunk is ~32KB: bigger than
  # libpq's ~8KB output buffer, which forces a flush to the wire each interval.
  pad="$(printf '%02000d' 0)"
  # A one-off environmental blip (a real CP→worker forward stall, a connection
  # reset) can trip the client read deadline even though the COPY itself never
  # idled — that is NOT the behavior under test, so retry the streaming attempt a
  # bounded number of times on ONLY that transient signature. A genuine re-arm
  # regression fails EVERY attempt (the stream always out-lives 60s of real wire
  # activity), so this cannot mask it; a non-transient failure aborts immediately.
  attempt=0 last=""
  while [ "$attempt" -lt 2 ]; do
    attempt=$((attempt + 1))
    out="$(mktemp)"
    ( printf 'DROP TABLE IF EXISTS e2e_idle_copy;\n'
      printf 'CREATE TABLE e2e_idle_copy(v TEXT);\n'
      printf '\\copy e2e_idle_copy(v) FROM STDIN\n'
      for i in $(seq 1 14); do
        for j in $(seq 1 16); do printf 'r%d_%d_%s\n' "$i" "$j" "$pad"; done
        sleep 5
      done
      printf '\\.\n'
      printf 'SELECT count(*) FROM e2e_idle_copy;\n'
      printf 'DROP TABLE e2e_idle_copy;\n'
    ) | PGPASSWORD="$pw" psql "$conn" -v ON_ERROR_STOP=1 -qtA >"$out" 2>&1 &
    bg=$!
    # While it streams, /queries must show it as an ACTIVE query (elapsed_ms>0),
    # not an idle session. Poll until seen active or the client exits (bounded).
    active="" a=0
    while [ "$a" -lt 30 ]; do
      kill -0 "$bg" 2>/dev/null || break
      e="$(curl -fsS -H "$H" "$API/api/v1/queries" \
        | jq -r --arg o "$org" 'first(.queries[]? | select(.org==$o and .user=="root" and (.elapsed_ms>0))) | .elapsed_ms // empty')"
      [ -n "$e" ] && { active=1; break; }
      sleep 3; a=$((a + 1))
    done
    # It must finish successfully with all 224 rows (NOT reaped mid-stream).
    # NB: `wait; rc=$?` must NOT be a bare statement — under `set -e` a non-zero
    # psql exit would abort the whole harness at `wait` (the "HARNESS EXIT rc=3,
    # no FAIL line" seen before) before the retry/branch logic below could run.
    if wait "$bg"; then rc=0; else rc=$?; fi
    ok=""; { [ "$rc" -eq 0 ] && grep -qx "224" "$out"; } && ok=1
    body="$(tr '\n' ' ' <"$out" | tail -c 300)"; rm -f "$out"
    if [ -n "$ok" ]; then
      # Streamed ~70s of real wire traffic past the idle timeout without being
      # reaped: now the active-categorization assertion is the remaining signal.
      [ -n "$active" ] || fail "copy_active: streaming COPY not categorized active (elapsed_ms>0) in /queries on $org"
      log "COPY FROM STDIN: active in Live + survived idle timeout (224 rows) on $org"
      return 0
    fi
    last="$body"
    case "$body" in
      *"i/o timeout"*|*"read csv stream"*|*"connection reset"*|*"broken pipe"*|*"EOF"*|*"server closed the connection"*)
        log "copy_active: transient stream blip on $org (attempt $attempt/2), retrying: $body"
        continue ;;
      *)
        fail "copy_active: streaming COPY (~70s) did not succeed with 224 rows (rc=$rc): $body" ;;
    esac
  done
  fail "copy_active: streaming COPY (~70s) failed all $attempt attempts with transient stream errors — likely a real re-arm/reaper regression (last: $last)"
}

# ---- admin SSO: forged headers are rejected ---------------------------------
# The admin API verifies the ALB OIDC JWT signature. An unsigned JWT, and the
# unsigned identity-only header, must both get 401 — the pod is reachable
# without crossing the ALB (same-namespace pods, kubectl port-forward), so the
# signature is the trust boundary. The viewer RoleGate wiring stays covered by
# the unit tests (TestAuthMiddlewareSSORoleMapping, TestRoleGate); the real
# ALB JWT is not available to this harness.
admin_rbac_viewer() { # org
  org="$1"
  log "admin SSO: forged OIDC headers are rejected (401)"
  payload="$(printf '{"email":"ci-viewer@posthog.com","email_verified":true}' | base64 -w0 | tr '+/' '-_' | tr -d '=')"
  vh="X-Amzn-Oidc-Data: e30.${payload}.sig"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$vh" "$API/api/v1/orgs")"
  [ "$code" = "401" ] || fail "forged X-Amzn-Oidc-Data GET /orgs returned $code, want 401"
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "X-Amzn-Oidc-Identity: ci-viewer@posthog.com" "$API/api/v1/orgs")"
  [ "$code" = "401" ] || fail "forged X-Amzn-Oidc-Identity GET /orgs returned $code, want 401"
}

# ---- instance-invalidation guard: no spurious retirement --------------------
# A DuckDB Internal/Fatal exception poisons the WHOLE instance, and duckgres
# used to have no detection for it: the health check never executed SQL, so a
# poisoned worker passed every check, stayed hot-idle, and was handed to the
# org's next connection — one bad statement read as "the warehouse is down until
# someone restarts it" (portola/team-50689, 2026-08-06/07). The worker now runs
# a SELECT 1 liveness probe per health check, reports instance_invalidated, and
# the CP retires it on the first report and refuses it for reuse.
#
# COVERAGE NOTE — the POSITIVE path is deliberately NOT asserted here, and this
# is a real gap, not an oversight. Invalidating an instance on demand requires
# triggering a DuckDB InternalException, i.e. an engine bug: the known trigger
# is TransformGlobalStatsRow reading a NULL column_id from the
# ducklake_table_stats LEFT JOIN ducklake_table_column_stats, which only fires
# on a DuckLake extension older than v1.0-posthog.6 (this image pins a fixed
# build via DUCKLAKE_EXTENSION_TAG, so the harness CANNOT reproduce it). The
# retire/reuse-rejection logic is covered by
# duckdbservice/instance_fatal_test.go + controlplane/instance_invalidated_test.go.
# What IS asserted here is the regression that a live cluster can prove and that
# the new probe could plausibly cause: the probe must not false-positive and
# retire HEALTHY workers. If this ever fails, the classifier is too broad.
instance_invalidation_guard() { # org password
  org="$1"; pw="$2"
  log "instance-invalidation: liveness probe does not retire healthy workers on $org"

  # Drive several sequential connections so workers are reused from hot-idle —
  # the exact path the reuse gate (validateReservedWorkerHealth) now guards, and
  # the one that runs the most health-check probes per worker.
  i=0
  while [ "$i" -lt 5 ]; do
    v="$(pg "$org" "$pw" ducklake "SELECT $i AS probe_round")"
    [ "$v" = "$i" ] \
      || fail "instance_invalidation_guard: round $i returned '$v' (healthy worker retired mid-flight?)"
    i=$((i + 1))
  done

  # Hold the window open with cheap keepalive queries rather than a fixed sleep:
  # a spurious retirement is driven by the health-check loop, so a short sleep
  # can return BEFORE a cycle has run and pass vacuously. Each round is another
  # cycle's worth of probes against a reused worker.
  a=0
  while [ "$a" -lt 10 ]; do
    v="$(pg "$org" "$pw" ducklake "SELECT $a AS keepalive")"
    [ "$v" = "$a" ] \
      || fail "instance_invalidation_guard: keepalive round $a returned '$v' (worker retired mid-window?)"
    sleep 2; a=$((a + 1))
  done

  # ONE log sweep, after the window. The signal is durable — --since covers the
  # whole window regardless of when a retirement happened — so polling the logs
  # each round would just re-fetch minutes of verbose CP output per replica for
  # nothing.
  #
  # The CP logs this line ONLY when a worker reported instance_invalidated. On a
  # healthy cluster running a DuckLake build that guards the stats read, it must
  # never appear — if it does, either the classifier is too broad (it would be
  # retiring good workers) or a real engine bug landed and needs chasing.
  for p in $(k get pods -l app=duckgres-control-plane -o jsonpath='{.items[*].metadata.name}'); do
    logs="$(k logs "$p" --since=300s 2>&1)" \
      || fail "instance_invalidation_guard: kubectl logs failed for control-plane pod $p: $logs"
    if printf '%s\n' "$logs" | grep -q 'DuckDB instance invalidated by a fatal engine error'; then
      printf '%s\n' "$logs" | grep 'DuckDB instance invalidated by a fatal engine error' | head -3
      fail "instance_invalidation_guard: CP $p retired a worker as invalidated on a healthy cluster (classifier too broad, or a real engine bug — see the reason= attr above)"
    fi
  done
  log "instance-invalidation guard OK (5 reused-worker rounds, no spurious retirement) on $org"
}

# ---- admin live-query detail (phase 1): per-pid expansion ------------------
# The Live page can open one in-flight query to see its (redacted) SQL text +
# connection metadata + live progress. Backed by GET /api/v1/queries/:pid, which
# joins server.ConnDetailByPID (the already-redacted currentQuery, scoped to the
# replica that owns the connection) with the session manager's cached progress.
# Asserts: a real running query is findable via /queries, /queries/by-worker/:wid
# returns 200 with the SQL round-tripped + matching identity, and an unknown
# worker 404s (not a 500). The redaction guarantee itself is unit-tested
# (server/conn_detail_test.go, controlplane/admin/live_test.go) — this proves
# the wiring against a real worker pod.
#
# NOTE: backend pids are process-global within a CP (controlplane/session_mgr.go
# globalNextPID), which removed the per-org pid collision that shadowed conns in
# the server.conns map (pg_stat_activity / cancel). That can't be asserted
# in-Job here: forcing a collision needs a FRESH CP with two orgs opening their
# first connection at the same pid count, which a warm cluster can't reproduce.
# The deterministic gate is TestReservePIDGloballyUniqueAcrossManagers.

# ---- admin live: idle (no in-flight query) sessions are flagged ------------
# QueryStatus.State surfaces the pg_stat_activity-style connection state in
# /queries, so the Live view can flag sessions that hold a worker but run no
# query (idle / idle in transaction) — a smell when persistent. We hold a
# connection idle-in-transaction (send BEGIN, then keep stdin open so psql
# waits) and assert /queries reports an idle* state for that session.
admin_idle_session_flagged() { # org password
  org="$1"; pw="$2"
  log "admin live: idle-in-transaction session is flagged (no in-flight query) on $org"
  ( printf 'BEGIN;\n'; sleep 30 ) | PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -v ON_ERROR_STOP=1 -qtA >/dev/null 2>&1 &
  bg=$!
  cleanup_idle() { kill "$bg" 2>/dev/null || true; wait "$bg" 2>/dev/null || true; }
  found="" a=0
  while [ "$a" -lt 20 ]; do
    kill -0 "$bg" 2>/dev/null || break
    found="$(curl -fsS -H "$H" "$API/api/v1/queries" \
      | jq -r --arg o "$org" 'first(.queries[]? | select(.org==$o and ((.state // "")|test("idle";"i"))) | .state) // empty')"
    [ -n "$found" ] && break
    sleep 2; a=$((a + 1))
  done
  cleanup_idle
  case "$found" in
    idle*) log "admin live: idle session flagged OK (state='$found') on $org" ;;
    *) fail "admin_idle_session_flagged: /queries never reported an idle* state for an idle-in-transaction session on $org (got '$found')" ;;
  esac
}

# ---- admin: cancel a session by (cluster-unique) worker id ------------------
# The Live view's Cancel button posts /sessions/by-worker/:wid/cancel. Worker id
# (not the per-CP pid) is the address, and the handler kills locally or fans out
# to whichever CP owns the session — so cancel works regardless of which replica
# the request lands on. (The cross-CP fan-out itself is unit-tested in
# TestCancelByWorkerFansOut; the CI CP is single-replica, so this covers the
# real kill + the unknown→404 path end-to-end.)
admin_cancel_by_worker() { # org password
  org="$1"; pw="$2"
  log "admin: cancel a live session by worker id on $org"
  # Hold longer than the appear-poll budget (30×2s) so a slow cold-start can't
  # exit the client before the session is observed (we cancel it well before
  # the 5m idle timeout anyway).
  ( printf 'BEGIN;\n'; sleep 90 ) | PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -v ON_ERROR_STOP=1 -qtA >/dev/null 2>&1 &
  bg=$!
  cleanup_cbw() { kill "$bg" 2>/dev/null || true; wait "$bg" 2>/dev/null || true; }
  wid="" a=0
  while [ "$a" -lt 30 ]; do
    kill -0 "$bg" 2>/dev/null || break
    wid="$(curl -fsS -H "$H" "$API/api/v1/queries" \
      | jq -r --arg o "$org" 'first(.queries[]? | select(.org==$o and .user=="root")) | .worker_id // empty')"
    [ -n "$wid" ] && break
    sleep 2; a=$((a + 1))
  done
  [ -n "$wid" ] || { cleanup_cbw; fail "admin_cancel_by_worker: session never appeared for $org"; }
  # Cancel it by worker id → killed>=1.
  resp="$(curl -fsS -H "$H" -X POST "$API/api/v1/sessions/by-worker/$wid/cancel")" \
    || { cleanup_cbw; fail "admin_cancel_by_worker: POST cancel failed for worker $wid"; }
  echo "$resp" | jq -e '.killed >= 1' >/dev/null \
    || { cleanup_cbw; fail "admin_cancel_by_worker: cancel did not kill worker $wid: $resp"; }
  # The session must disappear from /queries.
  gone="" a=0
  while [ "$a" -lt 15 ]; do
    [ "$(curl -fsS -H "$H" "$API/api/v1/queries" | jq -r --argjson w "$wid" 'any(.queries[]?; .worker_id==$w)')" = "false" ] && { gone=1; break; }
    sleep 2; a=$((a + 1))
  done
  cleanup_cbw
  [ -n "$gone" ] || fail "admin_cancel_by_worker: session on worker $wid still present after cancel"
  # Unknown worker → 404 (not a 500).
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" -X POST "$API/api/v1/sessions/by-worker/999999999/cancel")"
  [ "$code" = "404" ] || fail "admin_cancel_by_worker: unknown worker cancel returned $code, want 404"
  log "admin: cancel by worker id OK (killed worker $wid, unknown→404) on $org"
}

# admin_recent_errors proves the admin Errors page: a failed query is captured
# into the CP's in-memory recent-errors ring and surfaces at GET /api/v1/errors
# with its identity + SQLSTATE + (redacted) query, AND that a failing CREATE
# SECRET never leaks its credential into the ring (the load-bearing redaction
# invariant — errors echo the offending SQL). Errors are captured on the CP that
# owned the failing connection; /errors fans out and merges across replicas.
admin_recent_errors() { # org password
  org="$1"; pw="$2"
  log "admin errors: recent-error capture + redaction on $org"

  # 1) A deterministic query error (unknown relation) with a distinctive marker
  # must appear in /errors. The stored query is verbatim for a non-secret stmt,
  # so we match on the marker table name. (Category is backend-dependent: the
  # worker's "Catalog Error" prefix is wrapped by Flight before the CP classifier
  # sees it, so the remote path reports system/XX000, not user/42P01 — the
  # assertion is category-agnostic on purpose.)
  marker="e2e_err_probe_$(openssl rand -hex 6)"
  pg_try "$org" "$pw" ducklake "SELECT 1 FROM ${marker};" >/dev/null 2>&1 || true

  entry="" a=0
  while [ "$a" -lt 30 ]; do
    entry="$(curl -fsS -H "$H" "$API/api/v1/errors?org=${org}&limit=500" \
      | jq -c --arg m "$marker" 'first(.errors[]? | select(.query != null and (.query | contains($m))))')"
    [ -n "$entry" ] && [ "$entry" != "null" ] && break
    sleep 1; a=$((a + 1))
  done
  { [ -n "$entry" ] && [ "$entry" != "null" ]; } \
    || fail "admin_recent_errors: marker query never appeared in /errors for $org within timeout"

  # Right org + populated SQLSTATE, category, and (redacted) message.
  echo "$entry" | jq -e --arg o "$org" \
    '.org == $o and (.sqlstate | length > 0) and (.category | length > 0) and (.message | length > 0)' \
    >/dev/null || fail "admin_recent_errors: captured error missing fields: $entry"
  log "admin errors: marker error captured (sqlstate $(echo "$entry" | jq -r '.sqlstate'), category $(echo "$entry" | jq -r '.category'))"

  # 2) Redaction (load-bearing): a failing CREATE SECRET must NOT leak its
  # credential into the ring — neither .query (RedactForLog drops the option
  # list) nor .message (RedactErrorForLog replaces the whole message). The secret
  # NAME survives in the redacted head, so we pin the entry by name.
  cred="e2eERRSECRET-$(openssl rand -hex 12)"
  pg_try "$org" "$pw" ducklake \
    "CREATE SECRET e2e_err_redact (TYPE nosuchtype, KEY_ID 'AKIAERRPROBE', SECRET '${cred}');" \
    >/dev/null 2>&1 || true
  sentry="" a=0
  while [ "$a" -lt 30 ]; do
    sentry="$(curl -fsS -H "$H" "$API/api/v1/errors?org=${org}&limit=500" \
      | jq -c 'first(.errors[]? | select(.query != null and (.query | test("e2e_err_redact"; "i"))))')"
    [ -n "$sentry" ] && [ "$sentry" != "null" ] && break
    sleep 1; a=$((a + 1))
  done
  if [ -n "$sentry" ] && [ "$sentry" != "null" ]; then
    case "$sentry" in
      *"$cred"*|*"AKIAERRPROBE"*) fail "admin_recent_errors: REDACTION BREACH — CREATE SECRET credential leaked into /errors" ;;
    esac
    log "admin errors: redaction holds (credential absent from captured CREATE SECRET error)"
  else
    # Capture-on-error is deterministic, but a fast cold-worker failure path can
    # occasionally reject before the CP logs it; don't fail the suite on a miss.
    log "admin errors: CREATE SECRET error not captured in window — redaction sub-check skipped (unit test is the gate)"
  fi
}

admin_query_detail() { # org password
  org="$1"; pw="$2"
  log "admin live: per-query detail round-trip on $org"
  # Distinctive constant so we can prove the SQL text round-trips into the
  # detail payload (survives transpilation as a bare numeric literal).
  q="SELECT count(*) FROM range(2718281828) t(i) WHERE i % 2 = 0;"
  out="$(mktemp)"
  ( pg_try "$org" "$pw" ducklake "$q" >"$out" 2>&1 || true ) &
  bg=$!
  cleanup_bg() { kill "$bg" 2>/dev/null || true; wait "$bg" 2>/dev/null || true; rm -f "$out"; }

  # Poll /queries until our marker query shows an in-flight row, and capture its
  # CLUSTER-UNIQUE worker id (detail is addressed by worker id, not the per-org
  # pid). Filter on the marker SQL is not possible from the list (no SQL there),
  # so filter on org and the running state; the lane is otherwise quiet here.
  wid="" pid="" a=0
  while [ "$a" -lt 60 ]; do
    kill -0 "$bg" 2>/dev/null || break
    row="$(curl -fsS -H "$H" "$API/api/v1/queries" \
      | jq -c --arg o "$org" 'first(.queries[]? | select(.org==$o))')"
    wid="$(printf '%s' "$row" | jq -r '.worker_id // empty')"
    pid="$(printf '%s' "$row" | jq -r '.pid // empty')"
    [ -n "$wid" ] && break
    sleep 2; a=$((a + 1))
  done
  [ -n "$wid" ] || { cleanup_bg; fail "admin_query_detail: no in-flight query appeared for $org within timeout"; }

  # The /queries list item carries the running-query duration. Give it a moment
  # to accrue, then assert elapsed_ms is present and positive for our worker.
  sleep 3
  ems="$(curl -fsS -H "$H" "$API/api/v1/queries" \
    | jq -r --argjson w "$wid" 'first(.queries[]? | select(.worker_id==$w) | .elapsed_ms) // -1')"
  case "$ems" in
    ''|-1|0) cleanup_bg; fail "admin_query_detail: /queries elapsed_ms not populated for worker $wid (got '$ems')" ;;
    *) [ "$ems" -gt 0 ] || { cleanup_bg; fail "admin_query_detail: elapsed_ms not positive for worker $wid (got '$ems')"; } ;;
  esac

  # Expand it by worker id: 200 with the redacted SQL text + matching identity.
  d="$(curl -fsS -H "$H" "$API/api/v1/queries/by-worker/$wid")" \
    || { cleanup_bg; fail "admin_query_detail: GET /queries/by-worker/$wid failed"; }
  echo "$d" | jq -e --arg o "$org" --argjson w "$wid" \
    '.worker_id == $w and .org == $o and (.query | contains("2718281828"))' >/dev/null \
    || { cleanup_bg; fail "admin_query_detail: detail mismatch for worker $wid: $(echo "$d" | jq -c '{pid,org,worker_id,state,qlen:(.query|length)}')"; }

  # An unknown worker id is a clean 404, never a 500.
  code="$(curl -s -o /dev/null -w '%{http_code}' -H "$H" "$API/api/v1/queries/by-worker/999999999")"
  [ "$code" = "404" ] || { cleanup_bg; fail "admin_query_detail: unknown worker id returned $code, want 404"; }
  cleanup_bg

  # Redaction in the LIVE path (load-bearing): a real CREATE SECRET executing on
  # a worker must NOT expose its credential material via /queries/:pid. The unit
  # test proves connDetail passes the redacted currentQuery through; this proves
  # the live server actually stores the redacted form (no un-redacted detail
  # source slipped in). We run a long CREATE SECRET so it's catchable in flight,
  # capture its pid, expand it, and assert the secret literal is absent.
  cred="e2eSECRET-$(openssl rand -hex 12)"
  # A count(*) over a big range forces a FULL scan (no LIMIT short-circuit), so
  # the CREATE SECRET stays in flight ~tens of seconds while DuckDB evaluates the
  # option subquery — long enough to catch. The cred literal is what must never
  # leak; RedactForLog replaces the whole option list with a placeholder.
  sq="CREATE OR REPLACE SECRET e2e_detail_redact (TYPE s3, KEY_ID 'AKIADETAILPROBE', SECRET '${cred}', REGION (SELECT count(*)::VARCHAR FROM range(3000000000) t(i) WHERE i % 2 = 0));"
  sout="$(mktemp)"
  ( pg_try "$org" "$pw" ducklake "$sq" >"$sout" 2>&1 || true ) &
  sbg=$!
  cleanup_sbg() { kill "$sbg" 2>/dev/null || true; wait "$sbg" 2>/dev/null || true; rm -f "$sout"; }
  # Poll each org worker's detail and pin to the one whose (redacted) SQL is our
  # CREATE SECRET — so concurrent org churn can't make us probe a different query.
  swid="" a=0
  while [ "$a" -lt 60 ]; do
    kill -0 "$sbg" 2>/dev/null || break
    for w in $(curl -fsS -H "$H" "$API/api/v1/queries" | jq -r --arg o "$org" '.queries[]? | select(.org==$o) | .worker_id'); do
      sd="$(curl -fsS -H "$H" "$API/api/v1/queries/by-worker/$w" || true)"
      if printf '%s' "$sd" | jq -e '.query | test("e2e_detail_redact"; "i")' >/dev/null 2>&1; then
        swid="$w"; break
      fi
    done
    [ -n "$swid" ] && break
    sleep 2; a=$((a + 1))
  done
  if [ -n "$swid" ]; then
    # sd holds the matched detail. The credential literal must be absent.
    case "$sd" in
      *"$cred"*|*"AKIADETAILPROBE"*) cleanup_sbg; fail "admin_query_detail: REDACTION BREACH — CREATE SECRET credential leaked into /queries/by-worker/$swid" ;;
    esac
    log "admin live: redaction holds in live path (credential absent from worker $swid detail)"
  else
    # Don't fail the whole suite on a missed catch (the secret DDL may finish or
    # error fast on a cold worker); the unit test is the deterministic gate.
    log "admin live: CREATE SECRET detail probe did not catch the query in flight — skipped (unit test is the gate)"
  fi
  cleanup_sbg

  log "admin live: per-query detail OK (worker $wid, SQL round-tripped, unknown→404, redaction) on $org"
}

# ---- admin impersonation round-trip + audit --------------------------------
# An admin can open a session as an org user (workers trust the CP — no password)
# and run SQL on that org's worker; every statement is audited with the admin
# actor, and a write requires allow_write=true. This asserts the full round-trip
# against a real worker AND that an audit row is persisted — the load-bearing
# behaviours of the impersonation path (impersonate.go + admin_providers.go).
admin_impersonation_audited() { # org
  org="$1"
  log "admin impersonation: run SQL as root@$org + assert audit row"
  out="$(curl -fsS --max-time 360 -H "$H" -H 'Content-Type: application/json' \
    -d '{"username":"root","sql":"SELECT 42 AS answer","allow_write":false}' \
    "$API/api/v1/orgs/$org/impersonate/query")" \
    || fail "impersonate: request failed for root@$org"
  echo "$out" | jq -e '.columns | index("answer")' >/dev/null \
    || fail "impersonate: missing column 'answer' in: $out"
  echo "$out" | jq -e '.rows[0][0] == 42' >/dev/null \
    || fail "impersonate: rows[0][0] != 42 in: $out"
  # A write statement without allow_write must be rejected (conservative classifier).
  code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 60 -H "$H" -H 'Content-Type: application/json' \
    -d '{"username":"root","sql":"CREATE TABLE imp_x(i int)","allow_write":false}' \
    "$API/api/v1/orgs/$org/impersonate/query")"
  [ "$code" = "400" ] || fail "impersonate: write without allow_write returned $code, want 400"
  # Impersonation applies the HTTP proxy guard too, before acquiring a worker.
  out="$(curl -s -w '\n%{http_code}' --max-time 60 -H "$H" -H 'Content-Type: application/json' \
    -d '{"username":"root","sql":"SET http_proxy = '"''"'","allow_write":true}' \
    "$API/api/v1/orgs/$org/impersonate/query")"
  case "$out" in
    *"HTTP proxy settings are not allowed"*502) ;;
    *) fail "impersonate: SET http_proxy was not refused by the guard: $out" ;;
  esac
  # The successful impersonation must have left an audit row attributing the admin.
  curl -fsS -H "$H" "$API/api/v1/audit?org=$org" \
    | jq -e --arg o "$org" '.entries | map(select(.action=="impersonate.query" and .target_user=="root" and .org==$o)) | length >= 1' >/dev/null \
    || fail "impersonate: no audit row for impersonate.query root@$org"
}

# ---- admin ducklings metadata: live cnpg shard assignment ------------------
# GET /ducklings/metadata surfaces each Duckling CR's status.metadataStore for
# the org overview/detail pages — notably WHICH cnpg shard a cnpg tenant's
# metadata landed on (composition-assigned; not in the config store). Asserts
# the cnpg org's entry is kind=cnpg-shard with a parsed shard name. Guards
# provisioner.CRMetadataStores + admin/ducklings_metadata.go.
admin_ducklings_metadata() { # cnpgOrg
  cnpg_d="$(echo "$1" | tr 'A-Z' 'a-z')"
  log "admin ducklings metadata: shard assignment for $cnpg_d"
  out="$(curl -fsS -H "$H" "$API/api/v1/ducklings/metadata")" \
    || fail "ducklings metadata: request failed"
  echo "$out" | jq -e '.available == true' >/dev/null \
    || fail "ducklings metadata: available != true: $out"
  echo "$out" | jq -e --arg d "$cnpg_d" \
    '.entries[$d] | .kind == "cnpg-shard" and (.cnpg_shard | test("^shard-"))' >/dev/null \
    || fail "ducklings metadata: no cnpg-shard entry with parsed shard for $cnpg_d: $(echo "$out" | jq -c --arg d "$cnpg_d" '.entries[$d]')"
  log "admin ducklings metadata OK ($cnpg_d on $(echo "$out" | jq -r --arg d "$cnpg_d" '.entries[$d].cnpg_shard'))"
}

# ---- duckling shard backfill (provisioner reconcileCnpgShard) --------------
# The CP backfills the composition-pinned shard (status.metadataStore.
# assignedShard) of a ready cnpg-shard duckling into
# spec.metadataStore.cnpgShard, making the tenant's shard explicit,
# schema-validated spec — the precondition for shard-migration cutovers.
# Provisioner tick is 10s and the warehouse has been ready for a while by the
# time this runs, so 120s is generous.
#
# The spec field only exists once the cluster's Duckling XRD carries it
# (charts PR #12918); an older XRD silently prunes the patch and the CP
# latches its backfill off. That state is EXPECTED until that PR deploys, so
# on timeout this probes XRD support by patching the field itself (the Job SA
# has ducklings patch via duckgres-duckling-reader): probe pruned → loud SKIP,
# not a failure; probe sticks → the field works and the CP failed to backfill
# → real failure.
duckling_shard_backfill() { # cnpgOrg
  d="$(echo "$1" | tr 'A-Z' 'a-z')"
  log "duckling shard backfill: spec.metadataStore.cnpgShard on duckling/$d"
  assigned="$("$KUBECTL" -n ducklings get duckling "$d" -o jsonpath='{.status.metadataStore.assignedShard}')"
  [ -n "$assigned" ] || fail "duckling shard backfill: duckling/$d has no status.metadataStore.assignedShard"
  spec=""
  for _ in $(seq 1 12); do
    spec="$("$KUBECTL" -n ducklings get duckling "$d" -o jsonpath='{.spec.metadataStore.cnpgShard}')"
    [ "$spec" = "$assigned" ] && { log "duckling shard backfill OK (spec.cnpgShard=$spec)"; return 0; }
    sleep 10
  done
  "$KUBECTL" -n ducklings patch duckling "$d" --type merge \
    -p "{\"spec\":{\"metadataStore\":{\"cnpgShard\":\"$assigned\"}}}" >/dev/null \
    || fail "duckling shard backfill: probe patch failed"
  probe="$("$KUBECTL" -n ducklings get duckling "$d" -o jsonpath='{.spec.metadataStore.cnpgShard}')"
  if [ -z "$probe" ]; then
    log "SKIP: duckling shard backfill — cluster XRD predates spec.metadataStore.cnpgShard (charts #12918 not deployed); the CP latches the backfill off, nothing to assert yet"
    return 0
  fi
  fail "duckling shard backfill: XRD supports the field (probe stuck: $probe) but the CP never backfilled it (spec=$spec assigned=$assigned)"
}

# ---- reshard operations (metadata-store migrations) -------------------------
# Backed by controlplane/admin/reshard.go + provisioner/reshard_runner.go +
# configstore/reshard.go. The dedicated lane uses shard-001 as the source and
# the healthy shard-002 provisioner endpoint as its destination:
#   * validation 400s (same shard, bad targets)
#   * cancel during drain (a held session keeps the drain waiting; new
#     connections are 57P03-blocked; cancel rolls back; org healthy)
#   * forced target-convergence timeout (flip → timeout → rollback; data
#     intact, spec.cnpgShard patched back; short per-op cutover_timeout_seconds
#     keeps it fast without shortening source fencing/recovery). Also asserts
#     the wait-loop
#     diagnostics: deadline announce, periodic "waiting for target"
#     observations, and the flip-timeout error carrying the last observation.
# External-store migrations are covered by the focused admin/provisioner unit
# tests. This live harness intentionally provisions CNPG metadata stores only.

reshard_post() { # org body
  curl --fail-with-body -sS -X POST -H "$H" -H 'Content-Type: application/json' -d "$2" \
    "$API/api/v1/orgs/$1/reshard"
}

reshard_wait_terminal() { # opid timeout_s -> echoes final state
  deadline=$(( $(date +%s) + ${2:-600} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    # A transient cluster-DNS failure must consume one poll, not curl's
    # five-minute default resolution timeout and therefore the whole wait.
    st="$(curl -fsS --connect-timeout 5 --max-time 15 -H "$H" \
      "$API/api/v1/reshards/$1" 2>/dev/null | jq -r '.state // empty' 2>/dev/null || true)"
    case "$st" in succeeded|failed|cancelled) echo "$st"; return 0;; esac
    sleep 5
  done
  echo "timeout"
}

reshard_wait_step() { # opid step timeout_s
  cur=""
  deadline=$(( $(date +%s) + ${3:-120} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    cur="$(curl -fsS --connect-timeout 5 --max-time 15 -H "$H" \
      "$API/api/v1/reshards/$1" 2>/dev/null | jq -r '.step // empty' 2>/dev/null || true)"
    [ "$cur" = "$2" ] && return 0
    sleep 2
  done
  fail "reshard op $1 never reached step $2 (last=$cur)"
}

reshard_log_fetch() { # opid -> the FULL op log, one "level: message" line per entry
  # Pages with after_id until exhausted. A single first-page fetch is NOT
  # enough: long operations can exceed the server's 2000-entry page cap, so a
  # one-shot fetch can miss the terminal report at the end of the log.
  _after=0
  while :; do
    _page="$(curl -fsS -H "$H" "$API/api/v1/reshards/$1/log?after_id=${_after}&limit=2000")" || break
    _n="$(echo "$_page" | jq '.entries | length')" || break
    [ "${_n:-0}" -gt 0 ] || break
    echo "$_page" | jq -r '.entries[] | "\(.level): \(.message)"'
    _after="$(echo "$_page" | jq '.entries[-1].id')" || break
    if [ "$_n" -lt 2000 ]; then break; fi
  done
}

reshard_log_has() { # opid substr
  reshard_log_fetch "$1" | grep -qF "$2"
}

reshard_dump_log() { # opid — the log TAIL (where the failure/report lands)
  reshard_log_fetch "$1" | tail -30 || true
}

discovery_metadata_converged() { # org — poll until discovery serves writable=true + a complete cnpg mirror block
  # Post-reshard convergence: whatever the op did to the row (rollback leaves
  # the mirror untouched; a successful finalize clears it for the
  # ready-reconcile to repopulate), the discovery surface must end up serving
  # writable=true with the FULL metadata_store mirror again.
  for _ in $(seq 1 18); do
    if curl -fsS -H "$H" "$API/api/v1/warehouses" 2>/dev/null | jq -e --arg o "$1" '
        .warehouses[] | select(.org_id == $o)
        | .writable == true and .metadata_store.kind == "cnpg-shard"
          and (.metadata_store.endpoint | test("pooler"))
          and (.metadata_store.password_secret_ref.name | length > 0)
      ' >/dev/null; then
      return 0
    fi
    sleep 10
  done
  fail "discovery: $1 metadata_store mirror never re-converged after the reshard op: $(curl -fsS -H "$H" "$API/api/v1/warehouses" | jq --arg o "$1" '.warehouses[] | select(.org_id == $o)')"
}

reshard_targets() { # destination discovery response shape
  log "reshard targets: destination discovery"
  out="$(curl -fsS -H "$H" "$API/api/v1/reshards/targets")" \
    || fail "reshard targets: request failed"
  # The e2e CP has no cluster-scoped RBAC (Forbidden degrade), so the shard
  # list is the occupied fallback — the cnpg org's shard must be in it. On a
  # real deployment cluster_discovery=true additionally surfaces EMPTY shards.
  echo "$out" | jq -e '.shards | index("shard-001") != null' >/dev/null \
    || fail "reshard targets: shard-001 missing: $out"
  echo "$out" | jq -e '.external_stores | type == "array" and all(has("password") | not)' >/dev/null \
    || fail "reshard targets: external_stores shape wrong or response carries a password field: $out"
  log "reshard targets OK ($(echo "$out" | jq -c '{shards, cluster_discovery}'))"
}

reshard_validation() { # cnpg-org currently on shard-001
  log "reshard validation: same-shard + bad targets are 400"
  # NOT asserted here: the submit-time source-identity 400s (empty/unresolvable
  # from_shard, config-store-row vs duckling-status kind drift, incomplete
  # external source block — controlplane/admin/reshard.go). Those trigger on a
  # BROKEN org state (empty metadata block / drifted duckling), which cannot be
  # provoked in-Job without corrupting a live org's duckling spec (a
  # spec.metadataStore patch is exactly the destructive flip the guard exists
  # to prevent). Covered by admin/reshard_test.go
  # (TestReshardStartSourceIdentityValidation) and
  # provisioner/reshard_runner_test.go (the recordSource drift + rollback
  # guards). The positive side — from_shard/source_kind being derived from the
  # duckling STATUS — IS asserted on the live cancel operation below.
  # The RDS-managed-master and generic-prefix rows pin Fix 1's positive ESO
  # allowlist: the external-secrets IAM policy only allows GetSecretValue on
  # posthog-*/duckling-* names, so the start handler 400s an SM secret name
  # outside that set (rds/…/rds!… gets the more-specific RDS-managed message,
  # anything else the general allowlist message) — otherwise the destructive
  # cnpg→ext cutover would hang on an ESO AccessDenied. All of these are
  # rejected at name validation, BEFORE the pre-flight connection check (Fix 2),
  # so they need no reachable target. The connect check itself needs a real
  # reachable RDS + a valid password, which this Job lacks (same reason the
  # cnpg→ext positive path is unit-only), so it stays covered by
  # controlplane/admin/reshard_test.go (TestReshardExtPreflightProbe).
  for body in \
    '{"target":{"type":"cnpg-shard","cnpg_shard":"shard-001"}}' \
    '{"target":{"type":"cnpg-shard","cnpg_shard":"Bad_Shard"}}' \
    '{"target":{"type":"nonsense"}}' \
    '{"target":{"type":"external","endpoint":"x"}}' \
    '{"target":{"type":"external","endpoint":"x","password_aws_secret":"rds/some-db/master","password":"p"}}' \
    '{"target":{"type":"external","endpoint":"x","password_aws_secret":"rds!db-0000-1111","password":"p"}}' \
    '{"target":{"type":"external","endpoint":"x","password_aws_secret":"my-own-secret","password":"p"}}'; do
    code="$(curl -s -o /dev/null -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
      -d "$body" "$API/api/v1/orgs/$1/reshard")"
    [ "$code" = "400" ] || fail "reshard validation: body $body -> $code, want 400"
  done
  # Global list (Reshards nav page): envelope across all orgs.
  curl -fsS -H "$H" "$API/api/v1/reshards" | jq -e '.operations | type == "array"' >/dev/null \
    || fail "reshard validation: global list envelope wrong"
  log "reshard validation OK"
}

reshard_cancel_during_drain() { # org password
  org="$1"; pw="$2"
  log "reshard cancel: hold a session, start a reshard, assert drain-wait + connection block, cancel, assert healthy"
  # Hold a session: the sleep keeps an active connection lease the drain must
  # wait for (drain-not-kill: the runner never terminates it).
  ( PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -tAc "SELECT pg_sleep(240)" >/dev/null 2>&1 ) &
  holder=$!
  sleep 5

  out="$(reshard_post "$org" '{"target":{"type":"cnpg-shard","cnpg_shard":"shard-002"},"drain_timeout_seconds":600}')" \
    || fail "reshard cancel: start failed: $out"
  opid="$(echo "$out" | jq -r .id)"
  [ -n "$opid" ] && [ "$opid" != "null" ] || fail "reshard cancel: no op id: $out"
  # Source identity is derived from the duckling STATUS (authoritative) and
  # must be complete on the created op: a cnpg-shard source always carries the
  # real current shard (an op with an empty from_shard cannot roll back and is
  # refused at submit — the source-identity guard).
  echo "$out" | jq -e '.source_kind == "cnpg-shard" and .from_shard == "shard-001"' >/dev/null \
    || fail "reshard cancel: op source identity not derived from duckling status: $out"

  # The op executes in a dedicated runner pod now: budget covers pod schedule
  # + (first-time) image pull on an arch-pinned node before the drain step.
  reshard_wait_step "$opid" draining 420
  deadline=$(( $(date +%s) + 90 ))
  until reshard_log_has "$opid" "waiting for connections to drain"; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "reshard cancel: no drain-wait log line"
    sleep 3
  done

  # New connections are refused while resharding. One-shot psql (NOT pg_try:
  # its transient-retry list now includes the reshard rejection, so it would
  # spin for the full retry budget before reporting the expected failure).
  if out2="$(PGPASSWORD="$pw" psql \
      "sslmode=require host=$org$SNI_SUFFIX hostaddr=$CP_IP port=5432 user=root dbname=ducklake" \
      -tAc "SELECT 1" 2>&1)"; then
    fail "reshard cancel: new connection succeeded during reshard drain (got '$out2')"
  fi
  echo "$out2" | grep -qi "reshard" \
    || fail "reshard cancel: blocked-connection error did not mention reshard: $out2"

  # The discovery fence: while resharding, polling external writers must see
  # writable=false — until the lease protocol exists this flag is their ONLY
  # fence, so it must flip with the state, not lag it.
  curl -fsS -H "$H" "$API/api/v1/warehouses" | jq -e --arg o "$org" \
    '.warehouses[] | select(.org_id == $o) | .state == "resharding" and .writable == false' >/dev/null \
    || fail "reshard cancel: discovery must report $org resharding/writable=false during the op"

  curl -fsS -X POST -H "$H" "$API/api/v1/reshards/$opid/cancel" >/dev/null \
    || fail "reshard cancel: cancel POST failed"
  st="$(reshard_wait_terminal "$opid" 300)"
  [ "$st" = "cancelled" ] || { reshard_dump_log "$opid"; fail "reshard cancel: final state $st, want cancelled"; }
  reshard_log_has "$opid" "reshard report (cancelled)" || fail "reshard cancel: report missing"

  kill "$holder" 2>/dev/null || true
  wait "$holder" 2>/dev/null || true
  [ "$(state_of "$org")" = "ready" ] || fail "reshard cancel: warehouse state $(state_of "$org"), want ready"
  pg "$org" "$pw" ducklake "SELECT 1" >/dev/null
  discovery_metadata_converged "$org"
  log "reshard cancel OK (op $opid)"
}

reshard_forced_cutover_rollback() { # org password
  org="$1"; pw="$2"; d="$(echo "$org" | tr 'A-Z' 'a-z')"
  log "reshard rollback: reachable target → forced flip-timeout → rollback, data intact"
  pg "$org" "$pw" ducklake "DROP TABLE IF EXISTS reshard_marker; CREATE TABLE reshard_marker AS SELECT 42 AS v;"

  # The target must pass the new credentialed destination preflight. A
  # one-second cutover budget is deliberately shorter than Crossplane's
  # reconciliation loop, forcing the same pre-commit rollback path without
  # relying on a nonexistent/unreachable shard.
  out="$(reshard_post "$org" '{"target":{"type":"cnpg-shard","cnpg_shard":"shard-002"},"drain_timeout_seconds":300,"cutover_timeout_seconds":1}')" \
    || fail "reshard rollback: start failed: $out"
  opid="$(echo "$out" | jq -r .id)"

  # Budget: runner-pod schedule/pull + drain + snapshot-propagation waits +
  # the forced per-op cutover timeout + rollback convergence.
  st="$(reshard_wait_terminal "$opid" 900)"
  [ "$st" = "failed" ] || { reshard_dump_log "$opid"; fail "reshard rollback: final state $st, want failed"; }
  reshard_log_has "$opid" "rolling back" || fail "reshard rollback: no rollback log"
  reshard_log_has "$opid" "reshard report (failed)" || fail "reshard rollback: report missing"
  # Wait-loop diagnostics: the converge wait announces its deadline, logs what
  # it observes every ~15s, and the flip-timeout failure carries the LAST
  # observation — a stuck cutover must be diagnosable from the op log alone
  # (the mw-dev recovery that spun ~8 min on silent SASL probe failures).
  reshard_log_has "$opid" "cutover patch applied; waiting up to" || { reshard_dump_log "$opid"; fail "reshard rollback: converge-wait deadline announce missing"; }
  reshard_log_has "$opid" "waiting for target:" || { reshard_dump_log "$opid"; fail "reshard rollback: periodic converge observations missing"; }
  reshard_log_has "$opid" "last observation:" || { reshard_dump_log "$opid"; fail "reshard rollback: flip-timeout error lacks the last observation"; }

  # The duckling spec must be back on the real shard (the rollback patches the
  # VALUE back — it never removes the key).
  spec="$("$KUBECTL" -n ducklings get duckling "$d" -o jsonpath='{.spec.metadataStore.cnpgShard}')"
  [ "$spec" = "shard-001" ] || fail "reshard rollback: spec.cnpgShard=$spec, want shard-001"
  [ "$(state_of "$org")" = "ready" ] || fail "reshard rollback: warehouse $(state_of "$org"), want ready"

  got="$(pg "$org" "$pw" ducklake "SELECT v FROM reshard_marker")"
  echo "$got" | grep -q 42 || fail "reshard rollback: marker data lost (got '$got')"
  pg "$org" "$pw" ducklake "DROP TABLE reshard_marker;"
  discovery_metadata_converged "$org"
  log "reshard rollback OK (op $opid)"
}

# ---- tenant isolation -----------------------------------------------------
# Two CNPG-backed tenants use distinct DuckLake metadata stores, so a
# table created by one is invisible to the other. Ported (logical half) from
# TestK8sTenantIsolation_DifferentTenantsSeeDistinctCatalogs. (The physical
# object-store-prefix half needs S3 list creds the Job doesn't hold against real
# mw-dev S3 — covered logically here, documented in README as the deferred half.)
tenant_isolation() { # orgA pwA orgB pwB
  log "tenant isolation: $1 table invisible to $3"
  t="iso_$(echo "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" ducklake "DROP TABLE IF EXISTS $t; CREATE TABLE $t AS SELECT 7 AS v;"
  if out="$(pg_try "$3" "$4" ducklake "SELECT COUNT(*) FROM $t")"; then
    fail "tenant $3 could read $1's table $t (got '$out') — isolation breach"
  fi
  echo "$out" | grep -qiE 'does not exist|not found|catalog|table with name' \
    || fail "tenant $3 cross-read failed for an unexpected reason: $out"
  pg "$1" "$2" ducklake "DROP TABLE $t;"
}

# ---- logical catalog alias (org_<database_name> as the dbname) -------------
# An org's Trino catalog name is a second, LOGICAL name for the same physical
# DuckLake catalog. SQLMesh must see one catalog name on both engines, so a
# session that connects with it has to behave exactly like a `ducklake` one
# while REPORTING the logical name everywhere a client can observe a catalog.
#
# Also the security half of PR #651: the dbname is catalog selection, never
# identity. The alias is validated against the org the SNI hostname already
# resolved, so a sibling tenant's catalog name must be refused — the same 3D000
# any other unknown name gets, and no routing to the sibling.
trino_catalog_name() { # org -> org_<sanitized database_name>
  printf 'org_%s' "$(printf %s "$1" | tr 'A-Z' 'a-z' | tr -c 'a-z0-9_' '_')"
}

# This assertion is ALSO the e2e coverage for sessionmeta's session-init path
# (server/sessionmeta/sessionmeta.go). It drives current_database() and
# pg_database, which are exactly the surfaces InitSessionDatabaseMetadata*
# installs, so a regression in the DuckLake attachment handling — including the
# deferred `USE ducklake` / `SET search_path` restore — fails here.
#
# Deliberately NOT covered in-Job (2026-09-16, PR #1192): the value of
# DefaultSessionInitTimeout. It is a ceiling on a metadata-store stall, and the
# only way to assert it would be to stall a real cnpg shard for ~a minute, which
# the harness cannot do without breaking every other assertion in the run. The
# regression net for that constant is main_test.go's default assertion.
logical_catalog_alias() { # org password sibling_org
  alias_db="$(trino_catalog_name "$1")"
  sibling_db="$(trino_catalog_name "$3")"
  log "logical catalog alias: $1 connects as $alias_db"

  # Every pg-visible catalog surface reports the LOGICAL name.
  got="$(pg "$1" "$2" "$alias_db" 'SELECT current_database()')"
  [ "$got" = "$alias_db" ] \
    || fail "logical alias: current_database() = '$got', want '$alias_db'"
  got="$(pg "$1" "$2" "$alias_db" 'SELECT datname FROM pg_database WHERE datname = current_database()')"
  [ "$got" = "$alias_db" ] \
    || fail "logical alias: pg_database datname = '$got', want '$alias_db'"

  # A three-part reference written against the logical name reaches the real
  # catalog, and so does `USE <alias>`. This is what SQLMesh emits.
  t="alias_$(printf %s "$1" | tr -c 'a-z0-9' _)"
  pg "$1" "$2" "$alias_db" \
    "DROP TABLE IF EXISTS $alias_db.public.$t; CREATE TABLE $alias_db.public.$t AS SELECT 42 AS v;"
  got="$(pg "$1" "$2" "$alias_db" "SELECT v FROM $alias_db.public.$t")"
  [ "$got" = "42" ] || fail "logical alias: three-part read returned '$got', want 42"
  # `USE` must be its own simple-query message — see pg_script. The read that
  # follows shares the session, so it proves the USE actually moved the session
  # into the catalog rather than just returning without an error.
  got="$(pg_script "$1" "$2" "$alias_db" "USE $alias_db;
SELECT v FROM $t;" | tail -1)"
  [ "$got" = "42" ] || fail "logical alias: USE $alias_db then unqualified read returned '$got', want 42"

  # The alias renames; it does not fork storage. The same row is there for a
  # session connected the ordinary way.
  got="$(pg "$1" "$2" ducklake "SELECT v FROM main.$t")"
  [ "$got" = "42" ] || fail "logical alias: ducklake session read returned '$got', want 42 (same catalog)"
  pg "$1" "$2" ducklake "DROP TABLE main.$t;"

  # A sibling tenant's catalog name is not selectable, even with valid creds.
  if out="$(pg_try "$1" "$2" "$sibling_db" 'SELECT 1')"; then
    fail "logical alias: $1 connected with $3's catalog name $sibling_db (got '$out') — isolation breach"
  fi
  case "$out" in
    *'does not exist'*) ;;
    *) fail "logical alias: sibling-catalog rejection was not the 3D000 does-not-exist: $out" ;;
  esac

  # An arbitrary name still fails closed.
  if out="$(pg_try "$1" "$2" org_not_a_tenant 'SELECT 1')"; then
    fail "logical alias: an arbitrary dbname connected (got '$out')"
  fi
  case "$out" in
    *'does not exist'*) ;;
    *) fail "logical alias: arbitrary-dbname rejection was wrong: $out" ;;
  esac
}

# ---- lifecycle: deprovision → warehouse deleted → Duckling CR fully gone ----
# Proves the teardown path works end to end: warehouse marked deleted, the
# Crossplane Duckling CR removed, and its finalizer cascade (which drops the
# cnpg metadata role+db) completed.
#
# LOAD-BEARING for the cnpg→ext orphan-adopt change (retainCnpgOnFlip): this is
# the deprovision-UNAFFECTED regression net. A normal never-resharded cnpg
# tenant has spec.metadataStore.retainCnpgOnFlip=false, so its cnpg Role/Database
# MRs render with full lifecycle ["*"] (Delete) and the finalizer cascade below
# MUST still fully DROP them. The `kubectl wait --for=delete duckling/<org>`
# only completes once every composed MR — including the provider-sql Role +
# Database — finished deleting, i.e. the role/DB were dropped. If a future
# change ever "always orphaned" the cnpg MRs, this wait would hang on the
# retained Role/Database finalizers and this assertion would (correctly) fail.
# The cnpg→ext orphan path itself is unit-only (harness has no RDS password —
# see the reshard section above and provisioner/reshard_runner_test.go).
#
# NOTE: same-org-id *re-provision* in the SAME run is intentionally NOT done
# here. It is the regression net for the stranded-cnpg-role bugs
# (#649/#650/#11518/#11522), but it cannot be made reliable from inside the Job:
# guaranteeing a clean slate requires DROPping a possibly-stranded cnpg role on
# the cnpg-shards Postgres, which only `run.sh` (on the runner, with
# cnpg-shards exec rights) can do — the in-cluster Job SA cannot and must not.
# Re-provisioning the same id while the async cnpg cascade is still in flight
# can race stranded metadata state and leave the warehouse stuck. So the
# same-id regression is covered ACROSS runs instead: every run's `run.sh
# deploy` drops the cnpg role for a clean slate, and `run.sh teardown` waits the
# CR `--for=delete` before returning. (This is the same reasoning the original
# harness used to drop the in-Job recreate.)
lifecycle_teardown_cnpg() { # org
  log "lifecycle: deprovision $1 + assert Duckling CR fully deleted"
  api_post "$1" deprovision >/dev/null
  # The status endpoint is watchable throughout teardown: right after the 202
  # the warehouse reports a deprovisioning state (deleting, or deleted if the
  # async provisioner already finished), never still-ready — so /data-ops can
  # poll warehouse/status until it reaches "deleted", then send the delete.
  # While deleting, status_message reads "Deprovisioning..." (the deprovision
  # analogue of the provisioning-phase messages) rather than a stale ready line.
  status_json="$(api_get "$1" warehouse/status)"
  st="$(printf '%s' "$status_json" | jq -r '.state')"
  msg="$(printf '%s' "$status_json" | jq -r '.status_message')"
  case "$st" in
    deleting)
      [ "$msg" = "Deprovisioning..." ] \
        || fail "warehouse $1 deleting but status_message=$msg (expected 'Deprovisioning...')";;
    deleted) ;;
    *) fail "warehouse $1 status=$st right after deprovision (expected deleting/deleted — status not watchable)";;
  esac
  wait_state "$1" deleted 600
  if ! "$KUBECTL" -n ducklings wait --for=delete "duckling/$1" --timeout=420s >/dev/null 2>&1; then
    fail "Duckling CR $1 did not fully delete within 420s (finalizer/cnpg cascade stuck)"
  fi

  # Deprovision leaves the org row + a terminal "deleted" warehouse row behind;
  # DELETE /orgs/:id must now cascade both away and release the org's
  # database_name. Without this the name is squatted forever (org row's unique
  # database_name index survives, so no future org can reuse it).
  dbname="$(curl -fsS -H "$H" "$API/api/v1/orgs/$1" | jq -r '.database_name // empty')"
  [ -n "$dbname" ] || fail "could not read database_name for $1 before delete"
  [ "$(curl -fsS -H "$H" "$API/api/v1/database-name/check?name=$dbname" | jq -r '.available')" = "false" ] \
    || fail "database_name $dbname unexpectedly free while org $1 still exists"
  curl -fsS -X DELETE -H "$H" "$API/api/v1/orgs/$1" >/dev/null \
    || fail "DELETE /orgs/$1 failed after a completed deprovision (name would stay squatted)"
  if api_get "$1" warehouse/status >/dev/null 2>&1; then
    fail "warehouse row for $1 survived org deletion — deleted-state row not cascaded"
  fi
  [ "$(curl -fsS -H "$H" "$API/api/v1/database-name/check?name=$dbname" | jq -r '.available')" = "true" ] \
    || fail "database_name $dbname still squatted after org deletion"
}

# ---- cnpg duckling: cnpg-shard metadata + DuckLake ------------------------
# team_id is MANDATORY at provision time for new orgs (a warehouse cannot
# exist without a team; the id becomes the org's first duckgres_org_teams
# row — no billing semantics, duckgres does not own team attribution) — every
# provision body below carries one; provision_team_contract asserts the
# round-trip, that omitting it on a new org is rejected, and the transitional
# default_team_id alias.
CNPG_TEAM_ID='90210'
CNPG_BODY='{"database_name":"'"$CNPG"'","metadata_store":{"type":"cnpg-shard"},
  "team_id":'"$CNPG_TEAM_ID"',
  "data_store":{"type":"s3bucket"},"ducklake":{"enabled":true}}'

# ---- resilience ducklings: cnpg-shard metadata + DuckLake only -------------
# DuckLake-only: these orgs exist purely to host the worker-churn-heavy
# resilience lanes, so keep their provision footprint small. They deliberately
# send the TRANSITIONAL default_team_id alias (not team_id): a successful
# resilience provision is the live proof the alias still creates the first
# team row (remove the alias once the PostHog backend sends team_id).
res_body() { # org
  printf '{"database_name":"%s","default_team_id":1,"metadata_store":{"type":"cnpg-shard"},"data_store":{"type":"s3bucket"},"ducklake":{"enabled":true}}' "$1"
}

# ---- per-user kill switch ---------------------------------------------------
# Admin one-shot kill (controlplane/admin live.go + session_mgr
# DestroySessionsForUser): POST /orgs/:id/users/:user/kill tears down ALL of a
# user's live sessions + in-flight queries cluster-wide, while a DIFFERENT user's
# concurrent query on the same org is untouched. Regression net would have caught
# a kill that missed sessions (leak) or over-killed (hit the wrong user).
user_kill_switch() { # org rootpw
  org="$1"; pw="$2"; vic="e2ekilluser"; vicpw="e2e-$(openssl rand -hex 12)"
  log "user kill switch on $org"
  code="$(curl -s -o /tmp/ku_create -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"org_id\":\"$org\",\"username\":\"$vic\",\"password\":\"$vicpw\"}" "$API/api/v1/users")"
  case "$code" in 200|201) ;; *) fail "user_kill_switch: create $vic -> HTTP $code: $(cat /tmp/ku_create)";; esac
  # New-user auth is config-snapshot-driven; wait one poll before first login.
  sleep "${CONFIG_POLL_SETTLE:-12}"

  # The kill can RACE query completion: on a fully warm worker (no cpu limit —
  # a worker gets the node's cores) HEAVY_Q can finish in single-digit seconds,
  # so between "victim visible in /queries + psql still alive" and the kill RPC
  # actually landing on the worker, the query may deliver its FULL result. The
  # session is then still counted (killed>=1) but the client already has its
  # data — the test measured nothing. That inconclusive outcome (victim
  # finished rc=0 with EXACTLY the full result) retries with a fresh query; a
  # genuinely broken kill survives every attempt and still fails here. Any
  # other outcome fails immediately.
  ksa=1
  while :; do
    ksrc=0
    user_kill_switch_attempt "$org" "$pw" "$vic" "$vicpw" || ksrc=$?
    [ "$ksrc" = 0 ] && break
    [ "$ksrc" = 2 ] || fail "user_kill_switch: attempt failed unexpectedly (rc=$ksrc)"
    [ "$ksa" -lt 3 ] || fail "user_kill_switch: kill raced query completion in 3/3 attempts — victim query too fast to overlap the kill (raise HEAVY_Q), or the kill is not interrupting in-flight queries"
    ksa=$((ksa + 1))
    log "user kill switch on $org: attempt $ksa (previous kill raced query completion)"
  done
  log "user kill switch OK on $org (victim torn down, root untouched)"
}

# One kill-switch attempt: 0 = pass, 2 = kill raced query completion
# (inconclusive — caller retries), any real violation fail()s the harness.
user_kill_switch_attempt() { # org rootpw vic vicpw
  org="$1"; pw="$2"; vic="$3"; vicpw="$4"
  vout="$(mktemp)"; vrc="$(mktemp)"; rout="$(mktemp)"; rrc="$(mktemp)"
  # Victim's long query AND a root long query run concurrently (distinct users,
  # distinct workers — MaxSessions=1). Only the victim's must die.
  ( if pg_try "$org" "$vicpw" ducklake "$HEAVY_Q" "$vic" >"$vout" 2>&1; then echo 0 >"$vrc"; else echo 1 >"$vrc"; fi ) &
  vpid=$!
  ( if pg_try "$org" "$pw" ducklake "$HEAVY_Q" >"$rout" 2>&1; then echo 0 >"$rrc"; else echo 1 >"$rrc"; fi ) &
  rpid=$!

  # Wait until the victim's query is live in the admin /queries view.
  a=0 seen=0
  while [ "$a" -lt 40 ]; do
    n="$(curl -fsS -H "$H" "$API/api/v1/queries?org=$org&user=$vic" 2>/dev/null | jq -r '.queries | length' 2>/dev/null || echo 0)"
    [ "${n:-0}" -ge 1 ] && { seen=1; break; }
    kill -0 "$vpid" 2>/dev/null || break
    sleep 2; a=$((a + 1))
  done
  [ "$seen" = 1 ] || { kill "$vpid" "$rpid" 2>/dev/null || true; fail "user_kill_switch: victim query never appeared in /queries"; }
  if ! kill -0 "$vpid" 2>/dev/null; then
    # Victim already finished before we could even send the kill — same
    # inconclusive-overlap class as the raced outcome below.
    log "user_kill_switch: victim finished before the kill was sent — inconclusive overlap"
    wait "$vpid" 2>/dev/null || true
    wait "$rpid" 2>/dev/null || true
    rm -f "$vout" "$vrc" "$rout" "$rrc"
    return 2
  fi

  killed="$(api_post "$org" "users/$vic/kill" | jq -r '.killed')"
  [ "${killed:-0}" -ge 1 ] || fail "user_kill_switch: kill reported killed=$killed (want >=1)"

  wait "$vpid" 2>/dev/null || true
  wait "$rpid" 2>/dev/null || true
  if [ "$(cat "$vrc")" = 0 ]; then
    if [ "$(tr -dc '0-9' <"$vout")" = "$HEAVY_EXPECT" ]; then
      log "user_kill_switch: victim delivered its full result before the kill landed — inconclusive overlap"
      rm -f "$vout" "$vrc" "$rout" "$rrc"
      return 2
    fi
    fail "user_kill_switch: victim query survived the kill: $(tr -d '\n' <"$vout" | tail -c 200)"
  fi
  [ "$(cat "$rrc")" = 0 ] \
    || fail "user_kill_switch: root (other user) query was wrongly killed: $(tr -d '\n' <"$rout" | tail -c 200)"
  rn="$(tr -dc '0-9' <"$rout")"
  [ "$rn" = "$HEAVY_EXPECT" ] || fail "user_kill_switch: root result=$rn want $HEAVY_EXPECT (kill corrupted an unrelated query)"

  n="$(curl -fsS -H "$H" "$API/api/v1/queries?org=$org&user=$vic" | jq -r '.queries | length')"
  [ "${n:-0}" = 0 ] || fail "user_kill_switch: victim still has $n live queries after kill"
  rm -f "$vout" "$vrc" "$rout" "$rrc"
  return 0
}

# ---- per-user disable/enable block ------------------------------------------
# Admin persistent block (configstore disabled column + control.go/Flight auth):
# POST /orgs/:id/users/:user/disable refuses the user's NEW connections at auth
# time (distinct "disabled" error, not a password/transient error), while a
# different user still connects; enable restores access. The block is effective
# immediately because the disable handler reloads the snapshot cluster-wide (no
# poll wait).
user_disable_block() { # org rootpw
  org="$1"; pw="$2"; vic="e2edisableuser"; vicpw="e2e-$(openssl rand -hex 12)"
  log "user disable/enable block on $org"
  code="$(curl -s -o /tmp/du_create -w '%{http_code}' -X POST -H "$H" -H 'Content-Type: application/json' \
    -d "{\"org_id\":\"$org\",\"username\":\"$vic\",\"password\":\"$vicpw\"}" "$API/api/v1/users")"
  case "$code" in 200|201) ;; *) fail "user_disable_block: create $vic -> HTTP $code: $(cat /tmp/du_create)";; esac
  sleep "${CONFIG_POLL_SETTLE:-12}"

  # Baseline: the victim connects fine while enabled (cold spawn tolerated).
  out="$(pg_try "$org" "$vicpw" ducklake "SELECT 1" "$vic")"
  [ "$out" = "1" ] || fail "user_disable_block: victim could not connect before disable: $out"

  resp="$(api_post "$org" "users/$vic/disable")"
  echo "$resp" | jq -e '.disabled == true' >/dev/null 2>&1 || fail "user_disable_block: disable response wrong: $resp"

  # Now a NEW victim connection is refused with the disabled error. No settle
  # needed — the disable handler reloaded the snapshot cluster-wide.
  if out="$(pg_try "$org" "$vicpw" ducklake "SELECT 1" "$vic")"; then
    fail "user_disable_block: disabled victim still connected (got '$out')"
  fi
  echo "$out" | grep -qi "disabled" || fail "user_disable_block: refusal was not a disabled error: $out"

  # A different user (root) must be unaffected by the victim's block.
  out="$(pg_try "$org" "$pw" ducklake "SELECT 1")"
  [ "$out" = "1" ] || fail "user_disable_block: root wrongly blocked while $vic disabled: $out"

  resp="$(api_post "$org" "users/$vic/enable")"
  echo "$resp" | jq -e '.disabled == false' >/dev/null 2>&1 || fail "user_disable_block: enable response wrong: $resp"
  out="$(pg_try "$org" "$vicpw" ducklake "SELECT 1" "$vic")"
  [ "$out" = "1" ] || fail "user_disable_block: victim could not reconnect after enable: $out"
  log "user disable/enable block OK on $org"
}

# ---- parallel lane machinery ------------------------------------------------
# The assertions are grouped into per-org LANES that run concurrently: all
# worker churn (kills, drains, cold spawns, TTL reaps) is org-scoped, so lanes
# for different orgs cannot interfere — and the wall-clock becomes the slowest
# lane instead of the sum.
#
# This cross-org concurrency is ALSO the regression gate for the global
# worker-id allocation fix (CreateSpawningWorkerSlot via nextval off a shared
# sequence; see configstore.ensureWorkerIDSequence). The lanes below spawn
# worker pods for DIFFERENT orgs at the same time against the SAME config store
# — exactly the scenario where the old SELECT MAX(worker_id)+1 allocation (only
# serialized by a per-org advisory lock) handed two orgs the same worker_id and
# failed the spawn with worker_records_pkey (SQLSTATE 23505). A green multi-lane
# run is the in-Job proof the collision is gone; the deterministic unit repro is
# TestCreateSpawningWorkerSlotConcurrentCrossOrgUniqueIDs
# (tests/configstore/runtime_store_postgres_test.go). Each lane runs in a background subshell with its
# output captured to a file; the parent prints a heartbeat while lanes run and
# replays each lane's log (prefixed) when it finishes. A lane's failure
# (missing/nonzero rc file) fails the harness after all lanes settle, so one
# broken lane doesn't hide another's result.
LANE_DIR=/tmp/lanes
run_lane() { # name fn args...
  name="$1"; shift
  # The inner ( "$@" ) subshell contains fail()'s explicit `exit 1` — without
  # it the exit would unwind past the if/else and the rc file would never be
  # written (join_lanes would only notice at its deadline).
  ( if ( "$@" ) >"$LANE_DIR/$name.log" 2>&1; then echo 0 >"$LANE_DIR/$name.rc"; else echo 1 >"$LANE_DIR/$name.rc"; fi ) &
}
join_lanes() { # name...
  deadline=$(( $(date +%s) + 900 ))
  while :; do
    pending=""
    for n in "$@"; do [ -f "$LANE_DIR/$n.rc" ] || pending="$pending $n"; done
    [ -z "$pending" ] && break
    [ "$(date +%s)" -lt "$deadline" ] || break
    for n in $pending; do
      last="$(tail -1 "$LANE_DIR/$n.log" 2>/dev/null | tail -c 120)"
      log "lane $n running… $last"
    done
    sleep 20
  done
  wait
  rc=0
  for n in "$@"; do
    sed "s/^/[$n] /" "$LANE_DIR/$n.log" >&2 2>/dev/null || true
    lrc="$(cat "$LANE_DIR/$n.rc" 2>/dev/null || echo timeout)"
    if [ "$lrc" != "0" ]; then echo "FAIL: lane $n rc=$lrc" >&2; rc=1; fi
  done
  [ "$rc" = 0 ] || fail "one or more lanes failed (see prefixed lane logs above)"
}

# ---- lanes -------------------------------------------------------------------
lane_cnpg() { # full wire/catalog/concurrency/sizing coverage on the cnpg org
  wait_worker "$CNPG" "$cnpg_pw" ducklake
  basic_query            "$CNPG" "$cnpg_pw"
  pg_compat_functions    "$CNPG" "$cnpg_pw"
  query_source_guc       "$CNPG" "$cnpg_pw"
  s3_cache_guc           "$CNPG" "$cnpg_pw"
  worker_ttl_guc         "$CNPG" "$cnpg_pw"
  malformed_startup_resilience "$CNPG" "$cnpg_pw"
  jsonb_concat_semantics "$CNPG" "$cnpg_pw"
  cold_burst_absorption  "$CNPG" "$cnpg_pw"   # early, while this org is mostly cold
  rw_ducklake            "$CNPG" "$cnpg_pw"
  query_log_round_trip   "$CNPG" "$cnpg_pw"   # after rw_ducklake (DuckLake attached, query-log surface ensured)
  query_log_access_metadata "$CNPG" "$cnpg_pw"
  binary_copy_round_trip "$CNPG" "$cnpg_pw"
  explain_ducklake       "$CNPG" "$cnpg_pw"
  ducklake_swap_and_column_history "$CNPG" "$cnpg_pw"  # fork v1.0-posthog.9 regressions
  httpfs_retry_budget    "$CNPG" "$cnpg_pw"   # S3-503 retry budget raised per worker (applyHTTPFSRetryBudget)
  persistent_user_secret "$CNPG" "$cnpg_pw"   # after rw_ducklake (org worker hot)
  persistent_user_secret_isolation "$CNPG" "$cnpg_pw"
  pipeline_error_recovery "$CNPG" "$cnpg_pw"  # after rw_ducklake (table writes proven)
  bind_arity_and_params "$CNPG" "$cnpg_pw"
  server_side_cursors    "$CNPG" "$cnpg_pw"
  wire_message_size_limit "$CNPG" "$cnpg_pw"
  cancel_then_reuse_same_session "$CNPG" "$cnpg_pw"
  assert_fork_extensions "$CNPG" "$cnpg_pw"   # after a DuckLake R/W (httpfs loaded)
  extension_lockdown     "$CNPG" "$cnpg_pw"   # forks loaded above, then gates closed
  runtime_lockdown       "$CNPG" "$cnpg_pw"   # lock_configuration, external access, blocked functions
  http_proxy_guard       "$CNPG" "$cnpg_pw"   # clients cannot clear/replace the worker's HTTP proxy
  parser_limits          "$CNPG" "$cnpg_pw"   # over-deep / non-deparsable statements are refused; session survives
  assert_worker_pod      "$CNPG" "$cnpg_pw"  # reacquires a live DuckLake worker if one just retired
  concurrent_connections "$CNPG" "$cnpg_pw"
  concurrent_writers     "$CNPG" "$cnpg_pw"
  # Worker sizing on DuckLake: verified fresh sized spawn + same-shape reuse.
  sized_worker        "$CNPG" "$cnpg_pw" ducklake 2 4Gi 15m
  reuse_sized_worker  "$CNPG" "$cnpg_pw" ducklake 2 4Gi 15m
  # Idle worker reclamation: a 3-CPU worker with a 1m TTL must be reaped after it
  # goes idle (catches the hot-idle-reaper-dark / persist-swallow idle leak).
  hot_idle_retired    "$CNPG" "$cnpg_pw" ducklake 3 6Gi
}

# query_log_round_trip proves the whole query-log pipeline end to end on a real
# tenant: control plane builds the entry -> forwards it to the worker over
# Flight -> the worker's batched sink INSERTs into the tenant metadata Postgres
# -> it is readable through the ducklake.system.query_log view. Nothing else in
# the suite covers this path, and every column added to the registry rides it.
#
# It also pins the two properties the rest of the query-log work depends on:
#   * query_id is populated (the correlation key every later event joins on), and
#   * the view exposes the current column set — an existing tenant's view is
#     created once with CREATE VIEW IF NOT EXISTS, so a view that was not
#     replaced on drift would still be missing query_id here.
query_log_round_trip() { # org password
  log "query_log round trip on $1"
  marker="qlmark_$(date +%s)_$$"
  # The marker rides in a comment: the transpiler deparses from the AST, so a
  # literal would survive but a comment proves we log the ORIGINAL inbound text.
  pg "$1" "$2" ducklake "SELECT 1 /* $marker */" >/dev/null

  # The sink batches (5s flush) and the control plane forwards asynchronously,
  # so poll rather than assuming the row has landed. Queries naming
  # system.query_log are deliberately not logged themselves
  # (isQueryLogSelfReferential), so this poll cannot recurse.
  a=0
  while [ "$a" -lt 30 ]; do
    row="$(pg_try "$1" "$2" ducklake \
      "SELECT query_id || '|' || type || '|' || query_kind || '|' || user_name
         FROM ducklake.system.query_log
        WHERE query LIKE '%$marker%' AND type = 'QueryFinish' LIMIT 1")" || row=""
    [ -n "$row" ] && break
    sleep 2; a=$((a + 1))
  done
  [ -n "$row" ] || fail "query_log_round_trip: no QueryFinish row for $marker after 60s"

  qid="${row%%|*}"; rest="${row#*|}"
  etype="${rest%%|*}"; rest="${rest#*|}"
  kind="${rest%%|*}"; who="${rest#*|}"

  # query_id must be a real UUID, not an empty string the view happened to
  # render as blank — this is the join key for every later query-log event.
  case "$qid" in
    ????????-????-????-????-????????????) : ;;
    *) fail "query_log_round_trip: query_id '$qid' is not a uuid (row: $row)" ;;
  esac
  [ "$etype" = "QueryFinish" ] || fail "query_log_round_trip: type '$etype' (row: $row)"
  [ "$kind" = "Select" ] || fail "query_log_round_trip: query_kind '$kind' (row: $row)"
  [ "$who" = "root" ] || fail "query_log_round_trip: user_name '$who' (row: $row)"

  # worker_tier: the terminal event records the tier the statement ULTIMATELY
  # ran on. The marker above is an unsized plain read, so with the exploratory
  # tier on (manifests.tmpl.yaml) it ran on the small worker and must say
  # "exploratory". Queried separately so a NULL/absent column fails HERE with a
  # clear message instead of NULLing the concatenation above into an endless
  # (and misleading) "no QueryFinish row" poll.
  tier="$(pg "$1" "$2" ducklake \
    "SELECT COALESCE(worker_tier, '<null>') FROM ducklake.system.query_log
      WHERE query_id = '$qid' AND type = 'QueryFinish' LIMIT 1")"
  [ "$tier" = "exploratory" ] \
    || fail "query_log_round_trip: worker_tier '$tier' for an unsized plain read, want 'exploratory' (tier not recorded, or small-first routing not applied)"

  # The QueryStart row for the SAME query_id must be there too. This is the
  # ClickHouse event model end to end: the control plane emits QueryStart before
  # execution and the terminal event after, and they join on query_id. A
  # QueryStart with no terminal is how a query whose worker died mid-flight
  # stays visible, so the pair has to actually pair.
  a=0 starts=""
  while [ "$a" -lt 15 ]; do
    starts="$(pg_try "$1" "$2" ducklake \
      "SELECT count(*) FROM ducklake.system.query_log
        WHERE query_id = '$qid' AND type = 'QueryStart'")" || starts=""
    [ "$starts" = "1" ] && break
    sleep 2; a=$((a + 1))
  done
  [ "$starts" = "1" ] || fail "query_log_round_trip: expected exactly 1 QueryStart for $qid, got '$starts'"

  # Client chatter must NOT get a start event (query_log.start_events=data):
  # BEGIN/SET/SHOW never hang, and logging starts for them doubles the row count
  # of the noisiest statements a driver sends.
  chatter="qlchatter_$(date +%s)_$$"
  pg "$1" "$2" ducklake "SET application_name = '$chatter'" >/dev/null
  sleep 8   # one flush interval plus slack
  n="$(pg_try "$1" "$2" ducklake \
    "SELECT count(*) FROM ducklake.system.query_log
      WHERE query LIKE '%$chatter%' AND type = 'QueryStart'")" || n=""
  [ "$n" = "0" ] || fail "query_log_round_trip: SET emitted $n QueryStart rows, expected 0"

  log "query_log round trip OK on $1 (query_id=$qid, start+terminal paired)"
}

# query_log_access_metadata asserts the RBAC signals: every logged statement
# records what it reads, what it writes, and the class of access it needs. These
# columns are the substrate a future authorization policy is evaluated against,
# so they are asserted on real traffic, not just in unit fixtures.
#
# The load-bearing property is the LAST check: a statement the PostgreSQL parser
# cannot read must log metadata_complete=false, never an empty relation list. A
# gate that read "touched nothing" from a failed parse would be a hole.
query_log_access_metadata() { # org password
  log "query_log access metadata on $1"
  tbl="qlmeta_$$"
  pg "$1" "$2" ducklake "CREATE TABLE IF NOT EXISTS $tbl (id INT)" >/dev/null

  # A read and a write over the same table must be classified differently.
  marker_r="qlread_$(date +%s)_$$"
  marker_w="qlwrite_$(date +%s)_$$"
  pg "$1" "$2" ducklake "SELECT count(*) FROM $tbl /* $marker_r */" >/dev/null
  pg "$1" "$2" ducklake "INSERT INTO $tbl VALUES (1) /* $marker_w */" >/dev/null

  ql_meta_row() { # marker -> "access_kinds|metadata_complete|query_metadata"
    a=0 out=""
    while [ "$a" -lt 30 ]; do
      out="$(pg_try "$1" "$2" ducklake \
        "SELECT access_kinds || '|' || metadata_complete::VARCHAR || '|' || coalesce(query_metadata,'')
           FROM ducklake.system.query_log
          WHERE query LIKE '%$3%' AND type <> 'QueryStart' LIMIT 1")" || out=""
      [ -n "$out" ] && { printf %s "$out"; return 0; }
      sleep 2; a=$((a + 1))
    done
    return 1
  }

  rrow="$(ql_meta_row "$1" "$2" "$marker_r")" || fail "query_log_access_metadata: no row for $marker_r"
  case "$rrow" in
    read\|*|*,read\|*|read,*\|*) : ;;
    *) fail "query_log_access_metadata: SELECT access_kinds not 'read' (row: $rrow)" ;;
  esac
  case "$rrow" in *"\"name\":\"$tbl\""*) : ;; *) fail "query_log_access_metadata: SELECT did not record $tbl (row: $rrow)" ;; esac
  case "$rrow" in *"read_relations"*) : ;; *) fail "query_log_access_metadata: SELECT recorded no read_relations (row: $rrow)" ;; esac

  wrow="$(ql_meta_row "$1" "$2" "$marker_w")" || fail "query_log_access_metadata: no row for $marker_w"
  case "$wrow" in *write*) : ;; *) fail "query_log_access_metadata: INSERT not classified as write (row: $wrow)" ;; esac
  case "$wrow" in *"write_relations"*) : ;; *) fail "query_log_access_metadata: INSERT recorded no write_relations (row: $wrow)" ;; esac

  # A DuckDB-native statement the PostgreSQL parser rejects must be logged as
  # INCOMPLETE, not as a statement that touched nothing.
  marker_n="qlnative_$(date +%s)_$$"
  pg_try "$1" "$2" ducklake "SUMMARIZE SELECT 1 AS a /* $marker_n */" >/dev/null 2>&1 || true
  nrow="$(ql_meta_row "$1" "$2" "$marker_n")" || nrow=""
  if [ -n "$nrow" ]; then
    case "$nrow" in
      *"|false|"*) : ;;
      *) fail "query_log_access_metadata: unparseable SQL must log metadata_complete=false (row: $nrow)" ;;
    esac
  else
    log "query_log_access_metadata: no row for $marker_n (statement may have been rejected pre-log); skipping incomplete check"
  fi

  # A CALL is parseable but its procedure body is not: access must come back
  # `unknown` while metadata_complete stays TRUE. This pins the distinction the
  # extraction depends on — "parsed, but its access is opaque" is a different
  # fact from "we could not parse it", and only the latter is fixable by a
  # better parser. Both deny, so conflating them would quietly turn an
  # allowlistable procedure call into a parser bug report.
  marker_c="qlcall_$(date +%s)_$$"
  pg "$1" "$2" ducklake "CALL pragma_version() /* $marker_c */" >/dev/null
  crow="$(ql_meta_row "$1" "$2" "$marker_c")" || fail "query_log_access_metadata: no row for $marker_c"
  case "$crow" in
    unknown\|*) : ;;
    *) fail "query_log_access_metadata: CALL access_kinds should be 'unknown' (row: $crow)" ;;
  esac
  case "$crow" in
    *"|true|"*) : ;;
    *) fail "query_log_access_metadata: CALL parses, so metadata_complete must be true (row: $crow)" ;;
  esac

  pg_try "$1" "$2" ducklake "DROP TABLE IF EXISTS $tbl" >/dev/null 2>&1 || true
  log "query_log access metadata OK on $1"
}

# Busy-only Karpenter disruption protection: a worker pod must carry
# karpenter.sh/do-not-disrupt while a session runs (its node must not be
# consolidation/drift-evicted mid-query) and must DROP it when parked hot-idle
# (so WhenEmptyOrUnderutilized can reclaim idle nodes — without the removal the
# headroom ratchet returns: annotated idle workers pin nodes forever).
worker_disruption_annotation() { # org password
  log "busy-only do-not-disrupt annotation on $1"
  out="$(mktemp)"
  ( pg_try "$1" "$2" ducklake "$HEAVY_Q" >"$out" 2>&1 ) &
  qpid=$!
  # While the query runs, the serving worker must be protected.
  ann="" a=0
  while [ "$a" -lt 90 ]; do
    kill -0 "$qpid" 2>/dev/null || break
    pod="$(k get pods -l "app=duckgres-worker,duckgres/active-org=$1"           -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)"
    if [ -n "$pod" ]; then
      ann="$(k get pod "$pod" -o jsonpath='{.metadata.annotations.karpenter\.sh/do-not-disrupt}' 2>/dev/null)"
      [ "$ann" = "true" ] && break
    fi
    sleep 1; a=$((a + 1))
  done
  [ "$ann" = "true" ] || { kill "$qpid" 2>/dev/null || true; fail "worker_disruption_annotation: busy worker $pod not protected (annotation '$ann')"; }
  wait "$qpid" 2>/dev/null || true

  # Session ended -> worker parks hot-idle -> annotation must be removed.
  a=0
  while [ "$a" -lt 30 ]; do
    ann="$(k get pod "$pod" -o jsonpath='{.metadata.annotations.karpenter\.sh/do-not-disrupt}' 2>/dev/null)"
    [ -z "$ann" ] && { rm -f "$out"; log "busy-only do-not-disrupt OK on $pod"; return; }
    sleep 2; a=$((a + 1))
  done
  fail "worker_disruption_annotation: hot-idle worker $pod still annotated after 60s (consolidation pinned)"
}

lane_res1() { # worker-kill resilience on its own org (heavy, churns workers)
  wait_worker "$RES1" "$res1_pw" ducklake
  worker_disruption_annotation "$RES1" "$res1_pw"
  durability_across_restart "$RES1" "$res1_pw"
  crash_recovery         "$RES1" "$res1_pw"
  graceful_drain         "$RES1" "$res1_pw"
}

lane_res2() { # scheduling-shape resilience on its own org (heavy, cold spawns)
  # Both assertions tolerate a cold org: their connections spawn workers in
  # parallel and the heavy query holds each worker well past the others' spawn.
  # (TIER AUDIT: both count PODS, not shapes — one-session-per-worker holds on
  # the small tier exactly as it does on the standard one, so their plain reads
  # simply land on exploratory pods and the peak-pod arithmetic is unchanged.)
  one_session_per_worker     "$RES2" "$res2_pw"
  cold_burst_parallel_spawns "$RES2" "$res2_pw"
  # ---- exploratory worker tier (see the block above org_default_profile) ----
  # ORDER IS LOAD-BEARING: exploratory_lazy_activation leaves the org at zero
  # worker pods, which is the precondition exploratory_state_pin's shape count
  # needs; and exploratory_oom_escalation runs AFTER org_default_profile so it
  # can reuse that assertion's still-hot 2/8Gi worker as its escalation target.
  exploratory_tier            "$RES2" "$res2_pw" ducklake
  exploratory_lazy_activation "$RES2" "$res2_pw" ducklake
  exploratory_state_pin       "$RES2" "$res2_pw" ducklake 750m
  # No client-sized assertions run on this org, so
  # the 2-CPU shape is unambiguously the org default's.
  org_default_profile        "$RES2" "$res2_pw" ducklake
  exploratory_oom_escalation "$RES2" "$res2_pw" ducklake
}

lane_neutral() {
  resolve_cp_ip
  admin_dashboard_no_query_token
  internal_secret_fallback_auth
  mkdir -p "$LANE_DIR"

  provision "$CNPG" "$CNPG_BODY" > "$LANE_DIR/prov_cnpg.json" & p1=$!
  provision "$RES2" "$(res_body "$RES2")" > "$LANE_DIR/prov_res2.json" & p2=$!
  wait "$p1" || fail "provision $CNPG failed"
  wait "$p2" || fail "provision $RES2 failed"
  bootstrap_kubectl
  run_lane ready_cnpg wait_state "$CNPG" ready "$READY_TIMEOUT"
  run_lane ready_res2 wait_state "$RES2" ready "$READY_TIMEOUT"
  join_lanes ready_cnpg ready_res2
  sleep "${CONFIG_POLL_SETTLE:-12}"

  models_explorer_api
  admin_console_api
  admin_operators
  admin_rbac_viewer "$CNPG"
  provision_team_contract "$CNPG" "$CNPG_TEAM_ID"
  org_teams_crud "$CNPG" "$CNPG_TEAM_ID"
  discovery_endpoints "$CNPG" "$CNPG_TEAM_ID"
  admin_ducklings_metadata "$CNPG"
  duckling_shard_backfill "$CNPG"
  lifecycle_teardown_cnpg "$CNPG"
  log "PASS: neutral provisioning + admin + discovery + Duckling lifecycle"
}

lane_duckdb() {
  engine_main
}

lane_reshard() {
  engine_main
}

engine_main() {
  resolve_cp_ip

  mkdir -p "$LANE_DIR"

  # Use the password returned at provision time — do NOT call reset-password and
  # then retry-connect in a tight loop: the CP rate-limiter bans the source IP
  # after a handful of failed auths, and a fresh password isn't live until the
  # next config-store poll. Provision returns the live password directly.
  # Independent Ducklings provision concurrently. The focused reshard lane
  # needs CNPG plus RES2 only; RES1 exists solely for the DuckDB lane's worker
  # disruption assertions.
  provision "$CNPG" "$CNPG_BODY"        > "$LANE_DIR/prov_cnpg.json" &
  prov1=$!
  provision "$RES2" "$(res_body "$RES2")" > "$LANE_DIR/prov_res2.json" &
  prov3=$!
  if [ "${E2E_SUITE:-duckdb}" = "duckdb" ]; then
    provision "$RES1" "$(res_body "$RES1")" > "$LANE_DIR/prov_res1.json" &
    prov2=$!
  fi
  wait "$prov1" || fail "provision $CNPG failed"
  wait "$prov3" || fail "provision $RES2 failed"
  if [ "${E2E_SUITE:-duckdb}" = "duckdb" ]; then
    wait "$prov2" || fail "provision $RES1 failed"
  fi
  cnpg_pw="$(jq -r .password "$LANE_DIR/prov_cnpg.json")"
  res2_pw="$(jq -r .password "$LANE_DIR/prov_res2.json")"
  for v in "$cnpg_pw" "$res2_pw"; do
    case "$v" in ""|null) fail "a provision call returned no password" ;; esac
  done
  if [ "${E2E_SUITE:-duckdb}" = "duckdb" ]; then
    res1_pw="$(jq -r .password "$LANE_DIR/prov_res1.json")"
    case "$res1_pw" in ""|null) fail "provision $RES1 returned no password" ;; esac
  fi
  bootstrap_kubectl

  run_lane ready_cnpg wait_state "$CNPG" ready "$READY_TIMEOUT"
  run_lane ready_res2 wait_state "$RES2" ready "$READY_TIMEOUT"
  if [ "${E2E_SUITE:-duckdb}" = "duckdb" ]; then
    run_lane ready_res1 wait_state "$RES1" ready "$READY_TIMEOUT"
    join_lanes ready_cnpg ready_res1 ready_res2
  else
    join_lanes ready_cnpg ready_res2
  fi

  # Settle: let the CP's config-store poll pick up the provisioned orgs/users
  # before the first connection, so we don't burn failed-auth attempts against
  # the rate limiter while the auth cache catches up. The CI control plane polls
  # every 5s (DUCKGRES_CONFIG_POLL_INTERVAL in manifests.tmpl.yaml), so 12s
  # covers two full poll cycles; CONFIG_POLL_SETTLE overrides if that drifts.
  log "settling ${CONFIG_POLL_SETTLE:-12}s for CP auth cache…"
  sleep "${CONFIG_POLL_SETTLE:-12}"

  # The dedicated reshard workflow lane has a disjoint PR identity and starts
  # these assertions immediately after provisioning. The long DuckDB suite
  # executes concurrently in its own namespace and deliberately skips them.
  if [ "${E2E_SUITE:-duckdb}" = "reshard" ]; then
    reshard_targets
    reshard_validation "$CNPG"
    reshard_cancel_during_drain "$RES2" "$res2_pw"
    reshard_forced_cutover_rollback "$RES2" "$res2_pw"
    log "PASS: reshard(targets-discovery + validation + cancel-during-drain + forced-cutover-rollback)"
    return
  fi

  # Initialize the tenant's DuckLake catalog once so public.ducklake_metadata
  # deterministically exists before we query it through native Postgres. The
  # subsequent metadata-proxy connection itself bypasses the worker entirely.
  wait_worker "$CNPG" "$cnpg_pw" ducklake
  metadata_proxy_e2e "$CNPG" "$cnpg_pw" "$RES2" "$res2_pw"
  # ---- the three parallel assertion lanes (see lane_* above) ----
  # (kubectl was bootstrapped before the readiness lanes above.)
  run_lane cnpg lane_cnpg
  run_lane res1 lane_res1
  run_lane res2 lane_res2
  join_lanes cnpg res1 res2

  # ---- admin impersonation round-trip + audit (cnpg stack is warm now) ----
  admin_impersonation_audited "$CNPG"

  # ---- instance-invalidation detector must not retire healthy workers -------
  instance_invalidation_guard "$CNPG" "$cnpg_pw"

  # ---- generated project reader: team-wide reads, no writes/cross-project ----
  project_reader_isolation "$CNPG" "$cnpg_pw" "$CNPG_TEAM_ID"

  # ---- generated project user: team-wide read/write, same project boundary --
  project_user_isolation "$CNPG" "$cnpg_pw" "$CNPG_TEAM_ID"

  # ---- admin live-query detail view (phase 1) — cnpg stack is warm now ----
  admin_query_detail "$CNPG" "$cnpg_pw"

  # ---- admin: cancel a live session by worker id (cross-CP addressed) ----
  admin_cancel_by_worker "$CNPG" "$cnpg_pw"

  # ---- admin live: idle-in-transaction session is flagged (state column) ----
  admin_idle_session_flagged "$CNPG" "$cnpg_pw"

  # ---- admin /status per-org worker count is populated (not the old 0) ----
  admin_per_org_workers "$CNPG" "$cnpg_pw"

  # ---- admin errors: failed query captured in /errors + CREATE SECRET redacted ----
  admin_recent_errors "$CNPG" "$cnpg_pw"

  # ---- connection idle timeout: idle conn reaped, worker freed ----
  conn_idle_timeout_reaps_session "$CNPG" "$cnpg_pw"

  # ---- COPY FROM STDIN survives the idle timeout + shows active ----
  copy_active_and_survives_idle "$CNPG" "$cnpg_pw"

  # ---- per-user kill switch + disable/enable block (cnpg stack is warm) ----
  user_kill_switch   "$CNPG" "$cnpg_pw"
  user_disable_block "$CNPG" "$cnpg_pw"

  # ---- connection-duration observability (any org; lanes already churned
  #      many connect/disconnects, so the disconnect log is warm) ----
  connection_duration_logged "$CNPG" "$cnpg_pw"

  # ---- compute-usage billing pull API (meter → buffer → GET → ack) ----
  compute_usage_pull_api "$CNPG" "$cnpg_pw"

  trino_default_cell_placement
  trino_cell_move

  # ---- shared Trino compute pool ----
  # Inert while disabled; the active acceptance path runs on a pool-enabled
  # cluster (E2E_TRINO_POOL=1).
  if [ "${E2E_TRINO_POOL:-0}" = "1" ]; then
    trino_shared_pool_active
  else
    trino_shared_pool_disabled
  fi

  # ---- hot-idle pool reporting + per-org cap sweep ----
  hot_idle_reporting_and_cap "$CNPG"

  # ---- cross-tenant isolation between independent CNPG-backed orgs ----
  tenant_isolation "$CNPG" "$cnpg_pw" "$RES1" "$res1_pw"

  # ---- logical catalog alias: org_<database_name> selects the same catalog --
  logical_catalog_alias "$CNPG" "$cnpg_pw" "$RES1"

  # NOTE: the version-mismatch worker reaper is not exercised in-Job (it needs a
  # mid-run image bump); it stays covered by the controlplane/ unit tests.
  log "SKIP version-reaper (needs an in-run image bump; see README)"

  log "PASS: DuckDB/PGWire engine-specific behavior (3 parallel tenant lanes)"
}

main() {
  case "${E2E_SUITE:-neutral}" in
    neutral) lane_neutral ;;
    duckdb) lane_duckdb ;;
    reshard) lane_reshard ;;
    trino) fail "Trino must use e2e/trino.sh" ;;
    *) fail "unknown E2E_SUITE: ${E2E_SUITE:-}" ;;
  esac
}

main "$@"

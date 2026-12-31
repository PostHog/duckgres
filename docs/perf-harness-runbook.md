# Perf Harness Runbook

## Scope

Golden-query performance signal collection for the `pgwire` protocol.
This is observability-only; there is no pass/fail performance gate.

Status: the prod-us EC2 `duckling-perf-runner` deployment (and its Ansible/Terraform automation in `posthog-cloud-infra`) has been retired. Keep this perf harness for local/library use and historical artifact compatibility; scheduled performance runs and dashboards now run in `mw-dev`.

## Local Prerequisites

- Run commands from the Duckgres repository root.
- Go toolchain must be installed and available on `PATH` (`go test` and `go build` are used by the harness).
- `/tmp` must be writable (used for temporary control-plane artifacts).
- Local metrics port `:9095` must be free for the harness runner.
- On first run, Go may download module dependencies (requires network access or a prewarmed module cache).

## Local Operator Steps

1. Run default local synthetic smoke:

```bash
./scripts/perf_smoke.sh
```

This default mode auto-starts a temporary local Duckgres control plane; you do not need to pre-start Duckgres.

2. Optional: use a pre-started Duckgres instance by setting its pgwire DSN:

```bash
DUCKGRES_PERF_PGWIRE_DSN="host=127.0.0.1 port=5432 user=perfuser dbname=test sslmode=require" \
./scripts/perf_smoke.sh
```

3. For frozen dataset smoke, also set the dataset version:

```bash
DUCKGRES_PERF_DATASET_VERSION=v1 \
DUCKGRES_PERF_PGWIRE_DSN="host=127.0.0.1 port=5432 user=perfuser dbname=test sslmode=require" \
./scripts/perf_smoke.sh
```

4. Inspect `artifacts/perf/<run_id>/summary.json`, `query_results.csv`, and (for frozen dataset mode) `dataset_manifest.json`. The harness writes and validates the frozen dataset metadata artifact before publishing.

If `:9095` is already in use, run the harness directly with a different metrics address:

```bash
go test ./tests/perf \
  -run TestGoldenQueryPerformanceHarness \
  -perf-run \
  -perf-catalog tests/perf/queries/smoke.yaml \
  -perf-metrics-addr :19095
```

## Publish Path Contract (v2)

Runs emit canonical local artifacts under:

`artifacts/perf/<run_id>/`

When publisher config is set, the perf harness publishes `query_results.csv` into:

`<DUCKGRES_PERF_PUBLISH_SCHEMA>.query_results` (default schema: `duckgres_perf`)

over PGWire.

Rows are stored with:

- `run_id`
- `query_id`
- `intent_id`
- `protocol`
- `status`
- `error`
- `error_class`
- `rows`
- `duration_ms`
- `started_at`
- `dataset_version`
- `run_date`

The current source CSV schema is:

`query_id,intent_id,measure_iteration,protocol,status,error,error_class,rows,duration_ms,started_at,representation`

The publisher also accepts the original header without `representation`. Schema bootstrap adds the nullable `representation` column to existing result tables; deployments with bootstrap disabled must apply that additive migration before publishing. Existing workloads use an empty label. Properties query IDs retain their representation suffix for existing dashboard grouping.

`summary.json` remains a local run artifact and is also consumed by the publisher to populate run-level dashboard metadata.
For frozen runs, `dataset_manifest.json` is written and validated by the harness before publisher writes begin.

Publisher configuration:

- `DUCKGRES_PERF_PUBLISH_DSN`
- `DUCKGRES_PERF_PUBLISH_PASSWORD`
- `DUCKGRES_PERF_PUBLISH_SCHEMA`
- `DUCKGRES_PERF_PUBLISH_BOOTSTRAP_SCHEMA`

## Grafana

The repo-managed dashboard lives in `grafana-dashboards` under `managed-warehouse/warehouse-perftest.json` (UID `duckgres-perf`) and queries `duckgres_scenario_perf.*` through the `mw-dev` datasource (`duckgres-scenario-perf-mw-dev`).

## Manifest Expectations

- `DUCKGRES_PERF_DATASET_VERSION` must resolve to at least one row in `DUCKGRES_PERF_DATASET_MANIFEST_TABLE`.
- Query corpus for frozen runs must remain SELECT-only.
- Run artifacts should include `dataset_manifest.json` with dataset version and manifest table used.

## Failure Recovery

1. If run hangs: collect `runner.log`, Duckgres logs, and `server_metrics.prom`.
2. If protocol errors spike: rerun with explicit catalog (`tests/perf/queries/smoke.yaml` or `tests/perf/queries/ducklake_frozen.yaml`) and inspect per-query rows/errors.
3. If manifest check fails: verify `ducklake.main.dataset_manifest` includes the dataset version and rerun.
4. If artifact corruption occurs: rerun with a new `DUCKGRES_PERF_RUN_ID` and preserve the failed run directory.

# Perf Harness Runbook

## Scope

Golden-query performance signal collection for the `pgwire` protocol.
This harness is observability-only with no pass/fail performance gate (catalog `expectations:` are enforced by the scenario runner's `perf_queries` step, not here).

Status: the prod-us EC2 `duckling-perf-runner` deployment (and its Ansible/Terraform automation in `posthog-cloud-infra`) has been retired. Keep this perf harness for local/library use and historical artifact compatibility; scheduled performance runs are published to and charted from `mw-dev` (see `docs/runbooks/scenario-dev.md`).

## Local Prerequisites

- Run commands from the Duckgres repository root.
- Go toolchain must be installed and available on `PATH` (`go test` and `go build` are used by the harness).
- `/tmp` must be writable (used for temporary control-plane artifacts).
- Local metrics port `:9095` must be free for the harness runner.
- On first run, Go may download module dependencies (requires network access or a prewarmed module cache).
- For frozen dataset mode via `./scripts/perf_smoke.sh`: `psql` must be on `PATH`, and set `DUCKGRES_PERF_PASSWORD` if the target does not use the default (`perfpass`).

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

If `:9095` is already in use, run the harness directly with a different metrics address (pass an absolute catalog path because `go test` runs in `tests/perf/`):

```bash
go test ./tests/perf \
  -run TestGoldenQueryPerformanceHarness \
  -perf-run \
  -perf-catalog "$PWD/tests/perf/queries/smoke.yaml" \
  -perf-metrics-addr :19095
```

## Publish Path Contract (v2)

Runs emit canonical local artifacts under:

`artifacts/perf/<run_id>/`

When publisher config is set, the perf harness publishes over PGWire into `<DUCKGRES_PERF_PUBLISH_SCHEMA>` (default schema: `duckgres_perf`):

- `<schema>.runs` (run-level summary metadata)
- `<schema>.query_results` (per-query rows from `query_results.csv`)
- `<schema>.query_service_metrics` (when the run has service-metrics rows)

Rows in `query_results` are stored with:

- `run_id`
- `query_id`
- `intent_id`
- `measure_iteration`
- `protocol`
- `status`
- `error`
- `error_class`
- `rows`
- `duration_ms`
- `started_at`
- `dataset_version`
- `run_date`
- `representation`
- `run_label`
- `suite`
- `fixture_version`
- `nightly_run_id`

The current source CSV schema is:

`query_id,intent_id,measure_iteration,protocol,status,error,error_class,rows,duration_ms,started_at,representation,run_label`

The publisher accepts three header shapes: the original header (through `started_at`), `+representation`, and `+representation,run_label`. Schema bootstrap adds the additive columns (`measure_iteration`, `representation`, `run_label` on `query_results`; `suite`, `fixture_version`, `nightly_run_id` on both `runs` and `query_results`; plus `query_service_metrics`); deployments with bootstrap disabled must apply those additive migrations before publishing. Existing workloads use an empty representation label. Properties query IDs retain their representation suffix for existing dashboard grouping.

`summary.json` remains a local run artifact and is also consumed by the publisher to populate run-level dashboard metadata.
For frozen runs, `dataset_manifest.json` is written and validated by the harness before publisher writes begin.

Publisher configuration:

- `DUCKGRES_PERF_PUBLISH_DSN`
- `DUCKGRES_PERF_PUBLISH_PASSWORD`
- `DUCKGRES_PERF_PUBLISH_SCHEMA`
- `DUCKGRES_PERF_PUBLISH_BOOTSTRAP_SCHEMA`

## Grafana

The repo-managed dashboard lives in `grafana-dashboards` under `managed-warehouse/warehouse-perftest.json` (UID `duckgres-perf`) and queries `duckgres_scenario_perf.*` through the `mw-dev` datasource (`duckgres-scenario-perf-mw-dev`). Runs published with the default `duckgres_perf` schema are not charted on that dashboard; it is fed by `scenario-dev` runs on `main` (`--schema duckgres_scenario_perf`, `.github/workflows/scenario-dev.yml`) and the managed warehouse perftest nightly runner.

## Manifest Expectations

- `DUCKGRES_PERF_DATASET_VERSION` must exist in `tests/perf/datasets/manifest.yaml` (or `DUCKGRES_PERF_DATASET_MANIFEST`) and resolve to at least one row in `DUCKGRES_PERF_DATASET_MANIFEST_TABLE` (default: `ducklake.main.dataset_manifest`).
- Query corpus for frozen runs must remain SELECT-only.
- Run artifacts should include `dataset_manifest.json` with dataset version and manifest table used.

## Failure Recovery

1. If run hangs: capture the `go test` console output, the partial `query_results.csv` (flushed per row), Duckgres logs, and `curl localhost:9095/metrics` (`runner.log` and `server_metrics.prom` are only written after a run completes).
2. If protocol errors spike: rerun with an explicit absolute catalog path (`$PWD/tests/perf/queries/smoke.yaml` or `$PWD/tests/perf/queries/ducklake_frozen.yaml`) and inspect per-query rows/errors.
3. If manifest check fails: verify `DUCKGRES_PERF_DATASET_VERSION` is present in `tests/perf/datasets/manifest.yaml` (or `DUCKGRES_PERF_DATASET_MANIFEST`) and in `DUCKGRES_PERF_DATASET_MANIFEST_TABLE` (default: `ducklake.main.dataset_manifest`), then rerun.
4. If artifact corruption occurs: rerun with a new `DUCKGRES_PERF_RUN_ID` and preserve the failed run directory.

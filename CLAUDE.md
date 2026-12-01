# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Working conventions

Never commit or push without explicit approval, even when the work feels done.

## Project status

**Built: ingestion, dbt staging and dbt marts. Not built yet: the presentation mart and DAG 2.** The project layout and architecture decisions are final (see `architecture.md`). Built:
- Ingestion layer (`ingestion/`, DAG 1 tasks, `sql/` DDL). `tests/test_idempotency.py` covers rerun, out-of-order backfill, rollback, schema drift and stable `source_row_number`, for the ingestion layer only. `tests/test_fact_trips_idempotency.py` (marker `dbt`) covers the `fact_trips` half: out-of-order backfill, a month reload, `loaded_at` moving back, and `fact_rebuild_from`. It also has a negative test (the DQ and reconciliation tests fail on a stale fact) and the CRZ seed runbook drill, which runs on a copy of the dbt project.
- `scripts/backfill.sh` and DAG 1's side of the trigger: `load_raw_postgres` declares `outlets=[RAW_TRIPS_LOADED]` (`dags/assets.py`).
- dbt foundation: schema routing, seeds, `dbt_utils`, and the staging models (`stg_trips` with per-rule DQ flags + `is_valid_trip`).
- dbt marts: `fact_trips` (incremental by `source_month`), `dim_zones` (SCD2 on Congestion Relief Zone (CRZ) membership), `dim_date`, `dim_payment_type`, `dim_vendor` and `dim_rate_code`.
- The `taxi_zone_lookup_snapshot` audit trail.
- The dbt tests: schema tests, one unit test per DQ rule (`models/staging/stg_trips_unit_tests.yml`), and the singular tests in `tests/singular/` (see its `README.md`).

Not implemented yet (stubs only):
- `dags/taxi_transform_and_test_dag.py` — empty stub, so nothing consumes the asset yet (`schedule=[RAW_TRIPS_LOADED]` comes with it)
- `models/presentation/mart_zone_hourly_demand.sql` — comment-only. `dbt run` fails on this file until someone builds the model. Exclude it with `--exclude mart_zone_hourly_demand`.

A file can exist before anyone writes its logic. Read a file's contents before you depend on it.

## Commands

Package management is `uv` (see `uv.lock`, `pyproject.toml`, `requires-python = ">=3.14"`).

```bash
uv sync                                    # install deps
uv run pytest                              # run all tests
uv run pytest tests/test_idempotency.py    # run one test file
uv run pytest tests/test_idempotency.py::test_name -v   # run a single test
uv run pytest --cov                        # with coverage (pytest-cov installed)
uv run pytest -rs                          # show skip reasons
uv run pytest -rs --fail-on-skip           # any skip fails the run (what CI runs)
uv run pytest -m dbt                       # only the dbt tests (need `uv run dbt deps` first)
uv run pytest -m "not dbt"                 # everything except the dbt tests (no dbt deps needed)
uv run ruff check .                        # lint
uv run ruff format .                       # format
```

`tests/test_idempotency.py` and `tests/test_fact_trips_idempotency.py` need the warehouse Postgres to run (`docker compose up -d warehouse-db`). The tests create and drop a throwaway `nyc_taxi_test_*` database, so they never touch the real warehouse. `moto` mocks S3. If Postgres isn't reachable, the tests **skip** instead of failing. The `fact_trips` tests (whole file marked `dbt`) also skip when `dbt/nyc_taxi/dbt_packages/` is missing (run `uv run dbt deps`). Check the `-rs` output before you trust a green run. CI runs with `--fail-on-skip`, so a skip fails CI. They run dbt in-process through the committed profile's `test` target. Its `dbname` comes from `DBT_TEST_DBNAME`, which the `run_dbt` fixture sets and which has no default, so dbt can't fall back to the real warehouse. Never put `DBT_TEST_DBNAME` in `.env`.

Local stack (Airflow 3.x + two Postgres instances + Redis, via `compose.yaml`):

```bash
docker compose build                       # rebuild custom Airflow image after Dockerfile changes
docker compose up airflow-init             # one-time DB migrate + admin user
docker compose up -d                       # bring up scheduler, api-server, dag-processor, worker, triggerer
docker compose run --rm airflow-cli <args> # ad-hoc `airflow` CLI commands (profiles: debug)
docker compose --profile flower up         # optional Celery monitoring UI (port 5555)
```

Airflow UI: `localhost:8080`.

`compose.yaml` publishes warehouse Postgres to the host at `localhost:5432` (`${POSTGRES_PORT:-5432}`), so host-native dbt can connect to it directly. `.env` holds the host-side values `POSTGRES_HOST=localhost` and `POSTGRES_PORT`. Inside the Airflow containers, `compose.yaml` overrides them to `warehouse-db` and `5432`. So the same variable names work on both sides. The Airflow metadata DB lives in a separate, unpublished Postgres instance, as its own database (`airflow-metadata-db`). Never treat it as a schema under the warehouse.

dbt runs from the repo root, against the host-published warehouse Postgres. dbt is a project dependency, so `uv run` installs it into `.venv`. dbt (1.12+) loads `.env` itself, so dbt commands need no `--env-file`. It uses the nearest `.env` at or above the current directory, and variables already set in the shell win. `.env` sets:
- `DBT_PROJECT_DIR=dbt/nyc_taxi`: the dbt project, so commands need no `--project-dir`.
- `DBT_PROFILES_DIR=dbt/nyc_taxi`: the committed `dbt/nyc_taxi/profiles.yml`, which reads `POSTGRES_*`. dbt ignores `~/.dbt/profiles.yml`.
- `DBT_SEND_ANONYMOUS_USAGE_STATS=False`: dbt sends no usage stats.

Both paths are relative, so run dbt from the repo root.

```bash
uv run dbt deps        # once per checkout: dbt_utils
uv run dbt seed        # zone lookup, CRZ zones, payment types, vendors, rate codes, holidays
uv run dbt run         # all models
uv run dbt run --select stg_trips   # single model
uv run dbt test
uv run dbt snapshot    # zone lookup audit trail (nothing joins to it)
uv run dbt run --select fact_trips --vars '{fact_rebuild_from: "YYYY-MM"}'   # force-rebuild months >= YYYY-MM
uv run python scripts/generate_us_holidays.py   # regenerate the holiday seed after widening dim_date
```

Build order doesn't matter for `dim_zones`, because dbt builds it from events, not from the snapshot. You must rebuild `fact_trips` when `seeds/congestion_relief_zone.csv` changes or when TLC republishes a month. Follow the runbook in `README.md`.

Required env vars live in `.env`, which is not in git. `.env.example` lists each one. The variables: `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `DBT_PROJECT_DIR`, `DBT_PROFILES_DIR`, `DBT_SEND_ANONYMOUS_USAGE_STATS`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `S3_BUCKET_VAR`.

## Architecture

Full rationale lives in `architecture.md` — read it for *why*, not just *what*. The load-bearing decisions:

**Strict stage separation: Python moves data, dbt transforms it.** dbt never moves data between systems. It only issues SQL against data Python already landed.

```
TLC (Parquet, monthly)
  → S3 raw/ (Hive-partitioned, unmodified)          ingestion/extract.py
  → Postgres `raw` schema (bulk COPY, as-is)         ingestion/load_raw.py
  → dbt staging (type cast, is_valid_trip flag)      dbt/nyc_taxi/models/staging/
  → dbt marts (star schema)                          dbt/nyc_taxi/models/marts/
  → dbt tests + presentation mart
```

| Stage | Owner | Does | Must NOT do |
|---|---|---|---|
| TLC → S3 | `ingestion/` | download, write to S3 unmodified | any cleaning/filtering/reshaping |
| S3 → `raw` | `ingestion/` | bulk load, columns as-is (snake_cased, `source_month` + `source_row_number` appended) | type coercion beyond Postgres defaults, or dropping rows |
| `raw` → `staging` | dbt | cast types, rename, flag `is_valid_trip` | aggregation, cross-entity joins |
| `staging` → `marts` | dbt | build fact/dims | cleaning (already done upstream) |

**Postgres schema layers: `raw` → `staging` → `marts`.** `raw` is not a dbt layer — it's the Python-owned landing zone that dbt reads as a declared `source`. There is deliberately no `intermediate` layer. dbt also writes seeds to `seeds` and snapshots to `snapshots`. Presentation models land in `marts`. `macros/generate_schema_name.sql` uses these names verbatim (not dbt's default `public_staging`).

**Two DAGs, not one** (`dags/taxi_monthly_ingest_dag.py`, `dags/taxi_transform_and_test_dag.py`). Ingest runs monthly. dbt iterates many times a day during model development. Coupling the two DAGs means a failing dbt test forces a re-download from TLC. `taxi_monthly_ingest` is also the backfill target. `scripts/backfill.sh` triggers *this DAG* once per month over a range. Airflow `catchup` stays off.

**Trigger mechanism: asset-based scheduling, not `TriggerDagRunOperator`.** DAG 1 declares `outlets=[Asset("raw_trips_loaded")]`. DAG 2 sets `schedule=[asset]`. The asset gives an explicit, UI-visible data-lineage edge between the two DAGs instead of an imperative trigger call. The asset lives in `dags/assets.py`. DAG 1 already declares it. DAG 2 doesn't use it yet (see Project status above).

**Idempotency is two-layered, both keyed on `source_month` ("YYYY-MM")**:
- `raw.trips`: `load_month()` does `DELETE WHERE source_month = %s` + `COPY` (`ingestion/load_raw.py`) — a rerun never duplicates rows. `load_month()` does not commit. The caller owns the transaction.
- `control.manifest`: the audit/idempotency table (`sql/control/manifest.sql`), with PK `(taxi_type, source_month)`. `mark_loaded()` upserts it (not inserts), so a rerun updates the existing row. A row means the month is loaded. There is no status column. `load_raw_postgres` runs `load_month()` and `mark_loaded()` in one `engine.begin()` transaction. The new rows and the new `loaded_at` commit together, so a dbt build sees both or neither. A failure in either function rolls back both. `loaded_at` comes from `statement_timestamp()` (the upsert time), not `now()` (the transaction start time).

Out-of-order backfills (loading month N+2 before N) must not corrupt state. Test this explicitly in `tests/test_idempotency.py`. Do not only assert it.

The stable trip identity is `(source_month, source_row_number)`: the row's position in its month's file. `stg_trips` hashes it into `trip_key`. Every reload regenerates `raw.trips.id`. A TLC republish may renumber a month. That is acceptable, because every layer replaces a month as a whole.

**`fact_trips` is incremental by `source_month`: whole-month delete+insert, not row-level merge/upsert.**
- TLC does republish files (errata, the 2022 Parquet re-release). So a month is the unit of change.
- Trip rows have no key that survives a republish. A row-level merge would have nothing reliable to match on.
- dbt rebuilds a month when `control.manifest.loaded_at` differs from the `loaded_at` stored with the month's fact rows. The check is `is distinct from`, not "later than".
- To handle a republished month, re-run `scripts/backfill.sh` for that month. DAG 1 doesn't skip loaded months.
- The key is `source_month`, not pickup month, because files carry stray pickups from other months.
- There is no `max(pickup_datetime)` watermark. A watermark would skip month N if N loads after N+2.

**`dim_zones` is SCD Type 2 on CRZ membership. dbt builds it from an event table, not from a snapshot.**
- TLC publishes the zone lookup as a single undated file and overwrites it in place. Known revisions only touched placeholder rows 264/265 and added `service_zone`. They have no effective dates. So the lookup has no history to capture.
- CRZ membership is a real, dated change: MTA's official CBD taxi-zone list, effective 2025-01-05 (`seeds/congestion_relief_zone.csv`).
- Zone name, borough and service_zone are Type 1.
- `fact_trips` stores the pickup and dropoff zone version keys, resolved by pickup time. It leaves them NULL when `is_pickup_outside_source_month` is true. A pickup far from its file's month cannot reliably select a version.
- `snapshots/taxi_zone_lookup_snapshot.sql` is only an audit trail of the committed lookup seed. Nothing joins to it.

**Bad data: flag it, don't delete it.** Each DQ rule gets a boolean flag in `stg_trips`. `is_valid_trip` is true when no rule fired. The rules:
- negative fare
- zero distance with fare above `var('min_flag_drop_fare')`
- dropoff ≤ pickup
- duration > 24h
- location_id not in the zone lookup, or = 264 ("Unknown")
- pickup date outside the file's month, with ±1 day tolerance

`is_outside_nyc` (zone 265) is informational, not a rule. Downstream marts filter on the flag instead of dropping the row at ingest, so exclusions stay auditable. `fact_trips` keeps all rows and every flag.

**Known schema drift: preserve it, don't hide it.** `cbd_congestion_fee` is absent (not merely null) from TLC's schema before `source_month 2025-01` (NYC congestion pricing, effective 2025-01-05). `raw.trips` already models this as a nullable column. Likewise `request_source` (text) is absent before `source_month 2026-06`. Staging and marts logic should treat the absence as a documented drift event, not a data quality defect.

**`ingestion/tlc.py` owns TLC URL and S3 key addressing.** Both `extract.py` and `load_raw.py` depend on it. It's the seam that keeps ingestion testable without Airflow.

## Environment split to keep in mind

Host and container both run Python 3.14. `.python-version` pins the host `uv` venv (pytest, dbt, ad-hoc `ingestion/` runs), the Airflow worker image is `python3.14` (see `Dockerfile`), and `requires-python = ">=3.14"` in `pyproject.toml` sets the same floor. Change all three together.

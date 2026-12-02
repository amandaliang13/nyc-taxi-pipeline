# PR review rubric

The only set of rules for `.github/workflows/claude-review.yml`. The review reports violations of the items below and nothing else.

This file holds only items that need judgment. A check that a tool can make belongs in `ci.yml` instead. For example, "psycopg 3 only" is ruff's `TID251` ban. Don't report what CI already checks: ruff lint and format, and pytest (with `--fail-on-skip`), which also runs the dbt tests.

`architecture.md` and `CLAUDE.md` give the reasons behind each item.

## 1. Stage separation

Python moves data. dbt transforms it.

- `ingestion/` lands TLC data unmodified. It may snake_case column names, safe-cast the integer code columns, and append `source_month` and `source_row_number`. Anything more is a violation: filtering, dedup, fixing values, reshaping, business logic.
- dbt never moves data between systems. It only runs SQL against data that Python already landed in Postgres. Flag a dbt model, macro or hook that reads S3 or files, runs `COPY`, uses a foreign data wrapper or `dblink`, or fetches data in a Python model.
- Staging (`models/staging/`) casts, renames and flags. No aggregation, and no join that brings in another entity's columns. A membership check that sets a DQ flag, like `pickup_location_in_lookup`, is fine.
- Marts (`models/marts/`) build the star schema from staging and do no cleaning: no row filters, no value fixes (a `coalesce` to a default, clamping, overriding), no new DQ logic. The flags come from `stg_trips`.

## 2. Flag, don't delete

`stg_trips` and `fact_trips` keep every trip, valid or not.

- No `where`, `having`, `distinct`, `qualify` or dedup that drops trips. The only row selection in `fact_trips` is the month selection (`months_to_build`).
- No `inner join` that drops a trip whose key has no match. The dimension lookups in `fact_trips` are `left join`s.
- Models downstream of `fact_trips`, such as the presentation mart, filter on `is_valid_trip`. That is correct, not a violation.

## 3. A new DQ rule appears everywhere

A new rule appears in all of these places, in the same PR:

- its own boolean flag in the `flagged` CTE of `stg_trips.sql`, never NULL: `coalesce(..., false)`, or `true` where a NULL input counts as a failure (as in `is_pickup_outside_source_month`)
- the `is_valid_trip` expression at the end of `stg_trips.sql`
- the `fact_trips.sql` select list
- the `stg_trips` column docs in `models/staging/schema.yml`
- the rule list in `architecture.md` §3 ("Data quality thresholds")
- the rule list in `CLAUDE.md` ("Bad data: flag it, don't delete it")
- a unit test in `models/staging/stg_trips_unit_tests.yml` that covers both sides of the boundary
- the re-derivation in `tests/singular/assert_dq_flags_match_rules.sql`

An informational flag, like `is_outside_nyc`, stays out of `is_valid_trip`, and its docs say that it is informational.

## 4. Idempotency is keyed on `source_month`

- Each layer replaces a month as a whole, keyed on `source_month`: `load_month()` does DELETE + COPY, and `fact_trips` does `delete+insert` with `unique_key='source_month'`. No row-level merge or upsert of trips.
- No watermark on pickup time (`max(pickup_datetime)` or similar) to choose what to build. Such a watermark skips month N when N loads after N+2.
- The rebuild check compares `control.manifest.loaded_at` with `is distinct from`, not `>` or `<>`. A reload whose `loaded_at` is not later must still rebuild, and `<>` misses a month that was never built (NULL).

## 5. A new source column is schema drift

When TLC adds a column, all of these are true:

- In `sql/raw/trips.sql`, the column is nullable in `CREATE TABLE` (no `NOT NULL`, no default). An `ALTER TABLE raw.trips ADD COLUMN IF NOT EXISTS` adds it to existing warehouses. A `COMMENT ON COLUMN` names the first `source_month` and says that the column is NULL before it by schema absence, not a data quality issue.
- The tests know the boundary. `make_tlc_table` in `tests/conftest.py` emits the column only from its first `source_month`, and `tests/singular/assert_schema_drift_boundaries.sql` checks the boundary.
- An absence test in `tests/test_idempotency.py` shows that an earlier file has no such column and that the load stores NULL (like `test_request_source_absent_before_2026_06_loads_as_null`).
- The column is not a DQ rule: no flag reads it, and it is not in `is_valid_trip`.

## 6. Adding a `fact_trips` column needs `--full-refresh`

`fact_trips` is incremental with `on_schema_change='fail'`. A PR that adds, removes or renames a `fact_trips` column says in its description that the deploy needs `dbt run -s fact_trips --full-refresh`. Without it, the next incremental run fails.

## 7. Docs and comments match the code

- The three status sections agree: `CLAUDE.md` "Project status", `README.md` "Status", and the as-built layout in `architecture.md` §5, with its "stub" markers. A PR that builds or removes a component updates all three.
- When behavior changes, every comment and doc that describes it changes in the same PR: header comments in the changed model or DDL, `tests/singular/README.md`, `architecture.md`, `CLAUDE.md` and the README runbook.

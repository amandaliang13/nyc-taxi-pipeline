"""
Validates pipeline *behavior* for dbt's fact_trips (incremental by source_month):
  - an out-of-order backfill (month N before N+2) leaves the later month untouched
  - a rerun with no new load rebuilds nothing
  - reloading a month replaces only that month
  - a month whose loaded_at moved back still rebuilds ("is distinct from")
  - fact_rebuild_from rebuilds that month onward; a malformed value fails to compile
  - the DQ and reconciliation data tests fail on a stale fact (negative test)
  - the README's CRZ seed runbook: a seed change leaves the fact's zone keys stale,
    the zone tests catch it, and fact_rebuild_from fixes it

"Untouched" is checked with Postgres's xmin, the transaction that wrote the row
version: an unchanged xmin means the rows weren't rewritten. The ingestion layer's
side lives in test_idempotency.py.
"""

from datetime import datetime, timedelta

import pytest
from dbt.artifacts.schemas.results import NodeResult
from dbt.cli.main import dbtRunnerResult
from sqlalchemy import text

pytestmark = pytest.mark.dbt

RECONCILE_TEST = "assert_fact_reconciles_with_manifest"
DQ_TEST = "assert_dq_flags_match_rules"
COVERAGE_TEST = "assert_trip_zone_version_covers_pickup"
PICKUP_KEY_FK = "relationships(fact_trips.pickup_zone_version_key)"
DROPOFF_KEY_FK = "relationships(fact_trips.dropoff_zone_version_key)"


def _dbt_error_text(result: dbtRunnerResult) -> str:
    """Every error message of a dbt invocation, whether raised or reported per node."""
    parts = [str(result.exception)] if result.exception else []
    parts += [r.message or "" for r in getattr(result.result, "results", [])]
    return "\n".join(parts)


def _node_label(node) -> str:
    """A dbt node's name. A generic test's reads 'relationships(fact_trips.vendor_id)'."""
    meta = getattr(node, "test_metadata", None)
    if meta is None or not node.attached_node:
        return node.name
    model = node.attached_node.rsplit(".", 1)[-1]
    target = f"{model}.{node.column_name}" if node.column_name else model
    return f"{meta.name}({target})"


def _node_results(result: dbtRunnerResult) -> dict[str, NodeResult]:
    """Every node dbt ran in ``result``, keyed by ``_node_label``."""
    results = getattr(result.result, "results", [])
    nodes = {_node_label(r.node): r for r in results}
    assert nodes, f"dbt ran no nodes: {_dbt_error_text(result)}"
    assert len(nodes) == len(results), "two dbt nodes share a label"
    return nodes


def _test_status(result: dbtRunnerResult, name: str) -> str:
    """Status ('pass', 'fail', 'error', ...) of the dbt node ``name`` in ``result``."""
    nodes = _node_results(result)
    assert name in nodes, f"{name!r} not in dbt results {sorted(nodes)}"
    return str(nodes[name].status)


def _not_passed(result: dbtRunnerResult) -> set[str]:
    """Labels of the nodes in ``result`` that didn't pass (tests) or succeed (models)."""
    return {
        label
        for label, r in _node_results(result).items()
        if str(r.status) not in ("pass", "success")
    }


@pytest.fixture
def build_fact(run_dbt):
    """Seed once, then return ``build(*extra)``: dbt run of fact_trips and its parents."""
    seeded = run_dbt("seed")
    assert seeded.success, _dbt_error_text(seeded)

    def _build(*extra: str) -> None:
        result = run_dbt("run", "--select", "+fact_trips", *extra)
        assert result.success, _dbt_error_text(result)

    return _build


def _reconciliation(run_dbt) -> str:
    return _test_status(run_dbt("test", "--select", RECONCILE_TEST), RECONCILE_TEST)


def _fact_xmins(engine) -> dict[str, frozenset[str]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT source_month, array_agg(DISTINCT xmin::text) "
                "FROM marts.fact_trips GROUP BY source_month"
            )
        )
        return {month: frozenset(xmins) for month, xmins in rows}


def _fact_counts(engine) -> dict[str, int]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT source_month, count(*) FROM marts.fact_trips GROUP BY source_month"
            )
        )
        return dict(rows.all())


def test_fact_out_of_order_backfill_leaves_later_month_untouched(
    engine, put_month, ingest, build_fact, run_dbt
):
    put_month("2024-03", rows=3)
    put_month("2024-05", rows=4)

    ingest("2024-05")
    build_fact()
    later_month = _fact_xmins(engine)["2024-05"]
    ingest("2024-03")
    build_fact()

    assert _fact_xmins(engine)["2024-05"] == later_month
    assert _fact_counts(engine) == {"2024-03": 3, "2024-05": 4}
    assert _reconciliation(run_dbt) == "pass"

    # Nothing changed since the last build, so a rerun rebuilds nothing.
    before = _fact_xmins(engine)
    build_fact()
    assert _fact_xmins(engine) == before


def test_fact_reload_replaces_only_that_month(
    engine, put_month, ingest, build_fact, run_dbt
):
    put_month("2024-03", rows=3)
    put_month("2024-05", rows=4)
    ingest("2024-03")
    ingest("2024-05")
    build_fact()
    before = _fact_xmins(engine)

    put_month("2024-05", rows=6)  # TLC republishes 2024-05
    ingest("2024-05")
    build_fact()

    after = _fact_xmins(engine)
    assert after["2024-03"] == before["2024-03"]
    assert after["2024-05"].isdisjoint(before["2024-05"])
    assert _fact_counts(engine) == {"2024-03": 3, "2024-05": 6}
    assert _reconciliation(run_dbt) == "pass"


def test_fact_rebuilds_month_whose_loaded_at_moved_back(
    engine, put_month, ingest, build_fact, run_dbt
):
    # Regression test for "is distinct from": a reload whose loaded_at is earlier
    # than the one the month was built from (clock step back, manifest restored by
    # hand) must still rebuild. A "newer than" check would skip it.
    put_month("2024-03", rows=3)
    put_month("2024-05", rows=4)
    ingest("2024-03")
    ingest("2024-05")
    build_fact()
    before = _fact_xmins(engine)

    with engine.begin() as conn:
        stepped_back = conn.execute(
            text(
                "UPDATE control.manifest SET loaded_at = loaded_at - interval '1 hour' "
                "WHERE source_month = '2024-05' RETURNING loaded_at"
            )
        ).scalar_one()
    assert _reconciliation(run_dbt) == "fail"  # 2024-05 is stale

    build_fact()

    after = _fact_xmins(engine)
    assert after["2024-03"] == before["2024-03"]
    assert after["2024-05"].isdisjoint(before["2024-05"])
    with engine.connect() as conn:
        built_from = conn.execute(
            text(
                "SELECT DISTINCT raw_loaded_at FROM marts.fact_trips "
                "WHERE source_month = '2024-05'"
            )
        ).scalars()
        assert list(built_from) == [stepped_back]
    assert _reconciliation(run_dbt) == "pass"


def test_fact_rebuild_from_rebuilds_that_month_onward(
    engine, put_month, ingest, build_fact, run_dbt
):
    for month in ("2024-03", "2024-05", "2024-07"):
        put_month(month, rows=3)
        ingest(month)
    build_fact()
    before = _fact_xmins(engine)

    build_fact("--vars", '{fact_rebuild_from: "2024-05"}')

    after = _fact_xmins(engine)
    assert after["2024-03"] == before["2024-03"]
    assert after["2024-05"].isdisjoint(before["2024-05"])
    assert after["2024-07"].isdisjoint(before["2024-07"])
    assert _fact_counts(engine) == {"2024-03": 3, "2024-05": 3, "2024-07": 3}
    assert _reconciliation(run_dbt) == "pass"


def test_fact_rebuild_from_malformed_fails_to_compile(
    engine, put_month, ingest, build_fact, run_dbt
):
    put_month("2024-03", rows=3)
    ingest("2024-03")
    build_fact()
    before = _fact_xmins(engine)

    # Not zero-padded: as a string, '2024-5' > '2024-12', so it would pick wrong months.
    result = run_dbt(
        "run", "--select", "fact_trips", "--vars", '{fact_rebuild_from: "2024-5"}'
    )

    assert not result.success
    assert "fact_rebuild_from must be 'YYYY-MM'" in _dbt_error_text(result)
    assert _fact_xmins(engine) == before


def test_data_tests_catch_stale_fact(engine, put_month, ingest, build_fact, run_dbt):
    # Negative test: the DQ and reconciliation tests fail on a stale fact, not only
    # pass on a fresh one. One zero-distance trip charges 2.50: valid at
    # min_flag_drop_fare 3.00, flagged at 2.00.
    put_month(
        "2024-03",
        rows=3,
        overrides={"trip_distance": [2.5, 0.0, 2.5], "fare_amount": [12.1, 2.5, 12.1]},
    )
    ingest("2024-03")
    build_fact()
    assert _test_status(run_dbt("test", "--select", DQ_TEST), DQ_TEST) == "pass"
    assert _reconciliation(run_dbt) == "pass"

    # The fact was built at 3.00, so against 2.00 the trip's stored flag is stale.
    stricter = run_dbt(
        "test", "--select", DQ_TEST, "--vars", "{min_flag_drop_fare: 2.00}"
    )
    dq = _node_results(stricter)[DQ_TEST]
    assert str(dq.status) == "fail"
    assert dq.failures == 1  # bad trips

    # A reload with no dbt run: the fact still holds the previous load.
    ingest("2024-03")
    assert _reconciliation(run_dbt) == "fail"

    build = run_dbt("build")
    assert build.success, _dbt_error_text(build)
    assert _not_passed(build) == set()
    assert _test_status(build, DQ_TEST) == "pass"
    assert _test_status(build, RECONCILE_TEST) == "pass"


def _crz_by_pickup(engine) -> dict[datetime, tuple[bool, bool]]:
    """Per trip, by pickup time: are its pickup and dropoff zone versions in the CRZ?"""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT f.pickup_datetime, "
                "  pz.is_in_congestion_relief_zone, dz.is_in_congestion_relief_zone "
                "FROM marts.fact_trips AS f "
                "JOIN marts.dim_zones AS pz "
                "  ON pz.zone_version_key = f.pickup_zone_version_key "
                "JOIN marts.dim_zones AS dz "
                "  ON dz.zone_version_key = f.dropoff_zone_version_key"
            )
        )
        return {pickup: (pu, do) for pickup, pu, do in rows}


def _replace_once(content: str, old: str, new: str) -> str:
    assert content.count(old) == 1, f"{old!r} occurs {content.count(old)} times"
    return content.replace(old, new)


def test_crz_seed_change_needs_fact_rebuild(
    engine, put_month, ingest, run_dbt, dbt_project_copy
):
    # The README runbook "The CRZ seed changes", end to end, on a copy of the dbt
    # project. Zone 161 (Midtown Center) is in the CRZ seed from 2025-01-05; zone 237
    # (Upper East Side South) is not in it. Each trip starts and ends in one zone.
    seed = dbt_project_copy / "seeds" / "congestion_relief_zone.csv"

    def dbt(*args: str) -> dbtRunnerResult:
        return run_dbt(*args, project_dir=dbt_project_copy)

    def trips(zone: int, pickups: list[datetime]) -> dict[str, list]:
        return {
            "tpep_pickup_datetime": pickups,
            "tpep_dropoff_datetime": [p + timedelta(minutes=15) for p in pickups],
            "PULocationID": [zone] * len(pickups),
            "DOLocationID": [zone] * len(pickups),
        }

    jan_03, jan_10, jan_25 = (datetime(2025, 1, day, 8) for day in (3, 10, 25))  # noqa: DTZ001
    feb_05, feb_15 = (datetime(2025, 2, day, 8) for day in (5, 15))  # noqa: DTZ001
    put_month("2025-01", rows=3, overrides=trips(161, [jan_03, jan_10, jan_25]))
    put_month("2025-02", rows=2, overrides=trips(237, [feb_05, feb_15]))
    ingest("2025-01")
    ingest("2025-02")

    build = dbt("build")
    assert build.success, _dbt_error_text(build)
    assert _not_passed(build) == set()
    in_crz = {jan_03: False, jan_10: True, jan_25: True, feb_05: False, feb_15: False}
    assert _crz_by_pickup(engine) == {t: (v, v) for t, v in in_crz.items()}

    def change_seed_then_test(new_seed: str) -> set[str]:
        """Write the seed, reseed, rebuild dim_zones but not the fact: failed tests."""
        seed.write_text(new_seed)
        for step in (
            ("seed", "--select", "congestion_relief_zone"),
            ("run", "--select", "dim_zones"),
        ):
            result = dbt(*step)
            assert result.success, _dbt_error_text(result)
        return _not_passed(dbt("test"))

    def rebuild_fact_then_test(rebuild_from: str) -> set[str]:
        run = dbt(
            "run", "--select", "fact_trips",
            "--vars", f'{{fact_rebuild_from: "{rebuild_from}"}}',
        )  # fmt: skip
        assert run.success, _dbt_error_text(run)
        return _not_passed(dbt("test"))

    # Case A: move 161's effective_from from 2025-01-05 to 2025-01-20. The version
    # (161, 2025-01-05) is gone, so the Jan 10 and Jan 25 keys point at nothing,
    # though they stay non-null.
    moved = _replace_once(seed.read_text(), "\n161,2025-01-05\n", "\n161,2025-01-20\n")
    assert change_seed_then_test(moved) == {
        PICKUP_KEY_FK,
        DROPOFF_KEY_FK,
        COVERAGE_TEST,
    }
    # From the month before the earlier of the old and new dates.
    assert rebuild_fact_then_test("2024-12") == set()
    in_crz[jan_10] = False
    assert _crz_by_pickup(engine) == {t: (v, v) for t, v in in_crz.items()}

    # Case B: add an event, 237 joins on 2025-02-10. The version (237, 1900-01-01)
    # still exists, so every key resolves, but it now ends before the Feb 15 pickup.
    # Only the coverage test catches that.
    assert change_seed_then_test(seed.read_text() + "237,2025-02-10\n") == {
        COVERAGE_TEST
    }
    # From the month before the event's effective_from.
    assert rebuild_fact_then_test("2025-01") == set()
    in_crz[feb_15] = True
    assert _crz_by_pickup(engine) == {t: (v, v) for t, v in in_crz.items()}

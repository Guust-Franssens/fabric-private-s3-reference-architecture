"""Snapshot-clock checks use notebook code and, for integration, a real local PyIceberg commit."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from .support import execute

STAGE = "gold/gd_agg_inventory_site"


def test_utc_now_truncates_the_writer_clock(helpers) -> None:
    """Never round up past PyIceberg's int(time.time() * 1000) snapshot millisecond."""
    nanoseconds = 1794667487873999999
    helpers["time"] = SimpleNamespace(time_ns=lambda: nanoseconds)
    observed = helpers["utc_now"]()
    assert observed == datetime(2026, 11, 14, 14, 44, 47, 873999, tzinfo=timezone.utc)
    assert int(observed.timestamp() * 1000) == nanoseconds // 1_000_000


@pytest.mark.parametrize("offset_ms", [0, -1, 2001], ids=["inside", "stale", "future"])
def test_write_observations_and_commit_boundaries(make_run, offset_ms: int) -> None:  # pylint: disable=too-many-locals
    """Use observed clock values around a real commit, including snapshots just outside them."""
    namespace = make_run()
    execute(namespace, "raw")
    start = datetime(2026, 11, 14, 14, 44, 47, 123000, tzinfo=timezone.utc)
    end = start + timedelta(seconds=2)
    seed_completed = start + timedelta(milliseconds=500)
    update_started = start + timedelta(seconds=1)
    observations = iter((start, seed_completed, update_started, end))
    events = []
    collect = namespace["bounded_rows"]
    commit = namespace["commit_stage"]
    append = namespace["append_stage"]
    read = namespace["read_stage"]

    def observed_collection(*args, **kwargs):
        rows = collect(*args, **kwargs)
        events.append(("collection", None))
        return rows

    def clock() -> datetime:
        value = next(observations)
        events.append(("clock", value))
        return value

    def observed_commit(*args) -> None:
        events.append(("commit started", None))
        commit(*args)
        events.append(("commit completed", None))

    def observed_append(*args) -> None:
        events.append(("append started", None))
        append(*args)
        events.append(("append completed", None))

    def controlled_snapshot(table_name: str, catalog=None):
        events.append(("readback", None))
        table, facts = read(table_name, catalog)
        if facts["snapshot_count"] == 1:
            history = facts["snapshot_history"]
            history[0] = history[0] | {"timestamp": int(start.timestamp() * 1000)}
            facts = facts | {"snapshot_history": history, "timestamp": history[0]["timestamp"]}
        elif facts["snapshot_count"] == 2:
            history = facts["snapshot_history"]
            history[0] = history[0] | {"timestamp": int(start.timestamp() * 1000)}
            history[-1] = history[-1] | {"timestamp": int(update_started.timestamp() * 1000) + offset_ms}
            facts = facts | {"snapshot_history": history, "timestamp": history[-1]["timestamp"]}
        return table, facts

    namespace.update(
        bounded_rows=observed_collection,
        utc_now=clock,
        commit_stage=observed_commit,
        append_stage=observed_append,
        read_stage=controlled_snapshot,
    )
    if offset_ms:
        with pytest.raises(ValueError, match="outside the measured write interval"):
            execute(namespace, "bronze")
    else:
        execute(namespace, "bronze")
        facts = namespace["stage_receipts"]["bronze/br_inventory_stock"]
        assert facts["initial_commit"]["metadata"]["write_started_at"] == start.isoformat()
        assert facts["commit"]["metadata"]["write_started_at"] == update_started.isoformat()
        assert facts["write_completed_at"] == end.isoformat()
    assert events == [
        ("collection", None),
        ("clock", start),
        ("commit started", None),
        ("commit completed", None),
        ("clock", seed_completed),
        ("readback", None),
        ("clock", update_started),
        ("append started", None),
        ("append completed", None),
        ("clock", end),
        ("readback", None),
    ]


def _facts(helpers: dict) -> tuple[dict, dict]:
    helpers["iceberg_root"] = "s3://inventory-test-store/iceberg"
    metadata = {"execution_id": "this-run", "row_count": "6", "write_started_at": "2026-11-14T14:44:47+00:00"}
    facts = {
        "location": "s3://inventory-test-store/iceberg/gold/gd_agg_inventory_site",
        "format_version": 2,
        "properties": {"commit.retry.num-retries": "0"},
        "schema": helpers["iceberg_fields"](helpers["SITE_SCHEMA"]),
        "snapshot_count": 1,
        "snapshot_id": 42,
        "parent_snapshot_id": None,
        "sequence_number": 1,
        "timestamp": 1794667487500,
        "operation": "append",
        "summary": metadata | {"total-records": "6"},
    }
    return facts, metadata


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"timestamp": None}, "timestamp"),
        ({"timestamp": True}, "timestamp"),
        ({"timestamp": 1794667486999}, "timestamp"),
        ({"timestamp": 1794667488001}, "timestamp"),
        ({"summary": {"execution_id": "other"}}, "metadata"),
        ({"summary": {"total-records": "5"}}, "record count"),
        ({"snapshot_count": 2}, "first immutable"),
        ({"snapshot_id": None}, "first immutable"),
        ({"parent_snapshot_id": 7}, "first immutable"),
        ({"sequence_number": 2}, "first immutable"),
        ({"operation": "overwrite"}, "first immutable"),
        ({"location": "s3://inventory-test-store/gold/gd_agg_inventory_site"}, "location"),
        ({"format_version": 1}, "format"),
        ({"properties": {}}, "properties"),
        ({"schema": [("site_id", "long", False)]}, "schema"),
    ],
)
def test_commit_rejects_bad_snapshot_and_provenance(helpers, changes, message) -> None:
    """No clock fix may accept stale/future snapshots, history, other locations or unrelated metadata."""
    facts, metadata = _facts(helpers)
    if "summary" in changes:
        changes = {"summary": facts["summary"] | changes["summary"]}
    helpers["verify_commit"](facts, metadata, "2026-11-14T14:44:48+00:00", STAGE)
    with pytest.raises(ValueError, match=message):
        helpers["verify_commit"](facts | changes, metadata, "2026-11-14T14:44:48+00:00", STAGE)


def test_commit_keeps_exact_in_interval_timestamp(helpers) -> None:
    """Keep the observed timestamp and reject a coarse upper bound."""
    facts, metadata = _facts(helpers)
    facts["timestamp"] = 1794667487873
    with pytest.raises(ValueError, match="outside the measured write interval"):
        helpers["verify_commit"](facts, metadata, "2026-11-14T14:44:47.870502+00:00", STAGE)
    helpers["verify_commit"](facts, metadata, "2026-11-14T14:44:47.873012+00:00", STAGE)
    assert facts["timestamp"] == 1794667487873

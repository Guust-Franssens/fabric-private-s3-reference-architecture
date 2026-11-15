"""Commit-clock checks use notebook code and, for integration, real local Delta-rs."""

import ctypes
from datetime import datetime, timedelta, timezone
import sys
from types import SimpleNamespace

import pytest

from .support import execute


def test_precise_windows_clock_conversion_and_non_windows_fallback(helpers) -> None:
    """Convert 100-ns Windows ticks correctly without assuming a Fabric platform."""
    expected = datetime(2026, 11, 14, 14, 44, 47, 873456, tzinfo=timezone.utc)
    ticks = 134391410878734567

    def precise(pointer) -> None:
        ctypes.cast(pointer, ctypes.POINTER(ctypes.c_uint64)).contents.value = ticks

    helpers["sys"] = SimpleNamespace(platform="win32")
    helpers["ctypes"] = SimpleNamespace(
        c_uint64=ctypes.c_uint64,
        byref=ctypes.byref,
        windll=SimpleNamespace(kernel32=SimpleNamespace(GetSystemTimePreciseAsFileTime=precise)),
    )
    assert helpers["utc_now"]() == expected

    class FixedClock(datetime):
        """A non-Windows clock with a deterministic result."""

        @classmethod
        def now(cls, tz=None):
            assert tz == timezone.utc
            return expected

    helpers["sys"] = SimpleNamespace(platform="linux")
    helpers["datetime"] = FixedClock
    assert helpers["utc_now"]() == expected


@pytest.mark.skipif(sys.platform != "win32", reason="reproduces the Windows clock mismatch")
def test_real_commit_with_coarse_python_clock(make_run) -> None:
    """A lagging datetime.now must not invalidate an actual local Delta write."""
    namespace = make_run()

    class CompatibleDatetime(type):
        """Keep real datetime instances valid for notebook type checks."""

        def __instancecheck__(cls, instance):
            return isinstance(instance, datetime)

    class LaggingDatetime(datetime, metaclass=CompatibleDatetime):
        """Simulate a coarse clock lagging the writer's system clock."""

        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) - timedelta(seconds=2)

    namespace["datetime"] = LaggingDatetime
    lagging_before_write = LaggingDatetime.now(timezone.utc)
    execute(namespace, "raw", "bronze")
    facts = namespace["stage_receipts"]["bronze/br_inventory_stock"]
    commit = facts["commit"]
    start = datetime.fromisoformat(commit["write_started_at"])
    end = datetime.fromisoformat(facts["write_completed_at"])
    assert int(start.timestamp() * 1000) <= commit["timestamp"] <= int(end.timestamp() * 1000)
    assert start > lagging_before_write + timedelta(seconds=1)


@pytest.mark.parametrize("offset_ms", [0, -1, 2001], ids=["inside", "stale", "future"])
def test_write_observations_and_commit_boundaries(make_run, offset_ms: int) -> None:
    """Use observed clock values around a real write, including commits just outside them."""
    namespace = make_run()
    execute(namespace, "raw")
    start = datetime(2026, 11, 14, 14, 44, 47, 123000, tzinfo=timezone.utc)
    end = start + timedelta(seconds=2)
    observations = iter((start, end))
    events = []
    collect = namespace["bounded_rows"]
    write = namespace["write_deltalake"]
    read = namespace["read_stage"]

    def observed_collection(*args, **kwargs):
        rows = collect(*args, **kwargs)
        events.append(("collection", None))
        return rows

    def clock() -> datetime:
        value = next(observations)
        events.append(("clock", value))
        return value

    def observed_write(*args, **kwargs) -> None:
        events.append(("write started", None))
        write(*args, **kwargs)
        events.append(("write completed", None))

    def controlled_commit(table_name: str):
        events.append(("readback", None))
        table, version, commit = read(table_name)
        commit["timestamp"] = int(start.timestamp() * 1000) + offset_ms
        return table, version, commit

    namespace.update(
        bounded_rows=observed_collection, utc_now=clock, write_deltalake=observed_write, read_stage=controlled_commit
    )
    if offset_ms:
        with pytest.raises(ValueError, match="outside the measured write interval"):
            execute(namespace, "bronze")
    else:
        execute(namespace, "bronze")
        facts = namespace["stage_receipts"]["bronze/br_inventory_stock"]
        assert facts["commit"]["write_started_at"] == start.isoformat()
        assert facts["write_completed_at"] == end.isoformat()
    assert events == [
        ("collection", None),
        ("clock", start),
        ("write started", None),
        ("write completed", None),
        ("clock", end),
        ("readback", None),
    ]


@pytest.mark.parametrize(
    ("version", "changes", "message"),
    [
        (0, {"timestamp": None}, "timestamp"),
        (0, {"timestamp": True}, "timestamp"),
        (0, {"timestamp": 1794667486999}, "timestamp"),
        (0, {"timestamp": 1794667488001}, "timestamp"),
        (0, {"execution_id": "other"}, "metadata"),
        (1, {}, "first immutable"),
        (0, {"version": 1}, "first immutable"),
        (0, {"operation": "MERGE"}, "first immutable"),
    ],
)
def test_commit_rejects_bad_time_and_provenance(helpers, version, changes, message) -> None:
    """No clock fix may accept stale/future timestamps or unrelated commit metadata."""
    metadata = {"execution_id": "this-run", "write_started_at": "2026-11-14T14:44:47+00:00"}
    commit = metadata | {"version": 0, "operation": "WRITE", "timestamp": 1794667487500} | changes
    with pytest.raises(ValueError, match=message):
        helpers["verify_commit"](version, commit, metadata, "2026-11-14T14:44:48+00:00")


def test_commit_keeps_exact_in_interval_timestamp(helpers) -> None:
    """Keep the observed timestamp and reject the incident's coarse upper bound."""
    metadata = {"execution_id": "this-run", "write_started_at": "2026-11-14T14:44:47+00:00"}
    commit = metadata | {"version": 0, "operation": "WRITE", "timestamp": 1794667487873}
    with pytest.raises(ValueError, match="outside the measured write interval"):
        helpers["verify_commit"](0, commit, metadata, "2026-11-14T14:44:47.870502+00:00")
    helpers["verify_commit"](0, commit, metadata, "2026-11-14T14:44:47.873012+00:00")
    assert commit["timestamp"] == 1794667487873

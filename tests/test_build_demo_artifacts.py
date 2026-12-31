"""Offline tests for scripts/build_demo_artifacts.py: its seams, without running dbt."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import build_demo_artifacts as artifacts


def test_break_fixture_changes_only_the_first_quantity_and_keeps_the_rest(tmp_path: Path) -> None:
    """The scratch corruption touches exactly one cell of one file; the dbt tests decide what notices it."""
    source = artifacts.FIXTURES / "inventory_stock_20260901_000000_001.csv"
    copy = tmp_path / source.name
    copy.write_bytes(source.read_bytes())
    artifacts.break_fixture(copy)
    before, after = source.read_bytes().split(b"\n"), copy.read_bytes().split(b"\n")
    assert len(before) == len(after)
    assert [i for i, (a, b) in enumerate(zip(before, after)) if a != b] == [1]
    old, new = before[1].split(b","), after[1].split(b",")
    assert [i for i, (a, b) in enumerate(zip(old, new)) if a != b] == [4]
    assert new[4] != old[4]


def test_dbt_vars_guard_only_the_spark_run_and_pass_the_raw_columns() -> None:
    """The vars match what the notebooks pass; only Spark enables the guard."""
    spark = artifacts.dbt_vars("spark", ["a", "b"])
    polars = artifacts.dbt_vars("polars", ["a", "b"])
    assert spark["guard"] is True
    assert polars["guard"] is False
    assert spark["raw_fields"] == ["a", "b"]
    assert spark["snapshot_date"] == artifacts.SNAPSHOT_DATE
    assert spark["execution_id"] != polars["execution_id"]


def test_write_profile_is_a_single_output_json_profile(tmp_path: Path) -> None:
    """The profile is one JSON (valid YAML) output named local."""
    folder = artifacts.write_profile(tmp_path / "p", {"type": "spark"})
    profile = json.loads((folder / "profiles.yml").read_text(encoding="utf-8"))
    assert profile == {"inventory": {"target": "local", "outputs": {"local": {"type": "spark"}}}}


def _fake_compile(nodes: list[str]):
    def run_dbt(_command, folders, _variables, _cwd) -> None:
        target = folders["target"]
        target.mkdir(parents=True, exist_ok=True)
        manifest = {"nodes": {node: {} for node in nodes}}
        (target / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    return run_dbt


def test_build_spark_refuses_run_results_that_do_not_match_the_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Results from another project version are refused, not paired silently."""
    monkeypatch.setattr(artifacts, "run_dbt", _fake_compile(["model.inventory.only_this"]))
    with pytest.raises(artifacts.ArtifactError, match="do not match"):
        artifacts.build_spark(tmp_path, ["a"])


def test_build_spark_pairs_the_manifest_with_the_captured_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Matching node ids pair the compiled manifest with the captured results."""
    captured = json.loads((artifacts.LINEAGE_FIXTURES / "spark" / "run_results.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(artifacts, "run_dbt", _fake_compile([item["unique_id"] for item in captured["results"]]))
    target = artifacts.build_spark(tmp_path, ["a"])
    assert json.loads((target / "run_results.json").read_text(encoding="utf-8")) == captured

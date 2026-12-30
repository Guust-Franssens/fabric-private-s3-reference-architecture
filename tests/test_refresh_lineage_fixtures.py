"""Check scripts/refresh_lineage_fixtures.py: it inverts a lab run back to the committed fixtures, or writes nothing."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import refresh_lineage_fixtures as refresh

COMMITTED = Path(__file__).resolve().parents[1] / refresh.FIXTURES
RUN_WORKSPACE = "5a5a5a5a-1b1b-4c4c-8d8d-9e9e9e9e9e9e"
RUN_LAKEHOUSE = "6b6b6b6b-2c2c-4d4d-9e9e-afafafafafaf"
RUN_EXECUTION = "7c7c7c7c-3d3d-4e4e-afaf-b0b0b0b0b0b0"
RUN_HOST = "westeurope-onelake.dfs.fabric.microsoft.com"


def published_run(engine: str) -> dict[str, dict]:
    """What a notebook run publishes: the committed fixtures with run ids, a regional host and untrimmed keys."""
    run = {}
    for name in refresh.FILES:
        text = (COMMITTED / engine / name).read_text(encoding="utf-8")
        text = text.replace(
            f"abfss://{refresh.WORKSPACE}@{refresh.ONELAKE_HOST}/{refresh.LAKEHOUSE}/",
            f"abfss://{RUN_WORKSPACE}@{RUN_HOST}/{RUN_LAKEHOUSE}/",
        ).replace(refresh.EXECUTION, RUN_EXECUTION)
        run[name] = json.loads(text)
    manifest, run_results = run["manifest.json"], run["run_results.json"]
    manifest["semantic_models"] = {}
    manifest["metadata"]["env"] = {"HOME": "/home/trusted-service-user"}
    for node in manifest["nodes"].values():
        node["raw_code"] = "select 1"
        node["config"]["x_noise"] = True
        node["depends_on"]["macros"] = ["macro.inventory.x"]
        for column in node["columns"].values():
            column["x_noise"] = True
    for source in manifest["sources"].values():
        source["loader"] = "/tmp/loader"
        source["config"]["x_noise"] = True
    manifest["parent_map"]["macro.inventory.x"] = []
    # A graph edge to a node the fixtures do not keep (a semantic model built on a gold table) must be dropped.
    manifest["child_map"]["model.inventory.gd_agg_inventory_site"].append("semantic_model.inventory.x")
    manifest["parent_map"]["semantic_model.inventory.x"] = ["model.inventory.gd_agg_inventory_site"]
    run_results["args"] = {"which": "build", "profiles_dir": "/tmp/dbt-profiles"}
    for result in run_results["results"]:
        result["compiled_code"] = "select 1"
        result["timing"].append({"name": "compile", "started_at": "x", "completed_at": "y"})
    assert RUN_EXECUTION in json.dumps(manifest) and RUN_HOST in json.dumps(manifest)
    return run


def stage(tmp_path: Path, engine: str, run: dict[str, dict]) -> tuple[Path, Path]:
    """A repository copy whose fixtures hold the committed keys in other bytes, and a folder with the run's artifacts.

    Re-serializing the copies makes every write visible: a refresh must replace them, a refusal must leave them.
    """
    folder = tmp_path / "repo" / refresh.FIXTURES / engine
    folder.mkdir(parents=True)
    for name in refresh.FILES:
        document = json.loads((COMMITTED / engine / name).read_text(encoding="utf-8"))
        (folder / name).write_text(json.dumps(document, indent=2), encoding="utf-8")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    for name, document in run.items():
        (artifacts / name).write_text(json.dumps(document, indent=2), encoding="utf-8")
    return tmp_path / "repo", artifacts


def committed_bytes(engine: str) -> dict[str, bytes]:
    """The committed fixtures, with the LF endings git stores them with."""
    return {name: (COMMITTED / engine / name).read_bytes().replace(b"\r\n", b"\n") for name in refresh.FILES}


@pytest.mark.parametrize("engine", refresh.ENGINES)
def test_a_lab_run_refreshes_to_the_committed_fixtures(tmp_path, capsys, engine) -> None:
    """Trimming, placeholders and formatting invert a run exactly; any drift here changes a fixture byte."""
    repo, artifacts = stage(tmp_path, engine, published_run(engine))
    assert refresh.main([engine, str(artifacts)], root=repo) == 0
    written = {name: (repo / refresh.FIXTURES / engine / name).read_bytes() for name in refresh.FILES}
    assert written == committed_bytes(engine)
    assert "Rewrote: tests/fixtures/lineage/" in capsys.readouterr().out


def _first(nodes: dict, kind: str) -> dict:
    return next(node for node in nodes.values() if node["resource_type"] == kind)


def _guid(run):
    _first(run["manifest.json"]["nodes"], "model")["compiled_code"] += " -- 0123abcd-0000-4000-8000-00000000c0de"


def _host(run):
    run["run_results.json"]["results"][-1]["message"] = "Wrote through polaris.contoso.internal"


def _address(run):
    _first(run["manifest.json"]["nodes"], "test")["description"] = "Served by 10.20.30.40"


def _temp_path(run):
    _first(run["manifest.json"]["nodes"], "model")["original_file_path"] = "/tmp/dbt/models/x.sql"


def _seed(run):
    run["manifest.json"]["nodes"]["seed.inventory.extra"] = dict(
        _first(run["manifest.json"]["nodes"], "model"), resource_type="seed", unique_id="seed.inventory.extra"
    )


def _exposure(run):
    run["manifest.json"]["exposures"] = {
        "exposure.inventory.dashboard": {"name": "dashboard", "depends_on": {"nodes": ["model.inventory.sl_inventory"]}}
    }


def _second_lakehouse(run):
    other = f"abfss://{RUN_WORKSPACE}@{RUN_HOST}/{RUN_EXECUTION}/Files/x.csv"
    _first(run["manifest.json"]["nodes"], "model")["compiled_code"] += f" -- {other}"


def _other_invocation(run):
    run["run_results.json"]["metadata"]["invocation_id"] = "89abcdef-0000-4000-8000-000000000000"


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (_guid, "0123abcd-0000-4000-8000-00000000c0de"),
        (_host, "polaris.contoso.internal"),
        (_address, "10.20.30.40"),
        (_temp_path, "/tmp/"),
        (_seed, "no seed node"),
        (_exposure, "no exposure"),
        (_second_lakehouse, "more than one lakehouse"),
        (_other_invocation, "same dbt invocation"),
    ],
    ids=lambda value: getattr(value, "__name__", "")[1:] or None,
)
def test_a_run_that_would_leak_or_lose_lineage_writes_nothing(tmp_path, capsys, mutate, message) -> None:
    """Every refusal exits 1 before either fixture file is touched."""
    run = published_run("spark")
    mutate(run)
    repo, artifacts = stage(tmp_path, "spark", run)
    before = {name: (repo / refresh.FIXTURES / "spark" / name).read_bytes() for name in refresh.FILES}
    assert refresh.main(["spark", str(artifacts)], root=repo) == 1
    assert message in capsys.readouterr().err
    assert {name: (repo / refresh.FIXTURES / "spark" / name).read_bytes() for name in refresh.FILES} == before


def test_artifacts_of_the_other_engine_are_refused(tmp_path, capsys) -> None:
    """Polars artifacts never become the Spark fixtures."""
    repo, artifacts = stage(tmp_path, "spark", published_run("polars"))
    assert refresh.main(["spark", str(artifacts)], root=repo) == 1
    assert "from the polars adapter, not spark" in capsys.readouterr().err

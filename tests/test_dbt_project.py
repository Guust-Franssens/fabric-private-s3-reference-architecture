"""Parse the one dbt project with dbt-spark and dbt-polars, and build it locally with dbt-polars.

The toolchain tests skip when dbt-core, dbt-spark, dbt-polars, pyspark or the SQLite PyIceberg catalog is missing,
unless INVENTORY_REQUIRE_TOOLCHAIN=1 makes a missing package a failure (the CI toolchain job sets it). dbt-spark
cannot build without a Spark runtime, so the Spark side is checked on the compiled manifest only (dbt compile
renders the SQL without opening a session).
"""

from __future__ import annotations

import ast
from collections import Counter
import contextlib
import csv
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest

from scripts import refresh_lineage_fixtures as refresh
from tests.inventory_models import MODEL_SCHEMAS

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "dbt"
FIXTURES = ROOT / "tests" / "fixtures" / "dbt"
FIXTURE_DATE = "2026-09-01"
OTHER_DATE = "2026-10-15"
EXECUTION_ID = "0b0c5a9e-7f1e-4c2a-9a55-3f0d2b7c1e11"
RAW_URI_ROOT = (
    "abfss://11111111-2222-4333-8444-555555555555@onelake.dfs.fabric.microsoft.com"
    "/66666666-7777-4888-8999-000000000000/Files/staging"
)
MODELS = MODEL_SCHEMAS
TESTS = {
    "complete_inventory",
    "fixture_totals",
    "not_null_br_inventory_stock__source_file",
    "accepted_values_audit_inventory_rejected_rejection_reason"
    "__invalid_key__invalid_snapshot__missing_label__invalid_quantity",
    "not_null_sl_inventory_on_hand_units",
    "unique_gd_agg_inventory_site_site_id",
    "not_null_gd_agg_inventory_site_site_id",
    "not_null_gd_fct_replenishment_suggested_units",
}
TOOLCHAIN = ("dbt.cli.main", "dbt.adapters.spark", "dbt.adapters.polars", "pyspark", "pyiceberg.catalog.sql")
QUANTITIES = ("on_hand_units", "daily_demand_units", "lead_time_days", "safety_stock_units", "target_stock_units")
# A run timestamp rendered into compiled SQL: timestamp '...' on Spark, cast('...' as timestamptz) on Polars.
RUN_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:\+00:00|Z)?")


def _missing(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is None
    except ModuleNotFoundError:
        return True


@pytest.fixture(scope="session")
def toolchain() -> None:
    """Skip without the dbt toolchain, or fail when INVENTORY_REQUIRE_TOOLCHAIN=1."""
    missing = [module for module in TOOLCHAIN if _missing(module)]
    if not missing:
        return
    message = "dbt toolchain modules missing: " + ", ".join(missing)
    if os.environ.get("INVENTORY_REQUIRE_TOOLCHAIN") == "1":
        pytest.fail(message)
    pytest.skip(message)


def fixture_manifest() -> dict:
    """The sha256 manifest of the fixture CSVs."""
    return json.loads((FIXTURES / "manifest.json").read_text(encoding="utf-8"))


def dbt_vars(engine: str, snapshot_date: str) -> dict:
    """The --vars a notebook passes for one engine and snapshot date."""
    return {
        "snapshot_date": snapshot_date,
        "execution_id": EXECUTION_ID,
        "raw_uri_root": RAW_URI_ROOT,
        "guard": engine == "spark",
        "raw_fields": fixture_manifest()["columns"],
    }


def write_profile(directory: Path, output: dict) -> Path:
    """Write a profiles.yml with a single dev output and return its directory."""
    directory.mkdir(parents=True, exist_ok=True)
    profile = {"inventory": {"target": "local", "outputs": {"local": output}}}
    # JSON is valid YAML, so the test needs no YAML writer.
    (directory / "profiles.yml").write_text(json.dumps(profile, indent=2), encoding="utf-8")
    return directory


def spark_profile(directory: Path) -> Path:
    """The dbt-spark session profile used by the Spark notebook."""
    return write_profile(
        directory, {"type": "spark", "method": "session", "host": "localhost", "schema": "bronze", "threads": 1}
    )


def polars_profile(directory: Path, exports: Path) -> Path:
    """The dbt-polars profile: a local SQLite Iceberg catalog plus the CSV exports catalog."""
    return write_profile(
        directory,
        {
            "type": "polars",
            "threads": 1,
            "database": "inventory",
            "catalogs": [
                {
                    "name": "inventory",
                    "type": "iceberg",
                    "schema": "bronze",
                    "pyiceberg_type": "sql",
                    # Relative to the dbt process cwd (the profiles folder): pyarrow rejects the '/C:/...' paths
                    # PyIceberg derives from an absolute file:// URI on Windows.
                    "uri": "sqlite:///catalog.db",
                    "warehouse": "file://warehouse",
                },
                {"name": "exports", "type": "local", "schema": "staging", "root": str(exports)},
            ],
        },
    )


def run_dbt(command: str, profiles: Path, work: Path, variables: dict, project: Path = PROJECT) -> dict:
    """Run one dbt command in a child process (adapters keep global state) and return its manifest."""
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false", POLARS_ICEBERG_PLANNER="pyiceberg")
    before = sorted(path.relative_to(project) for path in project.rglob("*"))
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from dbt.cli.main import cli; cli()",
            command,
            *(["--no-populate-cache"] if command == "compile" else []),
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(profiles),
            "--target-path",
            str(work / "target"),
            "--log-path",
            str(work / "logs"),
            "--vars",
            json.dumps(variables),
        ],
        capture_output=True,
        text=True,
        env=env,
        cwd=work.parent,
        check=False,
        timeout=1800,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]
    if project == PROJECT:
        assert sorted(path.relative_to(project) for path in project.rglob("*")) == before, "dbt wrote into dbt/"
    manifest = json.loads((work / "target" / "manifest.json").read_text(encoding="utf-8"))
    run_results = work / "target" / "run_results.json"
    manifest["_run_results"] = json.loads(run_results.read_text(encoding="utf-8")) if command == "build" else None
    return manifest


def verified_fixture_rows() -> list[dict]:
    """All fixture CSV rows, after verifying the files against their manifest."""
    rows = []
    for entry in fixture_manifest()["files"]:
        path = FIXTURES / entry["name"]
        assert hashlib.sha256(path.read_bytes()).hexdigest() == entry["sha256"], f"{path.name} changed"
        with path.open(newline="", encoding="utf-8") as stream:
            rows.extend(csv.DictReader(stream))
    return rows


def copy_fixture(directory: Path) -> Path:
    """The supplied fixture CSVs byte for byte (verified against their manifest first)."""
    verified_fixture_rows()
    directory.mkdir(parents=True)
    for entry in fixture_manifest()["files"]:
        shutil.copyfile(FIXTURES / entry["name"], directory / entry["name"])
    return directory


def write_snapshot(directory: Path, snapshot_date: str, rows_by_file: list[list[dict]]) -> Path:
    """Write one CSV per row list, named like the export files for the given date."""
    directory.mkdir(parents=True)
    columns = fixture_manifest()["columns"]
    stamp = snapshot_date.replace("-", "")
    for index, rows in enumerate(rows_by_file, start=1):
        with (directory / f"inventory_stock_{stamp}_000000_{index:03d}.csv").open(
            "w", newline="", encoding="utf-8"
        ) as stream:
            writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    return directory


def other_snapshot_rows() -> list[list[dict]]:
    """A valid non-fixture snapshot: products 21-24 dropped, one unknown-site row added (rejected as invalid_key)."""
    stamp = OTHER_DATE.replace("-", "")
    files: list[list[dict]] = [[], []]
    for row in verified_fixture_rows():
        if int(row["product_id"]) > 20:
            continue
        moved = dict(row, snapshot_date=OTHER_DATE, snapshot_date_id=stamp)
        files[0 if int(row["site_id"]) <= 3 else 1].append(moved)
    files[1].append(dict(files[1][0], site_id="7", site_name="Unknown Yard"))
    return files


def expected_counts(rows: list[dict]) -> dict:
    """Independent of the SQL: a row is accepted when its keys are known and its quantities are digits."""
    accepted = [
        row
        for row in rows
        if 1 <= int(row["site_id"]) <= 6
        and 1 <= int(row["product_id"]) <= 24
        and all(row[q].strip().isdigit() for q in QUANTITIES)
    ]
    return {
        "br_inventory_stock": len(rows),
        "audit_inventory_rejected": len(rows) - len(accepted),
        "sl_inventory": len({(row["site_id"], row["product_id"]) for row in accepted}),
        "gd_agg_inventory_site": len({row["site_id"] for row in accepted}),
    }


def table_rows(project: Path, schema: str, name: str) -> list[dict]:
    """Read an Iceberg table of a polars build from its local SQLite catalog."""
    from pyiceberg.catalog.sql import SqlCatalog  # pylint: disable=import-outside-toplevel

    with contextlib.chdir(project):
        catalog = SqlCatalog("inventory", uri="sqlite:///catalog.db", warehouse="file://warehouse")
        return catalog.load_table((schema, name)).scan().to_arrow().to_pylist()


@pytest.fixture(scope="session")
def spark_manifests(toolchain, tmp_path_factory) -> dict:  # pylint: disable=redefined-outer-name,unused-argument
    """Compiled dbt-spark manifests keyed by snapshot date (compile renders SQL without opening a Spark session)."""
    work = tmp_path_factory.mktemp("spark")
    profiles = spark_profile(work / "profiles")
    return {
        date: run_dbt("compile", profiles, work / date, dbt_vars("spark", date)) for date in (FIXTURE_DATE, OTHER_DATE)
    }


@pytest.fixture(scope="session")
def polars_builds(toolchain, tmp_path_factory) -> dict:  # pylint: disable=redefined-outer-name,unused-argument
    """Build the fixture snapshot, then a second snapshot into the same catalog (a nightly overwrite)."""
    work = tmp_path_factory.mktemp("polars")
    # A copy, like the notebook's extracted payload: dbt-polars puts the relative catalog next to the project.
    project = Path(shutil.copytree(PROJECT, work / "project"))
    fixture_rows = verified_fixture_rows()
    other_files = other_snapshot_rows()
    snapshots = {
        FIXTURE_DATE: (copy_fixture(work / "exports_fixture"), fixture_rows),
        OTHER_DATE: (write_snapshot(work / "exports_other", OTHER_DATE, other_files), other_files[0] + other_files[1]),
    }
    builds = {}
    for date, (exports, rows) in snapshots.items():
        profiles = polars_profile(work / "profiles", exports)
        manifest = run_dbt("build", profiles, work / date, dbt_vars("polars", date), project)
        tables = {name: table_rows(project, schema, f"{name}_polars") for name, schema in MODELS.items()}
        builds[date] = {"manifest": manifest, "tables": tables, "expected": expected_counts(rows)}
    return builds


def node_names(manifest: dict, kind: str) -> set[str]:
    """Names of the enabled manifest nodes of one resource type."""
    return {node["name"] for node in manifest["nodes"].values() if node["resource_type"] == kind}


def disabled_names(manifest: dict) -> set[str]:
    """Names of the disabled manifest nodes."""
    return {node["name"] for nodes in manifest.get("disabled", {}).values() for node in nodes}


def test_no_fixture_date_outside_the_fixture_test() -> None:
    """Only the fixture test may name the fixture date."""
    allowed = PROJECT / "tests" / "fixture_totals.sql"
    offenders = [
        path.relative_to(ROOT).as_posix()
        for path in PROJECT.rglob("*")
        if path.is_file()
        and path != allowed
        and ("2026-09-01" in (text := path.read_text(encoding="utf-8")) or "20260901" in text)
    ]
    assert not offenders
    assert FIXTURE_DATE in allowed.read_text(encoding="utf-8")


@pytest.mark.toolchain
def test_spark_manifest(spark_manifests) -> None:  # pylint: disable=redefined-outer-name
    """Spark nodes: schemas, relation names, Iceberg configs, both pre-hooks and Spark sources."""
    manifest = spark_manifests[FIXTURE_DATE]
    assert node_names(manifest, "model") == set(MODELS)
    assert node_names(manifest, "test") == TESTS
    for node in manifest["nodes"].values():
        config = node["config"]
        if node["resource_type"] == "test":
            assert config.get("pre-hook", []) == []
            continue
        assert node["schema"] == MODELS[node["name"]]
        assert node["alias"] == node["name"]
        assert node["relation_name"] == f"{node['schema']}.{node['name']}"
        assert config["file_format"] == "iceberg"
        assert config["tblproperties"] == {"format-version": "2", "commit.retry.num-retries": "0"}
        hooks = [hook["sql"] for hook in config["pre-hook"]]
        assert len(hooks) == 2
        assert "spark.sql.iceberg.snapshot-property.execution_id" in hooks[0]
        assert "inventory_execution_id()" in hooks[0]
        assert "spark.sql.iceberg.snapshot-property.table_identifier" in hooks[1]
        assert "this.schema" in hooks[1] and "this.identifier" in hooks[1]
    for name, source in manifest["sources"].items():
        suffix = name.rsplit("_", 1)[1]
        assert source["database"] is None
        assert source["schema"] == "global_temp"
        assert source["identifier"] == f"stock_{suffix}"
        assert source["config"]["file_format"] is None
        assert source["config"]["read_options"] is None


@pytest.mark.toolchain
def test_spark_second_snapshot_disables_only_the_fixture_totals(spark_manifests) -> None:  # pylint: disable=redefined-outer-name
    """Another snapshot date disables fixture_totals and nothing else."""
    assert "fixture_totals" not in disabled_names(spark_manifests[FIXTURE_DATE])
    other = spark_manifests[OTHER_DATE]
    assert node_names(other, "test") == TESTS - {"fixture_totals"}
    assert disabled_names(other) == {"fixture_totals"}
    assert node_names(other, "model") == set(MODELS)


@pytest.mark.toolchain
def test_polars_manifest(polars_builds) -> None:  # pylint: disable=redefined-outer-name
    """Polars nodes: _polars aliases, no Spark configs, no pre-hooks and CSV sources."""
    manifest = polars_builds[FIXTURE_DATE]["manifest"]
    assert node_names(manifest, "model") == set(MODELS)
    assert node_names(manifest, "test") == TESTS
    for node in manifest["nodes"].values():
        config = node["config"]
        assert config.get("pre-hook", []) == []
        assert config.get("file_format") is None
        assert config.get("tblproperties") is None
        if node["resource_type"] == "model":
            assert node["schema"] == MODELS[node["name"]]
            assert node["alias"] == f"{node['name']}_polars"
            assert node["relation_name"] == f'"inventory"."{node["schema"]}"."{node["name"]}_polars"'
        else:
            assert not node["alias"].endswith("_polars")
    for name, source in manifest["sources"].items():
        suffix = name.rsplit("_", 1)[1]
        assert source["database"] == "exports"
        assert source["schema"] == "staging"
        assert source["external"]["location"] == f"inventory_stock_20260901_000000_{suffix}.csv"
        assert source["config"]["file_format"] == "csv"
        assert source["config"]["read_options"] == {"infer_schema": False, "empty_string_is_null": False}


@pytest.mark.toolchain
def test_polars_fixture_build(polars_builds) -> None:  # pylint: disable=redefined-outer-name
    """A local dbt-polars build of the fixture passes 13/13 with the v2.2 counts."""
    build = polars_builds[FIXTURE_DATE]
    results = build["manifest"]["_run_results"]["results"]
    assert len(results) == 13
    assert {result["status"] for result in results} == {"success", "pass"}
    tables = build["tables"]
    counts = {name: len(rows) for name, rows in tables.items()}
    assert counts == {
        "br_inventory_stock": 146,
        "audit_inventory_rejected": 1,
        "sl_inventory": 144,
        "gd_agg_inventory_site": 6,
        "gd_fct_replenishment": 7,
    }
    assert sum(row["suggested_units"] for row in tables["gd_fct_replenishment"]) == 373
    assert {row["_source_file"] for row in tables["br_inventory_stock"]} == {
        f"{RAW_URI_ROOT}/inventory_stock_20260901_000000_001.csv",
        f"{RAW_URI_ROOT}/inventory_stock_20260901_000000_002.csv",
    }
    assert {row["_batch_id"] for row in tables["br_inventory_stock"]} == {"inventory_20260901"}
    assert {row["_execution_id"] for row in tables["br_inventory_stock"]} == {EXECUTION_ID}


@pytest.mark.toolchain
def test_polars_second_snapshot_build(polars_builds) -> None:  # pylint: disable=redefined-outer-name
    """A non-fixture snapshot builds green with its own, independently computed counts."""
    build = polars_builds[OTHER_DATE]
    results = build["manifest"]["_run_results"]["results"]
    assert len(results) == 12
    assert {result["status"] for result in results} == {"success", "pass"}
    assert disabled_names(build["manifest"]) == {"fixture_totals"}
    tables = build["tables"]
    expected = build["expected"]
    assert expected["sl_inventory"] != 144
    assert {name: len(tables[name]) for name in expected} == expected
    assert [row["rejection_reason"] for row in tables["audit_inventory_rejected"]].count("invalid_key") == 1
    assert {row["_batch_id"] for row in tables["br_inventory_stock"]} == {"inventory_20261015"}
    assert {source["external"]["location"] for source in build["manifest"]["sources"].values()} == {
        "inventory_stock_20261015_000000_001.csv",
        "inventory_stock_20261015_000000_002.csv",
    }


def lineage_shape(manifest: dict) -> dict:
    """The graph lineage events are built from: each node's kind, relation, inputs and declared columns."""
    nodes = {
        unique_id: (node["resource_type"], node["schema"], node["alias"], sorted(node["depends_on"]["nodes"]))
        + (sorted(node["columns"]),)
        for unique_id, node in manifest["nodes"].items()
    }
    sources = {
        unique_id: ("source", source["schema"], source["identifier"], (source.get("external") or {}).get("location"))
        + (sorted(source["columns"]),)
        for unique_id, source in manifest["sources"].items()
    }
    return nodes | sources


def compiled_sql(manifest: dict, mapping: dict[str, str]) -> dict:
    """Each node's compiled SQL (column lineage is parsed from it), with run-specific values made comparable.

    The mapping is the refresh script's own placeholder mapping; the run timestamps rendered into the SQL
    (run_started_at, now()) differ on every run and are masked on both sides.
    """
    compiled = {}
    for unique_id, node in manifest["nodes"].items():
        text = node.get("compiled_code")
        assert text, f"{unique_id} has no compiled SQL; the manifest must come from compile or build"
        for value in sorted(mapping, key=len, reverse=True):
            text = text.replace(value, mapping[value])
        compiled[unique_id] = RUN_TIMESTAMP.sub("<timestamp>", text)
    return compiled


@pytest.mark.toolchain
@pytest.mark.parametrize("engine", ["spark", "polars"])
def test_lineage_fixtures_describe_this_project(engine: str, spark_manifests, polars_builds) -> None:  # pylint: disable=redefined-outer-name
    """tests/fixtures/lineage must describe this project; after a model, macro, test or column change, refresh them.

    Refresh from one lab run per engine: python -m scripts.refresh_lineage_fixtures <engine> <artifacts-dir>.
    """
    fresh = spark_manifests[FIXTURE_DATE] if engine == "spark" else polars_builds[FIXTURE_DATE]["manifest"]
    folder = ROOT / "tests" / "fixtures" / "lineage" / engine
    fixture = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    run_results = json.loads((folder / "run_results.json").read_text(encoding="utf-8"))
    assert lineage_shape(fixture) == lineage_shape(fresh)
    mapping = refresh.placeholders(node["compiled_code"] for node in fresh["nodes"].values())
    assert compiled_sql(fixture, {}) == compiled_sql(fresh, mapping)
    executed = {unique_id for unique_id, node in fresh["nodes"].items() if node["resource_type"] in ("model", "test")}
    assert {result["unique_id"] for result in run_results["results"]} == executed


def notebook_cells(name: str) -> dict[str, str]:
    """A committed notebook's code cells by id."""
    notebook = json.loads((ROOT / "fabric" / "notebooks" / name).read_text(encoding="utf-8"))
    return {cell["id"]: "".join(cell["source"]) for cell in notebook["cells"] if cell["cell_type"] == "code"}


def notebook_function(source: str, name: str, namespace: dict):
    """One top-level function of a notebook cell, defined as written in the given namespace."""
    (function,) = [node for node in ast.parse(source).body if isinstance(node, ast.FunctionDef) and node.name == name]
    exec(compile(ast.Module([function], []), name, "exec"), namespace)  # pylint: disable=exec-used
    return namespace[name]


def notebook_constant(source: str, name: str):
    """One literal top-level assignment of a notebook cell."""
    (value,) = [
        node.value
        for node in ast.parse(source).body
        if isinstance(node, ast.Assign)
        and [target.id for target in node.targets if isinstance(target, ast.Name)] == [name]
    ]
    return ast.literal_eval(value)


@pytest.mark.toolchain
@pytest.mark.parametrize("date", [FIXTURE_DATE, OTHER_DATE])
def test_polars_notebook_accepts_exactly_this_projects_build(date: str, polars_builds) -> None:  # pylint: disable=redefined-outer-name
    """The notebook's EXPECTED_NODES must match the nodes a clean build of this project reports, on both dates.

    The Spark notebook keeps no node-count expectation (it accepts dbt's own success), so only Polars is tied here.
    """
    cells = notebook_cells("inventory_nb_000_medallion_polars.ipynb")
    namespace = {
        "Counter": Counter,
        "EXPECTED_NODES": notebook_constant(cells["contracts"], "EXPECTED_NODES"),
        "FIXTURE_DATE": notebook_constant(cells["contracts"], "FIXTURE_DATE"),
        "SNAPSHOT_DATE": date,
    }
    assert namespace["FIXTURE_DATE"] == FIXTURE_DATE
    build_succeeded = notebook_function(cells["dbt-tools"], "build_succeeded", namespace)
    manifest = polars_builds[date]["manifest"]
    nodes = [
        {"resource_type": manifest["nodes"][result["unique_id"]]["resource_type"], "status": result["status"]}
        for result in manifest["_run_results"]["results"]
    ]
    assert build_succeeded({"success": True, "nodes": nodes}), Counter(
        (node["resource_type"], node["status"]) for node in nodes
    )

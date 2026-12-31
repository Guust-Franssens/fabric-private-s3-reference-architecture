"""
purpose: build complete dbt artifacts (manifest, run results, catalog) for both engines on this machine, as input
         for the OpenMetadata dbt ingestion when the notebooks' own artifacts are not at hand
usage:   <dbt-toolchain-python> -m scripts.build_demo_artifacts [--out .cache/om/artifacts] [--broken]
         (the interpreter needs dbt-core, dbt-spark, dbt-polars and pyspark, as in the CI "dbt-toolchain" job)

Polars: a real local `dbt build` of the fixture CSVs into a throwaway SQLite Iceberg catalog, then `dbt docs generate`.
        It runs all 13 nodes (5 models and 8 tests), so the manifest and the run results come from the same run.
        --broken corrupts one quantity in the scratch copy (a conflicting duplicate) and expects exactly
        complete_inventory and fixture_totals to fail: a genuine failing run for the data quality demo (written to
        .cache/om/artifacts-broken, Polars only).
Spark:  `dbt compile` renders the complete manifest without a Spark session. A local machine cannot run the Spark
        build, so run_results.json is the captured result of the lab's real Spark run (tests/fixtures/lineage/spark,
        already sanitized); its node ids are checked against the manifest and the script refuses a mismatch.
The notebooks publish the same three files after a lab run; use those when you have them.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "dbt"
FIXTURES = ROOT / "tests" / "fixtures" / "dbt"
LINEAGE_FIXTURES = ROOT / "tests" / "fixtures" / "lineage"
SNAPSHOT_DATE = "2026-09-01"
BROKEN_FAILURES = ["test.inventory.complete_inventory", "test.inventory.fixture_totals"]
RAW_URI_ROOT = (
    "abfss://11111111-2222-4333-8444-555555555555@onelake.dfs.fabric.microsoft.com"
    "/66666666-7777-4888-8999-000000000000/Files/staging"
)


class ArtifactError(RuntimeError):
    """A build step failed or the artifacts do not belong together."""


def dbt_vars(engine: str, columns: list[str]) -> dict:
    """The --vars a notebook passes."""
    return {
        "snapshot_date": SNAPSHOT_DATE,
        "execution_id": str(uuid.uuid4()),
        "raw_uri_root": RAW_URI_ROOT,
        "guard": engine == "spark",
        "raw_fields": columns,
    }


def write_profile(directory: Path, output: dict) -> Path:
    """A one-output profiles.yml (JSON is valid YAML)."""
    directory.mkdir(parents=True, exist_ok=True)
    profile = {"inventory": {"target": "local", "outputs": {"local": output}}}
    (directory / "profiles.yml").write_text(json.dumps(profile, indent=2), encoding="utf-8")
    return directory


def run_dbt(
    command: list[str], folders: dict[str, Path], variables: dict, cwd: Path, expect_failure: bool = False
) -> None:
    """Run one dbt command in a child process (adapters keep global state); folders: profiles, project, target."""
    profiles, project, target = folders["profiles"], folders["project"], folders["target"]
    env = dict(os.environ, DBT_SEND_ANONYMOUS_USAGE_STATS="false", POLARS_ICEBERG_PLANNER="pyiceberg")
    result = subprocess.run(
        [sys.executable, "-c", "from dbt.cli.main import cli; cli()", *command]
        + ["--project-dir", str(project), "--profiles-dir", str(profiles), "--target-path", str(target)]
        + ["--log-path", str(target.parent / "logs"), "--vars", json.dumps(variables)],
        capture_output=True,
        text=True,
        env=env,
        cwd=cwd,
        check=False,
        timeout=1800,
    )
    if result.returncode and not expect_failure:
        raise ArtifactError(f"dbt {command[0]} failed:\n{result.stdout[-3000:]}{result.stderr[-3000:]}")


def break_fixture(path: Path) -> None:
    """Corrupt one quantity of the first stock row in a scratch copy.

    That row is one of the fixture's two exact duplicates (Silver keeps one), so changing a quantity in one copy
    makes them conflict: two different quantities for the same site and product.
    """
    lines = path.read_bytes().split(b"\n")
    fields = lines[1].split(b",")
    fields[4] = b"0" if fields[4] != b"0" else b"1"
    lines[1] = b",".join(fields)
    path.write_bytes(b"\n".join(lines))


def build_polars(work: Path, columns: list[str], broken: bool = False) -> Path:
    """Real local build plus docs; returns the target folder holding the three artifacts.

    With broken=True the scratch fixture is corrupted first (a conflicting duplicate) and exactly two tests,
    complete_inventory and fixture_totals, must fail: a genuine failing dbt run for the data quality demo. Nothing
    outside the scratch folder is touched.
    """
    project = Path(shutil.copytree(PROJECT, work / "project"))
    exports = work / "exports"
    exports.mkdir()
    manifest = json.loads((FIXTURES / "manifest.json").read_text(encoding="utf-8"))
    for entry in manifest["files"]:
        shutil.copyfile(FIXTURES / entry["name"], exports / entry["name"])
    if broken:
        break_fixture(exports / manifest["files"][0]["name"])
    profiles = write_profile(
        work / "profiles",
        # The standalone script carries its own copy of the test's dbt-polars profile.
        # pylint: disable=duplicate-code
        {
            "type": "polars",
            "threads": 1,
            "database": "inventory",
            "catalogs": [
                # Relative to the dbt process cwd: pyarrow rejects the /C:/... paths PyIceberg derives on Windows.
                {
                    "name": "inventory",
                    "type": "iceberg",
                    "schema": "bronze",
                    "pyiceberg_type": "sql",
                    "uri": "sqlite:///catalog.db",
                    "warehouse": "file://warehouse",
                },
                {"name": "exports", "type": "local", "schema": "staging", "root": str(exports)},
            ],
        },
    )
    target = work / "target"
    variables = dbt_vars("polars", columns)
    run_dbt(["build"], {"profiles": profiles, "project": project, "target": target}, variables, work.parent, broken)
    results = json.loads((target / "run_results.json").read_text(encoding="utf-8"))["results"]
    bad = sorted(item["unique_id"] for item in results if item["status"] not in ("success", "pass"))
    expected = BROKEN_FAILURES if broken else []
    if len(results) != 13 or bad != expected:
        raise ArtifactError(
            f"The Polars build must run 13 nodes and fail {expected}; found {len(results)}, failing: {bad}"
        )
    shutil.copyfile(target / "run_results.json", work / "run_results.json")
    run_dbt(["docs", "generate"], {"profiles": profiles, "project": project, "target": target}, variables, work.parent)
    shutil.copyfile(work / "run_results.json", target / "run_results.json")
    return target


def build_spark(work: Path, columns: list[str]) -> Path:
    """Compile only; the result file is the lab run's, after its node ids are matched to this manifest."""
    profiles = write_profile(
        work / "profiles", {"type": "spark", "method": "session", "host": "localhost", "schema": "bronze", "threads": 1}
    )
    target = work / "target"
    folders = {"profiles": profiles, "project": PROJECT, "target": target}
    run_dbt(["compile", "--no-populate-cache"], folders, dbt_vars("spark", columns), work.parent)
    captured = LINEAGE_FIXTURES / "spark" / "run_results.json"
    manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
    ids = {item["unique_id"] for item in json.loads(captured.read_text(encoding="utf-8"))["results"]}
    missing = sorted(ids - set(manifest["nodes"]))
    if missing:
        raise ArtifactError(f"The captured Spark results do not match this project's manifest: {missing[:3]}")
    shutil.copyfile(captured, target / "run_results.json")
    return target


def main(argv: list[str] | None = None) -> int:
    """Build both engines into <out>/dbt/<engine>/ (--broken: only a failing Polars run, into its own folder)."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument(
        "--broken", action="store_true", help="corrupt a scratch copy of the fixture so fixture_totals fails"
    )
    args = parser.parse_args(argv)
    out = args.out or ROOT / ".cache" / "om" / ("artifacts-broken" if args.broken else "artifacts")
    columns = json.loads((FIXTURES / "manifest.json").read_text(encoding="utf-8"))["columns"]
    builds = (
        (("polars", lambda w, c: build_polars(w, c, broken=True)),)
        if args.broken
        else (
            ("polars", build_polars),
            ("spark", build_spark),
        )
    )
    with tempfile.TemporaryDirectory(prefix="inventory-governance-") as scratch:
        for engine, build in builds:
            work = Path(scratch) / engine
            work.mkdir()
            target = build(work, columns)
            destination = out / "dbt" / engine
            destination.mkdir(parents=True, exist_ok=True)
            for name in ("manifest.json", "run_results.json", "catalog.json"):
                if (target / name).is_file():
                    shutil.copyfile(target / name, destination / name)
            print(f"{engine}: {sorted(path.name for path in destination.iterdir())} -> {destination}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except ArtifactError as error:
        print(f"build_demo_artifacts: {error}", file=sys.stderr)
        sys.exit(1)

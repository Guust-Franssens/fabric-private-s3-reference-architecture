"""
purpose: Refresh tests/fixtures/lineage/<engine> from the dbt artifacts of one notebook run. The fixtures keep only
         the keys they already keep, the run's workspace, lakehouse and execution ids become the test placeholders,
         and nothing is written while a value that could identify an environment survives.
usage:   python -m scripts.refresh_lineage_fixtures <spark|polars> <artifacts-dir>
         (<artifacts-dir>: a downloaded copy of the run's Files/exports/dbt/<engine>/<execution-id>/ folder)
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path("tests") / "fixtures" / "lineage"
ENGINES = ("spark", "polars")
FILES = ("manifest.json", "run_results.json")
WORKSPACE = "00000000-0000-0000-0000-00000000aaaa"
LAKEHOUSE = "00000000-0000-0000-0000-00000000bbbb"
EXECUTION = "11111111-2222-4333-8444-555555555555"
ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"
ALLOWED_HOSTS = frozenset({ONELAKE_HOST, "schemas.getdbt.com"})
UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
RAW_FOLDER = re.compile(rf"abfss://({UUID})@([a-z0-9.-]+)/({UUID})/")
EXECUTION_COLUMN = re.compile(rf"'({UUID})' as _?execution_id\b")
GUID = re.compile(UUID, re.IGNORECASE)
HOST = re.compile(
    r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:com|net|org|io|dev|app|cloud|test|local|internal|lan|corp)\b", re.IGNORECASE
)
IPV4 = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b")
FORBIDDEN = ("/tmp/", "/home/", "trusted-service-user")


class FixtureError(ValueError):
    """The artifacts cannot become fixtures without losing lineage or leaking an environment value."""


def read_json(path: Path) -> dict:
    """One JSON artifact, or a FixtureError naming the file."""
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise FixtureError(f"Cannot read {path}: {exc}") from exc


def union_keys(items: Iterable[dict]) -> set[str]:
    """Every key that occurs in any of the given dicts."""
    keys: set[str] = set()
    for item in items:
        keys.update(item)
    return keys


def pick(item: dict, keys: set[str]) -> dict:
    """The item without the keys outside the set, in its own order."""
    return {key: value for key, value in item.items() if key in keys}


def key_policy(manifest: dict, run_results: dict) -> dict:
    """The keys the committed fixtures keep at every level; a refresh keeps exactly these."""
    nodes = list(manifest["nodes"].values())
    sources = list(manifest["sources"].values())
    kinds = {node["resource_type"] for node in nodes}
    return {
        "manifest": list(manifest),
        "metadata": set(manifest["metadata"]),
        "node": {kind: union_keys(n for n in nodes if n["resource_type"] == kind) for kind in kinds},
        "config": {kind: union_keys(n["config"] for n in nodes if n["resource_type"] == kind) for kind in kinds},
        "depends_on": union_keys(n["depends_on"] for n in nodes),
        "column": union_keys(c for n in nodes for c in n["columns"].values()),
        "test_metadata": union_keys(n["test_metadata"] for n in nodes if "test_metadata" in n),
        "source": union_keys(sources),
        "source_config": union_keys(s["config"] for s in sources),
        "source_column": union_keys(c for s in sources for c in s["columns"].values()),
        "run_results": list(run_results),
        "results_metadata": set(run_results["metadata"]),
        "result": union_keys(run_results["results"]),
        "timing": union_keys(t for r in run_results["results"] for t in r["timing"]),
        "timing_names": {t["name"] for r in run_results["results"] for t in r["timing"]},
        "args": run_results["args"],
    }


def ordered(built: dict, keys: list[str], name: str) -> dict:
    """The built document with the committed fixture's top-level keys, in the committed order."""
    missing = [key for key in keys if key not in built]
    if missing:
        raise FixtureError(f"The committed {name} has top-level keys a refresh cannot rebuild: {', '.join(missing)}.")
    return {key: built[key] for key in keys}


def trim_node(node: dict, policy: dict) -> dict:
    """One manifest node reduced to the keys its resource type keeps."""
    kind = node["resource_type"]
    trimmed = pick(node, policy["node"][kind])
    for key, keys in (
        ("config", policy["config"][kind]),
        ("depends_on", policy["depends_on"]),
        ("test_metadata", policy["test_metadata"]),
    ):
        if key in trimmed:
            trimmed[key] = pick(trimmed[key], keys)
    if "columns" in trimmed:
        trimmed["columns"] = {name: pick(column, policy["column"]) for name, column in trimmed["columns"].items()}
    return trimmed


def trim_manifest(manifest: dict, policy: dict) -> dict:
    """The manifest reduced to the policy's keys; refuses graph content the fixtures have no keys for."""
    unknown = sorted({node["resource_type"] for node in manifest["nodes"].values()} - set(policy["node"]))
    if unknown:
        raise FixtureError(
            f"The fixtures hold no {', '.join(unknown)} node to copy keys from; add one to them by hand first."
        )
    if manifest.get("exposures"):
        raise FixtureError("The fixtures hold no exposure to copy keys from; add one to them by hand first.")
    nodes = {unique_id: trim_node(node, policy) for unique_id, node in manifest["nodes"].items()}
    sources = {}
    for unique_id, source in manifest["sources"].items():
        trimmed = pick(source, policy["source"])
        if "config" in trimmed:
            trimmed["config"] = pick(trimmed["config"], policy["source_config"])
        if "columns" in trimmed:
            trimmed["columns"] = {
                name: pick(column, policy["source_column"]) for name, column in trimmed["columns"].items()
            }
        sources[unique_id] = trimmed
    kept = set(nodes) | set(sources)
    built = {"metadata": pick(manifest["metadata"], policy["metadata"]), "nodes": nodes, "sources": sources}
    built["exposures"] = {}
    for name in ("parent_map", "child_map"):
        graph = manifest.get(name, {})
        built[name] = {key: [v for v in values if v in kept] for key, values in graph.items() if key in kept}
    return ordered(built, policy["manifest"], "manifest.json")


def trim_run_results(run_results: dict, policy: dict) -> dict:
    """run_results reduced to the policy's keys, with the committed (path-free) invocation arguments."""
    results = []
    for result in run_results["results"]:
        trimmed = pick(result, policy["result"])
        if "timing" in trimmed:
            trimmed["timing"] = [
                pick(timing, policy["timing"])
                for timing in trimmed["timing"]
                if timing["name"] in policy["timing_names"]
            ]
        results.append(trimmed)
    built = {
        "metadata": pick(run_results["metadata"], policy["results_metadata"]),
        "results": results,
        "elapsed_time": run_results.get("elapsed_time"),
        "args": policy["args"],
    }
    return ordered(built, policy["run_results"], "run_results.json")


def placeholders(texts: Iterable[str]) -> dict[str, str]:
    """Run-specific value -> test placeholder, found in the artifacts themselves."""
    combined = "\n".join(texts)
    folders = set(RAW_FOLDER.findall(combined))
    if len({(workspace, lakehouse) for workspace, _, lakehouse in folders}) > 1:
        raise FixtureError("The artifacts read raw files from more than one lakehouse; the fixtures name one.")
    mapping = {}
    for workspace, host, lakehouse in folders:
        mapping[f"abfss://{workspace}@{host}/"] = f"abfss://{WORKSPACE}@{ONELAKE_HOST}/"
        mapping[workspace] = WORKSPACE
        mapping[lakehouse] = LAKEHOUSE
    for execution in EXECUTION_COLUMN.findall(combined):
        mapping[execution] = EXECUTION
    return mapping


def leaks(text: str, allowed_ids: set[str]) -> list[str]:
    """Values in a serialized fixture that could identify an environment."""
    found = {match.lower() for match in GUID.findall(text)} - allowed_ids
    found |= {host for host in HOST.findall(text) if host.lower() not in ALLOWED_HOSTS}
    found |= set(IPV4.findall(text))
    found |= {marker for marker in FORBIDDEN if marker in text}
    return sorted(found)


def invocation_of(published: dict[str, dict], engine: str) -> str:
    """The run's dbt invocation id, once both artifacts are known to be one invocation of this engine's adapter."""
    adapter = published["manifest.json"].get("metadata", {}).get("adapter_type")
    if adapter != engine:
        raise FixtureError(f"The artifacts come from the {adapter} adapter, not {engine}.")
    invocations = {published[name].get("metadata", {}).get("invocation_id") for name in FILES}
    if len(invocations) != 1 or None in invocations:
        raise FixtureError("manifest.json and run_results.json must come from the same dbt invocation.")
    return invocations.pop().lower()


def render(published: dict[str, dict], policy: dict) -> dict[str, str]:
    """Both fixtures as text: trimmed to the policy, with the run's identifiers replaced by the placeholders."""
    documents = {
        "manifest.json": trim_manifest(published["manifest.json"], policy),
        "run_results.json": trim_run_results(published["run_results.json"], policy),
    }
    texts = {name: json.dumps(document, indent=1) + "\n" for name, document in documents.items()}
    for before, after in placeholders(texts.values()).items():
        texts = {name: text.replace(before, after) for name, text in texts.items()}
    return texts


def refresh(root: Path, engine: str, artifacts: Path) -> list[Path]:
    """Rewrite one engine's fixtures from a run's artifacts; nothing is written unless both files pass."""
    if engine not in ENGINES:
        raise FixtureError(f"The engine must be one of: {', '.join(ENGINES)}.")
    folder = root / FIXTURES / engine
    committed = {name: read_json(folder / name) for name in FILES}
    published = {name: read_json(artifacts / name) for name in FILES}
    allowed = {WORKSPACE, LAKEHOUSE, EXECUTION, invocation_of(published, engine)}
    texts = render(published, key_policy(committed["manifest.json"], committed["run_results.json"]))
    for name, text in texts.items():
        found = leaks(text, allowed)
        if found:
            raise FixtureError(f"{engine}/{name} would still carry {', '.join(found)}; nothing was written.")
    for name, text in texts.items():
        (folder / name).write_text(text, encoding="utf-8", newline="\n")
    return [folder / name for name in FILES]


def main(argv: list[str] | None = None, root: Path = ROOT) -> int:
    """Command-line entry point; returns the process exit code."""
    parser = argparse.ArgumentParser(description=__doc__.split("usage:", maxsplit=1)[0].strip())
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("artifacts", type=Path, help="folder holding the run's manifest.json and run_results.json")
    args = parser.parse_args(argv)
    try:
        written = refresh(root, args.engine, args.artifacts)
    except FixtureError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print("Rewrote: " + ", ".join(path.relative_to(root).as_posix() for path in written))
    return 0


if __name__ == "__main__":
    sys.exit(main())

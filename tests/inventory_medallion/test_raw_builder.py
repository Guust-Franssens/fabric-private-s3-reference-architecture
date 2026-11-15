"""Raw builder contract tests using actual CSV bytes and source business values."""

from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys

import pytest

from scripts.build_inventory_raw_dumps import RAW_FIELDS, build


def test_builder_retains_business_data(scratch: Path, source_payload: dict) -> None:  # pylint: disable=too-many-locals
    """Join labels, preserve all 144 pairs, then add exactly one equivalent and one malformed record."""
    source = scratch / "s.json"
    source.write_text(json.dumps(source_payload), encoding="utf-8")
    output = scratch / "raw"
    manifest = build(source, output)
    rows = []
    for item in manifest["files"]:
        path = output / item["name"]
        assert hashlib.sha256(path.read_bytes()).hexdigest() == item["sha256"]
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            assert reader.fieldnames == list(RAW_FIELDS)
            file_rows = list(reader)
        assert len(file_rows) == item["rows"] == 73
        assert {int(row["site_id"]) for row in file_rows} == set(item["site_ids"])
        rows.extend(file_rows)
    actual = Counter(tuple(row[name] for name in RAW_FIELDS) for row in rows)
    sites = {row["site_id"]: row for row in source_payload["sites"]}
    products = {row["product_id"]: row for row in source_payload["products"]}
    originals = [
        {key: str(value) for key, value in (row | sites[row["site_id"]] | products[row["product_id"]]).items()}
        for row in source_payload["inventory"]
    ]
    expected = Counter(tuple(row[name] for name in RAW_FIELDS) for row in originals)
    extras = actual - expected
    assert sum(actual.values()) == manifest["raw_rows"] == 146
    assert sum(extras.values()) == 2 and not expected - actual
    assert extras[tuple(originals[0][name] for name in RAW_FIELDS)] == 1
    malformed = dict(originals[-1], on_hand_units="not-a-quantity")
    assert extras[tuple(malformed[name] for name in RAW_FIELDS)] == 1
    assert manifest["valid_pairs"] == 144
    assert manifest["exact_duplicate_rows"] == manifest["malformed_quantity_rows"] == 1
    assert manifest["source_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert json.loads((output / "manifest.json").read_text(encoding="utf-8")) == manifest


def test_fresh_directory_is_required(scratch: Path, source_payload: dict) -> None:
    """Both populated and empty pre-existing directories are forbidden; existing bytes survive."""
    source = scratch / "s.json"
    source.write_text(json.dumps(source_payload), encoding="utf-8")
    output = scratch / "r"
    build(source, output)
    before = {path.name: path.read_bytes() for path in output.iterdir()}
    with pytest.raises(FileExistsError):
        build(source, output)
    assert before == {path.name: path.read_bytes() for path in output.iterdir()}
    empty = scratch / "empty"
    empty.mkdir()
    with pytest.raises(FileExistsError):
        build(source, empty)
    assert not list(empty.iterdir())


@pytest.mark.parametrize("problem", ["missing", "unknown", "duplicate", "quantity", "date", "label", "extra_field"])
def test_invalid_source_never_creates_output(scratch: Path, source_payload: dict, problem: str) -> None:
    """The builder refuses to invent missing data or silently discard unexpected fields."""
    if problem == "missing":
        source_payload["inventory"].pop()
    elif problem == "unknown":
        source_payload["inventory"][0]["site_id"] = 999
    elif problem == "duplicate":
        source_payload["inventory"][-1] = source_payload["inventory"][0]
    elif problem == "quantity":
        source_payload["inventory"][0]["on_hand_units"] = True
    elif problem == "date":
        source_payload["inventory"][0]["snapshot_date"] = "2026-08-31"
    elif problem == "label":
        source_payload["products"][0]["sku_code"] = " "
    else:
        source_payload["unexpected"] = "unexpected"
    source = scratch / "s.json"
    source.write_text(json.dumps(source_payload), encoding="utf-8")
    with pytest.raises(ValueError):
        build(source, scratch / "r")
    assert not (scratch / "r").exists()


def test_cli_works_without_project_imports(scratch: Path, source_payload: dict) -> None:
    """Python isolated mode and an unrelated cwd prove the builder has no hidden package dependency."""
    source = scratch / "s.json"
    source.write_text(json.dumps(source_payload), encoding="utf-8")
    script = Path(__file__).resolve().parents[2] / "scripts" / "build_inventory_raw_dumps.py"
    result = subprocess.run(
        [sys.executable, "-B", "-I", str(script), "--source-json", str(source), "--output-dir", str(scratch / "r")],
        cwd=scratch,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["raw_rows"] == 146

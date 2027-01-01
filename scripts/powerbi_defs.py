"""
purpose: Build Fabric item-definition payloads for the Power BI semantic model and report kept under fabric/.
usage:   Imported by scripts.deploy_powerbi; not a standalone command.
"""

from __future__ import annotations

import base64
import json
from pathlib import Path
import re
from typing import Any

from scripts.bind_notebook import ROOT

MODEL_NAME = "inventory_sm_replenishment"
REPORT_NAME = "inventory_rpt_replenishment"
MODEL_DIR = ROOT / "fabric" / "semantic-models" / f"{MODEL_NAME}.SemanticModel"
REPORT_DIR = ROOT / "fabric" / "reports" / f"{REPORT_NAME}.Report"
SOURCE_WORKSPACE_TOKEN = "__SOURCE_WORKSPACE_ID__"
SOURCE_LAKEHOUSE_TOKEN = "__SOURCE_LAKEHOUSE_ID__"
EXPRESSIONS_PART = "definition/expressions.tmdl"
_GUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_TEXT_SUFFIXES = {".tmdl", ".json", ".pbism", ".pbir", ".platform"}
# Item-level files the Fabric API does not take as definition parts, and Power BI Desktop's local cache.
_SKIPPED_FILES = {".platform"}
_SKIPPED_DIRECTORIES = {".pbi"}


def guid(value: str, label: str) -> str:
    """The lower-case GUID, rejecting anything else so a bad ID never reaches a URL or a definition."""
    candidate = value.strip().lower()
    if not _GUID.match(candidate):
        raise ValueError(f"{label} is not a GUID.")
    return candidate


def _part(path: str, data: bytes) -> dict[str, str]:
    return {"path": path, "payload": base64.b64encode(data).decode("ascii"), "payloadType": "InlineBase64"}


def _normalized(path: Path) -> bytes:
    data = path.read_bytes()
    # Windows checkouts convert line endings; the deployed definition must not depend on that.
    return data.replace(b"\r\n", b"\n") if path.suffix in _TEXT_SUFFIXES else data


def definition_files(directory: Path) -> dict[str, bytes]:
    """Every definition file under ``directory`` keyed by its forward-slash relative path."""
    if not directory.is_dir():
        raise FileNotFoundError(f"{directory.name} does not exist.")
    files: dict[str, bytes] = {}
    for path in sorted(directory.rglob("*")):
        relative = path.relative_to(directory)
        if not path.is_file() or relative.name in _SKIPPED_FILES and len(relative.parts) == 1:
            continue
        if _SKIPPED_DIRECTORIES.intersection(relative.parts):
            continue
        files[relative.as_posix()] = _normalized(path)
    return files


def model_files(source_workspace_id: str, source_lakehouse_id: str, model_dir: Path = MODEL_DIR) -> dict[str, bytes]:
    """The model's files with the lakehouse location filled in; refuses a definition without both tokens."""
    workspace = guid(source_workspace_id, "The source workspace ID")
    lakehouse = guid(source_lakehouse_id, "The source lakehouse ID")
    files = definition_files(model_dir)
    expressions = files.get(EXPRESSIONS_PART)
    if expressions is None:
        raise ValueError("The semantic model has no expressions.tmdl.")
    text = expressions.decode("utf-8")
    if SOURCE_WORKSPACE_TOKEN not in text or SOURCE_LAKEHOUSE_TOKEN not in text:
        raise ValueError("expressions.tmdl does not carry both source tokens.")
    files[EXPRESSIONS_PART] = (
        text.replace(SOURCE_WORKSPACE_TOKEN, workspace).replace(SOURCE_LAKEHOUSE_TOKEN, lakehouse).encode("utf-8")
    )
    leftover = [name for name, data in files.items() if b"__SOURCE_" in data]
    if leftover:
        raise ValueError(f"Unresolved source token in {', '.join(leftover)}.")
    return files


def report_files(model_id: str, report_dir: Path = REPORT_DIR) -> dict[str, bytes]:
    """The report's files bound to the deployed model: the API takes byConnection, the repo keeps byPath."""
    model = guid(model_id, "The semantic model ID")
    files = definition_files(report_dir)
    if "definition.pbir" not in files:
        raise ValueError("The report has no definition.pbir.")
    pbir: dict[str, Any] = json.loads(files["definition.pbir"])
    pbir["datasetReference"] = {"byConnection": {"connectionString": f"semanticmodelid={model}"}}
    files["definition.pbir"] = (json.dumps(pbir, indent=2) + "\n").encode("utf-8")
    return files


def as_parts(files: dict[str, bytes]) -> list[dict[str, str]]:
    """Fabric ``definition.parts``: forward-slash paths and base64 payloads."""
    return [_part(path, data) for path, data in sorted(files.items())]


def model_definition(source_workspace_id: str, source_lakehouse_id: str, model_dir: Path = MODEL_DIR) -> dict[str, Any]:
    """The Fabric ``definition`` for the semantic model."""
    return {"format": "TMDL", "parts": as_parts(model_files(source_workspace_id, source_lakehouse_id, model_dir))}


def report_definition(model_id: str, report_dir: Path = REPORT_DIR) -> dict[str, Any]:
    """The Fabric ``definition`` for the report, bound to the deployed model."""
    return {"parts": as_parts(report_files(model_id, report_dir))}


def _unquote(name: str) -> str:
    name = name.strip()
    return name[1:-1].replace("''", "'") if name.startswith("'") and name.endswith("'") else name


def _parse_table(path: Path) -> tuple[str, dict[str, Any]]:
    name = ""
    table: dict[str, Any] = {"columns": {}, "measures": {}, "partition": {}}
    column: str | None = None
    in_source = False
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        depth = len(line) - len(line.lstrip("\t"))
        if not text or text.startswith("///"):
            continue
        if depth == 0 and text.startswith("table "):
            name = _unquote(text.removeprefix("table "))
        elif depth == 1:
            column = None
            if text.startswith("column "):
                column = _unquote(text.removeprefix("column "))
                table["columns"][column] = None
            elif text.startswith("measure "):
                head, _, expression = text.removeprefix("measure ").partition(" = ")
                table["measures"][_unquote(head)] = expression.strip()
        elif depth == 2 and column and text.startswith("sourceColumn:"):
            table["columns"][column] = text.partition(":")[2].strip()
        elif depth == 2 and text == "source":
            in_source = True
        elif depth == 2 and text.startswith("mode:"):
            table["partition"]["mode"] = text.partition(":")[2].strip()
        elif depth == 3 and in_source and ":" in text:
            key, _, value = text.partition(":")
            table["partition"][key.strip()] = _unquote(value)
    return name, table


def parse_tables(model_dir: Path = MODEL_DIR) -> dict[str, dict[str, Any]]:
    """A light TMDL read: per table its entity partition, columns (name -> sourceColumn) and measures.

    It only understands the shapes this repo's model uses; it exists so tests can pin the model to the Gold
    tables without a TOM runtime.
    """
    tables = {}
    for path in sorted((model_dir / "definition" / "tables").glob("*.tmdl")):
        name, table = _parse_table(path)
        tables[name] = table
    return tables

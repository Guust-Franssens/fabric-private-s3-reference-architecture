"""Pins the Direct Lake model to the Gold tables and the definition builders that deploy it."""

import base64
import json
from pathlib import Path
import re

import pytest

from scripts import powerbi_defs

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = ROOT / "tests" / "fixtures" / "lineage" / "spark" / "manifest.json"
WORKSPACE_ID = "11111111-2222-4333-8444-555555555555"
LAKEHOUSE_ID = "66666666-7777-4888-8999-aaaaaaaaaaaa"
GOLD_TABLES = ("gd_fct_replenishment", "gd_agg_inventory_site")


def select_aliases(sql: str) -> list[str]:
    """Output column names of the last top-level select in a compiled dbt model."""
    depth, start = 0, None
    for match in re.finditer(r"[()]|\bselect\b", sql):
        token = match.group(0)
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif depth == 0:
            start = match.end()
    assert start is not None
    body = sql[start : re.search(r"\bfrom\b", sql[start:]).start() + start]
    items, depth, current = [], 0, ""
    for char in body:
        depth += {"(": 1, ")": -1}.get(char, 0)
        if char == "," and depth == 0:
            items.append(current)
            current = ""
        else:
            current += char
    items.append(current)
    names = []
    for item in items:
        alias = re.search(r"\bas\s+(\w+)\s*$", item.strip())
        names.append(alias.group(1) if alias else item.strip())
    return names


@pytest.fixture(name="tables")
def tables_fixture():
    """The model's tables as read from the committed TMDL."""
    return powerbi_defs.parse_tables()


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_model_columns_are_exactly_the_gold_columns(tables, table):
    """Same names in the same order as the compiled Gold SQL, and sourceColumn equal to the name."""
    nodes = json.loads(MANIFEST.read_text(encoding="utf-8"))["nodes"]
    gold = select_aliases(nodes[f"model.inventory.{table}"]["compiled_code"])
    model = tables[table]["columns"]
    assert list(model) == gold
    # OpenMetadata matches model columns to Gold columns by name only, so a rename would cut the column lineage.
    assert all(name == source for name, source in model.items())


def test_model_has_only_the_gold_tables(tables):
    """No calculated, helper or renamed tables: OpenMetadata matches Direct Lake tables by name."""
    assert sorted(tables) == sorted(GOLD_TABLES)


@pytest.mark.parametrize("table", GOLD_TABLES)
def test_partitions_read_the_gold_schema_in_direct_lake_mode(tables, table):
    """Each table is a Direct Lake entity partition on the gold schema through the shared expression."""
    partition = tables[table]["partition"]
    assert partition["mode"] == "directLake"
    assert partition["entityName"] == table
    assert partition["schemaName"] == "gold"
    expressions = (powerbi_defs.MODEL_DIR / "definition" / "expressions.tmdl").read_text(encoding="utf-8")
    assert f"expression '{partition['expressionSource']}' =" in expressions


def test_aggregating_measures_use_table_qualified_columns(tables):
    """OpenMetadata only draws column lineage for Table[column] references of visible measures."""
    for table, definition in tables.items():
        for name, expression in definition["measures"].items():
            for qualified, column in re.findall(r"(?<![\w'])(\w+)\[(\w+)\]", expression):
                assert qualified in tables and column in tables[qualified]["columns"], name
            if "SUM(" in expression:
                assert re.search(rf"SUM\({table}\[\w+\]\)", expression), name
    measures = {name for definition in tables.values() for name in definition["measures"]}
    assert {"Suggested Units", "Proposed Units"} <= measures


def test_committed_model_names_no_workspace_or_lakehouse():
    """Only tokens are committed; real IDs are filled in at deploy time from .cache."""
    for name, data in powerbi_defs.definition_files(powerbi_defs.MODEL_DIR).items():
        assert not re.search(rb"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", data), name


def test_model_files_fill_both_tokens_and_skip_platform_file():
    """Both IDs land in the expression, line endings are LF and .platform is not sent to the API."""
    files = powerbi_defs.model_files(WORKSPACE_ID.upper(), LAKEHOUSE_ID)
    expressions = files[powerbi_defs.EXPRESSIONS_PART].decode()
    assert f'/{WORKSPACE_ID}/{LAKEHOUSE_ID}"' in expressions
    assert ".platform" not in files
    assert all(b"\r\n" not in data for data in files.values())
    assert {"definition.pbism", "definition/model.tmdl", "definition/database.tmdl"} <= set(files)


@pytest.mark.parametrize("bad", ["", "not-a-guid", "11111111-2222-4333-8444-55555555555"])
def test_model_files_reject_non_guid_ids(bad):
    """Anything that is not a GUID is refused before it reaches a definition."""
    with pytest.raises(ValueError):
        powerbi_defs.model_files(bad, LAKEHOUSE_ID)
    with pytest.raises(ValueError):
        powerbi_defs.model_files(WORKSPACE_ID, bad)


def test_model_files_refuse_a_definition_without_tokens(tmp_path):
    """A model that lost its tokens would deploy against the wrong lakehouse, so it is refused."""
    (tmp_path / "definition").mkdir()
    (tmp_path / "definition" / "expressions.tmdl").write_text("expression x = 1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="both source tokens"):
        powerbi_defs.model_files(WORKSPACE_ID, LAKEHOUSE_ID, tmp_path)


def test_definition_parts_are_tmdl_base64_with_forward_slashes():
    """The Fabric payload is a TMDL definition of base64 parts addressed with forward slashes."""
    definition = powerbi_defs.model_definition(WORKSPACE_ID, LAKEHOUSE_ID)
    by_path = {part["path"]: part for part in definition["parts"]}
    assert definition["format"] == "TMDL"
    assert all("\\" not in path for path in by_path)
    assert {part["payloadType"] for part in definition["parts"]} == {"InlineBase64"}
    assert b"expression" in base64.b64decode(by_path["definition/expressions.tmdl"]["payload"])


def test_report_files_swap_by_path_for_by_connection(tmp_path):
    """The repo keeps byPath for Desktop; the API payload binds the report to the deployed model."""
    (tmp_path / "definition").mkdir()
    (tmp_path / "definition" / "report.json").write_bytes(b"{}\r\n")
    (tmp_path / "definition.pbir").write_text(
        json.dumps({"version": "4.0", "datasetReference": {"byPath": {"path": "../m.SemanticModel"}}}),
        encoding="utf-8",
    )
    (tmp_path / ".pbi").mkdir()
    (tmp_path / ".pbi" / "localSettings.json").write_text("{}", encoding="utf-8")
    files = powerbi_defs.report_files(WORKSPACE_ID, tmp_path)
    assert json.loads(files["definition.pbir"])["datasetReference"] == {
        "byConnection": {"connectionString": f"semanticmodelid={WORKSPACE_ID}"}
    }
    assert sorted(files) == ["definition.pbir", "definition/report.json"]
    assert files["definition/report.json"] == b"{}\n"


def report_visuals() -> list[dict]:
    """Every visual.json of the committed report."""
    return [
        json.loads(path.read_text(encoding="utf-8"))
        for path in sorted(powerbi_defs.REPORT_DIR.glob("definition/pages/*/visuals/*/visual.json"))
    ]


def field_references(node) -> list[tuple[str, str, str]]:
    """(kind, entity, property) of every Column or Measure a visual's queries read."""
    found = []
    if isinstance(node, dict):
        for kind in ("Column", "Measure"):
            if kind in node and "Property" in node[kind]:
                found.append((kind, node[kind]["Expression"]["SourceRef"]["Entity"], node[kind]["Property"]))
        for value in node.values():
            found.extend(field_references(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(field_references(value))
    return found


def test_report_is_bound_to_the_repo_model_by_path():
    """Desktop opens the report against the committed model, not a name that happens to match."""
    pbir = json.loads((powerbi_defs.REPORT_DIR / "definition.pbir").read_text(encoding="utf-8"))
    target = (powerbi_defs.REPORT_DIR / pbir["datasetReference"]["byPath"]["path"]).resolve()
    assert target == powerbi_defs.MODEL_DIR.resolve()


def test_every_report_field_exists_in_the_model(tables):
    """A visual can only read model columns and measures, so a model rename cannot silently blank a visual."""
    references = {ref for visual in report_visuals() for ref in field_references(visual.get("visual", {}))}
    assert references
    for kind, entity, prop in references:
        group = "columns" if kind == "Column" else "measures"
        assert prop in tables[entity][group], f"{entity}[{prop}] is not a model {kind.lower()}"


def test_report_renames_live_in_the_report_not_in_the_model(tables):
    """Friendly names are per-visual display names; a model column keeps its Gold name so column lineage holds."""
    display_names = {
        projection["displayName"]
        for visual in report_visuals()
        for state in visual.get("visual", {}).get("query", {}).get("queryState", {}).values()
        for projection in state["projections"]
        if "displayName" in projection
    }
    model_names = {name for table in tables.values() for name in (*table["columns"], *table["measures"])}
    assert display_names
    assert not display_names & model_names


def test_report_visuals_fit_the_page_without_overlap():
    """One 1920 x 1080 page, every visual inside it and none on top of another."""
    pages = list(powerbi_defs.REPORT_DIR.glob("definition/pages/*/page.json"))
    assert len(pages) == 1
    page = json.loads(pages[0].read_text(encoding="utf-8"))
    boxes = [visual["position"] for visual in report_visuals()]
    assert len(boxes) == 7
    for box in boxes:
        assert 0 <= box["x"] and box["x"] + box["width"] <= page["width"]
        assert 0 <= box["y"] and box["y"] + box["height"] <= page["height"]
    for index, first in enumerate(boxes):
        for second in boxes[index + 1 :]:
            apart = (
                first["x"] + first["width"] <= second["x"]
                or second["x"] + second["width"] <= first["x"]
                or first["y"] + first["height"] <= second["y"]
                or second["y"] + second["height"] <= first["y"]
            )
            assert apart


def test_registered_theme_file_matches_its_registration():
    """Power BI resolves a custom theme by the file name in report.json; the name inside must match too."""
    report = json.loads((powerbi_defs.REPORT_DIR / "definition" / "report.json").read_text(encoding="utf-8"))
    custom = report["themeCollection"]["customTheme"]
    package = next(item for item in report["resourcePackages"] if item["name"] == "RegisteredResources")
    (item,) = package["items"]
    assert custom["name"] == item["name"] == item["path"]
    theme = json.loads((powerbi_defs.REPORT_DIR / "StaticResources" / "RegisteredResources" / item["path"]).read_text())
    assert theme["name"] == custom["name"]


def test_committed_report_payload_carries_every_part_and_no_local_state():
    """The real report goes to Fabric with its pages, visuals and theme, bound to the model by connection."""
    files = powerbi_defs.report_files(WORKSPACE_ID)
    assert "definition.pbir" in files
    assert "definition/report.json" in files
    assert sum(name.endswith("/visual.json") for name in files) == 7
    assert any(name.startswith("StaticResources/RegisteredResources/") for name in files)
    assert ".platform" not in files
    assert not any(".pbi/" in name for name in files)
    assert b"byPath" not in files["definition.pbir"]


def test_the_model_keeps_qna_enabled_so_copilot_reads_the_ai_instructions():
    """With qnaEnabled false the Q&A and Copilot surface silently ignores the linguistic metadata."""
    path = ROOT / "fabric" / "semantic-models" / "inventory_sm_replenishment.SemanticModel" / "definition.pbism"
    assert json.loads(path.read_text(encoding="utf-8"))["settings"]["qnaEnabled"] is True

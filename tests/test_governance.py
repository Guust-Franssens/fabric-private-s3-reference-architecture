"""Offline tests for the governance package: type mapping, dbt workflow config, glossary integrity and the checks.

The OpenMetadata server is replaced by a small fake; nothing here touches the lab.
"""

from __future__ import annotations

from pathlib import Path
import re
from types import SimpleNamespace
from typing import Any

import pytest

from governance import check, explain, glossary, register
from governance.dbt import ENGINES, workflow_config
from governance.om_client import OpenMetadata

ROOT = Path(__file__).resolve().parents[1]
DBT_MODELS = ROOT / "dbt" / "models"


def test_om_type_maps_scalars_decimals_and_nested_types() -> None:
    """Iceberg types map to OpenMetadata types; unknown scalars degrade instead of failing."""
    assert register.om_type("long") == {"dataType": "BIGINT", "dataTypeDisplay": "long"}
    assert register.om_type("decimal(10, 2)") == {
        "dataType": "DECIMAL",
        "dataTypeDisplay": "decimal(10, 2)",
        "precision": 10,
        "scale": 2,
    }
    assert register.om_type("fixed[16]")["dataType"] == "BINARY"
    assert register.om_type({"type": "list", "element": "int"})["dataType"] == "ARRAY"
    # An unknown scalar must not crash the registration of a whole table.
    assert register.om_type("variant")["dataType"] == "STRING"


def test_columns_follow_iceberg_nullability_and_order() -> None:
    """Columns keep Iceberg order and required-ness, and can be filtered."""
    fields = [{"name": "a", "required": True, "type": "long"}, {"name": "b", "required": False, "type": "string"}]
    built = register.columns(fields)
    assert [(c["name"], c["ordinalPosition"], c["constraint"]) for c in built] == [
        ("a", 1, "NOT_NULL"),
        ("b", 2, "NULL"),
    ]
    assert [c["name"] for c in register.columns(fields, only=lambda f: f["name"] == "b")] == ["b"]


def test_raw_file_names_follow_the_notebook_naming() -> None:
    """The two raw files are named like the notebooks name them."""
    assert register.raw_file_names("2026-09-01") == [
        "inventory_stock_20260901_000000_001.csv",
        "inventory_stock_20260901_000000_002.csv",
    ]


def test_workflow_config_uses_local_artifacts_and_requires_a_catalog_only_when_present(tmp_path: Path) -> None:
    """The dbt workflow reads local files; catalog.json is optional."""
    for name in ("manifest.json", "run_results.json"):
        (tmp_path / name).write_text("{}", encoding="utf-8")
    config = workflow_config(tmp_path, "token", "http://om:8585/")
    source = config["source"]["sourceConfig"]["config"]["dbtConfigSource"]
    assert source["dbtConfigType"] == "local"
    assert source["dbtRunResultsFilePath"].endswith("run_results.json")
    assert "dbtCatalogFilePath" not in source
    assert config["workflowConfig"]["openMetadataServerConfig"]["hostPort"] == "http://om:8585/api"
    (tmp_path / "catalog.json").write_text("{}", encoding="utf-8")
    config = workflow_config(tmp_path, "token", "http://om:8585")
    assert "dbtCatalogFilePath" in config["source"]["sourceConfig"]["config"]["dbtConfigSource"]
    assert ENGINES == ("spark", "polars")


def test_glossary_formulas_are_the_ones_dbt_runs() -> None:
    """A glossary formula that drifts from the dbt SQL fails here."""
    fact = (DBT_MODELS / "gold" / "gd_fct_replenishment.sql").read_text(encoding="utf-8")
    site = (DBT_MODELS / "gold" / "gd_agg_inventory_site.sql").read_text(encoding="utf-8")
    assert glossary.REORDER_POINT_SQL in fact
    assert glossary.SUGGESTED_UNITS_SQL in fact
    assert glossary.SUGGESTED_UNITS_SQL in site
    descriptions = {term["name"]: term["description"] for term in glossary.TERMS}
    assert glossary.REORDER_POINT_SQL in descriptions["ReorderPoint"]
    assert glossary.SUGGESTED_UNITS_SQL in descriptions["SuggestedUnits"]


def test_every_glossary_link_points_at_a_real_model_and_column() -> None:
    """Every glossary link names a dbt model and column that exist."""
    for term in glossary.TERMS:
        for path in term.get("columns", []):
            schema, table, column = path.split(".")
            sql = (DBT_MODELS / schema / f"{table}.sql").read_text(encoding="utf-8")
            # Silver builds its columns from a field list, so the name appears as text either way.
            assert re.search(rf"\b{column}\b", sql), f"{column} is not in {table}.sql"
        for path in term.get("tables", []):
            schema, table = path.split(".")
            assert (DBT_MODELS / schema / f"{table}.sql").is_file()


def test_related_terms_exist_and_term_names_are_unique() -> None:
    """Related terms exist and no term relates to itself."""
    names = [term["name"] for term in glossary.TERMS]
    assert len(names) == len(set(names))
    for term in glossary.TERMS:
        assert set(term["related"]) <= set(names), term["name"]
        assert term["name"] not in term["related"]


def test_wanted_tags_cover_both_engines_and_every_term() -> None:
    """Every term is linked somewhere, on both engines' tables."""
    tags = glossary.wanted_tags()
    assert len(tags) == 10
    assert "gold.gd_fct_replenishment_polars" in tags
    linked = {fqn for table in tags.values() for fqn in table[""] + sum(table["columns"].values(), [])}
    assert linked == {f"InventoryGlossary.{term['name']}" for term in glossary.TERMS}
    assert tags["gold.gd_fct_replenishment"]["columns"]["suggested_units"] == ["InventoryGlossary.SuggestedUnits"]


TEAM = {"id": "team-1"}
DOMAIN = {"id": "domain-1"}


def _entity(**changes: Any) -> dict[str, Any]:
    base = {
        "description": "wanted",
        "owners": [{"id": "team-1"}],
        "domains": [{"id": "domain-1"}],
        "tags": [],
        "columns": [{"name": "suggested_units", "tags": []}],
    }
    return base | changes


def _wanted() -> dict[str, Any]:
    return {"": [], "columns": {"suggested_units": ["InventoryGlossary.SuggestedUnits"]}}


def test_patch_operations_are_empty_when_the_table_is_already_governed() -> None:
    """A governed table needs no patch, so a re-run changes nothing."""
    column_tag = glossary.tag_ref("InventoryGlossary.SuggestedUnits")
    entity = _entity(columns=[{"name": "suggested_units", "tags": [column_tag]}])
    assert not glossary.patch_operations(entity, "wanted", TEAM, DOMAIN, _wanted())


def test_patch_operations_add_what_is_missing_and_keep_existing_tags() -> None:
    """Missing fields are added and tags from dbt are kept."""
    dbt_tag = {"tagFQN": "dbtTags.pii", "source": "Classification", "labelType": "Automated", "state": "Confirmed"}
    entity = _entity(
        description="",
        owners=[],
        domains=[],
        columns=[{"name": "suggested_units", "tags": [dbt_tag]}],
    )
    operations = {
        op["path"]: op["value"] for op in glossary.patch_operations(entity, "wanted", TEAM, DOMAIN, _wanted())
    }
    assert operations["/description"] == "wanted"
    assert operations["/owners"] == [{"id": "team-1", "type": "team"}]
    assert operations["/domains"] == [{"id": "domain-1", "type": "domain"}]
    kept = [tag["tagFQN"] for tag in operations["/columns/0/tags"]]
    assert kept == ["dbtTags.pii", "InventoryGlossary.SuggestedUnits"]


def _fake_om(cases: list[dict[str, Any]]) -> SimpleNamespace:
    """A stand-in client that serves canned test cases so the checks can be driven offline."""

    def list_all(path: str, **_params: Any) -> Any:
        assert path == "/api/v1/dataQuality/testCases"
        return cases

    return SimpleNamespace(list_all=list_all)


def _cases(spark: int, polars: int, status: str | None = "Success") -> list[dict[str, Any]]:
    def case(engine_table: str, number: int) -> dict[str, Any]:
        fqn = f"inventory_lakehouse.inventory.gold.{engine_table}.col.t{number}"
        return {"fullyQualifiedName": fqn, "testCaseStatus": status}

    return [case("gd_fct_replenishment", n) for n in range(spark)] + [
        case("gd_fct_replenishment_polars", n) for n in range(polars)
    ]


def test_check_tests_passes_with_eight_results_per_engine() -> None:
    """Eight test cases with results per engine is a pass."""
    summary, problems = check.check_tests(_fake_om(_cases(8, 8)))  # type: ignore[arg-type]
    assert not problems
    assert summary["per_engine"] == {"spark": 8, "polars": 8}


@pytest.mark.parametrize(
    ("spark", "polars", "status", "needle"), [(7, 8, "Success", "spark has 7"), (8, 8, None, "no result")]
)
def test_check_tests_reports_missing_cases_and_missing_results(spark, polars, status, needle) -> None:
    """A missing test case or a missing result is reported."""
    _summary, problems = check.check_tests(_fake_om(_cases(spark, polars, status)))  # type: ignore[arg-type]
    assert any(needle in problem for problem in problems)


def _lineage() -> dict[str, Any]:
    """A response shaped like OpenMetadata's: Gold <- Silver <- Bronze <- two raw files."""
    ids = {"g": "gold", "s": "silver", "b": "bronze", "f1": "file1", "f2": "file2"}
    return {
        "entity": {"id": "g", "fullyQualifiedName": "svc.db.gold.fct"},
        "nodes": [{"id": key, "fullyQualifiedName": name} for key, name in ids.items() if key != "g"],
        "upstreamEdges": [
            {"fromEntity": "s", "toEntity": "g"},
            {"fromEntity": "b", "toEntity": "s"},
            {"fromEntity": "f2", "toEntity": "b"},
            {"fromEntity": "f1", "toEntity": "b"},
        ],
    }


def test_chain_from_lineage_orders_levels_from_the_table_upstream() -> None:
    """The answer reads downstream first: the fact, Silver, Bronze, then the raw files (sorted, no duplicates)."""
    levels = explain.chain_from_lineage(_lineage())
    assert levels == [["svc.db.gold.fct"], ["silver"], ["bronze"], ["file1", "file2"]]


def test_chain_from_lineage_survives_a_cycle_and_a_table_without_parents() -> None:
    """A cyclic edge cannot loop forever, and a table with no upstream is a one-level chain."""
    cyclic = _lineage()
    cyclic["upstreamEdges"].append({"fromEntity": "g", "toEntity": "f1"})
    assert len(explain.chain_from_lineage(cyclic)) == 4
    assert explain.chain_from_lineage({"entity": {"id": "x", "fullyQualifiedName": "t"}}) == [["t"]]


def test_lineage_lines_indent_one_step_per_level() -> None:
    """Each level is one step deeper, one asset per line, with the service prefix removed."""
    lines = explain.lineage_lines([["svc.db.gold.fct"], ["svc.db.silver.sl"], ["a", "b"]], "svc.db.")
    assert lines == ["gold.fct", "  <- silver.sl", "    <- a", "    <- b"]


def test_test_lines_include_column_tests_and_do_not_mix_up_the_polars_twin() -> None:
    """Column-level tests are listed under their column; br_x must not pick up br_x_polars tests."""
    prefix = "inventory_lakehouse.inventory."
    cases = [
        {
            "fullyQualifiedName": f"{prefix}bronze.br_x.col.not_null_br_x_col",
            "name": "not_null_br_x_col.abc",
            "entityLink": "<#E::table::t::columns::col>",
            "testCaseStatus": "Failed",
        },
        {
            "fullyQualifiedName": f"{prefix}bronze.br_x.complete",
            "name": "complete",
            "entityLink": "<#E::table::t>",
            "testCaseStatus": "Success",
        },
        {
            "fullyQualifiedName": f"{prefix}bronze.br_x_polars.complete",
            "name": "complete",
            "entityLink": "<#E::table::t>",
            "testCaseStatus": "Success",
        },
    ]
    lines = explain.test_lines(cases, [f"{prefix}bronze.br_x"])
    assert lines == [
        "- bronze.br_x.col: not_null_br_x_col -> Failed",
        "- bronze.br_x: complete -> Success",
    ]
    assert explain.column_of("<#E::table::t>") is None


def test_list_all_follows_the_paging_cursor() -> None:
    """A second page is fetched with the cursor of the first, and the cursor of the last page ends the loop."""
    om = OpenMetadata.__new__(OpenMetadata)
    pages = {None: {"data": [1, 2], "paging": {"after": "next"}}, "next": {"data": [3], "paging": {}}}
    seen = []

    def request(_method, _path, params=None, **_kwargs):
        seen.append(params.get("after"))
        return pages[params.get("after")]

    om.request = request  # type: ignore[method-assign]
    assert om.list_all("/x") == [1, 2, 3]
    assert seen == [None, "next"]

"""
purpose: verify what OpenMetadata holds for the inventory data (tables, raw-to-Gold lineage, dbt tests with results,
         owner, domain and glossary links) so a broken ingestion is noticed instead of demoed
usage:   python -m governance check   (inside the ingestion container; exit code 1 when any problem is found)
"""

from __future__ import annotations

from typing import Any

from governance.glossary import ENGINE_SUFFIX, GLOSSARY, TERMS, table_names, wanted_tags
from governance.om_client import OpenMetadata
from governance.register import DB_SERVICE, OM_DATABASE

EXPECTED_TESTS_PER_ENGINE = 8
CHAIN = ("gold.gd_fct_replenishment", "silver.sl_inventory", "bronze.br_inventory_stock")


def upstream_names(om: OpenMetadata, fqn: str) -> set[str]:
    """Fully qualified names of every table or container directly upstream of a table."""
    lineage = om.get(f"/api/v1/lineage/table/name/{fqn}", upstreamDepth=1, downstreamDepth=0)
    names = {node["id"]: node["fullyQualifiedName"] for node in lineage.get("nodes", [])}
    return {
        names[edge["fromEntity"]]
        for edge in lineage.get("upstreamEdges", [])
        if edge["toEntity"] == lineage["entity"]["id"]
    }


def check_lineage(om: OpenMetadata) -> list[str]:
    """The Gold, Silver and Bronze chain of each engine, and both raw files feeding each Bronze table."""
    problems = []
    prefix = f"{DB_SERVICE}.{OM_DATABASE}."
    for suffix in ("", ENGINE_SUFFIX):
        for downstream, upstream in zip(CHAIN, CHAIN[1:]):
            wanted = prefix + upstream + suffix
            if wanted not in upstream_names(om, prefix + downstream + suffix):
                problems.append(f"lineage: {wanted} does not feed {downstream}{suffix}")
        files = {name for name in upstream_names(om, prefix + CHAIN[-1] + suffix) if ".staging." in name}
        if len(files) != 2:
            problems.append(f"lineage: Bronze{suffix or ' (spark)'} has {len(files)} raw files upstream, expected 2")
    return problems


def check_tests(om: OpenMetadata) -> tuple[dict[str, Any], list[str]]:
    """Eight dbt test cases per engine, each with a latest result."""
    cases = om.get("/api/v1/dataQuality/testCases", limit=200, fields="testCaseResult")["data"]
    cases = [case for case in cases if case["fullyQualifiedName"].startswith(f"{DB_SERVICE}.{OM_DATABASE}.")]
    per_engine = {"spark": 0, "polars": 0}
    statuses: dict[str, int] = {}
    problems = []
    for case in cases:
        engine = "polars" if ENGINE_SUFFIX in case["fullyQualifiedName"].split(".")[3] else "spark"
        per_engine[engine] += 1
        status = case.get("testCaseStatus") or (case.get("testCaseResult") or {}).get("testCaseStatus") or "NoResult"
        statuses[status] = statuses.get(status, 0) + 1
    for engine, count in per_engine.items():
        if count != EXPECTED_TESTS_PER_ENGINE:
            problems.append(f"tests: {engine} has {count} dbt test cases, expected {EXPECTED_TESTS_PER_ENGINE}")
    if statuses.get("NoResult"):
        problems.append(f"tests: {statuses['NoResult']} test cases have no result")
    return {"per_engine": per_engine, "statuses": statuses}, problems


def check_governance(om: OpenMetadata) -> list[str]:
    """Owner, domain, description and the wanted glossary links on every table."""
    problems = []
    glossary = om.find("/api/v1/glossaries", GLOSSARY["name"])
    terms = om.get("/api/v1/glossaryTerms", glossary=glossary["id"], limit=100)["data"] if glossary else []
    if len(terms) != len(TERMS):
        problems.append(f"glossary: {len(terms)} terms, expected {len(TERMS)}")
    tags = wanted_tags()
    for name in table_names():
        entity = om.find("/api/v1/tables", f"{DB_SERVICE}.{OM_DATABASE}.{name}", fields="columns,tags,owners,domains")
        if entity is None:
            problems.append(f"tables: {name} is missing")
            continue
        for field in ("owners", "domains", "description"):
            if not entity.get(field):
                problems.append(f"governance: {name} has no {field}")
        have = {tag["tagFQN"] for tag in entity.get("tags") or []}
        for fqn in tags[name][""]:
            if fqn not in have:
                problems.append(f"glossary: {name} is not tagged {fqn}")
        for column in entity.get("columns") or []:
            have = {tag["tagFQN"] for tag in column.get("tags") or []}
            for fqn in tags[name]["columns"].get(column["name"], []):
                if fqn not in have:
                    problems.append(f"glossary: {name}.{column['name']} is not tagged {fqn}")
    return problems


def run() -> dict[str, Any]:
    """Run every check; the summary lists the problems (empty means the catalog matches what the demo expects)."""
    om = OpenMetadata()
    tests, test_problems = check_tests(om)
    problems = check_lineage(om) + test_problems + check_governance(om)
    return {"tables": len(table_names()), "tests": tests, "problems": problems}

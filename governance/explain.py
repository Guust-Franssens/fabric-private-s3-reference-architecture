"""
purpose: answer "why are we proposing N replenishment units?" from what OpenMetadata holds: the glossary definitions and
         their owner, the dbt model SQL, the lineage from the raw files to Gold and the latest dbt test results
usage:   python -m governance explain [--engine spark|polars] [--units 373]   (inside the ingestion container)

OpenMetadata stores definitions, lineage and test results, not data values; the answer says so instead of implying
that the catalog verified the number.
"""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from governance.glossary import ENGINE_SUFFIX, GLOSSARY
from governance.om_client import OpenMetadata
from governance.register import DB_SERVICE, OM_DATABASE

FACT = "gold.gd_fct_replenishment"
TERMS = ("ProposedUnits", "SuggestedUnits", "AtRiskPair", "ReorderPoint")
LIMITS = (
    "OpenMetadata stores definitions, lineage and test results, not the data itself, so it cannot show the number.",
    "For the supplied fixture the dbt test fixture_totals reconciles the proposal count and the total units; for "
    "any other snapshot that test is disabled.",
    "Passing tests show the pipeline's checks passed. They do not show the rule is the right business decision: it "
    "is a simple reorder-point rule on demo data, not a forecast.",
    "The catalog documents and links the data; it does not enforce who can read it. Access stays with the storage.",
)


def chain_from_lineage(lineage: dict[str, Any]) -> list[list[str]]:
    """Upstream levels of a lineage response: [[the table], [its parents], [their parents], ...], names sorted."""
    names = {node["id"]: node["fullyQualifiedName"] for node in lineage.get("nodes", [])}
    root = lineage["entity"]
    names[root["id"]] = root["fullyQualifiedName"]
    parents: dict[str, list[str]] = defaultdict(list)
    for edge in lineage.get("upstreamEdges", []):
        parents[edge["toEntity"]].append(edge["fromEntity"])
    levels, level, seen = [], [root["id"]], {root["id"]}
    while level:
        levels.append(sorted(names.get(item, item) for item in level))
        following = []
        for item in level:
            for parent in parents.get(item, []):
                if parent not in seen:
                    seen.add(parent)
                    following.append(parent)
        level = following
    return levels


def short_test_name(full_name: str) -> str:
    """The dbt test name without the column hash suffix, e.g. not_null_x_y.0e60 -> not_null_x_y."""
    return full_name.split(".")[0]


def _owner_names(entity: dict[str, Any]) -> str:
    return ", ".join(owner.get("displayName") or owner["name"] for owner in entity.get("owners") or []) or "no owner"


def definitions(om: OpenMetadata) -> list[str]:
    """One line per glossary term the answer relies on."""
    lines = []
    for name in TERMS:
        term = om.find("/api/v1/glossaryTerms", f"{GLOSSARY['name']}.{name}", fields="owners")
        if term:
            lines.append(f"- {term['displayName']} (owner: {_owner_names(term)}): {term['description']}")
    return lines


def column_of(entity_link: str) -> str | None:
    """The column an entity link points at, e.g. <#E::table::x::columns::site_id> -> site_id."""
    return entity_link.rstrip(">").split("::columns::")[1] if "::columns::" in entity_link else None


def test_lines(cases: list[dict[str, Any]], table_fqns: list[str]) -> list[str]:
    """The latest result of every dbt test on the given tables, including their column-level tests."""
    lines = []
    for fqn in table_fqns:
        # The trailing dot keeps br_inventory_stock apart from br_inventory_stock_polars.
        own = [case for case in cases if case["fullyQualifiedName"].startswith(f"{fqn}.")]
        for case in sorted(own, key=lambda item: item["fullyQualifiedName"]):
            column = column_of(case.get("entityLink", ""))
            where = fqn.removeprefix(f"{DB_SERVICE}.{OM_DATABASE}.") + (f".{column}" if column else "")
            lines.append(f"- {where}: {short_test_name(case['name'])} -> {case.get('testCaseStatus') or 'NoResult'}")
    return lines


def lineage_lines(levels: list[list[str]], prefix: str) -> list[str]:
    """The chain as indented lines, one asset per line, each level one step further upstream."""
    lines = []
    for depth, level in enumerate(levels):
        for name in level:
            label = name.removeprefix(prefix)
            lines.append(f"{'  ' * depth}{'<- ' if depth else ''}{label}")
    return lines


def explain(units: int = 373, engine: str = "spark") -> list[str]:
    """The report as lines of text."""
    om = OpenMetadata()
    suffix = ENGINE_SUFFIX if engine == "polars" else ""
    schema, table = FACT.split(".")
    fact_fqn = f"{DB_SERVICE}.{OM_DATABASE}.{schema}.{table}{suffix}"
    entity = om.find("/api/v1/tables", fact_fqn, fields="owners,domains,dataModel")
    if entity is None:
        raise RuntimeError(f"{fact_fqn} is not in the catalog; run register, dbt and glossary first.")
    domain = ", ".join(item["displayName"] for item in entity.get("domains") or []) or "no domain"
    lineage = om.get(f"/api/v1/lineage/table/name/{fact_fqn}", upstreamDepth=3, downstreamDepth=0)
    levels = chain_from_lineage(lineage)
    prefix = f"{DB_SERVICE}.{OM_DATABASE}."
    chain_tables = [name for level in levels for name in level if name.startswith(prefix)]
    sql = (entity.get("dataModel") or {}).get("rawSql", "").strip()
    report = [f"Why are we proposing {units} replenishment units?  (engine: {engine})", "", "1. What the number means"]
    report += definitions(om)
    report += ["", "2. Where it is calculated", f"{fact_fqn} (owner: {_owner_names(entity)}, domain: {domain})"]
    report += [entity.get("description", ""), "", f"dbt model {(entity.get('dataModel') or {}).get('path', '')}:"]
    report += [f"    {line}" for line in sql.splitlines()]
    report += ["", "3. Where the data comes from (downstream first)"]
    report += lineage_lines(levels, prefix)
    report += ["", "4. What was checked (latest dbt run)"]
    report += test_lines(om.list_all("/api/v1/dataQuality/testCases", fields="testCaseResult"), chain_tables) or [
        "- no dbt test results in the catalog"
    ]
    report += ["", "5. What this does not tell you"]
    report += [f"- {line}" for line in LIMITS]
    return report


def run(units: int = 373, engine: str = "spark") -> dict[str, Any]:
    """Build the report; the caller prints it."""
    return {"report": explain(units, engine)}

"""
purpose: give the inventory data an owner, a domain and a business glossary in OpenMetadata, and link each term to the
         columns it defines; definitions mirror the dbt SQL (a test fails if they drift)
usage:   python -m governance glossary   (inside the ingestion container, after register and dbt)

Everything is idempotent: entities are created with PUT and existing tables are patched only when a field differs.
The catalog documents and links; it does not enforce access to the data.
"""

from __future__ import annotations

from typing import Any

from governance.om_client import OpenMetadata
from governance.register import DB_SERVICE, OM_DATABASE, STORAGE_SERVICE

ENGINE_SUFFIX = "_polars"
TEAM = {
    "name": "inventory-planning",
    "displayName": "Inventory Planning",
    "teamType": "Group",
    "description": "Owns the inventory data product and answers questions about its replenishment proposals.",
}
DOMAIN = {
    "name": "Inventory",
    "displayName": "Inventory",
    "domainType": "Consumer-aligned",
    "description": "Stock levels, replenishment rules and the data that feeds them.",
}
GLOSSARY = {
    "name": "InventoryGlossary",
    "displayName": "Inventory glossary",
    "description": "Business terms for the inventory replenishment demo, defined next to the dbt code behind them.",
    "mutuallyExclusive": False,
}

# Formulas below are quoted from dbt/models/gold/gd_fct_replenishment.sql and gd_agg_inventory_site.sql.
REORDER_POINT_SQL = "daily_demand_units * lead_time_days + safety_stock_units"
SUGGESTED_UNITS_SQL = "greatest(target_stock_units - on_hand_units, 0)"

# "columns" lists schema.table.column for the Spark table; the dbt-polars copy (suffix _polars) gets the same links.
TERMS: list[dict[str, Any]] = [
    {
        "name": "OnHandUnits",
        "displayName": "On-hand units",
        "description": "Units physically in stock for one site and product on the snapshot date, as reported in the "
        "source file. Silver stores it as a whole number; a value that is not a whole number rejects the row.",
        "columns": [
            "silver.sl_inventory.on_hand_units",
            "gold.gd_fct_replenishment.on_hand_units",
            "gold.gd_agg_inventory_site.on_hand_units",
        ],
        "related": ["ReorderPoint"],
    },
    {
        "name": "DailyDemandUnits",
        "displayName": "Daily demand units",
        "description": "Units expected to be consumed per day at a site for a product. One input of the reorder point.",
        "columns": ["silver.sl_inventory.daily_demand_units"],
        "related": ["ReorderPoint", "LeadTimeDays"],
    },
    {
        "name": "LeadTimeDays",
        "displayName": "Lead time (days)",
        "description": "Days between placing a replenishment order and receiving the stock. One input of the "
        "reorder point.",
        "columns": ["silver.sl_inventory.lead_time_days"],
        "related": ["ReorderPoint", "DailyDemandUnits"],
    },
    {
        "name": "SafetyStockUnits",
        "displayName": "Safety stock units",
        "description": "Extra units kept as a buffer against demand or lead-time surprises. Added to the demand "
        "during lead time to form the reorder point.",
        "columns": ["silver.sl_inventory.safety_stock_units"],
        "related": ["ReorderPoint"],
    },
    {
        "name": "ReorderPoint",
        "displayName": "Reorder point",
        "description": f"The stock level below which a site and product needs replenishment: `{REORDER_POINT_SQL}`. "
        "Computed in Gold (reorder_point_units); a pair is at risk when its on-hand units are below it.",
        "columns": ["gold.gd_fct_replenishment.reorder_point_units"],
        "related": ["AtRiskPair", "SafetyStockUnits", "TargetStock"],
    },
    {
        "name": "TargetStock",
        "displayName": "Target stock",
        "description": "The stock level a replenishment order aims to bring a site and product back up to. Supplied "
        "with the source data; it is not calculated.",
        "columns": ["silver.sl_inventory.target_stock_units", "gold.gd_fct_replenishment.target_stock_units"],
        "related": ["SuggestedUnits"],
    },
    {
        "name": "AtRiskPair",
        "displayName": "At-risk pair",
        "description": "A site and product pair whose on-hand units are below its reorder point. Every at-risk pair "
        "becomes exactly one proposal row in the replenishment fact table.",
        "columns": ["gold.gd_agg_inventory_site.at_risk_pairs"],
        "tables": ["gold.gd_fct_replenishment"],
        "related": ["ReorderPoint", "SuggestedUnits"],
    },
    {
        "name": "SuggestedUnits",
        "displayName": "Suggested replenishment units",
        "description": f"Units to order for one at-risk pair: `{SUGGESTED_UNITS_SQL}`, so never negative. It is a "
        "rule-based proposal from the demo data, not an order and not a forecast.",
        "columns": ["gold.gd_fct_replenishment.suggested_units"],
        "related": ["TargetStock", "AtRiskPair", "ProposedUnits"],
    },
    {
        "name": "ProposedUnits",
        "displayName": "Proposed units",
        "description": "The sum of the suggested units of a site's at-risk pairs. Across all sites it is the total "
        "number of replenishment units the demo proposes (373 for the supplied fixture).",
        "columns": ["gold.gd_agg_inventory_site.proposed_units"],
        "related": ["SuggestedUnits"],
    },
    {
        "name": "RejectedRecord",
        "displayName": "Rejected record",
        "description": "An input row that failed validation (invalid_key, invalid_snapshot, missing_label or "
        "invalid_quantity). It is kept with its reason for audit and never reaches Silver or Gold.",
        "columns": ["silver.audit_inventory_rejected.rejection_reason"],
        "tables": ["silver.audit_inventory_rejected"],
        "related": [],
    },
]

# Table description by schema.table; each engine's copy gets a sentence on how it was written.
TABLE_DESCRIPTIONS = {
    "bronze.br_inventory_stock": "Bronze: every row of the two daily stock files as received (all text), plus load "
    "metadata. Duplicates and invalid rows are kept here.",
    "silver.sl_inventory": "Silver: typed, validated and de-duplicated stock rows. Invalid rows go to "
    "audit_inventory_rejected instead.",
    "silver.audit_inventory_rejected": "Silver audit: the rows that failed validation, each with its rejection reason.",
    "gold.gd_agg_inventory_site": "Gold: one row per site with its inventory pairs, at-risk pairs and proposed units.",
    "gold.gd_fct_replenishment": "Gold: one row per at-risk site and product pair with the suggested replenishment "
    "units. This is the table behind the proposed-units total.",
}
ENGINE_NOTE = {
    "": "Written by dbt on Spark (Fabric notebook).",
    ENGINE_SUFFIX: "Written by dbt-polars (Fabric Python notebook).",
}


def entity_ref(entity: dict[str, Any], kind: str) -> dict[str, str]:
    """An OpenMetadata entity reference."""
    return {"id": entity["id"], "type": kind}


def tag_ref(term_fqn: str) -> dict[str, str]:
    """A glossary-term tag as stored on a table or column."""
    return {"tagFQN": term_fqn, "source": "Glossary", "labelType": "Manual", "state": "Confirmed"}


def table_names() -> list[str]:
    """Every registered table as schema.table, for both engines."""
    return [f"{base}{suffix}" for base in TABLE_DESCRIPTIONS for suffix in ("", ENGINE_SUFFIX)]


def wanted_tags() -> dict[str, dict[str, Any]]:
    """Per schema.table (both engines): the term FQNs for the table and for each column."""
    wanted: dict[str, dict[str, Any]] = {name: {"": [], "columns": {}} for name in table_names()}
    for term in TERMS:
        fqn = f"{GLOSSARY['name']}.{term['name']}"
        for suffix in ("", ENGINE_SUFFIX):
            for table in term.get("tables", []):
                wanted[f"{table}{suffix}"][""].append(fqn)
            for path in term.get("columns", []):
                table, column = path.rsplit(".", 1)
                wanted[f"{table}{suffix}"]["columns"].setdefault(column, []).append(fqn)
    return wanted


def ensure_organisation(om: OpenMetadata) -> tuple[dict[str, Any], dict[str, Any]]:
    """Create the team, the domain, the glossary and its terms; returns (team, domain)."""
    team = om.put("/api/v1/teams", TEAM)
    owner = [entity_ref(team, "team")]
    domain = om.put("/api/v1/domains", {**DOMAIN, "owners": owner})
    om.put("/api/v1/glossaries", {**GLOSSARY, "owners": owner})
    for related_pass in (False, True):
        for term in TERMS:
            body = {
                "glossary": GLOSSARY["name"],
                "name": term["name"],
                "displayName": term["displayName"],
                "description": term["description"],
                "owners": owner,
            }
            if related_pass:
                body["relatedTerms"] = [f"{GLOSSARY['name']}.{name}" for name in term["related"]]
            om.put("/api/v1/glossaryTerms", body)
    return team, domain


def patch_operations(
    entity: dict[str, Any], description: str, team: dict[str, Any], domain: dict[str, Any], tags: dict[str, Any]
) -> list[dict[str, Any]]:
    """JSON Patch operations that bring one table to its wanted description, owner, domain and glossary links."""
    operations: list[dict[str, Any]] = []
    if entity.get("description") != description:
        operations.append({"op": "add", "path": "/description", "value": description})
    owners = [owner["id"] for owner in entity.get("owners") or []]
    if owners != [team["id"]]:
        operations.append({"op": "add", "path": "/owners", "value": [entity_ref(team, "team")]})
    domains = [item["id"] for item in entity.get("domains") or []]
    if domains != [domain["id"]]:
        operations.append({"op": "add", "path": "/domains", "value": [entity_ref(domain, "domain")]})
    operations += _tag_operations("/tags", entity.get("tags") or [], tags[""])
    for index, column in enumerate(entity.get("columns") or []):
        operations += _tag_operations(
            f"/columns/{index}/tags", column.get("tags") or [], tags["columns"].get(column["name"], [])
        )
    return operations


def _tag_operations(path: str, existing: list[dict[str, Any]], term_fqns: list[str]) -> list[dict[str, Any]]:
    present = {tag["tagFQN"] for tag in existing}
    missing = [fqn for fqn in term_fqns if fqn not in present]
    if not missing:
        return []
    return [{"op": "add", "path": path, "value": existing + [tag_ref(fqn) for fqn in missing]}]


def link_tables(om: OpenMetadata, team: dict[str, Any], domain: dict[str, Any]) -> int:
    """Patch every table of both engines; returns how many needed a change."""
    changed = 0
    tags = wanted_tags()
    for name in table_names():
        schema, table = name.split(".")
        base = f"{schema}.{table.removesuffix(ENGINE_SUFFIX)}"
        suffix = ENGINE_SUFFIX if table.endswith(ENGINE_SUFFIX) else ""
        fqn = f"{DB_SERVICE}.{OM_DATABASE}.{name}"
        entity = om.find("/api/v1/tables", fqn, fields="columns,tags,owners,domains")
        if entity is None:
            raise RuntimeError(f"Table {fqn} is not registered; run the register task first.")
        description = f"{TABLE_DESCRIPTIONS[base]} {ENGINE_NOTE[suffix]}"
        operations = patch_operations(entity, description, team, domain, tags[name])
        if operations:
            om.patch(f"/api/v1/tables/{entity['id']}", operations)
            changed += 1
    return changed


def link_raw_files(om: OpenMetadata, team: dict[str, Any], domain: dict[str, Any]) -> int:
    """Give the raw staging folder and its two files (both engines read them) the same owner and domain."""
    changed = 0
    page = om.get("/api/v1/containers", service=STORAGE_SERVICE, fields="owners,domains", limit=50)
    for container in page["data"]:
        operations = []
        if [owner["id"] for owner in container.get("owners") or []] != [team["id"]]:
            operations.append({"op": "add", "path": "/owners", "value": [entity_ref(team, "team")]})
        if [item["id"] for item in container.get("domains") or []] != [domain["id"]]:
            operations.append({"op": "add", "path": "/domains", "value": [entity_ref(domain, "domain")]})
        if operations:
            om.patch(f"/api/v1/containers/{container['id']}", operations)
            changed += 1
    return changed


def run() -> dict[str, int]:
    """Create the organisation, glossary and links; returns what changed."""
    om = OpenMetadata()
    team, domain = ensure_organisation(om)
    return {
        "terms": len(TERMS),
        "tables_changed": link_tables(om, team, domain),
        "raw_files_changed": link_raw_files(om, team, domain),
    }

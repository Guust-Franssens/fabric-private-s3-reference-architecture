"""The inventory dbt project's models and their medallion schemas, shared by the dbt and lineage tests.

Kept free of imports so the isolated dbt-toolchain CI environment can load it.
"""

MODEL_SCHEMAS = {
    "br_inventory_stock": "bronze",
    "audit_inventory_rejected": "silver",
    "sl_inventory": "silver",
    "gd_agg_inventory_site": "gold",
    "gd_fct_replenishment": "gold",
}

"""
purpose: Share the fixed Polaris targets between the operator reset and the VM cutover.
usage:   from scripts.polaris_targets import TABLES, validate_vault_url
"""

import re

TABLES = (
    ("bronze", "br_inventory_stock"),
    ("silver", "audit_inventory_rejected"),
    ("silver", "sl_inventory"),
    ("gold", "gd_agg_inventory_site"),
    ("gold", "gd_fct_replenishment"),
)


def validate_vault_url(url: str) -> str:
    """Require the Azure Key Vault HTTPS origin used by the VM managed identity."""
    if not re.fullmatch(r"https://[a-z0-9-]{3,24}\.vault\.azure\.net/?", url):
        raise ValueError("Use an HTTPS Azure Key Vault URL.")
    return url.rstrip("/")

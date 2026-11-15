"""
purpose: Turn a supplied, non-secret inventory snapshot into two local stock-export CSVs.
usage:   python scripts/build_inventory_raw_dumps.py --source-json source.json --output-dir fresh_directory
"""

import argparse
import csv
from datetime import date
import hashlib
import json
from pathlib import Path

INVENTORY_FIELDS = (
    "snapshot_date_id",
    "snapshot_date",
    "site_id",
    "product_id",
    "on_hand_units",
    "daily_demand_units",
    "lead_time_days",
    "safety_stock_units",
    "target_stock_units",
)
SITE_FIELDS = ("site_id", "site_name", "region_name")
PRODUCT_FIELDS = ("product_id", "sku_code", "product_name", "family_name", "unit_name")
RAW_FIELDS = INVENTORY_FIELDS + SITE_FIELDS[1:] + PRODUCT_FIELDS[1:]
DOMAIN = {(site, product) for site in range(1, 7) for product in range(1, 25)}


def _lookup(rows: list, fields: tuple[str, ...], keys: set[int]) -> dict[int, dict]:
    if not isinstance(rows, list) or len(rows) != len(keys):
        raise ValueError("Lookup cardinality differs from the declared six-site / 24-product domain.")
    result = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != set(fields):
            raise ValueError("Lookup fields differ from the supplied-data contract.")
        key = row[fields[0]]
        if not isinstance(key, int) or isinstance(key, bool) or key not in keys or key in result:
            raise ValueError("Duplicate or unknown lookup key.")
        if any(
            not isinstance(row[name], str)
            or not row[name].strip()
            or any(character in row[name] for character in "\r\n\x00")
            for name in fields[1:]
        ):
            raise ValueError("Lookup labels must be nonempty, single-line text without NUL.")
        result[key] = row
    return result


def raw_rows(source: dict) -> tuple[date, list[dict]]:
    """Validate and join the supplied business data; do not generate replacement inventory."""
    if not isinstance(source, dict) or set(source) != {"snapshot_date", "sites", "products", "inventory"}:
        raise ValueError("Source JSON requires exactly snapshot_date, sites, products and inventory.")
    day = date.fromisoformat(source["snapshot_date"])
    if day.isoformat() != source["snapshot_date"]:
        raise ValueError("Snapshot date must be an exact ISO date.")
    sites = _lookup(source["sites"], SITE_FIELDS, set(range(1, 7)))
    products = _lookup(source["products"], PRODUCT_FIELDS, set(range(1, 25)))
    if len({row["sku_code"] for row in products.values()}) != 24:
        raise ValueError("Product SKU codes must be unique.")
    if not isinstance(source["inventory"], list) or len(source["inventory"]) != len(DOMAIN):
        raise ValueError("Source must contain exactly 144 inventory pairs.")
    rows, seen = [], set()
    for row in source["inventory"]:
        if not isinstance(row, dict) or set(row) != set(INVENTORY_FIELDS):
            raise ValueError("Inventory must contain exactly the nine inventory fields.")
        if any(
            not isinstance(row[name], int) or isinstance(row[name], bool) or not 0 <= row[name] <= 1_000_000_000
            for name in INVENTORY_FIELDS
            if name != "snapshot_date"
        ):
            raise ValueError("Inventory keys and quantities must be bounded, nonnegative integers.")
        pair = (row["site_id"], row["product_id"])
        if pair not in DOMAIN or pair in seen:
            raise ValueError("Duplicate or unknown inventory pair.")
        if row["snapshot_date"] != day.isoformat() or row["snapshot_date_id"] != int(day.strftime("%Y%m%d")):
            raise ValueError("Inventory date and date key must match the supplied snapshot.")
        seen.add(pair)
        rows.append(row | sites[pair[0]] | products[pair[1]])
    if seen != DOMAIN:
        raise ValueError("Source is missing inventory pairs.")
    return day, sorted(rows, key=lambda row: (row["site_id"], row["product_id"]))


def build(source_json: Path, output_dir: Path) -> dict:
    """Create a fresh directory with two CSVs and a local-only hash/count manifest."""
    if source_json.stat().st_size > 1_048_576:
        raise ValueError("Source JSON exceeds the 1 MiB local demo bound.")
    source_bytes = source_json.read_bytes()
    day, rows = raw_rows(json.loads(source_bytes))
    date_key = day.strftime("%Y%m%d")
    groups = [[row for row in rows if row["site_id"] <= 3], [row for row in rows if row["site_id"] >= 4]]
    groups[0].append(dict(rows[0]))
    groups[1].append(dict(rows[-1], on_hand_units="not-a-quantity"))
    output_dir.mkdir(exist_ok=False)
    files = []
    for index, group in enumerate(groups, 1):
        name = f"inventory_stock_{date_key}_000000_{index:03d}.csv"
        path = output_dir / name
        with path.open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=RAW_FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(group)
        files.append(
            {
                "name": name,
                "rows": len(group),
                "site_ids": sorted({row["site_id"] for row in group}),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    manifest = {
        "snapshot_date": day.isoformat(),
        "source_sha256": hashlib.sha256(source_bytes).hexdigest(),
        "columns": list(RAW_FIELDS),
        "valid_pairs": len(rows),
        "raw_rows": sum(item["rows"] for item in files),
        "exact_duplicate_rows": 1,
        "malformed_quantity_rows": 1,
        "files": files,
    }
    with (output_dir / "manifest.json").open("x", encoding="utf-8") as stream:
        json.dump(manifest, stream, indent=2)
        stream.write("\n")
    return manifest


def main() -> None:
    """Build only local files; failures propagate with a nonzero exit code."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-json", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    arguments = parser.parse_args()
    print(json.dumps(build(arguments.source_json, arguments.output_dir), indent=2))


if __name__ == "__main__":
    main()

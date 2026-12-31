"""
purpose: register the Iceberg tables of the private Polaris catalog in OpenMetadata, plus the two raw files that both
         engines read, and connect those files to both Bronze tables (one shared raw source for Spark and Polars)
usage:   python -m governance register [--snapshot-date 2026-09-01]   (inside the ingestion container)

Why a script: OpenMetadata 2.1.2 has no Iceberg or Polaris connector (62 service types, none for Iceberg REST), so the
tables are registered through its REST API from what Polaris reports. It is idempotent: running it again updates.
"""

from __future__ import annotations

import re
from typing import Any

from governance.om_client import OpenMetadata
from governance.polaris import CATALOG, PolarisReader, current_schema

DB_SERVICE = "inventory_lakehouse"
# dbt-polars records the database as "inventory" (its profile), so the OpenMetadata database must carry that name for
# the dbt ingestion to find the tables; the Polaris catalog behind it is CATALOG (inventory_v2).
OM_DATABASE = "inventory"
STORAGE_SERVICE = "inventory_object_storage"
RAW_FOLDER = "staging"
BUCKET = "fabric-inventory-demo"
SNAPSHOT_DATE = "2026-09-01"
BRONZE_TABLES = ("br_inventory_stock", "br_inventory_stock_polars")
SCALARS = {
    "boolean": "BOOLEAN",
    "int": "INT",
    "long": "BIGINT",
    "float": "FLOAT",
    "double": "DOUBLE",
    "date": "DATE",
    "time": "TIME",
    "timestamp": "TIMESTAMP",
    "timestamptz": "TIMESTAMPZ",
    "string": "STRING",
    "uuid": "STRING",
    "binary": "BINARY",
}


def om_type(iceberg_type: Any) -> dict[str, Any]:
    """Map an Iceberg type to the OpenMetadata column type fields; nested types keep a readable display string."""
    if isinstance(iceberg_type, dict):
        kind = {"struct": "STRUCT", "list": "ARRAY", "map": "MAP"}.get(iceberg_type.get("type"), "STRING")
        return {"dataType": kind, "dataTypeDisplay": iceberg_type.get("type", "nested")}
    text = str(iceberg_type)
    decimal = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", text)
    if decimal:
        return {
            "dataType": "DECIMAL",
            "dataTypeDisplay": text,
            "precision": int(decimal.group(1)),
            "scale": int(decimal.group(2)),
        }
    if text.startswith("fixed"):
        return {"dataType": "BINARY", "dataTypeDisplay": text}
    return {"dataType": SCALARS.get(text, "STRING"), "dataTypeDisplay": text}


def columns(fields: list[dict[str, Any]], *, only: Any = None) -> list[dict[str, Any]]:
    """OpenMetadata columns from Iceberg fields, in table order."""
    chosen = [field for field in fields if only is None or only(field)]
    return [
        {"name": field["name"], "ordinalPosition": index, "constraint": "NOT_NULL" if field["required"] else "NULL"}
        | om_type(field["type"])
        for index, field in enumerate(chosen, start=1)
    ]


def raw_file_names(snapshot_date: str) -> list[str]:
    """The two dated stock exports both engines read (the notebooks' naming)."""
    day = snapshot_date.replace("-", "")
    return [f"inventory_stock_{day}_000000_{number:03d}.csv" for number in (1, 2)]


def register_tables(om: OpenMetadata, tables: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Service, database, schemas and tables; returns the created tables by schema.name."""
    om.put(
        "/api/v1/services/databaseServices",
        {
            "name": DB_SERVICE,
            "displayName": "Inventory lakehouse (Apache Polaris)",
            "serviceType": "CustomDatabase",
            "description": "Apache Iceberg tables in the private Polaris catalog. Written by dbt on Spark (Fabric) "
            "and on Polars; the Polars tables end in _polars. Registered from what Polaris reports.",
            "connection": {"config": {"type": "CustomDatabase", "sourcePythonClass": "governance.register"}},
        },
    )
    database = om.put(
        "/api/v1/databases",
        {
            "name": OM_DATABASE,
            "service": DB_SERVICE,
            "description": f"The Polaris catalog {CATALOG} (bronze, silver and gold schemas); dbt calls it inventory.",
        },
    )
    registered = {}
    for namespace in sorted({table["namespace"] for table in tables}):
        om.put(
            "/api/v1/databaseSchemas",
            {"name": namespace, "database": database["fullyQualifiedName"], "description": f"The {namespace} layer."},
        )
    for table in tables:
        fields = current_schema(table["metadata"])
        created = om.put(
            "/api/v1/tables",
            {
                "name": table["name"],
                "databaseSchema": f"{DB_SERVICE}.{OM_DATABASE}.{table['namespace']}",
                "tableType": "Regular",
                "columns": columns(fields),
            },
        )
        registered[f"{table['namespace']}.{table['name']}"] = created
    return registered


def register_raw_files(
    om: OpenMetadata, bronze_fields: list[dict[str, Any]], snapshot_date: str
) -> list[dict[str, Any]]:
    """The two raw CSV exports as one shared set of file entities in an object-storage service."""
    om.put(
        "/api/v1/services/storageServices",
        {
            "name": STORAGE_SERVICE,
            "displayName": "Inventory object storage (RustFS)",
            "serviceType": "CustomStorage",
            "description": "S3-compatible storage in the private network. Fabric reads the raw exports through an "
            "S3 shortcut; both the Spark and the Polars build read these same two files.",
            "connection": {"config": {"type": "CustomStorage", "sourcePythonClass": "governance.register"}},
        },
    )
    folder = om.put(
        "/api/v1/containers",
        {
            "name": RAW_FOLDER,
            "service": STORAGE_SERVICE,
            "description": f"s3://{BUCKET}/{RAW_FOLDER}/: the dated raw stock exports (a Fabric S3 shortcut).",
            "prefix": f"/{RAW_FOLDER}",
        },
    )
    raw_columns = columns(bronze_fields, only=lambda field: not field["name"].startswith("_"))
    files = []
    for name in raw_file_names(snapshot_date):
        files.append(
            om.put(
                "/api/v1/containers",
                {
                    "name": name.removesuffix(".csv"),
                    "displayName": name,
                    "service": STORAGE_SERVICE,
                    "parent": {"id": folder["id"], "type": "container"},
                    "description": f"Raw stock export {name}: the unmodified input of the Bronze tables.",
                    "prefix": f"/{RAW_FOLDER}/{name}",
                    "fileFormats": ["csv"],
                    "dataModel": {"isPartitioned": False, "columns": raw_columns},
                },
            )
        )
    return files


def link_raw_to_bronze(om: OpenMetadata, files: list[dict[str, Any]], registered: dict[str, dict[str, Any]]) -> int:
    """Lineage edges (with column lineage) from each raw file to both Bronze tables; returns the edge count."""
    edges = 0
    for file in files:
        for bronze in BRONZE_TABLES:
            table = registered[f"bronze.{bronze}"]
            om.put(
                "/api/v1/lineage",
                {
                    "edge": {
                        "fromEntity": {"id": file["id"], "type": "container"},
                        "toEntity": {"id": table["id"], "type": "table"},
                        "lineageDetails": {
                            "description": "Loaded unchanged into Bronze with load metadata added.",
                            "source": "Manual",
                            "columnsLineage": [
                                {
                                    "fromColumns": [f"{file['fullyQualifiedName']}.{column['name']}"],
                                    "toColumn": f"{table['fullyQualifiedName']}.{column['name']}",
                                }
                                for column in file["dataModel"]["columns"]
                            ],
                        },
                    }
                },
            )
            edges += 1
    return edges


def run(snapshot_date: str = SNAPSHOT_DATE) -> dict[str, int]:
    """Register everything Polaris reports plus the shared raw files; returns counts for the run summary."""
    om = OpenMetadata()
    tables = PolarisReader().tables()
    registered = register_tables(om, tables)
    bronze = next(table for table in tables if table["name"] == BRONZE_TABLES[0])
    files = register_raw_files(om, current_schema(bronze["metadata"]), snapshot_date)
    files = [om.find("/api/v1/containers", file["fullyQualifiedName"], fields="dataModel") for file in files]
    edges = link_raw_to_bronze(om, files, registered)
    return {"tables": len(registered), "raw_files": len(files), "lineage_edges": edges}

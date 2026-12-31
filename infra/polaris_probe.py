"""
purpose: show what a governance tool can discover and read from the private Polaris catalog with the read-only reader
usage:   runs inside the OpenMetadata ingestion container (scripts/openmetadata_lab.py probe); inputs come from the
         environment: POLARIS_READER_JSON (client_id and client_secret) and POLARIS_FQDN. Prints one JSON line.

The result is deliberately compact (Run Command keeps only 4 KB) and never contains a secret or a vended credential.
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import requests

CATALOG = "inventory_v2"
REALM = "INVENTORY"
ROLE = "openmetadata_reader_role"
CA_BUNDLE = os.environ.get("REQUESTS_CA_BUNDLE", "/etc/inventory-ca/ca.pem")
TIMEOUT = 30


def _session(fqdn: str, client_id: str, secret: str) -> tuple[requests.Session, str]:
    """An authenticated session that carries the realm header and vended-credential request on every call."""
    base = f"https://{fqdn}:8181/api/catalog/v1"
    http = requests.Session()
    http.verify = CA_BUNDLE
    http.headers.update({"Polaris-Realm": REALM, "Accept": "application/json"})
    response = http.post(
        f"{base}/oauth/tokens",
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": secret,
            "scope": f"PRINCIPAL_ROLE:{ROLE}",
        },
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    http.headers["Authorization"] = f"Bearer {response.json()['access_token']}"
    http.headers["X-Iceberg-Access-Delegation"] = "vended-credentials"
    return http, base


def _s3(config: dict[str, str]) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=config["s3.endpoint"],
        aws_access_key_id=config["s3.access-key-id"],
        aws_secret_access_key=config["s3.secret-access-key"],
        aws_session_token=config.get("s3.session-token"),
        region_name=config.get("client.region", "us-east-1"),
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}),
        verify=CA_BUNDLE,
    )


def _bucket_key(uri: str) -> tuple[str, str]:
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    return bucket, key


def _read_metadata(config: dict[str, str], metadata_location: str) -> dict[str, Any]:
    """Read the table's metadata file with the vended credential: proves TABLE_READ_DATA works end to end."""
    bucket, key = _bucket_key(metadata_location)
    body = _s3(config).get_object(Bucket=bucket, Key=key)["Body"].read()
    return {"bytes": len(body), "format_version": json.loads(body).get("format-version")}


def _write_is_denied(config: dict[str, str], location: str) -> str:
    """A vended credential for a read-only principal must not be able to add an object next to the table."""
    bucket, prefix = _bucket_key(location)
    key = f"{prefix.rstrip('/')}/data/_om_write_probe.tmp"
    client = _s3(config)
    try:
        client.put_object(Bucket=bucket, Key=key, Body=b"")
    except ClientError as error:
        return f"denied:{error.response.get('Error', {}).get('Code', '?')}"
    client.delete_object(Bucket=bucket, Key=key)
    return "WRITE-ALLOWED (probe object removed)"


def _table_summary(http: requests.Session, base: str, namespace: str, table: str, deep: bool) -> dict[str, Any]:
    response = http.get(f"{base}/{CATALOG}/namespaces/{namespace}/tables/{table}", timeout=TIMEOUT)
    response.raise_for_status()
    loaded = response.json()
    metadata = loaded["metadata"]
    schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
    fields = schema["fields"]
    snapshot = next(
        (s for s in metadata.get("snapshots", []) if s["snapshot-id"] == metadata.get("current-snapshot-id")), {}
    )
    summary: dict[str, Any] = {
        "t": f"{namespace}.{table}",
        "fv": metadata["format-version"],
        "cols": len(fields),
        "req": sum(1 for field in fields if field["required"]),
        "rows": (snapshot.get("summary") or {}).get("total-records"),
    }
    if deep:
        config = loaded.get("config", {})
        summary["vended_keys"] = sorted(key for key in config if key.startswith(("s3.", "client.")))
        summary["read_metadata"] = _read_metadata(config, loaded["metadata-location"])
        summary["write_probe"] = _write_is_denied(config, metadata["location"])
    return summary


def main() -> int:
    """Authenticate, enumerate every namespace and table, and deep-check the first table of the first namespace."""
    started = time.monotonic()
    reader = json.loads(os.environ["POLARIS_READER_JSON"])
    http, base = _session(os.environ["POLARIS_FQDN"], reader["client_id"], reader["client_secret"])
    namespaces = [
        ".".join(item) for item in http.get(f"{base}/{CATALOG}/namespaces", timeout=TIMEOUT).json()["namespaces"]
    ]
    tables = []
    for namespace in namespaces:
        listing = http.get(f"{base}/{CATALOG}/namespaces/{namespace}/tables", timeout=TIMEOUT).json()
        for identifier in listing.get("identifiers", []):
            tables.append(_table_summary(http, base, namespace, identifier["name"], deep=not tables))
    print(
        json.dumps(
            {
                "namespaces": namespaces,
                "table_count": len(tables),
                "tables": tables,
                "seconds": round(time.monotonic() - started, 1),
            }
        )
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (requests.RequestException, BotoCoreError, ClientError, KeyError, ValueError) as error:
        print(json.dumps({"error": type(error).__name__, "detail": str(error)[:200]}))
        sys.exit(1)

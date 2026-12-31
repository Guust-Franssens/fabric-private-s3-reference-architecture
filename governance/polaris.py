"""
purpose: read the Iceberg catalog in Polaris with the read-only reader (namespaces, tables, current schemas)
usage:   imported by the governance tasks; needs POLARIS_READER_JSON and POLARIS_FQDN in the environment
"""

from __future__ import annotations

import json
import os
from typing import Any

import requests

CATALOG = os.environ.get("POLARIS_CATALOG", "inventory_v2")
REALM = os.environ.get("POLARIS_REALM", "INVENTORY")
ROLE = "openmetadata_reader_role"
CA_BUNDLE = os.environ.get("REQUESTS_CA_BUNDLE", "/etc/inventory-ca/ca.pem")
TIMEOUT = 30


class PolarisReader:  # pylint: disable=too-few-public-methods
    """Authenticates with OAuth2 client credentials and lists tables; every request carries the realm header."""

    def __init__(self, fqdn: str | None = None, credential: dict[str, str] | None = None) -> None:
        reader = credential or json.loads(os.environ["POLARIS_READER_JSON"])
        self.base = f"https://{fqdn or os.environ['POLARIS_FQDN']}:8181/api/catalog/v1"
        self._http = requests.Session()
        self._http.verify = CA_BUNDLE
        self._http.headers.update({"Polaris-Realm": REALM, "Accept": "application/json"})
        response = self._http.post(
            f"{self.base}/oauth/tokens",
            data={
                "grant_type": "client_credentials",
                "client_id": reader["client_id"],
                "client_secret": reader["client_secret"],
                "scope": f"PRINCIPAL_ROLE:{ROLE}",
            },
            timeout=TIMEOUT,
        )
        response.raise_for_status()
        self._http.headers["Authorization"] = f"Bearer {response.json()['access_token']}"

    def _get(self, path: str) -> Any:
        response = self._http.get(f"{self.base}/{CATALOG}{path}", timeout=TIMEOUT)
        response.raise_for_status()
        return response.json()

    def tables(self) -> list[dict[str, Any]]:
        """Every table as {namespace, name, metadata}, where metadata is the table's full Iceberg metadata."""
        found = []
        for item in self._get("/namespaces")["namespaces"]:
            namespace = ".".join(item)
            for identifier in self._get(f"/namespaces/{namespace}/tables").get("identifiers", []):
                loaded = self._get(f"/namespaces/{namespace}/tables/{identifier['name']}")
                found.append({"namespace": namespace, "name": identifier["name"], "metadata": loaded["metadata"]})
        return sorted(found, key=lambda table: (table["namespace"], table["name"]))


def current_schema(metadata: dict[str, Any]) -> list[dict[str, Any]]:
    """The fields of the table's current Iceberg schema."""
    schema = next(item for item in metadata["schemas"] if item["schema-id"] == metadata["current-schema-id"])
    return schema["fields"]

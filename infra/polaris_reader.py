"""Create or remove the read-only Polaris principal that OpenMetadata uses.

Runs as root on the storage VM (through Azure Run Command), reusing the installed Polaris start script for its
management client. The client secret arrives in the READER_SECRET environment variable (a protected Run Command
parameter); it is never printed. The script prints one JSON line with the non-secret client ID and the read/write
checks, so the caller can tell a correct read-only grant from a broad one.

    READER_SECRET=... POLARIS_FQDN=... S3_FQDN=... STORAGE_HOST_IP=... python3 polaris_reader.py create
    POLARIS_FQDN=... S3_FQDN=... STORAGE_HOST_IP=... python3 polaris_reader.py delete
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import runpy
import sys
from typing import Any

START_SCRIPT = Path("/usr/local/bin/inventory-polaris-start.py")
ROOT_CREDENTIALS = Path("/run/inventory-polaris/secrets/polaris-root-credentials")
CA_DIR = Path("/run/inventory-polaris/ca")
PRINCIPAL = "openmetadata_reader"
PRINCIPAL_ROLE = "openmetadata_reader_role"
CATALOG_ROLE = "openmetadata_reader"
# Listing, reading table metadata and reading data (which is what lets Polaris vend read-only storage credentials).
PRIVILEGES = (
    "NAMESPACE_LIST",
    "NAMESPACE_READ_PROPERTIES",
    "TABLE_LIST",
    "TABLE_READ_PROPERTIES",
    "TABLE_READ_DATA",
)
DENIED_PROBE_NAMESPACE = "om_reader_write_probe"
_SECRET = re.compile(r"[A-Za-z0-9_-]{32,128}")


class ReaderError(RuntimeError):
    """A fixed, secret-free diagnostic."""


def load_helpers(path: Path = START_SCRIPT) -> dict[str, Any]:
    """The installed start script already contains the management client and its constants."""
    return runpy.run_path(str(path))


def root_credentials(path: Path = ROOT_CREDENTIALS, realm: str = "INVENTORY") -> tuple[str, str]:
    """Read the realm's root client ID and secret from the runtime tmpfs file."""
    try:
        entry = json.loads(path.read_text(encoding="utf-8"))[realm]
        return entry["client-id"], entry["client-secret"]
    except (OSError, ValueError, KeyError, TypeError):
        raise ReaderError("The Polaris root credentials are not available.") from None


def ca_bundle(directory: Path = CA_DIR) -> str:
    """Concatenate the public CA certificates the Polaris start script wrote."""
    bundle = "".join(path.read_text(encoding="ascii") for path in sorted(directory.glob("*.pem")))
    if not bundle:
        raise ReaderError("No CA certificates were found.")
    return bundle


def ensure(client: Any, method: str, path: str, created_body: Any) -> None:
    """Create a resource only when it does not exist yet."""
    if client.request("GET", path)[0] == 404:
        client.expect(method, path.rsplit("/", 1)[0], {201}, created_body)


def create_reader(client: Any, helpers: dict[str, Any], reader_secret: str) -> str:
    """Grant read-only access and return the principal's client ID."""
    if not _SECRET.fullmatch(reader_secret):
        raise ReaderError("READER_SECRET has an invalid format.")
    catalog = helpers["CATALOG"]
    management = "/api/management/v1"
    ensure(client, "POST", f"{management}/principals/{PRINCIPAL}", {"principal": {"name": PRINCIPAL}})
    principal = client.expect("GET", f"{management}/principals/{PRINCIPAL}", {200})
    client_id = principal.get("clientId") if isinstance(principal, dict) else None
    if not isinstance(client_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", client_id):
        raise ReaderError("Polaris returned an invalid principal client ID.")
    # Reset to the caller-chosen secret so no credential has to be read back from Polaris.
    client.expect(
        "POST",
        f"{management}/principals/{PRINCIPAL}/reset",
        {200},
        {"clientId": client_id, "clientSecret": reader_secret},
    )
    ensure(
        client,
        "POST",
        f"{management}/principal-roles/{PRINCIPAL_ROLE}",
        {"principalRole": {"name": PRINCIPAL_ROLE}},
    )
    client.expect(
        "PUT",
        f"{management}/principals/{PRINCIPAL}/principal-roles",
        {200, 201, 204},
        {"principalRole": {"name": PRINCIPAL_ROLE}},
    )
    roles = f"{management}/catalogs/{catalog}/catalog-roles"
    ensure(client, "POST", f"{roles}/{CATALOG_ROLE}", {"catalogRole": {"name": CATALOG_ROLE}})
    for privilege in PRIVILEGES:
        client.expect(
            "PUT",
            f"{roles}/{CATALOG_ROLE}/grants",
            {200, 201, 204},
            {"grant": {"type": "catalog", "privilege": privilege}},
        )
    client.expect(
        "PUT",
        f"{management}/principal-roles/{PRINCIPAL_ROLE}/catalog-roles/{catalog}",
        {200, 201, 204},
        {"catalogRole": {"name": CATALOG_ROLE}},
    )
    return client_id


def verify_reader(client: Any, helpers: dict[str, Any], client_id: str, reader_secret: str) -> dict[str, Any]:
    """Authenticate as the reader: it must list namespaces and must not be able to create one."""
    helpers["_authenticate"](client, client_id, reader_secret, PRINCIPAL_ROLE)
    catalog = helpers["CATALOG"]
    status, listing = client.request("GET", f"/api/catalog/v1/{catalog}/namespaces")
    namespaces = sorted(".".join(item) for item in (listing or {}).get("namespaces", [])) if status == 200 else []
    write_status, _ = client.request(
        "POST", f"/api/catalog/v1/{catalog}/namespaces", {"namespace": [DENIED_PROBE_NAMESPACE], "properties": {}}
    )
    if write_status in (200, 201):
        raise ReaderError("The reader was able to create a namespace; its grants are too broad.")
    return {"list_status": status, "namespaces": namespaces, "write_probe_status": write_status}


def delete_reader(client: Any, helpers: dict[str, Any]) -> None:
    """Remove the principal and both roles; missing resources are fine."""
    catalog = helpers["CATALOG"]
    management = "/api/management/v1"
    for path in (
        f"{management}/principals/{PRINCIPAL}",
        f"{management}/principal-roles/{PRINCIPAL_ROLE}",
        f"{management}/catalogs/{catalog}/catalog-roles/{CATALOG_ROLE}",
    ):
        client.expect("DELETE", path, {200, 204, 404})


def main(argv: list[str], environ: dict[str, str]) -> int:
    """Entry point; prints one JSON line without secrets."""
    action = argv[1] if len(argv) > 1 else ""
    diagnostic: tuple[type[Exception], ...] = (ReaderError,)
    try:
        if action not in ("create", "delete"):
            raise ReaderError("Usage: polaris_reader.py create|delete")
        helpers = load_helpers()
        diagnostic = (ReaderError, helpers["StartupError"])
        config = helpers["settings"](
            {
                "POLARIS_VAULT_URL": "https://unused.vault.azure.net",
                "POLARIS_FQDN": environ.get("POLARIS_FQDN", ""),
                "S3_FQDN": environ.get("S3_FQDN", ""),
                "STORAGE_HOST_IP": environ.get("STORAGE_HOST_IP", ""),
            }
        )
        client = helpers["PolarisClient"](config, ca_bundle())
        root_id, root_secret = root_credentials(realm=helpers["REALM"])
        helpers["_authenticate"](client, root_id, root_secret, "ALL")
        if action == "delete":
            delete_reader(client, helpers)
            print(json.dumps({"action": "delete", "principal": PRINCIPAL}))
            return 0
        secret = environ.get("READER_SECRET", "")
        client_id = create_reader(client, helpers, secret)
        checks = verify_reader(client, helpers, client_id, secret)
        # Run Command keeps only the last 4 KB of output: the public CA first, the JSON result last.
        print(ca_bundle(), end="")
        print(json.dumps({"action": "create", "principal": PRINCIPAL, "client_id": client_id, **checks}))
        return 0
    except Exception as error:  # pylint: disable=broad-exception-caught
        if isinstance(error, diagnostic):
            print(f"polaris_reader failed: {error}", file=sys.stderr)
        else:
            # Unexpected exceptions may carry secret-bearing context; never print them.
            print(f"polaris_reader failed during {action or 'startup'}.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv, dict(os.environ)))

"""
purpose: Plan or reset the fixed Polaris Iceberg tables without touching v1 Delta or staging data.
usage:   python scripts/reset_demo.py --bucket NAME --endpoint https://HOST:9000 --polaris-uri URI --vault-url URL
"""

from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path
import re
import ssl
import sys
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

if __package__:
    from .polaris_targets import RESET_TABLES, validate_vault_url
else:  # Direct execution: python scripts/reset_demo.py
    from polaris_targets import RESET_TABLES, validate_vault_url  # pylint: disable=import-error

POLARIS_CATALOG = "inventory_v2"
POLARIS_REALM = "INVENTORY"
POLARIS_ROOT_SECRET = "polaris-root-credentials"
S3_RESET_SECRET = "inventory-s3-reset"
MAX_PAGES = 10
MAX_KEYS = 1000
PURGE_TIMEOUT_SECONDS = 120
PURGE_POLL_SECONDS = 2
IDENTITY_ENDPOINT = "http://169.254.169.254/metadata/identity/oauth2/token"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(  # pylint: disable=too-many-arguments,too-many-positional-arguments,unused-argument
        self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


def validate_bucket(bucket: str) -> None:
    """Keep local configuration aligned with the notebook's bucket contract."""
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket):
        raise ValueError("Use a lowercase, DNS-style bucket name without dots.")
    if bucket.startswith(("xn--", "sthree-")) or bucket.endswith(("-s3alias", "--ol-s3", "--x-s3", "--table-s3")):
        raise ValueError("The bucket name uses a reserved S3 prefix or suffix.")


def validate_target(bucket: str, endpoint: str, region: str) -> str:
    """Reject ambiguous targets before making any S3 requests."""
    validate_bucket(bucket)
    try:
        parsed = urlsplit(endpoint)
        port = parsed.port
    except ValueError:
        raise ValueError("Invalid S3 endpoint.") from None
    invalid_hostname = not parsed.hostname or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*[a-z0-9]", parsed.hostname)
    if any(
        (
            endpoint != endpoint.strip(),
            parsed.scheme != "https",
            invalid_hostname,
            parsed.username is not None,
            parsed.password is not None,
            parsed.path not in ("", "/"),
            parsed.query,
            parsed.fragment,
            port is not None and not 1 <= port <= 65535,
            not re.fullmatch(r"[a-z0-9-]{1,40}", region),
        )
    ):
        raise ValueError("Use an HTTPS S3 hostname, optional port and region, without credentials or URL paths.")
    return endpoint.rstrip("/")


def validate_polaris_uri(uri: str) -> str:
    """Require the fixed private Polaris HTTPS endpoint and REST path."""
    try:
        parsed = urllib.parse.urlsplit(uri)
        port = parsed.port
    except ValueError:
        raise ValueError("Invalid Polaris catalog URI.") from None
    hostname = parsed.hostname or ""
    authority = f"{hostname}:{port}" if port is not None else hostname
    if any(
        (
            uri != uri.strip(),
            parsed.scheme != "https",
            not re.fullmatch(
                r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", hostname
            ),
            port != 8181,
            parsed.netloc != authority,
            parsed.username is not None,
            parsed.password is not None,
            parsed.path != "/api/catalog",
            parsed.query,
            parsed.fragment,
            "%" in uri,
        )
    ):
        raise ValueError("Use https://<lowercase-host>:8181/api/catalog without credentials, escaping or URL suffixes.")
    return uri


def _json_request(  # pylint: disable=too-many-arguments
    url: str,
    method: str,
    headers: dict[str, str],
    body: bytes | None = None,
    *,
    context: ssl.SSLContext | None = None,
    no_proxy: bool = False,
) -> tuple[int, bytes]:
    handlers: list[Any] = [_NoRedirect()]
    if context is not None:
        handlers.append(urllib.request.HTTPSHandler(context=context))
    if no_proxy:
        handlers.insert(0, urllib.request.ProxyHandler({}))
    opener = urllib.request.build_opener(*handlers)
    request = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with opener.open(request, timeout=30) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def _decode_json(payload: bytes, description: str) -> dict[str, Any]:
    try:
        body = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise RuntimeError(f"{description} returned invalid JSON.") from None
    if not isinstance(body, dict):
        raise RuntimeError(f"{description} returned an invalid response.")
    return body


def _managed_identity_token() -> str:
    query = urllib.parse.urlencode({"api-version": "2018-02-01", "resource": "https://vault.azure.net"})
    url = f"{IDENTITY_ENDPOINT}?{query}"
    status, payload = _json_request(url, "GET", {"Metadata": "true"}, no_proxy=True)
    body = _decode_json(payload, "The VM managed identity") if status == 200 else {}
    token = body.get("access_token")
    if not isinstance(token, str) or not token:
        raise RuntimeError("The VM managed identity did not return a Key Vault token.")
    return token


def _vault_secret(vault_url: str, name: str, token: str) -> str:
    url = f"{vault_url}/secrets/{urllib.parse.quote(name, safe='')}?api-version=7.4"
    status, payload = _json_request(url, "GET", {"Authorization": f"Bearer {token}"})
    if status != 200:
        raise RuntimeError(f"Key Vault secret {name} could not be read (HTTP {status}).")
    value = _decode_json(payload, f"Key Vault secret {name}").get("value")
    if not isinstance(value, str) or not value:
        raise RuntimeError(f"Key Vault secret {name} is missing or empty.")
    return value


def _root_credentials(vault_url: str) -> dict[str, str]:
    secret = _vault_secret(vault_url, POLARIS_ROOT_SECRET, _managed_identity_token())
    try:
        credentials = json.loads(secret)
    except json.JSONDecodeError:
        raise ValueError("The Polaris root Key Vault secret is not valid JSON.") from None
    if (
        not isinstance(credentials, dict)
        or set(credentials) != {"realm", "client_id", "client_secret"}
        or any(not isinstance(value, str) or not value for value in credentials.values())
    ):
        raise ValueError("The Polaris root Key Vault secret has an unexpected shape.")
    return credentials


def _reset_credentials(vault_url: str) -> dict[str, str]:
    secret = _vault_secret(vault_url, S3_RESET_SECRET, _managed_identity_token())
    try:
        credentials = json.loads(secret)
    except json.JSONDecodeError:
        raise ValueError("The S3 reset Key Vault secret is not valid JSON.") from None
    if (
        not isinstance(credentials, dict)
        or set(credentials) != {"access_key", "secret_key"}
        or any(not isinstance(value, str) or not value for value in credentials.values())
    ):
        raise ValueError("The S3 reset Key Vault secret has an unexpected shape.")
    return credentials


class PolarisResetClient:
    """Use the root principal only to inspect and purge this demo's fixed catalog tables."""

    def __init__(self, uri: str, credentials: dict[str, str], ca_bundle: Path | None) -> None:
        self.uri = validate_polaris_uri(uri).rstrip("/")
        if credentials.get("realm") != POLARIS_REALM:
            raise ValueError("The Polaris root secret does not match the INVENTORY realm.")
        client_id = credentials.get("client_id")
        client_secret = credentials.get("client_secret")
        if not isinstance(client_id, str) or not client_id or not isinstance(client_secret, str) or not client_secret:
            raise ValueError("The Polaris root secret is incomplete.")
        self.realm = POLARIS_REALM
        self.context = ssl.create_default_context(cafile=str(ca_bundle) if ca_bundle else None)
        basic = base64.b64encode(f"{client_id}:{client_secret}".encode("utf-8")).decode("ascii")
        headers = {
            "Authorization": f"Basic {basic}",
            "Polaris-Realm": self.realm,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        token_body = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"}).encode(
            "ascii"
        )
        status, payload = _json_request(
            f"{self.uri}/v1/oauth/tokens", "POST", headers, token_body, context=self.context
        )
        token = _decode_json(payload, "Polaris OAuth").get("access_token") if status == 200 else None
        if not isinstance(token, str) or not token:
            raise RuntimeError(f"Polaris OAuth failed (HTTP {status}).")
        self.token = token

    def _table_url(self, namespace: str, table: str) -> str:
        return (
            f"{self.uri}/v1/{POLARIS_CATALOG}/namespaces/"
            f"{urllib.parse.quote(namespace, safe='')}/tables/{urllib.parse.quote(table, safe='')}"
        )

    def table_location(self, namespace: str, table: str) -> str | None:
        """Return a table's registered Iceberg storage location, if it exists."""
        status, payload = _json_request(
            self._table_url(namespace, table),
            "GET",
            {"Authorization": f"Bearer {self.token}", "Polaris-Realm": self.realm},
            context=self.context,
        )
        if status == 404:
            return None
        if status != 200:
            raise RuntimeError(f"Polaris table lookup failed for {namespace}.{table} (HTTP {status}).")
        metadata = _decode_json(payload, f"Polaris table {namespace}.{table}").get("metadata")
        location = metadata.get("location") if isinstance(metadata, dict) else None
        if not isinstance(location, str) or not location:
            raise RuntimeError(f"Polaris table {namespace}.{table} has no verifiable storage location.")
        return location

    def drop_table(self, namespace: str, table: str) -> None:
        """Request Polaris to drop and purge one prevalidated table."""
        status, _ = _json_request(
            f"{self._table_url(namespace, table)}?purgeRequested=true",
            "DELETE",
            {"Authorization": f"Bearer {self.token}", "Polaris-Realm": self.realm},
            context=self.context,
        )
        if status not in (200, 204):
            raise RuntimeError(f"Polaris table purge failed for {namespace}.{table} (HTTP {status}).")


def _table_prefix(namespace: str, table: str) -> str:
    return f"iceberg/{namespace}/{table}/"


def inspect_table_prefix(  # pylint: disable=unidiomatic-typecheck,too-many-boolean-expressions
    client: Any, bucket: str, prefix: str
) -> set[str]:
    """List one fixed Iceberg table location without listing the bucket root."""
    objects: set[str] = set()
    seen_tokens: set[str] = set()
    token = None
    for _ in range(MAX_PAGES):
        request = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": MAX_KEYS}
        if token is not None:
            request["ContinuationToken"] = token
        page = client.list_objects_v2(**request)
        if not isinstance(page, dict):
            raise ValueError("S3 returned an incomplete Iceberg table listing.")
        rows = page.get("Contents", [])
        if any(
            (
                page.get("Name") != bucket,
                page.get("Prefix") != prefix,
                type(page.get("IsTruncated")) is not bool,
                type(rows) is not list,
                type(page.get("KeyCount")) is not int,
                page.get("KeyCount") != len(rows),
                len(rows) > MAX_KEYS,
                "ContinuationToken" in page and page["ContinuationToken"] != token,
            )
        ):
            raise ValueError("S3 returned an incomplete Iceberg table listing.")
        for row in rows:
            if (
                type(row) is not dict
                or type(row.get("Key")) is not str
                or type(row.get("Size")) is not int
                or row["Size"] < 0
                or not row["Key"].startswith(prefix)
                or row["Key"] in objects
            ):
                raise ValueError("S3 returned an invalid Iceberg table listing.")
            objects.add(row["Key"])
        next_token = page.get("NextContinuationToken")
        if page["IsTruncated"] is False:
            if next_token not in (None, ""):
                raise ValueError("S3 returned an inconsistent continuation token.")
            return objects
        if not rows or type(next_token) is not str or not next_token or next_token in seen_tokens:
            raise ValueError("S3 returned an incomplete or repeated continuation token.")
        seen_tokens.add(next_token)
        token = next_token
    raise ValueError("The Iceberg table listing exceeded its page limit.")


def reset(client: Any, bucket: str, catalog: PolarisResetClient) -> dict[str, int]:
    """Validate all ten catalog locations before requesting any scoped purge.

    Absent registrations are skipped, but objects under an absent registration's path still block the reset.
    Table paths keep their trailing slash, so br_inventory_stock never matches br_inventory_stock_polars.
    """
    versioning = client.get_bucket_versioning(Bucket=bucket)
    if not isinstance(versioning, dict) or versioning.get("Status") is not None:
        raise ValueError("Reset requires a bucket that has never had S3 versioning enabled.")
    locations = {}
    object_counts = {}
    for namespace, table in RESET_TABLES:
        location = catalog.table_location(namespace, table)
        prefix = _table_prefix(namespace, table)
        objects = inspect_table_prefix(client, bucket, prefix)
        expected = f"s3://{bucket}/{prefix.rstrip('/')}"
        if location is None and objects:
            raise ValueError(f"Orphan objects exist under {prefix}; nothing further will be deleted.")
        if location is not None and location.rstrip("/") != expected:
            raise ValueError(f"Catalog location for {namespace}.{table} is outside its fixed v2 table path.")
        locations[(namespace, table)] = location
        object_counts[f"{namespace}.{table}"] = len(objects)

    dropped = []
    for namespace, table in RESET_TABLES:
        if locations[(namespace, table)] is not None:
            catalog.drop_table(namespace, table)
            dropped.append(f"{namespace}.{table}")

    deadline = time.monotonic() + PURGE_TIMEOUT_SECONDS
    while True:
        remaining = []
        for namespace, table in RESET_TABLES:
            if catalog.table_location(namespace, table) is not None:
                remaining.append(f"{namespace}.{table}:catalog")
            if inspect_table_prefix(client, bucket, _table_prefix(namespace, table)):
                remaining.append(f"{namespace}.{table}:objects")
        if not remaining:
            return object_counts
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Polaris purge did not clear the fixed table paths: {', '.join(remaining)}.")
        time.sleep(PURGE_POLL_SECONDS)


def main(argv: list[str] | None = None) -> int:
    """Show a local plan by default; perform a scoped reset only with explicit confirmation."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--bucket", required=True, help="Dedicated demo bucket; never a shared production bucket.")
    parser.add_argument("--endpoint", required=True, help="HTTPS S3 endpoint reachable from this machine.")
    parser.add_argument("--polaris-uri", required=True, help="Private Polaris REST catalog URI on port 8181.")
    parser.add_argument("--vault-url", required=True, help="Azure Key Vault used by the storage VM identity.")
    parser.add_argument("--region", default="us-east-1", help="S3 signing region (default: us-east-1).")
    parser.add_argument("--ca-bundle", type=Path, help="Public CA bundle for the S3 endpoint, if not system-trusted.")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Drop the fixed Polaris tables with purge after stopping all notebook sessions and other writers.",
    )
    args = parser.parse_args(argv)
    try:
        endpoint = validate_target(args.bucket, args.endpoint, args.region)
        polaris_uri = validate_polaris_uri(args.polaris_uri)
        vault_url = validate_vault_url(args.vault_url)
        if not args.confirm:
            targets = ", ".join(f"{namespace}.{table}" for namespace, table in RESET_TABLES)
            print(f"PLAN ONLY: drop and purge {targets} from {POLARIS_CATALOG} in {args.bucket}.")
            print(f"Only the fixed iceberg/ table paths at {endpoint} are checked; {vault_url} is not contacted.")
            print("No Polaris, Key Vault or S3 calls are made. v1 Delta and staging/ are never targets.")
            print("Unregistered tables are skipped unless objects remain in their paths; namespaces are never dropped.")
            print("Stop notebook sessions and other writers before using --confirm.")
            return 0
        if args.ca_bundle is not None and not args.ca_bundle.is_file():
            raise ValueError("The supplied public CA bundle does not exist.")
        catalog = PolarisResetClient(polaris_uri, _root_credentials(vault_url), args.ca_bundle)
        credentials = _reset_credentials(vault_url)
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name=args.region,
            aws_access_key_id=credentials["access_key"],
            aws_secret_access_key=credentials["secret_key"],
            verify=str(args.ca_bundle) if args.ca_bundle else True,
            config=Config(
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=20,
                retries={"total_max_attempts": 1},
            ),
        )
        counts = reset(client, args.bucket, catalog)
        print(json.dumps({"bucket": args.bucket, "pre_reset_object_counts": counts}, indent=2))
        print("Polaris tables and their fixed Iceberg paths are empty. Verify Fabric shortcuts before replay.")
        return 0
    except (ValueError, RuntimeError) as error:
        print(f"Reset stopped: {error}", file=sys.stderr)
    except (BotoCoreError, ClientError, OSError, urllib.error.URLError) as error:
        print(
            f"Confirmed Polaris/S3 reset failed ({type(error).__name__}); inspect the catalog and bucket.",
            file=sys.stderr,
        )
    print(
        "A confirmed reset may have partly completed. Inspect Polaris and the fixed Iceberg paths before retrying.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

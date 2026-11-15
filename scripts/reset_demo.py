"""
purpose: Clear recognized generated demo tables from the three S3 layer prefixes.
usage:   python scripts/reset_demo.py --bucket NAME --endpoint https://HOST:9000 [--ca-bundle FILE] [--confirm]
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import sys
from typing import Any
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

TABLE_PREFIXES = {
    "bronze/": ("bronze/br_inventory_stock/",),
    "silver/": ("silver/sl_inventory/", "silver/audit_inventory_rejected/"),
    "gold/": ("gold/gd_agg_inventory_site/", "gold/gd_fct_replenishment/"),
}
MAX_PAGES = 10
MAX_KEYS = 1000
GENERATED_FILE = re.compile(
    r"(?:_delta_log/00000000000000000000\.json|"
    r"part-[0-9]{5}-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}-c[0-9]{3}\.snappy\.parquet)"
)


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


def inspect_layer(client: Any, bucket: str, prefix: str) -> dict[str, int]:
    """List and validate one bounded output prefix without listing the bucket root."""
    # Exact types reject malformed JSON values such as booleans in integer fields.
    # pylint: disable=too-many-branches,too-many-locals,unidiomatic-typecheck
    objects: dict[str, int] = {}
    seen_tokens: set[str] = set()
    token = None
    for _ in range(MAX_PAGES):
        request = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": MAX_KEYS}
        if token is not None:
            request["ContinuationToken"] = token
        page = client.list_objects_v2(**request)
        if not isinstance(page, dict):
            raise ValueError("S3 returned an incomplete layer listing.")
        rows = page.get("Contents", [])
        if type(page.get("IsTruncated")) is not bool or type(rows) is not list:
            raise ValueError("S3 returned an incomplete layer listing.")
        if any(
            (
                page.get("Name") != bucket,
                page.get("Prefix") != prefix,
                page.get("CommonPrefixes") not in (None, []),
                type(page.get("KeyCount")) is not int,
                page.get("KeyCount") != len(rows),
                len(rows) > MAX_KEYS,
                "ContinuationToken" in page and page["ContinuationToken"] != token,
            )
        ):
            raise ValueError("S3 returned an incomplete layer listing.")
        for row in rows:
            if (
                type(row) is not dict
                or type(row.get("Key")) is not str
                or type(row.get("Size")) is not int
                or row["Size"] < 0
                or row["Key"] in objects
            ):
                raise ValueError("S3 returned an invalid object listing.")
            key, size = row["Key"], row["Size"]
            allowed = any(
                key.startswith(table_prefix) and GENERATED_FILE.fullmatch(key[len(table_prefix) :])
                for table_prefix in TABLE_PREFIXES[prefix]
            )
            if (key == prefix and size != 0) or (key != prefix and not allowed):
                raise ValueError(f"Unknown or unexpected object in {prefix}; nothing further will be deleted.")
            objects[key] = size
        next_token = page.get("NextContinuationToken")
        if page["IsTruncated"] is False:
            if next_token not in (None, ""):
                raise ValueError("S3 returned an inconsistent continuation token.")
            return objects
        if not rows or type(next_token) is not str or not next_token or next_token in seen_tokens:
            raise ValueError("S3 returned an incomplete or repeated continuation token.")
        seen_tokens.add(next_token)
        token = next_token
    raise ValueError("The layer listing exceeded its page limit.")


def delete_layer(client: Any, bucket: str, prefix: str, objects: dict[str, int]) -> int:
    """Delete explicitly enumerated files and require a complete S3 acknowledgement."""
    # pylint: disable=unidiomatic-typecheck
    keys = sorted(key for key in objects if key != prefix)
    count = 0
    for offset in range(0, len(keys), MAX_KEYS):
        batch = keys[offset : offset + MAX_KEYS]
        result = client.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": key} for key in batch], "Quiet": False},
        )
        if (
            type(result) is not dict
            or type(result.get("ResponseMetadata")) is not dict
            or result["ResponseMetadata"].get("HTTPStatusCode") != 200
            or type(result.get("Deleted", [])) is not list
            or type(result.get("Errors", [])) is not list
        ):
            raise RuntimeError("The S3 delete acknowledgement was incomplete.")
        deleted = [row.get("Key") for row in result.get("Deleted", []) if isinstance(row, dict)]
        if result.get("Errors") or len(deleted) != len(batch) or set(deleted) != set(batch):
            raise RuntimeError("S3 did not acknowledge every requested deletion.")
        count += len(deleted)
    return count


def reset(client: Any, bucket: str) -> dict[str, int]:
    """Clear only recognized first-write tables after validating all output layers."""
    # pylint: disable=unidiomatic-typecheck
    versioning = client.get_bucket_versioning(Bucket=bucket)
    if type(versioning) is not dict or versioning.get("Status") is not None:
        raise ValueError("Reset requires a bucket that has never had S3 versioning enabled.")
    existing = {prefix: inspect_layer(client, bucket, prefix) for prefix in TABLE_PREFIXES}
    counts = {prefix: delete_layer(client, bucket, prefix, objects) for prefix, objects in existing.items()}
    for prefix, objects in existing.items():
        if prefix not in objects:
            try:
                client.put_object(Bucket=bucket, Key=prefix, Body=b"", IfNoneMatch="*")
            except ClientError as error:
                if error.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 412:
                    raise
    for prefix in TABLE_PREFIXES:
        if inspect_layer(client, bucket, prefix) != {prefix: 0}:
            raise RuntimeError(f"{prefix} was not empty after reset.")
    return counts


def main(argv: list[str] | None = None) -> int:
    """Show a local plan by default; perform a scoped reset only with explicit confirmation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bucket", required=True, help="Dedicated demo bucket; never a shared production bucket.")
    parser.add_argument("--endpoint", required=True, help="HTTPS S3 endpoint reachable from this machine.")
    parser.add_argument("--region", default="us-east-1", help="S3 signing region (default: us-east-1).")
    parser.add_argument("--ca-bundle", type=Path, help="Public CA bundle for the S3 endpoint, if not system-trusted.")
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Delete recognized demo output after stopping all notebook sessions and other writers.",
    )
    args = parser.parse_args(argv)
    try:
        endpoint = validate_target(args.bucket, args.endpoint, args.region)
        if not args.confirm:
            print(f"PLAN ONLY: {args.bucket}, {endpoint}, prefixes bronze/, silver/, gold/. No S3 calls or writes.")
            print("Stop notebook sessions and other writers before using --confirm; staging/ is never touched.")
            return 0
        if args.ca_bundle is not None and not args.ca_bundle.is_file():
            raise ValueError("The supplied public CA bundle does not exist.")
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name=args.region,
            verify=str(args.ca_bundle) if args.ca_bundle else True,
            config=Config(
                s3={"addressing_style": "path"},
                connect_timeout=10,
                read_timeout=20,
                retries={"total_max_attempts": 1},
            ),
        )
        counts = reset(client, args.bucket)
        print(json.dumps({"bucket": args.bucket, "deleted_objects": counts, "empty_layer_markers": 3}, indent=2))
        print("S3 reset complete. Refresh the Lakehouse view and verify its three schemas are empty before running.")
        return 0
    except (ValueError, RuntimeError) as error:
        print(f"Reset stopped: {error}", file=sys.stderr)
    except (BotoCoreError, ClientError, OSError) as error:
        print(f"S3 reset failed ({type(error).__name__}); check connectivity and permissions.", file=sys.stderr)
    print("A confirmed reset may have partly completed. Inspect the bucket before retrying.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

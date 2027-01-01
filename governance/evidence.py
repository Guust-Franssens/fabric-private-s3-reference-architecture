"""
purpose: fetch one notebook run's dbt evidence from the private S3 bucket, verify it against the run's receipt and
         write the verified bytes to a local folder for the dbt workflow
usage:   imported by governance.dbt; needs S3_READER_JSON (and REQUESTS_CA_BUNDLE for the lab CA) in the environment

Every notebook run publishes run-evidence/v1/engine=<engine>/run_date=<YYYY-MM-DD>/execution_id=<id>/ and writes
receipt.json last, so a run without a receipt is incomplete (still uploading, or its upload failed) and is never used.
The receipt records the size and SHA-256 of every other file. Only bytes that match both are written to disk, and they
are the bytes the dbt workflow reads, so an object replaced after the check cannot reach the catalog.

"Latest" is the newest run that has a receipt.json AND whose receipt lists dbt/manifest.json and dbt/run_results.json.
Newest means the receipt the server stored last (S3 LastModified, the server's clock rather than a time the writer
claims), ties broken by the larger run_date and then the larger execution id. A newer run that cannot be ingested (a
failed build may publish only some files) is skipped and reported in the summary, never silently. A failed run that
carries both files is ingested; its status is reported as run_status.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError, ConnectTimeoutError, EndpointConnectionError, SSLError

ENGINES = ("spark", "polars")
ROOT_PREFIX = "run-evidence/v1"
RECEIPT = "receipt.json"
EVIDENCE_VERSION = 1
STATUSES = ("succeeded", "failed")
# S3 key under the run prefix -> file name the dbt workflow reads; catalog.json is optional, like in dbt itself.
DBT_FILES = {
    "dbt/manifest.json": "manifest.json",
    "dbt/run_results.json": "run_results.json",
    "dbt/catalog.json": "catalog.json",
}
REQUIRED = ("dbt/manifest.json", "dbt/run_results.json")
DEFAULT_BUCKET = "fabric-inventory-demo"
DEFAULT_REGION = "us-east-1"
CA_BUNDLE = os.environ.get("REQUESTS_CA_BUNDLE", "/etc/inventory-ca/ca.pem")
MAX_RECEIPT_BYTES = 1 << 20
MAX_FILE_BYTES = 256 << 20
CHUNK = 1 << 20
# The notebooks use canonical UUIDs; any safe single path segment is accepted so the key cannot be steered elsewhere.
EXECUTION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
SHA256 = re.compile(r"[0-9a-f]{64}")
RUN_KEY = re.compile(
    rf"{re.escape(ROOT_PREFIX)}/engine=(?P<engine>[a-z]+)/run_date=(?P<run_date>[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})"
    rf"/execution_id=(?P<execution_id>[^/]+)/(?P<name>.+)"
)


class EvidenceError(RuntimeError):
    """A run's evidence is missing, incomplete or does not match its receipt; the message never holds a credential."""


@dataclass(frozen=True)
class Settings:
    """Where the evidence lives and the read-only key that may read it."""

    endpoint: str
    bucket: str
    region: str
    access_key_id: str
    secret_access_key: str = field(repr=False)


@dataclass
class Run:
    """One run prefix and the objects listed under it: relative name -> (size, LastModified)."""

    engine: str
    run_date: str
    execution_id: str
    objects: dict[str, tuple[int, datetime]] = field(default_factory=dict)

    @property
    def prefix(self) -> str:
        """The run's key prefix, ending in a slash."""
        return f"{engine_prefix(self.engine)}run_date={self.run_date}/execution_id={self.execution_id}/"

    @property
    def complete(self) -> bool:
        """A run is complete once its receipt exists; the receipt is always written last."""
        return RECEIPT in self.objects

    def order(self) -> tuple[datetime, str, str]:
        """Sort key of complete runs: receipt stored last wins, then the later run_date, then the larger id."""
        return self.objects[RECEIPT][1], self.run_date, self.execution_id


def engine_prefix(engine: str) -> str:
    """The key prefix of every run of one engine."""
    return f"{ROOT_PREFIX}/engine={engine}/"


def load_settings(environ: dict[str, str] | None = None) -> Settings:
    """Read the staged S3 reader credential from S3_READER_JSON; the endpoint defaults to https://$S3_FQDN:9000."""
    env = os.environ if environ is None else environ
    raw = env.get("S3_READER_JSON")
    if not raw:
        raise EvidenceError(
            "S3_READER_JSON is not set; stage the S3 reader credential on the VM with "
            "'python -m scripts.openmetadata_lab reader create --confirm'."
        )
    try:
        data = json.loads(raw)
    except ValueError:
        raise EvidenceError("S3_READER_JSON is not valid JSON.") from None
    if not isinstance(data, dict):
        raise EvidenceError("S3_READER_JSON is not a JSON object.")
    values = {key: data.get(key) for key in ("access_key_id", "secret_access_key")}
    missing = [key for key, value in values.items() if not isinstance(value, str) or not value]
    if missing:
        raise EvidenceError(f"S3_READER_JSON lacks: {', '.join(missing)}.")
    fqdn = env.get("S3_FQDN")
    endpoint = data.get("endpoint") or (f"https://{fqdn}:9000" if fqdn else "")
    parts = urlsplit(endpoint) if isinstance(endpoint, str) else None
    if not parts or parts.scheme != "https" or not parts.hostname or parts.path not in ("", "/") or parts.query:
        raise EvidenceError("The S3 endpoint must be an https:// URL without a path (set it in S3_READER_JSON).")
    return Settings(
        endpoint=endpoint.rstrip("/"),
        bucket=str(data.get("bucket") or DEFAULT_BUCKET),
        region=str(data.get("region") or DEFAULT_REGION),
        access_key_id=values["access_key_id"],
        secret_access_key=values["secret_access_key"],
    )


def s3_client(settings: Settings) -> Any:
    """A path-style SigV4 S3 client for the private endpoint, verified against the lab CA and isolated from profiles."""
    session = boto3.session.Session()
    return session.client(
        "s3",
        endpoint_url=settings.endpoint,
        region_name=settings.region,
        aws_access_key_id=settings.access_key_id,
        aws_secret_access_key=settings.secret_access_key,
        verify=CA_BUNDLE,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
            connect_timeout=10,
            read_timeout=60,
        ),
    )


def _s3_failure(action: str, key: str, error: Exception) -> EvidenceError:
    """A fixed, credential-free message: the S3 error code and status, never the request or its signature."""
    if isinstance(error, ClientError):
        code = error.response.get("Error", {}).get("Code") or "unknown"
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        hint = ""
        if code == "AccessDenied":
            hint = "; the inventory-reader policy must allow s3:GetObject on run-evidence/*"
        return EvidenceError(f"S3 {action} of {key} failed: {code} (HTTP {status}){hint}.")
    hint = ""
    if isinstance(error, SSLError):
        hint = f"; the endpoint certificate must chain to the CA in {CA_BUNDLE}"
    elif isinstance(error, (EndpointConnectionError, ConnectTimeoutError)):
        hint = "; this VM must reach the storage VM's S3 endpoint on port 9000"
    return EvidenceError(f"S3 {action} of {key} failed: {type(error).__name__}{hint}.")


def list_runs(client: Any, bucket: str, engine: str) -> list[Run]:
    """Every run prefix of one engine with its objects, from a paged ListObjectsV2; unrelated keys are ignored."""
    prefix = engine_prefix(engine)
    runs: dict[tuple[str, str], Run] = {}
    try:
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for item in page.get("Contents", []):
                match = RUN_KEY.fullmatch(item["Key"])
                if not match or match["engine"] != engine or not EXECUTION_ID.fullmatch(match["execution_id"]):
                    continue
                try:
                    date.fromisoformat(match["run_date"])
                except ValueError:
                    continue
                run = runs.setdefault(
                    (match["run_date"], match["execution_id"]), Run(engine, match["run_date"], match["execution_id"])
                )
                run.objects[match["name"]] = (int(item["Size"]), item["LastModified"])
    except (BotoCoreError, ClientError) as error:
        raise _s3_failure("listing", f"s3://{bucket}/{prefix}", error) from None
    return list(runs.values())


def choose_run(runs: list[Run], engine: str, execution_id: str) -> Run:
    """The requested run; an unknown, ambiguous or incomplete run is refused with a precise error, never guessed."""
    where = engine_prefix(engine)
    found = [run for run in runs if run.execution_id == execution_id]
    if not found:
        raise EvidenceError(f"No evidence of execution {execution_id} under {where}.")
    if len(found) > 1:
        raise EvidenceError(f"Execution {execution_id} appears under more than one run_date in {where}.")
    if not found[0].complete:
        raise EvidenceError(
            f"Run {found[0].prefix} is incomplete: it has no {RECEIPT} (still uploading, or its upload failed)."
        )
    return found[0]


def complete_runs_newest_first(runs: list[Run], engine: str) -> list[Run]:
    """The complete runs (those with a receipt), newest first; an engine without any is an error."""
    complete = sorted((run for run in runs if run.complete), key=Run.order, reverse=True)
    if not complete:
        incomplete = len(runs)
        where = engine_prefix(engine)
        raise EvidenceError(f"No complete run (one with {RECEIPT}) under {where}; incomplete runs: {incomplete}.")
    return complete


def _missing_required(receipt: dict[str, Any]) -> list[str]:
    return [name for name in REQUIRED if name not in receipt["files"]]


def choose_latest(
    client: Any, bucket: str, runs: list[Run], engine: str
) -> tuple[Run, dict[str, Any], list[dict[str, str]]]:
    """The newest complete run whose receipt lists both required dbt files, its receipt, and the newer runs skipped.

    A newer run that cannot be ingested (a failed build can publish only some files) is skipped and reported, so it
    never hides an older good run. A malformed receipt or a duplicate execution id is an error, not a skip.
    """
    skipped: list[dict[str, str]] = []
    for run in complete_runs_newest_first(runs, engine):
        receipt = read_receipt(client, bucket, run)
        missing = _missing_required(receipt)
        if missing:
            skipped.append(
                {
                    "execution_id": run.execution_id,
                    "run_date": run.run_date,
                    "status": receipt["status"],
                    "reason": f"its receipt lists no {', '.join(missing)}",
                }
            )
            continue
        if sum(1 for item in runs if item.execution_id == run.execution_id) > 1:
            raise EvidenceError(
                f"Execution {run.execution_id} appears under more than one run_date in {engine_prefix(engine)}; "
                "it is the newest ingestible run, so it is refused rather than guessed."
            )
        return run, receipt, skipped
    detail = "; ".join(f"{item['execution_id']} ({item['reason']})" for item in skipped)
    raise EvidenceError(
        f"No ingestible run under {engine_prefix(engine)}: every complete run was skipped: {detail}. "
        "Pass --execution-id to name a run explicitly."
    )


def _download(client: Any, bucket: str, key: str, limit: int) -> bytes:
    """Read one object, but never more than limit + 1 bytes, so an oversized object is detected without reading it."""
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"]
        try:
            chunks: list[bytes] = []
            total = 0
            while total <= limit:
                chunk = body.read(min(CHUNK, limit + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
        finally:
            body.close()
    except (BotoCoreError, ClientError) as error:
        raise _s3_failure("read", f"s3://{bucket}/{key}", error) from None
    return b"".join(chunks)


def _file_entry(run: Run, name: Any, entry: Any) -> None:
    """One receipt file entry: a relative path below the run and an exact size and lowercase SHA-256."""
    parts = name.split("/") if isinstance(name, str) else []
    if not parts or name.startswith("/") or name == RECEIPT or any(part in ("", ".", "..") for part in parts):
        raise EvidenceError(f"The receipt of {run.prefix} lists an invalid file name.")
    size = entry.get("bytes") if isinstance(entry, dict) else None
    digest = entry.get("sha256") if isinstance(entry, dict) else None
    if isinstance(size, bool) or not isinstance(size, int) or not 0 <= size <= MAX_FILE_BYTES:
        raise EvidenceError(f"The receipt of {run.prefix} gives {name} no valid size.")
    if not isinstance(digest, str) or not SHA256.fullmatch(digest):
        raise EvidenceError(f"The receipt of {run.prefix} gives {name} no valid SHA-256.")


def read_receipt(client: Any, bucket: str, run: Run) -> dict[str, Any]:
    """Download and validate the run's receipt: version, identity of the run, status and every file entry."""
    data = _download(client, bucket, run.prefix + RECEIPT, MAX_RECEIPT_BYTES)
    if len(data) > MAX_RECEIPT_BYTES:
        raise EvidenceError(f"The receipt of {run.prefix} is larger than {MAX_RECEIPT_BYTES} bytes.")
    try:
        receipt = json.loads(data.decode("utf-8"))
    except ValueError:
        raise EvidenceError(f"The receipt of {run.prefix} is not UTF-8 JSON.") from None
    if not isinstance(receipt, dict):
        raise EvidenceError(f"The receipt of {run.prefix} is not a JSON object.")
    version = receipt.get("evidence_version")
    if isinstance(version, bool) or version != EVIDENCE_VERSION:
        raise EvidenceError(f"The receipt of {run.prefix} has evidence_version {version!r}; expected 1.")
    for key in ("engine", "run_date", "execution_id"):
        if receipt.get(key) != getattr(run, key):
            raise EvidenceError(f"The receipt of {run.prefix} names a different {key}: {receipt.get(key)!r}.")
    if receipt.get("status") not in STATUSES:
        raise EvidenceError(f"The receipt of {run.prefix} has no valid status.")
    files = receipt.get("files")
    if not isinstance(files, dict):
        raise EvidenceError(f"The receipt of {run.prefix} has no files map.")
    for name, entry in files.items():
        _file_entry(run, name, entry)
    return receipt


def verified_files(client: Any, bucket: str, run: Run, receipt: dict[str, Any]) -> dict[str, bytes]:
    """The dbt files the receipt lists, each downloaded and checked against its size and SHA-256."""
    files = receipt["files"]
    missing = [name for name in REQUIRED if name not in files]
    if missing:
        raise EvidenceError(f"The receipt of {run.prefix} lists no {', '.join(missing)}.")
    verified = {}
    for name in DBT_FILES:
        if name not in files:
            continue  # only dbt/catalog.json may be absent; an object the receipt does not list is never read
        expected = files[name]
        data = _download(client, bucket, run.prefix + name, expected["bytes"])
        if len(data) != expected["bytes"]:
            size = f"more than {expected['bytes']}" if len(data) > expected["bytes"] else str(len(data))
            raise EvidenceError(
                f"{run.prefix}{name} does not match its receipt: {size} bytes, expected {expected['bytes']}."
            )
        if not hmac.compare_digest(hashlib.sha256(data).hexdigest(), expected["sha256"]):
            raise EvidenceError(f"{run.prefix}{name} does not match the SHA-256 in its receipt.")
        verified[name] = data
    return verified


def fetch(
    engine: str,
    target: Path,
    execution_id: str | None = None,
    *,
    client: Any = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Verify one run's dbt evidence and write it into target (an empty folder); return a credential-free summary."""
    if engine not in ENGINES:
        raise EvidenceError(f"The engine must be one of {', '.join(ENGINES)}.")
    if execution_id is not None and not EXECUTION_ID.fullmatch(execution_id):
        raise EvidenceError("The execution id must be one path segment of letters, digits, '.', '_' or '-'.")
    settings = settings or load_settings()
    client = client or s3_client(settings)
    runs = list_runs(client, settings.bucket, engine)
    skipped: list[dict[str, str]] = []
    if execution_id is None:
        run, receipt, skipped = choose_latest(client, settings.bucket, runs, engine)
    else:
        run = choose_run(runs, engine, execution_id)
        receipt = read_receipt(client, settings.bucket, run)
    verified = verified_files(client, settings.bucket, run, receipt)
    for name, data in verified.items():  # written only after every file verified, so no partial set is ever used
        with (target / DBT_FILES[name]).open("xb") as handle:
            handle.write(data)
    return {
        "source": f"s3://{settings.bucket}/{run.prefix}",
        "selected": "requested" if execution_id is not None else "latest ingestible run",
        "execution_id": run.execution_id,
        "run_date": run.run_date,
        "run_status": receipt["status"],
        "published_at": receipt.get("published_at"),
        "verified": {name: receipt["files"][name] for name in verified},
        "skipped_runs": skipped,
        "incomplete_runs_ignored": sum(1 for item in runs if not item.complete),
    }

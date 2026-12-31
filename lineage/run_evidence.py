"""
purpose: publish one notebook run's evidence (its dbt artifacts, OpenLineage events and a receipt) to the private S3
         store, write-once, under run-evidence/v1/engine=<engine>/run_date=<YYYY-MM-DD>/execution_id=<EXECUTION_ID>/,
         with a short-lived credential that can only put objects under that one run prefix.
usage:   both notebooks load this module from the extracted payload (like inventory_lineage) and, after their
         Lakehouse Files/exports/ copy is complete, call:

             evidence = run_evidence.publish_run_evidence(
                 requests,  # anything with requests' post/put signature
                 key_vault_json(run_evidence.SECRET_NAME, set(run_evidence.SECRET_FIELDS)),
                 endpoint=S3_ENDPOINT, region=S3_REGION, bucket=S3_BUCKET, ca_bundle=ca_bundle,
                 engine=ENGINE, execution_id=execution_id, started_at=started_at, snapshot_date=SNAPSHOT_DATE,
                 platform_job_id=PLATFORM_JOB_ID or None, status="succeeded",
                 files=run_evidence.evidence_files(dbt_texts, lineage_text),  # the texts the Lakehouse got
                 notebook_receipt=receipt, remember=remember, scan=scan_for_secrets,
             )

Flow: an Entra client-credentials token (scope <client_id>/.default) -> RustFS STS AssumeRoleWithWebIdentity for
900 s with a session policy that allows s3:PutObject on this run's prefix only -> SigV4-signed path-style PUTs with
x-amz-security-token and If-None-Match: *, so an existing object (a reused EXECUTION_ID) fails with HTTP 412 instead
of being overwritten. The dbt files go first, then openlineage/events.json, then receipt.json, whose presence marks
the run complete. The first failure stops the upload.

The module is standalone stdlib (it travels alone inside the notebook payload); the caller supplies the HTTP client.
Every uploaded text and the receipt pass the caller's secret scan before the first request, every secret the module
handles (client secret, Entra token, STS credentials) goes to the caller's remember() as soon as it is known, and an
EvidenceError message carries only HTTP statuses, Entra/AADSTS codes and STS/S3 error codes and messages (bounded,
with every known secret and token shape masked), never a response body, token or credential.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import hmac
import json
import re
from urllib.parse import quote, urlsplit
import xml.etree.ElementTree as ET

EVIDENCE_VERSION = 1
ROOT_PREFIX = "run-evidence/v1"
SECRET_NAME = "run-evidence-writer"
SECRET_FIELDS = ("client_id", "client_secret", "tenant_id")
ENGINES = ("spark", "polars")
STATUSES = ("succeeded", "failed")
DBT_FILES = ("manifest.json", "run_results.json", "catalog.json")
LINEAGE_FILE = "openlineage/events.json"
EVIDENCE_FILES = (*(f"dbt/{name}" for name in DBT_FILES), LINEAGE_FILE)
RECEIPT_FILE = "receipt.json"
LOGIN_HOST = "https://login.microsoftonline.com"
DURATION_SECONDS = 900
TIMEOUT_SECONDS = 30
MAX_XML_CHARS = 64 * 1024
MAX_DETAIL_CHARS = 200
MIN_SECRET_LENGTH = 8

_GUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
_BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
_REGION = re.compile(r"[a-z0-9-]{1,40}")
_JWT = re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*")
_ENTRA_ERROR = re.compile(r"[a-z_]{1,64}")
_AADSTS = re.compile(r"AADSTS\d{1,9}")
_RUN_PREFIX = re.compile(rf"^{re.escape(ROOT_PREFIX)}/engine=[^/]+/run_date=[^/]+/execution_id=[^/]+/")


class EvidenceError(RuntimeError):
    """S3 run-evidence publication failed; the message carries no secret, token or credential."""


@dataclass(frozen=True)
class SessionCredentials:
    """Temporary STS credentials; repr never shows the key, secret or session token."""

    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    session_token: str = field(repr=False)
    expiration: str


def run_date(started_at: datetime) -> str:
    """UTC date of the run start, the run_date path segment."""
    if not isinstance(started_at, datetime) or started_at.tzinfo is None or started_at.utcoffset() is None:
        raise EvidenceError("started_at must be a timezone-aware datetime.")
    return started_at.astimezone(timezone.utc).date().isoformat()


def run_prefix(engine: str, started_at: datetime, execution_id: str) -> str:
    """run-evidence/v1/engine=<engine>/run_date=<UTC date>/execution_id=<id>/ (always ends with a slash)."""
    if engine not in ENGINES:
        raise EvidenceError(f"engine must be one of {', '.join(ENGINES)}.")
    if not isinstance(execution_id, str) or not _SEGMENT.fullmatch(execution_id):
        raise EvidenceError("execution_id must be a safe path segment.")
    return f"{ROOT_PREFIX}/engine={engine}/run_date={run_date(started_at)}/execution_id={execution_id}/"


def evidence_files(dbt: Mapping[str, str], lineage_text: str | None) -> dict[str, str]:
    """Map the texts published to the Lakehouse to their run-evidence paths, in upload order."""
    unknown = sorted(set(dbt) - set(DBT_FILES))
    if unknown:
        raise EvidenceError(f"Unknown dbt evidence files: {unknown[:5]}.")
    files = {f"dbt/{name}": dbt[name] for name in DBT_FILES if name in dbt}
    if lineage_text is not None:
        files[LINEAGE_FILE] = lineage_text
    return files


def session_policy(bucket: str, prefix: str) -> str:
    """Session policy that narrows the STS credential to putting objects under this run's prefix."""
    return json.dumps(
        {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [f"arn:aws:s3:::{bucket}/{prefix}*"]}
            ],
        },
        separators=(",", ":"),
    )


def _utc_seconds(value: datetime) -> datetime:
    return value.astimezone(timezone.utc).replace(microsecond=0)


def receipt_text(  # pylint: disable=too-many-arguments
    *,
    engine: str,
    execution_id: str,
    started_at: datetime,
    published_at: datetime,
    snapshot_date: str,
    platform_job_id: str | None,
    status: str,
    files: Mapping[str, bytes],
    notebook_receipt: Mapping,
) -> str:
    """receipt.json: run identity, status, size and SHA-256 of every other uploaded file and the notebook receipt."""
    if status not in STATUSES:
        raise EvidenceError(f"status must be one of {', '.join(STATUSES)}.")
    if not isinstance(notebook_receipt, Mapping):
        raise EvidenceError("notebook_receipt must be a JSON object.")
    body = {
        "evidence_version": EVIDENCE_VERSION,
        "engine": engine,
        "execution_id": execution_id,
        "run_date": run_date(started_at),
        "started_at": _utc_seconds(started_at).isoformat(),
        "published_at": _utc_seconds(published_at).isoformat(),
        "snapshot_date": snapshot_date,
        "platform_job_id": platform_job_id or None,
        "status": status,
        "files": {
            name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()} for name, data in files.items()
        },
        "notebook_receipt": {key: value for key, value in notebook_receipt.items() if key != "s3_evidence"},
    }
    return json.dumps(body, sort_keys=True, indent=2, default=str)


def _mask(text: str, secrets: list[str] | tuple[str, ...] = ()) -> str:
    for secret in sorted((value for value in secrets if value), key=len, reverse=True):
        text = text.replace(secret, "***").replace(json.dumps(secret)[1:-1], "***")
    return _JWT.sub("***", text)


def _detail(value: object) -> str:
    """A server-supplied code or message: printable, single-line, bounded, token shapes masked."""
    text = " ".join("".join(ch if ch.isprintable() else " " for ch in str(value)).split())
    text = _mask(text)
    return text if len(text) <= MAX_DETAIL_CHARS else _mask(text[: MAX_DETAIL_CHARS - 3]) + "..."


def _xml(text: object):
    """Parse a bounded XML response; None when it is not plain XML (DTDs and entities are refused)."""
    if not isinstance(text, str) or len(text) > MAX_XML_CHARS or "<!" in text:
        return None
    try:
        return ET.fromstring(text)
    except ET.ParseError:
        return None


def _child_text(element, name: str) -> str | None:
    """Text of the first descendant whose local name is name, with or without an XML namespace."""
    if element is None:
        return None
    for node in element.iter():
        if isinstance(node.tag, str) and node.tag.rsplit("}", 1)[-1] == name:
            return node.text
    return None


def _child(element, name: str):
    if element is None:
        return None
    for node in element.iter():
        if isinstance(node.tag, str) and node.tag.rsplit("}", 1)[-1] == name:
            return node
    return None


def _error_detail(text: object) -> str:
    """' (Code: Message)' from an S3 or STS XML error, or ''; never any other element (S3 can echo the request)."""
    root = _xml(text)
    code, message = _child_text(root, "Code"), _child_text(root, "Message")
    parts = [_detail(value) for value in (code, message) if value and value.strip()]
    return f" ({': '.join(parts)})" if parts else ""


def _post(http, url: str, data: dict, ca_bundle: str, what: str):
    try:
        return http.post(url, data=data, timeout=TIMEOUT_SECONDS, verify=ca_bundle)
    except Exception as error:  # Transport text can echo the request; report the type only.
        raise EvidenceError(f"The {what} request failed ({type(error).__name__}).") from None


def entra_token(http, writer: Mapping[str, str], ca_bundle: str) -> str:
    """Client-credentials token for the run-evidence app (aud = its own client ID)."""
    response = _post(
        http,
        f"{LOGIN_HOST}/{writer['tenant_id']}/oauth2/v2.0/token",
        {
            "grant_type": "client_credentials",
            "client_id": writer["client_id"],
            "client_secret": writer["client_secret"],
            "scope": f"{writer['client_id']}/.default",
        },
        ca_bundle,
        "Entra token",
    )
    try:
        body = response.json()
    except ValueError:  # A non-JSON body is reported by status alone.
        body = None
    body = body if isinstance(body, dict) else {}
    token = body.get("access_token")
    if response.status_code == 200 and isinstance(token, str) and len(token.strip()) >= MIN_SECRET_LENGTH:
        return token
    detail = []
    if isinstance(body.get("error"), str) and _ENTRA_ERROR.fullmatch(body["error"]):
        detail.append(body["error"])
    found = _AADSTS.search(str(body.get("error_description", "")))
    if found:
        detail.append(found.group(0))
    suffix = f" ({', '.join(detail)})" if detail else ""
    raise EvidenceError(f"Entra returned HTTP {response.status_code} without an access token{suffix}.")


def assume_role(http, endpoint: str, token: str, policy: str, ca_bundle: str) -> SessionCredentials:
    """RustFS STS AssumeRoleWithWebIdentity: 900-second credentials narrowed by the session policy."""
    response = _post(
        http,
        f"{endpoint}/",
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "WebIdentityToken": token,
            "DurationSeconds": str(DURATION_SECONDS),
            "Policy": policy,
        },
        ca_bundle,
        "STS",
    )
    text = getattr(response, "text", None)
    if response.status_code != 200:
        raise EvidenceError(f"STS AssumeRoleWithWebIdentity returned HTTP {response.status_code}{_error_detail(text)}.")
    credentials = _child(_xml(text), "Credentials")
    values = {
        name: _child_text(credentials, name)
        for name in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
    }
    if any(not isinstance(value, str) or not value.strip() for value in values.values()):
        raise EvidenceError("STS AssumeRoleWithWebIdentity returned HTTP 200 without complete credentials.")
    return SessionCredentials(
        access_key_id=values["AccessKeyId"].strip(),
        secret_access_key=values["SecretAccessKey"].strip(),
        session_token=values["SessionToken"].strip(),
        expiration=values["Expiration"].strip(),
    )


def _host(endpoint: str) -> str:
    """The Host header value botocore signs: lowercase host, port only when it is not the scheme default."""
    parts = urlsplit(endpoint)
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    if parts.port is not None and parts.port != {"http": 80, "https": 443}.get(parts.scheme):
        host = f"{host}:{parts.port}"
    return host


def _hmac(key: bytes, text: str) -> bytes:
    return hmac.new(key, text.encode("utf-8"), hashlib.sha256).digest()


def signed_put(  # pylint: disable=too-many-arguments,too-many-locals
    endpoint: str,
    region: str,
    bucket: str,
    key: str,
    *,
    body: bytes,
    credentials: SessionCredentials,
    when: datetime,
) -> tuple[str, dict[str, str]]:
    """URL and headers of a SigV4-signed (service s3) path-style, write-once PUT with a session token."""
    path = f"/{quote(bucket, safe='')}/{quote(key, safe='/~')}"
    amz_date = when.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {
        "Content-Type": "application/json",
        "Host": _host(endpoint),
        "If-None-Match": "*",
        "X-Amz-Content-SHA256": payload_hash,
        "X-Amz-Date": amz_date,
        "X-Amz-Security-Token": credentials.session_token,
    }
    canonical = sorted((name.lower(), " ".join(value.split())) for name, value in headers.items())
    signed_headers = ";".join(name for name, _ in canonical)
    canonical_request = "\n".join(
        ["PUT", path, "", *(f"{name}:{value}" for name, value in canonical), "", signed_headers, payload_hash]
    )
    scope = f"{amz_date[:8]}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()]
    )
    signing_key = ("AWS4" + credentials.secret_access_key).encode("utf-8")
    for part in (amz_date[:8], region, "s3", "aws4_request"):
        signing_key = _hmac(signing_key, part)
    signature = hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={credentials.access_key_id}/{scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )
    return f"{endpoint}{path}", headers


def put_object(  # pylint: disable=too-many-arguments
    http,
    endpoint: str,
    region: str,
    bucket: str,
    key: str,
    *,
    body: bytes,
    credentials: SessionCredentials,
    ca_bundle: str,
    when: datetime,
) -> None:
    """One write-once PUT; HTTP 200 is the only success, 412 means the object already exists."""
    url, headers = signed_put(endpoint, region, bucket, key, body=body, credentials=credentials, when=when)
    name = _RUN_PREFIX.sub("", key)
    try:
        response = http.put(url, data=body, headers=headers, timeout=TIMEOUT_SECONDS, verify=ca_bundle)
    except Exception as error:  # Transport text can echo the signed request; report the type only.
        raise EvidenceError(f"Uploading {name} failed ({type(error).__name__}).") from None
    if response.status_code == 412:
        raise EvidenceError(
            f"{name} already exists under this run's S3 prefix (HTTP 412); run evidence is write-once, so a reused "
            "EXECUTION_ID is refused."
        )
    if response.status_code != 200:
        raise EvidenceError(
            f"Uploading {name} returned HTTP {response.status_code}{_error_detail(getattr(response, 'text', None))}."
        )


def _endpoint(value: str) -> str:
    try:
        parts = urlsplit(value)
        problems = (
            parts.scheme != "https",
            not parts.hostname,
            parts.username is not None or parts.password is not None,
            parts.path not in ("", "/"),
            bool(parts.query or parts.fragment),
            parts.port is not None and not 0 < parts.port < 65536,
        )
    except (AttributeError, TypeError, ValueError):
        problems = (True,)
    if any(problems):
        raise EvidenceError("S3_ENDPOINT must be https://<host>[:<port>], without path, query or URL credentials.")
    return f"https://{parts.netloc}"


def check_writer(writer: Mapping[str, str]) -> Mapping[str, str]:
    """The run-evidence-writer secret, validated without echoing any of its values; notebooks call it at setup."""
    if (
        not isinstance(writer, Mapping)
        or set(writer) != set(SECRET_FIELDS)
        or any(not isinstance(value, str) or not value.strip() for value in writer.values())
        or not _GUID.fullmatch(writer["tenant_id"])
        or not _GUID.fullmatch(writer["client_id"])
    ):
        raise EvidenceError(
            f"The {SECRET_NAME} secret requires exactly {', '.join(SECRET_FIELDS)}, with GUID tenant and client IDs."
        )
    return writer


def publish_run_evidence(  # pylint: disable=too-many-arguments,too-many-locals
    http,
    writer: Mapping[str, str],
    *,
    endpoint: str,
    region: str,
    bucket: str,
    ca_bundle: str,
    engine: str,
    execution_id: str,
    started_at: datetime,
    snapshot_date: str,
    platform_job_id: str | None,
    status: str,
    files: Mapping[str, str],
    notebook_receipt: Mapping,
    remember: Callable[[str], object],
    scan: Callable[[str, str], object],
    now: Callable[[], datetime] | None = None,
) -> dict:
    """Upload the run's files then receipt.json, write-once; return the s3_evidence block for the notebook receipt."""
    now = now or (lambda: datetime.now(timezone.utc))
    check_writer(writer)
    known = [writer["client_secret"]]
    remember(writer["client_secret"])
    endpoint = _endpoint(endpoint)
    if not isinstance(region, str) or not _REGION.fullmatch(region):
        raise EvidenceError("S3_REGION must be an explicit lowercase region.")
    if not isinstance(bucket, str) or not _BUCKET.fullmatch(bucket):
        raise EvidenceError("S3_BUCKET is not a valid bucket name.")
    prefix = run_prefix(engine, started_at, execution_id)
    if not files or any(name not in EVIDENCE_FILES or not isinstance(text, str) for name, text in files.items()):
        raise EvidenceError(f"files must map some of {', '.join(EVIDENCE_FILES)} to their published text.")
    bodies = {name: files[name].encode("utf-8") for name in EVIDENCE_FILES if name in files}
    receipt = receipt_text(
        engine=engine,
        execution_id=execution_id,
        started_at=started_at,
        published_at=now(),
        snapshot_date=snapshot_date,
        platform_job_id=platform_job_id,
        status=status,
        files=bodies,
        notebook_receipt=notebook_receipt,
    )
    for name in bodies:
        scan(files[name], f"the S3 evidence file {name}")
    scan(receipt, "the S3 evidence receipt")
    bodies[RECEIPT_FILE] = receipt.encode("utf-8")
    uri = f"s3://{bucket}/{prefix}"
    written: list[str] = []
    try:
        token = entra_token(http, writer, ca_bundle)
        known.append(token)
        remember(token)
        credentials = assume_role(http, endpoint, token, session_policy(bucket, prefix), ca_bundle)
        known.extend((credentials.access_key_id, credentials.secret_access_key, credentials.session_token))
        for value in known[-3:]:
            remember(value)
        for name, body in bodies.items():
            put_object(
                http,
                endpoint,
                region,
                bucket,
                prefix + name,
                body=body,
                credentials=credentials,
                ca_bundle=ca_bundle,
                when=now(),
            )
            written.append(name)
    except Exception as error:  # Only EvidenceError text is reported; anything else by its type.
        reason = str(error) if isinstance(error, EvidenceError) else f"Publishing failed ({type(error).__name__})."
        raise EvidenceError(
            _mask(
                f"{reason} Written before the failure: {', '.join(written) or 'nothing'}; this run's "
                f"{RECEIPT_FILE} was not written under {uri}.",
                known,
            )
        ) from None
    return {
        "uri": uri,
        "files": written,
        "receipt_sha256": hashlib.sha256(bodies[RECEIPT_FILE]).hexdigest(),
    }

"""Tests for lineage/run_evidence.py: the write-once S3 run-evidence publisher both notebooks ship in their payload.

EvidenceServer (tests/evidence_support.py) stands in for Entra, the RustFS STS and S3. The SigV4 signer is checked
against botocore's, which the server also uses to verify every PUT; real-server behaviour is in the release notes.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json

import pytest
import requests

from lineage import run_evidence as rev
from tests.evidence_support import (
    ACCESS_KEY_ID,
    CLIENT_ID,
    CLIENT_SECRET,
    CREDENTIALS_XML,
    ENTRA_TOKEN,
    SECRET_ACCESS_KEY,
    SECRETS,
    SESSION_TOKEN,
    TENANT_ID,
    WRITER,
    EvidenceServer,
    Response,
    botocore_authorization,
    s3_error,
    sts_error,
)

ENDPOINT = "https://rustfs.example.test:9000"
BUCKET = "fabric-inventory-demo"
REGION = "us-east-1"
CA_BUNDLE = "C:/bundle/ca.pem"
STARTED = datetime(2026, 9, 1, 23, 30, 5, 123456, tzinfo=timezone(timedelta(hours=-2)))
PUBLISHED = datetime(2026, 9, 2, 2, 0, 0, tzinfo=timezone.utc)
EXECUTION_ID = "6f1c2b8e-0d4a-4c3e-9a7b-1e2f3a4b5c6d"
PREFIX = f"run-evidence/v1/engine=polars/run_date=2026-09-02/execution_id={EXECUTION_ID}/"
FILES = {
    "dbt/manifest.json": '{"nodes": {}}',
    "dbt/run_results.json": '{"results": ["ok \\u00e9"]}',
    "dbt/catalog.json": '{"nodes": {"model": "caf\u00e9"}}',
    "openlineage/events.json": '[{"eventType": "COMPLETE"}]',
}
ORDER = [*FILES, "receipt.json"]
NOTEBOOK_RECEIPT = {"execution_id": EXECUTION_ID, "counts": {"silver": 144}, "s3_evidence": {"stale": True}}
CREDENTIALS = rev.SessionCredentials(ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN, "2026-09-02T02:15:00Z")


class Recorder:
    """remember() and scan() of a notebook, recording into one timeline shared with the server's calls."""

    def __init__(self, server: EvidenceServer, refuse: str | None = None) -> None:
        self.server, self.refuse = server, refuse
        self.remembered: list[str] = []
        self.scanned: list[tuple[str, int]] = []

    def remember(self, value: str) -> None:
        """Record a secret the notebook must mask from now on."""
        self.remembered.append(value)

    def scan(self, text: str, label: str) -> str:
        """Record the scan and when it happened relative to the server's calls; optionally refuse one label."""
        self.scanned.append((label, len(self.server.calls)))
        if self.refuse and self.refuse in label:
            raise PermissionError(f"Refusing to write {label}: it contains secret material.")
        return text


def publish(server: EvidenceServer, recorder: Recorder | None = None, **changes) -> dict:
    """publish_run_evidence with the module's documented arguments; any keyword can be overridden."""
    recorder = recorder or Recorder(server)
    writer = changes.pop("writer", dict(WRITER))
    arguments = {
        "endpoint": ENDPOINT,
        "region": REGION,
        "bucket": BUCKET,
        "ca_bundle": CA_BUNDLE,
        "engine": "polars",
        "execution_id": EXECUTION_ID,
        "started_at": STARTED,
        "snapshot_date": "2026-09-01",
        "platform_job_id": "job-77",
        "status": "succeeded",
        "files": dict(FILES),
        "notebook_receipt": NOTEBOOK_RECEIPT,
        "remember": recorder.remember,
        "scan": recorder.scan,
        "now": lambda: PUBLISHED,
    } | changes
    return rev.publish_run_evidence(server, writer, **arguments)


@pytest.fixture(name="server")
def server_fixture() -> EvidenceServer:
    """A fresh stand-in for Entra, STS and the bucket."""
    return EvidenceServer(ENDPOINT, BUCKET, REGION)


def _assert_no_secret(text: str) -> None:
    for secret in SECRETS:
        assert secret not in text and json.dumps(secret)[1:-1] not in text, text


def _puts(server: EvidenceServer) -> list[str]:
    return [name for kind, name in server.calls if kind == "put"]


# --- SigV4 ------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("endpoint", "host"),
    [
        ("https://rustfs.example.test:9000", "rustfs.example.test:9000"),
        ("https://RustFS.Example.test:9000", "rustfs.example.test:9000"),
        ("https://s3.example.test", "s3.example.test"),
        ("https://s3.example.test:443", "s3.example.test"),
        ("https://10.0.0.4:9000", "10.0.0.4:9000"),
    ],
)
@pytest.mark.parametrize(
    "key",
    [
        PREFIX + "dbt/manifest.json",
        PREFIX + "receipt.json",
        "run-evidence/v1/engine=spark/run_date=2026-09-02/execution_id=a.b_c-d~e/openlineage/events.json",
    ],
)
def test_signature_equals_botocore_s3_sigv4(endpoint: str, host: str, key: str) -> None:
    """Same Authorization as botocore's S3 signer for the same PUT, session token and If-None-Match."""
    body = json.dumps({"key": key}).encode("utf-8")
    url, headers = rev.signed_put(endpoint, REGION, BUCKET, key, body=body, credentials=CREDENTIALS, when=PUBLISHED)
    assert headers["Host"] == host
    assert url == f"{endpoint}/{BUCKET}/{key.replace('=', '%3D')}"
    assert headers["Authorization"] == botocore_authorization(url, headers, body, REGION)
    assert headers["Authorization"].startswith(
        f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}/20260902/{REGION}/s3/aws4_request, "
        "SignedHeaders=content-type;host;if-none-match;x-amz-content-sha256;x-amz-date;x-amz-security-token, "
    )
    assert headers["If-None-Match"] == "*" and headers["X-Amz-Security-Token"] == SESSION_TOKEN
    assert headers["X-Amz-Content-SHA256"] == hashlib.sha256(body).hexdigest()


def test_signature_uses_the_utc_time_and_differs_per_region_and_body() -> None:
    """X-Amz-Date is UTC whatever the clock's zone; the region and the body hash are part of the signature."""
    when = datetime(2026, 9, 2, 4, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    key, body = PREFIX + "receipt.json", b"{}"
    url, headers = rev.signed_put(ENDPOINT, REGION, BUCKET, key, body=body, credentials=CREDENTIALS, when=when)
    assert headers["X-Amz-Date"] == "20260902T020000Z"
    assert headers["Authorization"] == botocore_authorization(url, headers, body, REGION)
    other_region = rev.signed_put(ENDPOINT, "eu-west-1", BUCKET, key, body=body, credentials=CREDENTIALS, when=when)
    other_body = rev.signed_put(ENDPOINT, REGION, BUCKET, key, body=b"[]", credentials=CREDENTIALS, when=when)
    signatures = {headers["Authorization"], other_region[1]["Authorization"], other_body[1]["Authorization"]}
    assert len(signatures) == 3


def test_credentials_never_show_in_their_repr() -> None:
    """A credential object that reaches a log or an error shows only its expiry."""
    text = repr(CREDENTIALS) + str(CREDENTIALS)
    _assert_no_secret(text)
    assert "2026-09-02T02:15:00Z" in text


# --- layout, receipt and the successful publication -------------------------------------------------------------


def test_run_prefix_uses_the_utc_date_of_the_start() -> None:
    """23:30 at UTC-2 is the next UTC day; the prefix always ends with a slash."""
    assert rev.run_prefix("polars", STARTED, EXECUTION_ID) == PREFIX
    assert rev.run_prefix("spark", datetime(2026, 9, 1, 0, 0, tzinfo=timezone.utc), "x").endswith(
        "engine=spark/run_date=2026-09-01/execution_id=x/"
    )


def test_evidence_files_keep_the_upload_order_and_only_what_was_published() -> None:
    """dbt files in manifest, run_results, catalog order, then the lineage file; absent ones are left out."""
    assert list(rev.evidence_files({"catalog.json": "c", "manifest.json": "m"}, "l")) == [
        "dbt/manifest.json",
        "dbt/catalog.json",
        "openlineage/events.json",
    ]
    assert rev.evidence_files({"run_results.json": "r"}, None) == {"dbt/run_results.json": "r"}
    with pytest.raises(rev.EvidenceError, match="Unknown dbt evidence files"):
        rev.evidence_files({"profiles.yml": "x"}, None)


def test_successful_publication(server: EvidenceServer) -> None:  # pylint: disable=too-many-locals
    """Token, STS, then every file in order and receipt.json last; bytes, hashes and the returned block agree."""
    recorder = Recorder(server)
    evidence = publish(server, recorder)
    assert server.calls == [("token", ""), ("sts", ""), *(("put", name) for name in ORDER)]
    assert not server.violations and set(server.ca_bundles) == {CA_BUNDLE}
    assert server.allowed_prefix() == PREFIX
    stored = server.files()
    assert list(stored) == ORDER
    assert all(stored[name] == text.encode("utf-8") for name, text in FILES.items())
    receipt = json.loads(stored["receipt.json"])
    assert stored["receipt.json"].decode("utf-8") == json.dumps(receipt, sort_keys=True, indent=2)
    assert receipt == {
        "evidence_version": 1,
        "engine": "polars",
        "execution_id": EXECUTION_ID,
        "run_date": "2026-09-02",
        "started_at": "2026-09-02T01:30:05+00:00",
        "published_at": "2026-09-02T02:00:00+00:00",
        "snapshot_date": "2026-09-01",
        "platform_job_id": "job-77",
        "status": "succeeded",
        "files": {
            name: {"bytes": len(text.encode("utf-8")), "sha256": hashlib.sha256(text.encode("utf-8")).hexdigest()}
            for name, text in FILES.items()
        },
        "notebook_receipt": {"execution_id": EXECUTION_ID, "counts": {"silver": 144}},
    }
    assert evidence == {
        "uri": f"s3://{BUCKET}/{PREFIX}",
        "files": ORDER,
        "receipt_sha256": hashlib.sha256(stored["receipt.json"]).hexdigest(),
    }
    assert recorder.remembered == [CLIENT_SECRET, ENTRA_TOKEN, ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN]
    _assert_no_secret(json.dumps(evidence) + b"".join(stored.values()).decode("utf-8"))


def test_session_policy_allows_only_putobject_under_this_run(server: EvidenceServer) -> None:
    """The STS request narrows the credential to s3:PutObject on bucket/prefix*, nothing else."""
    publish(server)
    assert server.policies == [
        {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [f"arn:aws:s3:::{BUCKET}/{PREFIX}*"]}
            ],
        }
    ]


def test_a_failed_run_uploads_only_what_it_has(server: EvidenceServer) -> None:
    """Status failed with only manifest.json: that file, then the receipt."""
    evidence = publish(server, status="failed", files={"dbt/manifest.json": "{}"}, platform_job_id=None)
    assert evidence["files"] == ["dbt/manifest.json", "receipt.json"]
    receipt = json.loads(server.files()["receipt.json"])
    assert receipt["status"] == "failed" and list(receipt["files"]) == ["dbt/manifest.json"]
    assert receipt["platform_job_id"] is None


def test_every_text_is_scanned_before_the_first_request(server: EvidenceServer) -> None:
    """The caller's scan sees each file and the receipt, all before any network call."""
    recorder = Recorder(server)
    publish(server, recorder)
    assert recorder.scanned == [
        *((f"the S3 evidence file {name}", 0) for name in FILES),
        ("the S3 evidence receipt", 0),
    ]


@pytest.mark.parametrize("refused", ["dbt/catalog.json", "receipt"])
def test_a_refused_scan_sends_nothing(server: EvidenceServer, refused: str) -> None:
    """A file or receipt the scan refuses stops the publication before Entra is even asked."""
    with pytest.raises(PermissionError, match="Refusing to write"):
        publish(server, Recorder(server, refuse=refused))
    assert not server.calls


def test_the_same_execution_id_cannot_overwrite(server: EvidenceServer) -> None:
    """A second publication of the run is refused by If-None-Match (HTTP 412) on its first file; nothing changes."""
    publish(server)
    before = dict(server.objects)
    with pytest.raises(rev.EvidenceError) as raised:
        publish(server, files={"dbt/manifest.json": '{"other": 1}'})
    message = str(raised.value)
    assert message.startswith("dbt/manifest.json already exists under this run's S3 prefix (HTTP 412)")
    assert "reused EXECUTION_ID is refused" in message
    assert message.endswith(_failure_tail([]))
    assert server.objects == before and _puts(server)[-1] == "dbt/manifest.json"


# --- failures: run stops, nothing after the failure, no secret in any message ---------------------------------


TOKEN_FAILURES = {
    "rejected-secret": (
        Response(
            401,
            body={
                "error": "invalid_client",
                "error_description": f"AADSTS7000215: Invalid client secret provided: {CLIENT_SECRET}. Trace ID: x",
            },
        ),
        "Entra returned HTTP 401 without an access token (invalid_client, AADSTS7000215).",
    ),
    "no-token": (Response(200, body={"token_type": "Bearer"}), "Entra returned HTTP 200 without an access token."),
    "short-token": (Response(200, body={"access_token": "abc"}), "Entra returned HTTP 200 without an access token."),
    "not-json": (Response(502, text="<html>gateway</html>"), "Entra returned HTTP 502 without an access token."),
    "odd-error": (
        Response(400, body={"error": f"bad {CLIENT_SECRET}", "error_description": "no code"}),
        "Entra returned HTTP 400 without an access token.",
    ),
    "transport": (
        requests.ConnectionError(f"POST https://login/?client_secret={CLIENT_SECRET} failed"),
        "The Entra token request failed (ConnectionError).",
    ),
}
STS_FAILURES = {
    "rejected-token": (
        Response(400, sts_error("InvalidIdentityToken", f"token {ENTRA_TOKEN} audience mismatch")),
        "STS AssumeRoleWithWebIdentity returned HTTP 400 (InvalidIdentityToken: token *** audience mismatch).",
    ),
    "access-denied": (
        Response(403, sts_error("AccessDenied", "Policy not allowed")),
        "STS AssumeRoleWithWebIdentity returned HTTP 403 (AccessDenied: Policy not allowed).",
    ),
    "not-xml": (Response(503, "Service Unavailable"), "STS AssumeRoleWithWebIdentity returned HTTP 503."),
    "no-session-token": (
        Response(200, CREDENTIALS_XML.replace(f"<SessionToken>{SESSION_TOKEN}</SessionToken>", "")),
        "STS AssumeRoleWithWebIdentity returned HTTP 200 without complete credentials.",
    ),
    "entity": (
        Response(200, '<!DOCTYPE x [<!ENTITY e "y">]>' + CREDENTIALS_XML.split("?>", 1)[1]),
        "STS AssumeRoleWithWebIdentity returned HTTP 200 without complete credentials.",
    ),
    "transport": (requests.Timeout(f"read timed out for {ENTRA_TOKEN}"), "The STS request failed (Timeout)."),
}


def _failure_tail(written: list[str]) -> str:
    return (
        f" Written before the failure: {', '.join(written) or 'nothing'}; this run's receipt.json was not written "
        f"under s3://{BUCKET}/{PREFIX}."
    )


@pytest.mark.parametrize("case", sorted(TOKEN_FAILURES))
def test_entra_failures_stop_before_sts(server: EvidenceServer, case: str) -> None:
    """Only the status and Entra/AADSTS codes are reported; the response's free text never is."""
    server.token_reply, reason = TOKEN_FAILURES[case]
    with pytest.raises(rev.EvidenceError) as raised:
        publish(server)
    assert str(raised.value) == reason + _failure_tail([])
    assert server.calls == [("token", "")] and not server.objects
    _assert_no_secret(str(raised.value) + repr(raised.value))


@pytest.mark.parametrize("case", sorted(STS_FAILURES))
def test_sts_failures_stop_before_any_upload(server: EvidenceServer, case: str) -> None:
    """STS errors report the status and the XML Code and Message, masked; a token echoed back is hidden."""
    server.sts_reply, reason = STS_FAILURES[case]
    with pytest.raises(rev.EvidenceError) as raised:
        publish(server)
    assert str(raised.value) == reason + _failure_tail([])
    assert server.calls == [("token", ""), ("sts", "")] and not server.objects
    _assert_no_secret(str(raised.value))


@pytest.mark.parametrize(
    ("failing", "reply", "reason"),
    [
        (
            "dbt/run_results.json",
            Response(403, s3_error("AccessDenied", "Access Denied.", key=f"x?X-Amz-Security-Token={SESSION_TOKEN}")),
            "Uploading dbt/run_results.json returned HTTP 403 (AccessDenied: Access Denied.).",
        ),
        (
            "dbt/manifest.json",
            Response(412, s3_error("PreconditionFailed", "At least one precondition failed.")),
            "dbt/manifest.json already exists under this run's S3 prefix (HTTP 412); run evidence is write-once, so "
            "a reused EXECUTION_ID is refused.",
        ),
        (
            "openlineage/events.json",
            Response(500, s3_error("InternalError", f"backend said {SECRET_ACCESS_KEY} and {ACCESS_KEY_ID}")),
            "Uploading openlineage/events.json returned HTTP 500 (InternalError: backend said *** and ***).",
        ),
        ("receipt.json", Response(503, "<html>busy</html>"), "Uploading receipt.json returned HTTP 503."),
        (
            "dbt/catalog.json",
            requests.ConnectionError(f"PUT {ENDPOINT}/x Authorization: AWS4-HMAC-SHA256 Credential={ACCESS_KEY_ID}"),
            "Uploading dbt/catalog.json failed (ConnectionError).",
        ),
        ("receipt.json", Response(204), "Uploading receipt.json returned HTTP 204."),
    ],
)
def test_upload_failures_stop_at_the_failing_file(
    server: EvidenceServer, failing: str, reply: Response | Exception, reason: str
) -> None:
    """Nothing is attempted after a failed PUT, so receipt.json exists only when every file before it does."""
    server.put_replies[failing] = reply
    with pytest.raises(rev.EvidenceError) as raised:
        publish(server)
    written = ORDER[: ORDER.index(failing)]
    assert str(raised.value) == reason + _failure_tail(written)
    assert _puts(server) == [*written, failing]
    assert list(server.files()) == written and "receipt.json" not in server.files()
    _assert_no_secret(str(raised.value))


def test_an_unexpected_error_is_reported_by_type_only(server: EvidenceServer) -> None:
    """A bug-shaped exception carrying credential text is reported by its type alone."""
    recorder = Recorder(server)

    def remember(value: str) -> None:
        if value == SESSION_TOKEN:
            raise ValueError(f"cannot remember {value}")
        recorder.remember(value)

    with pytest.raises(rev.EvidenceError) as raised:
        publish(server, recorder, remember=remember)
    assert str(raised.value) == "Publishing failed (ValueError)." + _failure_tail([])
    assert not _puts(server)


def test_error_details_are_bounded_single_line_and_only_code_and_message() -> None:
    """Other XML elements (S3 echoes Key, Resource, the request) never reach the message; DTDs are refused."""
    long = "x" * 500
    detail = rev._error_detail(  # pylint: disable=protected-access
        f"<Error><Code>Slow\nDown</Code><Message>{long}</Message><Resource>/{CLIENT_SECRET}</Resource></Error>"
    )
    assert detail.startswith(" (Slow Down: xxx") and detail.endswith("...)") and len(detail) < 230
    assert CLIENT_SECRET not in detail
    assert rev._error_detail("<!DOCTYPE e><Error><Code>A</Code></Error>") == ""  # pylint: disable=protected-access


# --- validation before any request --------------------------------------------------------------------------


WRITER_PROBLEMS = {
    "missing-field": {"tenant_id": TENANT_ID, "client_id": CLIENT_ID},
    "extra-field": WRITER | {"scope": "x"},
    "tenant-not-guid": WRITER | {"tenant_id": "contoso.onmicrosoft.com"},
    "client-not-guid": WRITER | {"client_id": "run-evidence-writer"},
    "blank-secret": WRITER | {"client_secret": "  "},
    "not-a-mapping": [CLIENT_SECRET],
}


@pytest.mark.parametrize("case", sorted(WRITER_PROBLEMS))
def test_writer_secret_is_validated_without_echoing_it(server: EvidenceServer, case: str) -> None:
    """A malformed run-evidence-writer secret names the required fields, never its values; nothing is sent."""
    recorder = Recorder(server)
    with pytest.raises(rev.EvidenceError, match="requires exactly client_id, client_secret, tenant_id") as raised:
        publish(server, recorder, writer=WRITER_PROBLEMS[case])
    _assert_no_secret(str(raised.value))
    assert not server.calls and not recorder.remembered and not recorder.scanned
    assert rev.check_writer(dict(WRITER)) == WRITER


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"endpoint": "http://rustfs.example.test:9000"}, "S3_ENDPOINT must be https"),
        ({"endpoint": "https://user:pw@rustfs.example.test"}, "without path, query or URL credentials"),
        ({"endpoint": "https://rustfs.example.test/bucket"}, "without path, query or URL credentials"),
        ({"endpoint": "https://rustfs.example.test:99999"}, "S3_ENDPOINT must be https"),
        ({"region": "US-EAST-1"}, "explicit lowercase region"),
        ({"bucket": "Bad_Bucket"}, "not a valid bucket name"),
        ({"engine": "duckdb"}, "engine must be one of spark, polars"),
        ({"execution_id": "../other-run"}, "safe path segment"),
        ({"started_at": datetime(2026, 9, 1, 12, 0)}, "timezone-aware"),
        ({"files": {}}, "files must map some of"),
        ({"files": {"profiles.yml": "x"}}, "files must map some of"),
        ({"files": {"dbt/manifest.json": b"{}"}}, "files must map some of"),
        ({"status": "partial"}, "status must be one of succeeded, failed"),
        ({"notebook_receipt": ["not", "a", "dict"]}, "notebook_receipt must be a JSON object"),
    ],
)
def test_invalid_arguments_fail_before_any_request(server: EvidenceServer, change: dict, message: str) -> None:
    """Every argument is checked before the first network call."""
    recorder = Recorder(server)
    with pytest.raises(rev.EvidenceError, match=message):
        publish(server, recorder, **change)
    assert not server.calls and not recorder.scanned

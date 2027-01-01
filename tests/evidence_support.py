"""Local stand-ins for the endpoints lineage/run_evidence.py talks to: Entra, the RustFS STS and S3 PUTs.

EvidenceServer has requests' post/put signature. Like the real services it checks the client-credentials form, the
web-identity token, the session policy's prefix (HTTP 403 outside it), the session token, the body hash and the SigV4
signature (recomputed with botocore), and it keeps objects write-once only when the PUT says If-None-Match: * (HTTP 412
then). It proves nothing about real Entra or RustFS; see the real-server notes of release v2.5.0.
"""

# pylint: disable=too-many-instance-attributes

from datetime import datetime, timezone
import hashlib
import json
from unittest import mock
from urllib.parse import unquote, urlsplit

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
import requests

LOGIN_HOST = "https://login.microsoftonline.com"
TENANT_ID = "8a1c2d3e-4f50-4617-8899-aabbccddeeff"
CLIENT_ID = "0f1e2d3c-4b5a-4697-8877-665544332211"
CLIENT_SECRET = "writer-Secret~value.0123456789"
WRITER = {"tenant_id": TENANT_ID, "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET}
ENTRA_TOKEN = "eyJhbGciOiJSUzI1NiJ9.eyJhdWQiOiJ3cml0ZXIifQ.ZW50cmEtc2lnbmF0dXJlLXZhbHVl"
ACCESS_KEY_ID = "STSEVIDENCEKEY000001"
SECRET_ACCESS_KEY = "sts-evidence-secret-key-0123456789abcdef"
SESSION_TOKEN = "sts-evidence-session-token-ABCDEFGHIJKLMNOP"
# Every value that must never appear in a message, an output file, a receipt or the notebook exit value.
SECRETS = (CLIENT_SECRET, ENTRA_TOKEN, ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN)
CREDENTIALS_XML = f"""<?xml version="1.0" encoding="UTF-8"?>
<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleWithWebIdentityResult>
    <Credentials>
      <AccessKeyId>{ACCESS_KEY_ID}</AccessKeyId>
      <SecretAccessKey>{SECRET_ACCESS_KEY}</SecretAccessKey>
      <SessionToken>{SESSION_TOKEN}</SessionToken>
      <Expiration>2026-01-01T00:15:00Z</Expiration>
    </Credentials>
  </AssumeRoleWithWebIdentityResult>
</AssumeRoleWithWebIdentityResponse>"""


def sts_error(code: str, message: str) -> str:
    """An STS ErrorResponse body."""
    return (
        '<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type>'
        f"<Code>{code}</Code><Message>{message}</Message></Error><RequestId>1</RequestId></ErrorResponse>"
    )


def s3_error(code: str, message: str, key: str = "") -> str:
    """An S3 Error body; S3 can echo the key and the request, so only Code and Message may be reported."""
    return f"<Error><Code>{code}</Code><Message>{message}</Message><Key>{key}</Key><RequestId>2</RequestId></Error>"


def botocore_authorization(url: str, headers: dict[str, str], body: bytes, region: str) -> str:
    """The Authorization header botocore's S3 SigV4 signer computes for the same request and X-Amz-Date.

    botocore derives Host from the URL and adds the date, session token and payload hash itself, so a wrong value of
    any of those in `headers` yields a different signature.
    """
    when = datetime.strptime(headers["X-Amz-Date"], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    derived = ("Authorization", "Host", "X-Amz-Date", "X-Amz-Security-Token", "X-Amz-Content-SHA256")
    request = AWSRequest(
        method="PUT",
        url=url,
        data=body,
        headers={name: value for name, value in headers.items() if name not in derived},
    )
    signer = S3SigV4Auth(Credentials(ACCESS_KEY_ID, SECRET_ACCESS_KEY, SESSION_TOKEN), "s3", region)
    with mock.patch("botocore.auth.get_current_datetime", return_value=when.replace(tzinfo=None)):
        signer.add_auth(request)
    return request.headers["Authorization"]


class Response:  # pylint: disable=too-few-public-methods
    """requests.Response stand-in: status_code, text and json()."""

    def __init__(self, status_code: int, text: str = "", body=None) -> None:
        self.status_code, self.text, self.body = status_code, text, body

    def json(self):
        """The JSON body, or ValueError like requests' JSONDecodeError."""
        if self.body is None:
            raise ValueError("Expecting value: line 1 column 1 (char 0)")
        return self.body


class EvidenceServer:
    """Entra token endpoint + RustFS STS + S3 bucket, recording every call in order."""

    def __init__(self, endpoint: str, bucket: str, region: str = "us-east-1") -> None:
        self.endpoint, self.bucket, self.region = endpoint, bucket, region
        self.objects: dict[str, bytes] = {}
        self.calls: list[tuple[str, str]] = []
        self.policies: list[dict] = []
        self.ca_bundles: list[str] = []
        self.violations: list[str] = []
        self.token_reply: Response | Exception | None = None
        self.sts_reply: Response | Exception | None = None
        # Evidence file name (relative to the run prefix) -> forced reply for its PUT.
        self.put_replies: dict[str, Response | Exception] = {}

    def _violation(self, text: str) -> AssertionError:
        self.violations.append(text)
        return AssertionError(text)

    @staticmethod
    def _reply(reply: Response | Exception) -> Response:
        if isinstance(reply, Exception):
            raise reply
        return reply

    def handles(self, url: str) -> bool:
        """Whether a POST is for this server (Entra or STS) rather than another service the notebook calls."""
        return url.startswith(LOGIN_HOST) or url == f"{self.endpoint}/"

    def post(self, url: str, *, data: dict, timeout, verify) -> Response:
        """Entra client-credentials token or STS AssumeRoleWithWebIdentity."""
        if not timeout or not isinstance(verify, str):
            raise self._violation(f"POST {url} without a timeout and the notebook's CA bundle")
        self.ca_bundles.append(verify)
        if url == f"{LOGIN_HOST}/{TENANT_ID}/oauth2/v2.0/token":
            self.calls.append(("token", ""))
            expected = {
                "grant_type": "client_credentials",
                "client_id": CLIENT_ID,
                "client_secret": CLIENT_SECRET,
                "scope": f"{CLIENT_ID}/.default",
            }
            if data != expected:
                raise self._violation(f"Unexpected Entra form fields {sorted(data)}")
            if self.token_reply is not None:
                return self._reply(self.token_reply)
            return Response(200, body={"token_type": "Bearer", "expires_in": 3599, "access_token": ENTRA_TOKEN})
        if url == f"{self.endpoint}/":
            self.calls.append(("sts", ""))
            if (data.get("Action"), data.get("Version"), data.get("DurationSeconds")) != (
                "AssumeRoleWithWebIdentity",
                "2011-06-15",
                "900",
            ) or set(data) != {"Action", "Version", "WebIdentityToken", "DurationSeconds", "Policy"}:
                raise self._violation(f"Unexpected STS form {sorted(data)}")
            self.policies.append(json.loads(data["Policy"]))
            if self.sts_reply is not None:
                return self._reply(self.sts_reply)
            if data["WebIdentityToken"] != ENTRA_TOKEN:
                return Response(400, sts_error("InvalidIdentityToken", "token rejected"))
            return Response(200, CREDENTIALS_XML)
        raise self._violation(f"Unexpected POST {url}")

    def allowed_prefix(self) -> str | None:
        """The object prefix the latest session policy allows PutObject on, as a key without the bucket."""
        if not self.policies:
            return None
        (statement,) = self.policies[-1]["Statement"]
        (resource,) = statement["Resource"]
        if statement != {"Effect": "Allow", "Action": ["s3:PutObject"], "Resource": [resource]}:
            return None
        bucket, _, prefix = resource.removeprefix("arn:aws:s3:::").partition("/")
        return prefix.removesuffix("*") if bucket == self.bucket and resource.endswith("/*") else None

    def put(  # pylint: disable=too-many-return-statements
        self, url: str, *, data: bytes, headers: dict[str, str], timeout, verify
    ) -> Response:
        """A path-style PutObject with the session credentials."""
        if not timeout or not isinstance(verify, str):
            raise self._violation(f"PUT {url} without a timeout and the notebook's CA bundle")
        self.ca_bundles.append(verify)
        parts = urlsplit(url)
        bucket, _, key = unquote(parts.path).lstrip("/").partition("/")
        prefix = self.allowed_prefix()
        name = key[len(prefix) :] if prefix and key.startswith(prefix) else key
        self.calls.append(("put", name))
        if f"{parts.scheme}://{parts.netloc}" != self.endpoint or bucket != self.bucket:
            raise self._violation(f"PUT outside the evidence bucket: {url}")
        if name in self.put_replies:
            return self._reply(self.put_replies[name])
        if headers.get("X-Amz-Security-Token") != SESSION_TOKEN:
            return Response(403, s3_error("InvalidToken", "The provided token is malformed or otherwise invalid."))
        if headers.get("X-Amz-Content-SHA256") != hashlib.sha256(data).hexdigest():
            return Response(400, s3_error("XAmzContentSHA256Mismatch", "The provided hash does not match."))
        if headers.get("Authorization") != botocore_authorization(url, headers, data, self.region):
            return Response(403, s3_error("SignatureDoesNotMatch", "The signature does not match.", key))
        if prefix is None or not key.startswith(prefix):
            return Response(403, s3_error("AccessDenied", "Access Denied.", key))
        if key in self.objects and headers.get("If-None-Match") == "*":
            return Response(412, s3_error("PreconditionFailed", "At least one precondition failed.", key))
        self.objects[key] = data
        return Response(200)

    def files(self) -> dict[str, bytes]:
        """Stored objects by name relative to the run prefix the latest session policy allowed."""
        prefix = self.allowed_prefix() or ""
        return {key[len(prefix) :]: data for key, data in self.objects.items() if key.startswith(prefix)}


# The order both notebooks copy their Lakehouse outputs in; receipt.json always follows them.
EVIDENCE_ORDER = ("dbt/manifest.json", "dbt/run_results.json", "dbt/catalog.json", "openlineage/events.json")


def _existing(server: EvidenceServer, prefix: str) -> None:
    server.objects[prefix + "dbt/manifest.json"] = b"older"


def _receipt_denied(server: EvidenceServer, _prefix: str) -> None:
    server.put_replies["receipt.json"] = Response(403, s3_error("AccessDenied", "Access Denied.", "k"))


def _sts_echo(server: EvidenceServer, _prefix: str) -> None:
    server.sts_reply = Response(400, sts_error("InvalidIdentityToken", f"token {ENTRA_TOKEN} rejected"))


def _token_denied(server: EvidenceServer, _prefix: str) -> None:
    body = {"error": "invalid_client", "error_description": f"AADSTS7000215: Invalid client secret {CLIENT_SECRET}"}
    server.token_reply = Response(401, body=body)


def _catalog_unavailable(server: EvidenceServer, _prefix: str) -> None:
    reply = Response(503, s3_error("SlowDown", f"Reduce your request rate {ACCESS_KEY_ID}."))
    server.put_replies["dbt/catalog.json"] = reply


def _transport(server: EvidenceServer, _prefix: str) -> None:
    server.put_replies["dbt/manifest.json"] = requests.ConnectionError(f"reset while sending {SESSION_TOKEN}")


# case -> (arrange(server, run prefix), the reason the publisher reports, what it reports as written before failing)
S3_FAILURES = {
    "existing": (
        _existing,
        "dbt/manifest.json already exists under this run's S3 prefix (HTTP 412); run evidence is write-once",
        "nothing",
    ),
    "receipt-denied": (
        _receipt_denied,
        "Uploading receipt.json returned HTTP 403 (AccessDenied: Access Denied.)",
        ", ".join(EVIDENCE_ORDER),
    ),
    "sts-echo": (_sts_echo, "STS AssumeRoleWithWebIdentity returned HTTP 400 (InvalidIdentityToken: token", "nothing"),
    "token-denied": (
        _token_denied,
        "Entra returned HTTP 401 without an access token (invalid_client, AADSTS7000215).",
        "nothing",
    ),
    "catalog-unavailable": (
        _catalog_unavailable,
        "Uploading dbt/catalog.json returned HTTP 503 (SlowDown: Reduce your request rate ***.)",
        "dbt/manifest.json, dbt/run_results.json",
    ),
    "transport": (_transport, "Uploading dbt/manifest.json failed (ConnectionError).", "nothing"),
}


def check_s3_evidence(receipt: dict, server: EvidenceServer, uri: str, files: list[str]) -> dict:
    """Pop the notebook receipt's s3_evidence block and check it names what S3 holds; return the stored receipt.

    The stored receipt.json must carry the rest of the notebook receipt unchanged.
    """
    stored = server.files()
    digest = hashlib.sha256(stored["receipt.json"]).hexdigest()
    assert receipt.pop("s3_evidence") == {"uri": uri, "files": files, "receipt_sha256": digest}
    document = json.loads(stored["receipt.json"])
    assert document["notebook_receipt"] == json.loads(json.dumps(receipt, default=str))
    return document

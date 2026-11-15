"""Execute namespace, credentials, UTC and public-CA guards without contacting any service."""

import ast
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import ssl
from types import SimpleNamespace
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
import pyarrow as pa
import pytest

from .support import NOTEBOOK, Frame, execute


def test_notebook_template_shape() -> None:
    """The local template retains separate lines, stable IDs and no captured output."""
    notebook = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
    assert len({cell["id"] for cell in notebook["cells"]}) == len(notebook["cells"])
    for cell in notebook["cells"]:
        assert all(line.endswith("\n") for line in cell["source"][:-1]), cell["id"]
        if cell["cell_type"] == "code":
            assert cell["outputs"] == [] and cell["execution_count"] is None
            ast.parse("".join(cell["source"]), filename=cell["id"])


@pytest.mark.parametrize(
    "value", ["", None, "wrong", "0" * 32, str(uuid4()).upper(), "00000000-0000-0000-0000-000000000000"]
)
def test_execution_identity_is_explicit(helpers: dict, value: object) -> None:
    """Invalid or ambiguous execution identities cannot enter a commit."""
    with pytest.raises(ValueError):
        helpers["canonical_uuid"](value)


@pytest.mark.parametrize(
    "prefix",
    [
        None,
        False,
        "/",
        " ",
        "staging",
        "bronze",
        "outputs",
        "inputs/raw",
        "outputs/replenishment",
        "outputs/replenishment/medallion",
        "outputs/replenishment/medallion/",
        "outputs/replenishment/medallion/runs",
        "outputs/replenishment/medallion/../inputs",
        "outputs/replenishment/medallion/%2e%2e",
        "outputs\\replenishment\\medallion",
        "outputs/replenishment/medallion?x",
        "/outputs/replenishment/medallion",
        "outputs/",
        "/outputs",
        "outputs/runs",
        "outputs/takes/friendly-name",
        "outputs/bronze",
        "outputs/../inputs",
        "outputs%2Fbronze",
        "outputs?x",
    ],
)
def test_output_namespace_never_escapes(helpers: dict, prefix: object) -> None:
    """Only the exactly empty prefix can select the fixed bucket-root output layers."""
    with pytest.raises(ValueError):
        helpers["output_path"]("inventory-test-store", prefix, str(uuid4()))


def test_execution_id_never_changes_stable_output_path(helpers: dict) -> None:
    """Different caller UUIDs correlate commits, never allocate runs or friendly storage folders."""
    assert helpers["OUTPUT_PREFIX"] == ""
    for _ in range(3):
        assert helpers["output_path"]("inventory-test-store", "", str(uuid4())) == "s3://inventory-test-store"
    with pytest.raises(ValueError):
        helpers["output_path"]("inventory-test-store", "", "")


@pytest.mark.parametrize("bucket", ["", "ab", "UPPERCASE", "a.b.c", "s3://bucket", "bucket/path", "xn--invalid"])
def test_bucket_is_not_a_uri(helpers: dict, bucket: str) -> None:
    """Ambiguous authorities fail before storage access."""
    with pytest.raises(ValueError):
        helpers["output_path"](bucket, "", str(uuid4()))


@pytest.mark.parametrize(
    "relative",
    [
        "",
        None,
        "Files/staging/",
        "Files/staging/inventory",
        "Files/staging/20260901",
        "Files/staging/..",
        "Files/staging/%2e%2e",
        "Files/staging/*",
        "Files/staging?secret=x",
        "Files/staging#fragment",
        "Files\\staging",
        "Files//staging",
        "Files/landing",
        "Files/landing/inventory",
        "Files/landing/inventory/20260901",
        "Files/landing/inventory/2026/09/01",
        "Tables/ops/source",
        "Files/landing/inventory/..",
        "Files/landing/inventory/%2f",
        "Files/landing/inventory/20260901/..",
        "Files/landing/inventory/20260901/%2e%2e",
        "Files/landing/inventory//day",
        "Files/landing/inventory/*",
        "/lakehouse/default/Files/landing/inventory",
        "file:///tmp/input",
        "Files\\landing\\inventory",
        "Files/landing/inventory?secret=x",
    ],
)
def test_source_requires_explicit_guid_shortcut_path(helpers: dict, relative: object) -> None:
    """No nested source directories, legacy shortcut, mount, injection, traversal or wildcard."""
    with pytest.raises(ValueError):
        helpers["source_path"](str(uuid4()), str(uuid4()), relative)


def test_source_is_exact_flat_staging_with_guids(helpers: dict) -> None:
    """The readable staging exception is one explicit Files shortcut, not a source search root."""
    workspace_id, lakehouse_id = str(uuid4()), str(uuid4())
    assert helpers["RAW_SHORTCUT_PATH"] == "Files/staging"
    assert helpers["source_path"](workspace_id, lakehouse_id, "Files/staging") == (
        f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/{lakehouse_id}/Files/staging"
    )
    with pytest.raises(ValueError, match="distinct"):
        helpers["source_path"](workspace_id, workspace_id, "Files/staging")


def test_setup_uses_attached_lakehouse_and_generates_execution_id(make_run) -> None:
    """Runtime bindings and a fresh execution ID never change the stable bucket path."""
    namespace = make_run()
    namespace["EXECUTION_ID"] = ""
    execute(namespace, "setup")
    assert namespace["canonical_uuid"](namespace["EXECUTION_ID"])
    assert namespace["run_uri"] == "s3://inventory-test-store"
    namespace["notebookutils"].runtime.context["defaultLakehouseId"] = None
    with pytest.raises(ValueError, match="Attach"):
        execute(namespace, "setup")


@pytest.mark.parametrize("endpoint", ["http://bad.example", "https://bad.example/path", "bad.example:443", ""])
def test_source_rejects_malformed_runtime_endpoint(helpers: dict, endpoint: str) -> None:
    """A runtime endpoint cannot inject a different ABFSS authority or path."""
    helpers["notebookutils"].conf.get = lambda _key: endpoint
    with pytest.raises(ValueError, match="endpoint"):
        helpers["source_path"](str(uuid4()), str(uuid4()), "Files/staging")


def test_job_id_is_distinct_and_snapshot_explicit(make_run) -> None:
    """Actual setup refuses an execution/job conflation; a supplied snapshot does not use today's date."""
    namespace = make_run()
    namespace["PLATFORM_JOB_ID"] = namespace["EXECUTION_ID"]
    with pytest.raises(ValueError, match="distinct"):
        execute(namespace, "setup")
    namespace["PLATFORM_JOB_ID"] = str(uuid4())
    execute(namespace, "setup")
    assert namespace["snapshot_day"].isoformat() == "2026-09-01"


@pytest.mark.parametrize("maximum", [6, 144, 1000])
def test_bounds_reject_instead_of_truncating(helpers: dict, maximum: int) -> None:
    """One extra row is an error; empty and exactly bounded collections are allowed."""
    assert helpers["bounded_rows"](Frame([], ["n"]), maximum) == []
    assert len(helpers["bounded_rows"](Frame([{"n": 1}] * maximum, ["n"]), maximum)) == maximum
    with pytest.raises(ValueError, match="bound"):
        helpers["bounded_rows"](Frame([{"n": 1}] * (maximum + 1), ["n"]), maximum)


def test_utc_arrow_spark_round_trip(make_run) -> None:
    """The real conversion uses timestamp_ntz as UTC wall time without OS-local timestamp interpretation."""
    namespace = make_run()
    day = datetime(2026, 9, 1, 12, 34, 56, 123456, tzinfo=timezone.utc)
    arrow = pa.Table.from_pylist(
        [{"written_at": day}], schema=pa.schema([("written_at", pa.timestamp("us", tz="UTC"))])
    )
    frame = namespace["spark_frame"](arrow)
    assert frame.rows[0]["written_at"] == day.replace(tzinfo=None)
    assert frame.rows[0]["written_at"].tzinfo is None


def _install_secret(helpers: dict, payload: object) -> None:
    helpers.update(
        KEY_VAULT_URL="https://local-test.vault.azure.net",
        S3_SECRET_NAME="local-test-reference",
        notebookutils=SimpleNamespace(credentials=SimpleNamespace(getSecret=lambda *_args: json.dumps(payload))),
    )


def _secret() -> dict:
    return {
        "access_key": "DISPOSABLE_ACCESS_SENTINEL",
        "secret_key": "DISPOSABLE_SECRET_SENTINEL",
        "region": "us-east-1",
        "endpoint_url": "https://private.example.test:9000",
    }


def test_exact_safe_storage_options(helpers: dict, capsys: pytest.CaptureFixture) -> None:
    """Actual secret resolution preserves conditional writes and strict HTTPS without printing credentials."""
    secret = _secret()
    _install_secret(helpers, secret)
    options = helpers["s3_storage_options"]()
    assert options == {
        "AWS_ACCESS_KEY_ID": secret["access_key"],
        "AWS_SECRET_ACCESS_KEY": secret["secret_key"],
        "AWS_REGION": "us-east-1",
        "AWS_ENDPOINT_URL": "https://private.example.test:9000",
        "AWS_CONDITIONAL_PUT": "etag",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "false",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "AWS_ALLOW_HTTP": "false",
    }
    output = capsys.readouterr()
    assert not output.out and not output.err
    assert not any(value is options for value in helpers.values())


@pytest.mark.parametrize(
    "problem", ["extra", "missing", "empty", "http", "userinfo", "query", "path", "port", "fragment", "malformed_json"]
)
def test_bad_credentials_are_not_echoed(helpers: dict, problem: str) -> None:
    """Malformed credential JSON and endpoint values fail generically, not in a credential-bearing error."""
    secret = _secret()
    if problem == "extra":
        secret["session_token"] = "UNEXPECTED_SENTINEL"
    elif problem == "missing":
        secret.pop("region")
    elif problem == "empty":
        secret["secret_key"] = ""
    elif problem == "http":
        secret["endpoint_url"] = "http://private.example.test:9000"
    elif problem == "userinfo":
        secret["endpoint_url"] = "https://user:DISPOSABLE_SECRET_SENTINEL@private.example.test"
    elif problem == "query":
        secret["endpoint_url"] += "?key=DISPOSABLE_SECRET_SENTINEL"
    elif problem == "path":
        secret["endpoint_url"] += "/inputs"
    elif problem == "port":
        secret["endpoint_url"] = "https://private.example.test:0"
    elif problem == "fragment":
        secret["endpoint_url"] += "#fragment"
    _install_secret(helpers, secret)
    if problem == "malformed_json":
        helpers["notebookutils"].credentials.getSecret = lambda *_args: "{DISPOSABLE_SECRET_SENTINEL"
    with pytest.raises(ValueError) as failure:
        helpers["s3_storage_options"]()
    assert "SENTINEL" not in str(failure.value)


def _public_certificate(is_ca: bool, expired: bool = False) -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Disposable local CA" if is_ca else "localhost")])
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=2))
        .not_valid_after(now - timedelta(days=1) if expired else now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=is_ca, path_length=None), True)
        .sign(key, hashes.SHA256())
    )
    return certificate.public_bytes(serialization.Encoding.PEM).decode("ascii")


def test_known_ca_keeps_hostname_and_standard_trust(
    helpers: dict, scratch: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Actual CA helper keeps standard trust and CERT_REQUIRED/check_hostname; no leaf-as-root shortcut."""
    monkeypatch.chdir(scratch)
    monkeypatch.setenv("SSL_CERT_FILE", ssl.get_default_verify_paths().openssl_cafile)
    standard = set(ssl.create_default_context().get_ca_certs(binary_form=True))
    public_ca = _public_certificate(True)
    helpers["configure_tls"](public_ca)
    bundle = Path(os.environ["SSL_CERT_FILE"])
    assert bundle.parent == scratch
    context = ssl.create_default_context(cafile=str(bundle))
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname is True
    assert standard <= set(context.get_ca_certs(binary_form=True))
    assert x509.load_pem_x509_certificate(public_ca.encode("ascii")).public_bytes(
        serialization.Encoding.DER
    ) in context.get_ca_certs(binary_form=True)
    assert "PRIVATE KEY" not in bundle.read_text(encoding="ascii")


@pytest.mark.parametrize("problem", ["leaf", "expired", "private_key", "empty", "garbage"])
def test_untrusted_ca_inputs_are_refused(
    helpers: dict, scratch: Path, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    """Reject CA:false, expired certificates and non-certificate PEM before writing a trust bundle."""
    monkeypatch.chdir(scratch)
    inputs = {
        "leaf": _public_certificate(False),
        "expired": _public_certificate(True, expired=True),
        "private_key": "-----BEGIN PRIVATE KEY-----\nSENTINEL\n-----END PRIVATE KEY-----",
        "empty": "",
        "garbage": "not a certificate",
    }
    with pytest.raises(ValueError):
        helpers["configure_tls"](inputs[problem])
    assert not list(scratch.iterdir())


def test_null_readback_is_not_valid(helpers: dict) -> None:
    """Even a nonnullable schema object cannot conceal an actual null value in the stored rows."""
    required = helpers["SILVER_SCHEMA"]
    values = {
        field.name: None
        if field.name == "site_name"
        else (
            "label"
            if pa.types.is_string(field.type)
            else datetime(2026, 9, 1).date()
            if pa.types.is_date(field.type)
            else 1
        )
        for field in required
    }
    table = pa.Table.from_pylist([values], schema=required)
    with pytest.raises(ValueError, match="nullability"):
        helpers["verify_readback"](table, table, "silver/sl_inventory")


def test_excessive_listing_is_unassessable(make_run) -> None:
    """Never replace an over-large real prefix listing with a misleading 'no objects' label."""
    namespace = make_run()
    output = namespace["local_output"] / "bronze"
    output.mkdir(parents=True)
    for index in range(101):
        (output / f"orphan-{index}").write_bytes(b"x")
    with pytest.raises(ValueError, match="listing exceeds"):
        execute(namespace, "raw")
    assert not namespace["exits"] and not [call for call in namespace["calls"] if call[0] == "write"]


@pytest.mark.parametrize("bad_quantity", [1.5, "1", True, None])
def test_collection_does_not_silently_coerce_quantities(make_run, bad_quantity: object) -> None:
    """Arrow's explicit schema must not round a float or coerce a changed Spark value type."""
    namespace = make_run()
    required = namespace["SILVER_SCHEMA"]
    values = {
        field.name: "label"
        if pa.types.is_string(field.type)
        else datetime(2026, 9, 1).date()
        if pa.types.is_date(field.type)
        else 1
        for field in required
    }
    values["on_hand_units"] = bad_quantity
    with pytest.raises(ValueError, match="no Arrow coercion"):
        namespace["persist_stage"]("silver/sl_inventory", Frame([values], required.names))
    assert not [call for call in namespace["calls"] if call[0] == "write"]

"""Execute namespace, credentials, UTC and public-CA guards without contacting any service."""

# pylint: disable=duplicate-code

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
import requests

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
    """Runtime bindings and a fresh execution ID never change the stable bucket path or Iceberg root."""
    namespace = make_run()
    namespace["EXECUTION_ID"] = ""
    execute(namespace, "setup")
    assert namespace["canonical_uuid"](namespace["EXECUTION_ID"])
    assert namespace["run_uri"] == "s3://inventory-test-store"
    assert namespace["iceberg_root"] == "s3://inventory-test-store/iceberg"
    namespace["notebookutils"].runtime.context["defaultLakehouseId"] = None
    with pytest.raises(ValueError, match="Attach"):
        execute(namespace, "setup")


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("POLARIS_URI", ""),
        ("POLARIS_URI", "https://polaris.local.test/api/catalog/v1"),
        ("POLARIS_CATALOG", "bad name"),
        ("POLARIS_SECRET_NAME", "bad_name"),
        ("S3_ENDPOINT", ""),
        ("S3_ENDPOINT", "https://private.example.test"),
        ("S3_REGION", "US-EAST-1"),
        ("ONELAKE_TIMEOUT_SECONDS", "3601"),
    ],
)
def test_setup_refuses_bad_catalog_bindings_before_opening(make_run, name: str, value: str) -> None:
    """Invalid Polaris, S3 endpoint/region or OneLake timeout bindings fail before any catalog connection."""
    namespace = make_run()
    opened = []
    namespace["open_catalog"] = lambda: opened.append(True)
    namespace[name] = value
    with pytest.raises(ValueError):
        execute(namespace, "setup")
    assert not opened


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


def _install_secret(helpers: dict, polaris: object = None) -> None:
    secrets = {"local-test-polaris": json.dumps(_principal() if polaris is None else polaris)}
    helpers.update(
        KEY_VAULT_URL="https://local-test.vault.azure.net",
        POLARIS_SECRET_NAME="local-test-polaris",
        POLARIS_URI="https://polaris.local.test:8181/api/catalog",
        POLARIS_CATALOG="inventory_v2",
        S3_ENDPOINT="https://private.example.test:9000/",
        S3_REGION="us-east-1",
        notebookutils=SimpleNamespace(credentials=SimpleNamespace(getSecret=lambda _vault, name: secrets[name])),
    )


def _principal() -> dict:
    return {
        "realm": "INVENTORY",
        "catalog": "inventory_v2",
        "uri": "https://polaris.local.test:8181/api/catalog",
        "client_id": "local-client",
        "client_secret": "SECRET_SENTINEL",
        "scope": "PRINCIPAL_ROLE:inventory_fabric_writer",
    }


def test_exact_s3_endpoint_settings(helpers: dict) -> None:
    """Endpoint and region are plain parameters; a trailing slash is the only normalization."""
    assert helpers["s3_endpoint_settings"]("https://private.example.test:9000/", "us-east-1") == (
        "https://private.example.test:9000",
        "us-east-1",
    )
    assert helpers["s3_endpoint_settings"]("https://10.0.0.4:9443", "eu-west-1") == (
        "https://10.0.0.4:9443",
        "eu-west-1",
    )


@pytest.mark.parametrize(
    ("endpoint", "region"),
    [
        ("", "us-east-1"),
        (None, "us-east-1"),
        ("http://private.example.test:9000", "us-east-1"),
        ("https://user:SENTINEL@private.example.test:9000", "us-east-1"),
        ("https://private.example.test:9000?key=SENTINEL", "us-east-1"),
        ("https://private.example.test:9000/inputs", "us-east-1"),
        ("https://private.example.test", "us-east-1"),
        ("https://private.example.test:0", "us-east-1"),
        ("https://private.example.test:99999", "us-east-1"),
        ("https://private.example.test:9000#fragment", "us-east-1"),
        ("https://PRIVATE.example.test:9000", "us-east-1"),
        ("https://private.example.test:9000", "US EAST SENTINEL"),
        ("https://private.example.test:9000", ""),
        ("https://private.example.test:9000", None),
        ("https://private.example.test:9000", "a" * 41),
    ],
)
def test_bad_s3_endpoint_settings_are_refused(helpers: dict, endpoint: object, region: object) -> None:
    """Only https://<host>:<port> and an explicit lowercase region; errors do not echo the values."""
    with pytest.raises(ValueError) as failure:
        helpers["s3_endpoint_settings"](endpoint, region)
    assert "SENTINEL" not in str(failure.value)


@pytest.mark.parametrize(
    "change",
    [
        {"scope": None},
        {"extra": "x"},
        {"client_id": "local:client"},
        {"client_secret": "SECRET:SENTINEL"},
        {"client_secret": "SECRET SENTINEL"},
        {"client_secret": ""},
        {"realm": "bad realm"},
        {"scope": "PRINCIPAL_ROLE:ALL SENTINEL"},
        {"scope": "inventory_fabric_writer"},
        {"catalog": "inventory"},
        {"uri": "https://other.local.test/api/catalog"},
    ],
)
def test_polaris_credentials_are_exact_and_not_echoed(helpers: dict, change: dict) -> None:
    """Exactly six principal fields, matching the bound catalog/URI, without ambiguous separators."""
    _install_secret(helpers)
    assert helpers["polaris_credentials"]() == _principal()
    principal = {key: value for key, value in (_principal() | change).items() if value is not None}
    _install_secret(helpers, principal)
    with pytest.raises(ValueError) as failure:
        helpers["polaris_credentials"]()
    assert "SENTINEL" not in str(failure.value)


@pytest.mark.parametrize(
    ("uri", "catalog"),
    [
        ("", "inventory"),
        (None, "inventory"),
        ("http://polaris.local.test/api/catalog", "inventory"),
        ("https://polaris.local.test/api/catalog/", "inventory"),
        ("https://polaris.local.test/api", "inventory"),
        ("https://polaris.local.test/api/catalog?x=1", "inventory"),
        ("https://polaris.local.test/api/catalog#x", "inventory"),
        ("https://user:pw@polaris.local.test/api/catalog", "inventory"),
        ("https://polaris.local.test:0/api/catalog", "inventory"),
        ("https://polaris.local.test/api/%63atalog", "inventory"),
        (" https://polaris.local.test/api/catalog", "inventory"),
        ("https://polaris.local.test/api/catalog", ""),
        ("https://polaris.local.test/api/catalog", "bad/name"),
        ("https://polaris.local.test/api/catalog", "inventory"),
        ("https://polaris.local.test:9000/api/catalog", "inventory"),
        ("https://POLARIS.local.test:8181/api/catalog", "inventory"),
        ("https://polaris.local.test:08181/api/catalog", "inventory"),
    ],
)
def test_polaris_endpoint_is_exact(helpers: dict, uri: object, catalog: str) -> None:
    """Only an HTTPS Polaris REST root ending exactly in /api/catalog and a plain catalog name are accepted."""
    with pytest.raises(ValueError):
        helpers["polaris_endpoint"](uri, catalog)


def test_catalog_properties_vend_credentials_and_pin_tls(
    helpers: dict, scratch: Path, capsys: pytest.CaptureFixture
) -> None:
    """The REST catalog requests vended S3 credentials; static S3 keys never reach the catalog configuration."""
    _install_secret(helpers)
    bundle = scratch / "ca.pem"
    bundle.write_text("public", encoding="ascii")
    properties = helpers["catalog_properties"](str(bundle))
    assert properties == {
        "type": "rest",
        "uri": "https://polaris.local.test:8181/api/catalog",
        "warehouse": "inventory_v2",
        "credential": "local-client:SECRET_SENTINEL",
        "scope": "PRINCIPAL_ROLE:inventory_fabric_writer",
        "header.Polaris-Realm": "INVENTORY",
        "ssl": {"cabundle": str(bundle)},
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
        "py-io-impl": "inventory_iceberg_io.TrustedS3FileIO",
        "inventory.tls-ca-file": str(bundle),
        "s3.endpoint": "https://private.example.test:9000",
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
    }
    assert not {key for key in properties if "key" in key or "token" in key or "secret" in key}
    output = capsys.readouterr()
    assert not output.out and not output.err
    helpers.update(S3_ENDPOINT="https://minio.other.test:9443", S3_REGION="eu-west-1")
    moved = helpers["catalog_properties"](str(bundle))
    assert (moved["s3.endpoint"], moved["s3.region"]) == ("https://minio.other.test:9443", "eu-west-1")


def test_s3_file_io_uses_supplied_ca(helpers: dict, scratch: Path) -> None:
    """PyIceberg resolves the registered FileIO and its S3 client keeps HTTPS with the supplied CA file."""
    from pyiceberg.io import load_file_io  # pylint: disable=import-outside-toplevel

    assert helpers["IO_MODULE"] == "inventory_iceberg_io"  # Executing the cell registered the FileIO module.
    bundle = scratch / "ca.pem"
    bundle.write_text("public", encoding="ascii")
    properties = {
        "py-io-impl": "inventory_iceberg_io.TrustedS3FileIO",
        "inventory.tls-ca-file": str(bundle),
        "s3.endpoint": "https://private.example.test:9000",
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
        "s3.access-key-id": "vended",
        "s3.secret-access-key": "vended",
        "s3.session-token": "vended",
    }
    file_io = load_file_io(properties, "s3://inventory-test-store/iceberg/gold/gd_fct_replenishment")
    assert type(file_io).__name__ == "TrustedS3FileIO"
    options = file_io.fs_by_scheme("s3", "inventory-test-store").__reduce__()[1][0]
    assert options["tls_ca_file_path"] == str(bundle) and options["scheme"] == "https"
    assert options["force_virtual_addressing"] is False
    with pytest.raises(ValueError, match="public CA"):
        load_file_io(properties | {"inventory.tls-ca-file": str(scratch / "missing.pem")}).fs_by_scheme(
            "s3", "inventory-test-store"
        )


def test_table_locations_use_separate_iceberg_prefix(helpers: dict) -> None:
    """Five fixed identifiers map to s3://bucket/iceberg/<namespace>/<table>; nothing else is an identifier."""
    root = helpers["output_path"]("inventory-test-store", "", str(uuid4())) + "/" + helpers["ICEBERG_PREFIX"]
    assert {name: helpers["table_location"](root, name) for name in helpers["STAGES"]} == {
        name: f"s3://inventory-test-store/iceberg/{name}" for name in helpers["STAGES"]
    }
    assert [helpers["table_identifier"](name) for name in helpers["STAGES"]] == [
        ("bronze", "br_inventory_stock"),
        ("silver", "audit_inventory_rejected"),
        ("silver", "sl_inventory"),
        ("gold", "gd_agg_inventory_site"),
        ("gold", "gd_fct_replenishment"),
    ]
    with pytest.raises(ValueError):
        helpers["table_identifier"]("gold/other")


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
    monkeypatch.delenv("REQUESTS_CA_BUNDLE", raising=False)
    monkeypatch.delenv("CURL_CA_BUNDLE", raising=False)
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


def test_preset_requests_bundle_cannot_drop_the_known_ca(
    helpers: dict, scratch: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A runtime-provided REQUESTS_CA_BUNDLE must not override the CA bundle PyIceberg sets on its Session."""
    monkeypatch.chdir(scratch)
    standard_file = ssl.get_default_verify_paths().openssl_cafile
    monkeypatch.setenv("SSL_CERT_FILE", standard_file)
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", standard_file)
    monkeypatch.setenv("CURL_CA_BUNDLE", standard_file)
    bundle = helpers["configure_tls"](_public_certificate(True))
    session = requests.Session()
    session.verify = bundle
    settings = session.merge_environment_settings("https://polaris.lab.test:8181", {}, None, None, None)
    assert settings["verify"] == bundle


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
    """Never replace an over-large catalog listing with a misleading 'no tables' label."""
    namespace = make_run()
    catalog = namespace["local_catalog"]
    catalog.create_namespace("bronze")
    catalog.list_tables = lambda namespace_name: [(namespace_name, f"orphan_{index}") for index in range(101)]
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

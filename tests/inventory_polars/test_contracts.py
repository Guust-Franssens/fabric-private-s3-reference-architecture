"""Helper contracts executed from the notebook's own cells: payload, raw checks, parameters, outputs, secrets."""

import base64
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from .support import CLIENT_SECRET, STORAGE_TOKEN, Harness, make_payload


@pytest.fixture(name="defined")
def defined_fixture(harness: Harness) -> dict:
    """Every definition cell executed, no run cell."""
    return harness.define()


def test_placeholder_payload_is_refused_before_anything_runs(harness: Harness) -> None:
    """The committed placeholder fails setup with the sync instruction, before Key Vault or OneLake are touched."""
    namespace = harness.define()
    namespace.update(DBT_PROJECT_ZIP_B64="", DBT_PROJECT_SHA256="")
    with pytest.raises(ValueError, match="still a placeholder; run python -m scripts.sync_dbt_payload"):
        harness.run("setup")
    assert "principal" not in namespace


def test_payload_hash_and_encoding_are_verified(defined: dict) -> None:
    """A payload that differs from its recorded digest, or is not strict base64, is refused."""
    encoded, digest = make_payload()
    assert defined["verified_payload"](encoded, digest) == base64.b64decode(encoded)
    with pytest.raises(ValueError, match="does not match DBT_PROJECT_SHA256"):
        defined["verified_payload"](encoded, hashlib.sha256(b"other").hexdigest())
    with pytest.raises(ValueError, match="not valid base64"):
        defined["verified_payload"](encoded + "!", digest)
    with pytest.raises(ValueError, match="lowercase SHA-256"):
        defined["verified_payload"](encoded, digest.upper())


@pytest.mark.parametrize(
    "name",
    [
        "../escape.sql",
        "dbt/profiles.yml",
        "dbt/models/../../x.sql",
        "lineage/other.py",
        "dbt/target/manifest.json",
        "dbt/",
        "dbt/models/",
    ],
)
def test_payload_extraction_refuses_entries_outside_the_allowlist(defined: dict, tmp_path: Path, name: str) -> None:
    """Only dbt project sources and the lineage module are extracted; a profile or a directory entry is refused."""
    encoded, _ = make_payload({"dbt/dbt_project.yml": "name: x\n", "lineage/inventory_lineage.py": "", name: "x"})
    with pytest.raises(ValueError, match="disallowed entry"):
        defined["extract_payload"](base64.b64decode(encoded), tmp_path / "payload")
    assert not (tmp_path / "escape.sql").exists()


def test_payload_requires_project_and_lineage_module(defined: dict, tmp_path: Path) -> None:
    """A payload without the lineage module is incomplete."""
    encoded, _ = make_payload({"dbt/dbt_project.yml": "name: x\n"})
    with pytest.raises(ValueError, match="lacks dbt/dbt_project.yml or lineage/inventory_lineage.py"):
        defined["extract_payload"](base64.b64decode(encoded), tmp_path / "payload")


def test_raw_export_checks(defined: dict, raw: dict[str, bytes]) -> None:
    """Exact header, arity, data rows and byte bound of one export."""
    name, data = next(iter(raw.items()))
    assert defined["parse_export"](data, name) == data.count(b"\n") - 1
    header, _, body = data.partition(b"\n")
    with pytest.raises(ValueError, match="CSV header/order differs"):
        defined["parse_export"](header.replace(b"site_id", b"site") + b"\n" + body, name)
    with pytest.raises(ValueError, match="arity"):
        defined["parse_export"](header + b"\n1,2\n", name)
    with pytest.raises(ValueError, match="has no data rows"):
        defined["parse_export"](header + b"\n", name)
    with pytest.raises(ValueError, match="byte bound"):
        defined["parse_export"](data + b"x" * defined["MAX_FILE_BYTES"], name)


@pytest.mark.parametrize(
    ("parameters", "message"),
    [
        ({"EXECUTION_ID": "not-a-uuid"}, "canonical lowercase UUID"),
        ({"SNAPSHOT_DATE": "2026-9-1"}, "exact explicit ISO snapshot date"),
        ({"S3_BUCKET": "Bad.Bucket"}, "DNS-style S3 bucket"),
        ({"ONELAKE_TIMEOUT_SECONDS": "3601"}, "ONELAKE_TIMEOUT_SECONDS"),
        ({"RAW_SHORTCUT_PATH": "Files/staging/sub"}, "Files/staging shortcut"),
        ({"POLARIS_URI": "http://polaris.local.test:8181/api/catalog"}, "unambiguous HTTPS URL"),
        ({"S3_ENDPOINT": "https://private.example.test"}, "S3_ENDPOINT"),
        ({"KEY_VAULT_URL": "https://example.com"}, "Key Vault URL"),
    ],
)
def test_parameter_validation(harness: Harness, parameters: dict, message: str) -> None:
    """Setup refuses malformed bound parameters before reading any secret."""
    harness.define(**parameters)
    with pytest.raises(ValueError, match=message):
        harness.run("setup")
    assert "principal" not in harness.namespace


def test_platform_job_id_must_differ_from_execution_id(harness: Harness) -> None:
    """The caller's execution identity is not the platform job identity."""
    same = "0f3e6a5c-7b1d-4e2a-9c8f-1a2b3c4d5e6f"
    harness.define(EXECUTION_ID=same, PLATFORM_JOB_ID=same)
    with pytest.raises(ValueError, match="distinct from platform job ID"):
        harness.run("setup")


def test_existing_output_folder_is_refused_in_setup(harness: Harness) -> None:
    """Outputs are keyed by EXECUTION_ID and never overwritten; a reused ID fails before any work."""
    execution_id = "0f3e6a5c-7b1d-4e2a-9c8f-1a2b3c4d5e6f"
    harness.fs.dirs.add(f"{harness.root}/Files/exports/dbt/polars/{execution_id}")
    harness.define(EXECUTION_ID=execution_id)
    with pytest.raises(FileExistsError, match="supply a fresh EXECUTION_ID"):
        harness.run("setup")
    assert not harness.dbt.calls


def test_publish_never_overwrites(harness: Harness) -> None:
    """Uploads use overwrite=False, so a file created meanwhile is not replaced."""
    namespace = harness.define()
    harness.run("setup")
    target = f"{namespace['outputs']['artifacts']}/manifest.json"
    harness.fs.files[target] = b"{}"
    with pytest.raises(FileExistsError):
        namespace["publish_outputs"]({"manifest.json": "{}"}, None)
    assert harness.fs.files[target] == b"{}"


@pytest.mark.parametrize(
    ("listing", "message"),
    [
        ("two entries", "not the expected bounded file"),
        ("other name", "not the expected bounded file"),
        ("directory", "not the expected bounded file"),
        ("neither", "not the expected bounded file"),
        ("empty", "not the expected bounded file"),
        ("oversized", "not the expected bounded file"),
        ("size differs", "differs in size from the shortcut file"),
    ],
)
def test_each_staged_file_is_checked_through_onelake(
    harness: Harness, tmp_path: Path, listing: str, message: str
) -> None:
    """The mount lists the names; OneLake must then report exactly that one bounded file, matching the local copy."""
    namespace = harness.define()
    harness.run("setup")
    uri = f"{namespace['source_uri']}/{namespace['raw_file_names'](namespace['snapshot_day'])[0]}"
    (real,) = harness.fs.ls(uri)
    entry = vars(real)
    harness.fs.listings[uri] = {
        "two entries": [real, SimpleNamespace(**entry)],
        "other name": [SimpleNamespace(**entry | {"name": "other.csv"})],
        "directory": [SimpleNamespace(**entry | {"isDir": True})],
        "neither": [SimpleNamespace(**entry | {"isFile": False})],
        "empty": [SimpleNamespace(**entry | {"size": 0})],
        "oversized": [SimpleNamespace(**entry | {"size": namespace["MAX_FILE_BYTES"] + 1})],
        "size differs": [SimpleNamespace(**entry | {"size": real.size + 1})],
    }[listing]
    exports = tmp_path / "exports"
    with pytest.raises(ValueError, match=message):
        namespace["stage_sources"](exports)
    # A refused listing is refused before the copy; only the size comparison needs the copied bytes.
    assert [path.name for path in exports.iterdir()] == ([] if listing != "size differs" else [uri.rsplit("/", 1)[-1]])


def test_secret_scan_refuses_known_secrets_jwts_and_bearer_headers(defined: dict) -> None:
    """Known principal values, JWT-shaped tokens and Bearer headers are refused; sanitize masks them."""
    check, sanitize = defined["check_no_secrets"], defined["sanitize"]
    defined["remember"](CLIENT_SECRET)
    for text in (f"x {CLIENT_SECRET} y", f"token {STORAGE_TOKEN}", "Authorization: Bearer abc.def-123"):
        with pytest.raises(PermissionError, match="Refusing to write the probe"):
            check(text, "the probe")
        assert check(sanitize(text), "the probe") == sanitize(text)
    assert check('{"rows": 146}', "the probe") == '{"rows": 146}'


def test_secret_scan_refuses_signed_query_parameters_like_the_spark_notebook(defined: dict) -> None:
    """A presigned or SAS-style query parameter is refused as in the Spark scan; its mask and plain text pass."""
    check, sanitize = defined["check_no_secrets"], defined["sanitize"]
    for text in (
        "https://bucket.s3.test/key?X-Amz-Signature=0a1b2c3d",
        '{"url": "https://x.test/k?a=1&X-Amz-Security-Token=FwoGZX"}',
        "https://store.test/c/blob?sv=2024&sig=AbC%2Bd",
    ):
        with pytest.raises(PermissionError, match="Refusing to write the probe"):
            check(text, "the probe")
        assert "=***" in sanitize(text) and check(sanitize(text), "the probe") == sanitize(text)
    with pytest.raises(PermissionError, match="Refusing to write the probe"):
        check("https://x.test/k?sig=***abc", "the probe")
    # A SigV4 Authorization header carries Signature= outside a query; sanitize masks it there too.
    header = "Credential=AKIDEXAMPLE/20260901/us-east-1/s3/aws4_request, Signature=fe5f80f77d5f"
    assert sanitize(header).endswith(", Signature=***")
    for text in ("select 1 as design=2", "-- Signature=checked in docs", "config(sig=1)"):
        assert check(text, "the probe") == text


def test_only_values_of_eight_or_more_characters_are_scanned_for(defined: dict) -> None:
    """As in the Spark notebook: a shorter value would match ordinary text, so it is not remembered."""
    defined["remember"]("1234567")
    defined["remember"]("12345678")
    assert defined["check_no_secrets"]("rows 1234567", "the probe") == "rows 1234567"
    with pytest.raises(PermissionError, match="Refusing to write the probe"):
        defined["check_no_secrets"]("rows 12345678", "the probe")


@pytest.mark.parametrize("key", ["client_id", "client_secret"])
def test_principal_parts_need_eight_characters(harness: Harness, key: str) -> None:
    """As in the Spark notebook: the scan could not look for a shorter part without false matches, so it is refused."""
    namespace = harness.define()
    harness.secret[key] = "eight-ch"
    assert namespace["polaris_credentials"]()[key] == "eight-ch"
    harness.secret[key] = "seven-c"
    with pytest.raises(ValueError, match="must be 8-256 printable characters"):
        namespace["polaris_credentials"]()


def test_secret_scan_refuses_the_json_escaped_form(defined: dict) -> None:
    """A secret with a quote or backslash appears escaped in serialized JSON; that form is refused and masked."""
    secret = 'pa"ss\\word-1'
    defined["remember"](secret)
    serialized = json.dumps({"facet": f"x {secret} y"})
    assert secret not in serialized
    with pytest.raises(PermissionError, match="Refusing to write the artifact"):
        defined["check_no_secrets"](serialized, "the artifact")
    masked = defined["sanitize"](serialized)
    assert json.loads(masked) == {"facet": "x *** y"}


def test_errors_are_sanitized_and_bounded(defined: dict) -> None:
    """Python notebooks keep no separate driver log: errors are masked and bounded before they are shown."""
    defined["remember"](CLIENT_SECRET)
    text = defined["safe_error"](RuntimeError(f"boom {CLIENT_SECRET} " + "x" * 3000))
    assert CLIENT_SECRET not in text and "***" in text and len(text) == defined["MAX_ERROR_TEXT"]

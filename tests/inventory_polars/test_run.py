"""End-to-end notebook runs against the stand-ins: dbt invocation, artifacts, lineage, verification, failures."""

import json
import os
import re
import sys
import threading

import pytest

from .support import BEARER_TOKEN, CLIENT_ID, CLIENT_SECRET, STORAGE_TOKEN, Harness

SECRETS = (CLIENT_ID, CLIENT_SECRET, f"{CLIENT_ID}:{CLIENT_SECRET}", BEARER_TOKEN, STORAGE_TOKEN, "vended-secret-key-1")
TABLE_NAMES = (
    "bronze.br_inventory_stock_polars",
    "silver.audit_inventory_rejected_polars",
    "silver.sl_inventory_polars",
    "gold.gd_agg_inventory_site_polars",
    "gold.gd_fct_replenishment_polars",
)


def _no_secret(text: str) -> None:
    for secret in SECRETS:
        assert secret not in text


def _lineage_calls() -> list[dict]:
    return sys.modules["inventory_lineage"].CALLS


def test_successful_run(harness: Harness, capsys: pytest.CaptureFixture) -> None:
    """Build, freeze, docs, lineage, verify, publish, OneLake check and receipt, with nothing secret written."""
    namespace = harness.define()
    harness.run()
    execution_id = namespace["execution_id"]
    assert re.fullmatch(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}", execution_id)

    build, docs = harness.dbt.calls
    assert build["command"] == "build" and docs["command"] == "docs generate"
    assert build["vars"] == {
        "snapshot_date": "2026-09-01",
        "execution_id": execution_id,
        "raw_uri_root": f"{harness.root}/Files/staging",
        "guard": False,
        "raw_fields": list(namespace["RAW_FIELDS"]),
    }
    assert build["options"]["--target"] == "fabric" and build["options"]["--log-level"] == "none"
    assert "--target-path" not in build["options"]
    assert build["exports"] == sorted(namespace["FIXTURE_SHA256"])
    assert build["env"]["DBT_ENV_SECRET_POLARIS_CREDENTIAL"] == f"{CLIENT_ID}:{CLIENT_SECRET}"
    assert build["env"]["POLARS_ICEBERG_PLANNER"] == docs["env"]["POLARS_ICEBERG_PLANNER"] == "pyiceberg"
    assert docs["options"]["--target-path"].endswith("docs")
    assert docs["options"]["--target-path"] != build["options"]["--project-dir"] + os.sep + "target"

    published = harness.published()
    prefix = f"Files/exports/dbt/polars/{execution_id}"
    assert sorted(published) == sorted(
        [f"{prefix}/catalog.json", f"{prefix}/manifest.json", f"{prefix}/run_results.json"]
        + [f"Files/exports/openlineage/polars/{execution_id}.json"]
    )
    assert json.loads(published[f"{prefix}/manifest.json"]) == {"written_by": "build"}
    assert json.loads(published[f"Files/exports/openlineage/polars/{execution_id}.json"])[1]["eventType"] == "COMPLETE"
    assert all(not overwrite for _, overwrite in harness.fs.puts)

    (receipt_text,) = harness.exits
    receipt = json.loads(receipt_text)
    assert receipt["counts"] == {
        "bronze": 146,
        "rejected": 1,
        "silver": 144,
        "site_summary": 6,
        "proposals": 7,
        "proposed_units": 373,
        "duplicate": 1,
    }
    assert sorted(receipt["polaris_commits"]) == sorted(TABLE_NAMES)
    assert receipt["dbt"]["invocation_id"] == "11111111-2222-4333-8444-555555555555"
    assert receipt["dbt"]["nodes"] == {"model:success": 5, "test:pass": 8}
    assert receipt["onelake_interop"]["status"] == "passed"
    assert receipt["lineage"] == {"events": 2, "error": None}
    assert [item["sha256"] for item in receipt["source_files"]] == list(namespace["FIXTURE_SHA256"].values())
    assert all(fact["required_fields"] == 0 for fact in receipt["polaris_commits"].values())
    for text in [*published.values(), receipt_text, capsys.readouterr().out]:
        _no_secret(text)
    assert not any(name.startswith("DBT_") for name in os.environ)


def test_profile_carries_the_credential_only_as_env_var(harness: Harness) -> None:
    """profiles.yml references env vars; the exports catalog roots at the local copies of the two CSVs."""
    harness.define()
    harness.run()
    profile_text = harness.dbt.calls[0]["profile"]
    _no_secret(profile_text)
    profile = json.loads(profile_text)
    output = profile["inventory"]["outputs"]["fabric"]
    assert profile["inventory"]["target"] == "fabric"
    inventory, exports = output["catalogs"]
    assert inventory["credential"] == "{{ env_var('DBT_ENV_SECRET_POLARIS_CREDENTIAL') }}"
    assert inventory["warehouse"] == "inventory_v2" and inventory["type"] == "iceberg"
    assert inventory["header.X-Iceberg-Access-Delegation"] == "vended-credentials"
    assert not any(key.startswith("s3.") and "key" in key for key in inventory)
    assert {key: exports[key] for key in ("name", "type", "schema")} == {
        "name": "exports",
        "type": "local",
        "schema": "staging",
    }
    assert exports["root"].endswith("exports")


def test_lineage_uses_the_frozen_artifacts_and_the_agreed_signature(harness: Harness) -> None:
    """openlineage_events(project_dir, frozen target, engine=polars, ...) runs inside the dbt environment."""
    namespace = harness.define()
    harness.run()
    (call,) = _lineage_calls()
    assert call["files"] == ["catalog.json", "manifest.json", "run_results.json"]
    assert call["manifest"] == {"written_by": "build"}
    assert call["target_dir"].endswith("frozen") and call["project_dir"].endswith("dbt")
    assert call["secret_env"]
    kwargs = dict(call["kwargs"])
    assert kwargs.pop("profiles_dir").endswith("profiles")
    assert kwargs == {
        "engine": "polars",
        "catalog_uri": namespace["POLARIS_URI"],
        "warehouse": "inventory_v2",
        "raw_namespace": f"abfss://{harness.workspace_id}@onelake.dfs.fabric.microsoft.com",
        "raw_root": f"{harness.lakehouse_id}/Files/staging",
        "target": "fabric",
    }


@pytest.mark.parametrize("harness", ["westeurope-onelake.dfs.fabric.microsoft.com"], indirect=True)
def test_a_regional_onelake_endpoint_names_outputs_and_raw_lineage(harness: Harness) -> None:
    """Outputs, the OneLake check and the raw files' lineage namespace all use the runtime's own OneLake host."""
    namespace = harness.define()
    harness.run()
    raw_namespace = f"abfss://{harness.workspace_id}@westeurope-onelake.dfs.fabric.microsoft.com"
    (call,) = _lineage_calls()
    assert call["kwargs"]["raw_namespace"] == raw_namespace
    assert namespace["outputs"]["artifacts"].startswith(f"{raw_namespace}/{harness.lakehouse_id}/Files/exports/")
    assert json.loads(harness.exits[0])["onelake_interop"]["status"] == "passed"


def test_verification_reads_each_table_through_polaris_with_vended_credentials(harness: Harness) -> None:
    """Five bounded scans by schema-qualified _polars identifier, through a catalog that sends the realm header."""
    harness.define()
    harness.run()
    assert list(harness.scans) == [
        (("bronze", "br_inventory_stock_polars"), 1001),
        (("silver", "audit_inventory_rejected_polars"), 1001),
        (("silver", "sl_inventory_polars"), 145),
        (("gold", "gd_agg_inventory_site_polars"), 7),
        (("gold", "gd_fct_replenishment_polars"), 145),
    ]
    properties = harness.catalogs[-1].properties
    assert properties["header.X-Iceberg-Access-Delegation"] == "vended-credentials"
    assert properties["header.Polaris-Realm"] == "POLARIS"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ("location", "not at the Polaris default location under iceberg/"),
        ("stale", "differs from this EXECUTION_ID"),
        ("counts", "Fixture counts differ"),
        ("static-key", "refuses any static-key fallback"),
    ],
)
def test_verification_failure_publishes_then_fails(harness: Harness, change: str, message: str) -> None:
    """Identity, execution id and fixture-count failures fail the run after the build evidence is published."""
    harness.define()
    if change == "stale":
        harness.dbt.mode = "stale"
    if change == "location":
        harness.locations[("gold", "gd_fct_replenishment_polars")] = "s3://fabric-inventory-demo/elsewhere/t"
    if change == "static-key":
        harness.vended.pop("s3.session-token")
    if change == "counts":
        original = harness.publish_tables

        def drop_bronze_row(tables):
            key = ("bronze", "br_inventory_stock_polars")
            tables[key] = tables[key].slice(1)
            original(tables)

        harness.publish_tables = drop_bronze_row
    harness.run("setup", "build", "verify")
    with pytest.raises(RuntimeError) as raised:
        harness.run("publish")
    assert message in str(raised.value) and "a retry needs a fresh EXECUTION_ID" in str(raised.value)
    assert any(path.endswith("manifest.json") for path in harness.published())


def test_build_failure_publishes_existing_artifacts_and_reraises_the_original_error(harness: Harness) -> None:
    """A failed dbt test: artifacts and lineage are published, the dbt failure is raised with the retry note."""
    harness.define()
    harness.dbt.mode = "test-fail"
    harness.run("setup")
    with pytest.raises(RuntimeError) as raised:
        harness.run("build")
    error = str(raised.value)
    assert error.startswith("dbt build failed: no exception; nodes {")
    assert "test_failing fail: Got 3 results" in error and "a retry needs a fresh EXECUTION_ID" in error
    assert len(harness.dbt.calls) == 1, "docs generate only runs after a successful build"
    assert sorted(path.rsplit("/", 1)[-1] for path in harness.published()) == sorted(
        ["manifest.json", "run_results.json", f"{harness.namespace['execution_id']}.json"]
    )


def test_unparseable_artifacts_are_not_published_and_lineage_is_skipped(harness: Harness) -> None:
    """A run_results.json that does not parse is dropped; without the pair no lineage runs."""
    harness.define()
    harness.dbt.mode = "bad-run-results"
    harness.run("setup")
    with pytest.raises(
        RuntimeError, match="left no parseable manifest.json and run_results.json pair.*fresh EXECUTION_ID"
    ):
        harness.run("build")
    assert sorted(path.rsplit("/", 1)[-1] for path in harness.published()) == ["manifest.json"]
    assert len(harness.dbt.calls) == 1, "no docs without the frozen pair"
    assert not _lineage_calls()
    assert "skipped" in harness.namespace["lineage_error"]


def test_failure_without_artifacts_publishes_nothing(harness: Harness) -> None:
    """dbt failing before it writes artifacts: nothing is published, the sanitized dbt error is raised."""
    harness.define()
    harness.dbt.mode = "no-artifacts"
    harness.run("setup")
    with pytest.raises(RuntimeError, match="RuntimeError: compilation failed.*No artifacts were published"):
        harness.run("build")
    assert not harness.published() and "inventory_lineage" in sys.modules and not _lineage_calls()


def test_raw_checks_run_before_dbt(harness: Harness) -> None:
    """A changed export is refused by its fixture hash before dbt is invoked."""
    harness.define()
    path = next(path for path in harness.fs.files if path.endswith("_001.csv"))
    harness.fs.files[path] = harness.fs.files[path].replace(b",", b";", 1)
    harness.run("setup")
    with pytest.raises(RuntimeError, match="checking and staging the raw exports failed: .*differs from the published"):
        harness.run("build")
    assert not harness.dbt.calls and not harness.published()


def test_an_extra_file_in_the_shortcut_is_refused_before_dbt(harness: Harness) -> None:
    """The mounted listing must hold exactly the two dated exports; fs.ls on the shortcut folder cannot list it."""
    harness.define()
    harness.fs.files[f"{harness.root}/Files/staging/notes.txt"] = b"not an export"
    harness.run("setup")
    with pytest.raises(RuntimeError, match="Bind exactly the two dated stock-export CSVs"):
        harness.run("build")
    assert not harness.dbt.calls and not harness.published()


def test_the_bearer_of_every_opened_catalog_is_remembered(harness: Harness) -> None:
    """Each load_catalog is its own OAuth exchange, so setup and verification hold different bearers to mask."""
    harness.define()
    harness.run()
    bearers = [catalog.bearer for catalog in harness.catalogs]
    assert len(bearers) == len(set(bearers)) >= 2
    assert set(bearers) <= harness.namespace["known_secrets"]


def test_raw_header_is_checked_on_non_fixture_dates(harness: Harness) -> None:
    """Without a fixture hash (other dates), the header check still refuses a changed export before dbt."""
    harness.define(SNAPSHOT_DATE="2026-09-02")
    for path in list(harness.fs.files):
        if path.endswith(".csv"):
            data = harness.fs.files.pop(path).replace(b"site_id", b"site_key", 1)
            harness.fs.files[path.replace("20260901", "20260902")] = data
    harness.run("setup")
    with pytest.raises(RuntimeError, match="CSV header/order differs"):
        harness.run("build")
    assert not harness.dbt.calls


def test_non_fixture_date_build_passes_with_one_test_fewer(harness: Harness) -> None:
    """dbt disables fixture_totals on any other date, so a clean build there has 5 models and 7 passing tests."""
    harness.define(SNAPSHOT_DATE="2026-09-02")
    for path in list(harness.fs.files):
        if path.endswith(".csv"):
            harness.fs.files[path.replace("20260901", "20260902")] = harness.fs.files.pop(path)
    harness.run()
    (receipt_text,) = harness.exits
    receipt = json.loads(receipt_text)
    assert receipt["snapshot_date"] == "2026-09-02"
    assert receipt["dbt"]["nodes"] == {"model:success": 5, "test:pass": 7}


def test_dbt_exception_is_sanitized_and_env_is_cleared(harness: Harness, capsys: pytest.CaptureFixture) -> None:
    """A raising dbtRunner leaks the credential in its message; the notebook masks it and clears the env vars."""
    harness.define()
    harness.dbt.mode = "raise"
    harness.run("setup")
    with pytest.raises(RuntimeError) as raised:
        harness.run("build")
    assert "adapter crashed with ***" in str(raised.value)
    _no_secret(str(raised.value) + capsys.readouterr().out)
    assert not any(name.startswith("DBT_") for name in os.environ)


def test_lineage_failure_fails_the_run_after_verification_and_publication(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lineage error does not stop verification or artifact publication; the run then fails, sanitized."""
    monkeypatch.setenv("FAKE_LINEAGE_MODE", "raise")
    harness.define()
    with pytest.raises(RuntimeError) as raised:
        harness.run()
    error = str(raised.value)
    assert error.startswith("OpenLineage generation failed after a verified build: RuntimeError: lineage broke near")
    assert "a retry needs a fresh EXECUTION_ID" in error
    _no_secret(error)
    assert not harness.exits
    assert not any(path.startswith("Files/exports/openlineage") for path in harness.published())
    assert sum(path.startswith("Files/exports/dbt/polars") for path in harness.published()) == 3


def test_secret_in_lineage_events_blocks_every_upload(harness: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    """Every file is scanned before the first upload; one leaking event file means nothing is written."""
    monkeypatch.setenv("FAKE_LINEAGE_MODE", "leak")
    harness.define()
    harness.run("setup", "build", "verify")
    with pytest.raises(RuntimeError, match="Refusing to write the OpenLineage events"):
        harness.run("publish")
    assert not harness.published()


def test_docs_failure_is_not_fatal(harness: Harness) -> None:
    """dbt docs generate is best effort; the run completes without catalog.json."""
    harness.define()
    harness.dbt.mode = "docs-fail"
    harness.run()
    receipt = json.loads(harness.exits[0])
    assert receipt["dbt"]["docs"]["status"] == "failed"
    assert receipt["outputs"]["files"] == ["manifest.json", "run_results.json"]


def test_onelake_check_counts_with_a_bounded_datafusion_query(harness: Harness) -> None:
    """One QueryBuilder count per table shortcut, bounded by LIMIT, authenticated with the storage token."""
    harness.define()
    harness.run()
    assert sorted(call["path"].removeprefix(harness.root + "/") for call in harness.delta_calls) == [
        "Tables/bronze/br_inventory_stock_polars",
        "Tables/gold/gd_agg_inventory_site_polars",
        "Tables/gold/gd_fct_replenishment_polars",
        "Tables/silver/audit_inventory_rejected_polars",
        "Tables/silver/sl_inventory_polars",
    ]
    for call in harness.delta_calls:
        assert call["sql"] == "SELECT COUNT(*) AS n FROM (SELECT 1 FROM t LIMIT 1001) AS bounded"
        assert call["options"] == {"bearer_token": STORAGE_TOKEN, "use_fabric_endpoint": "true"}


def test_onelake_reads_overlap(harness: Harness) -> None:
    """One pass counts all five Delta views at the same time; counting them one at a time would break the barrier."""
    harness.define()
    harness.run("setup", "build", "verify", "publish")
    barrier, count = threading.Barrier(5, timeout=10), harness.namespace["onelake_delta_rows"]

    def overlapping(path: str, limit: int) -> int:
        barrier.wait()
        return count(path, limit)

    harness.namespace["onelake_delta_rows"] = overlapping
    harness.run("onelake", "finish")
    tables = json.loads(harness.exits[0])["onelake_interop"]["tables"]
    assert [item["status"] for item in tables.values()] == ["passed"] * 5, tables


def test_onelake_failure_is_not_fatal(harness: Harness) -> None:
    """A OneLake read error is evidence in the receipt, never a run failure."""
    harness.define()

    def broken(*_args, **_kwargs):
        raise OSError("OneLake unavailable")

    harness.run("setup", "build", "verify", "publish")
    harness.namespace["onelake_delta_rows"] = broken
    harness.run("onelake", "finish")
    receipt = json.loads(harness.exits[0])
    assert receipt["onelake_interop"]["status"] == "failed"
    assert {item["status"] for item in receipt["onelake_interop"]["tables"].values()} == {"check_error"}


@pytest.mark.parametrize("tail", ["", "\nnext line"])
def test_onelake_error_with_a_signed_url_keeps_the_receipt(
    harness: Harness, capsys: pytest.CaptureFixture, tail: str
) -> None:
    """The masked signature in a OneLake error is not a value, so the receipt, scanned as JSON, is still written."""
    harness.define()

    def broken(*_args, **_kwargs):
        raise OSError(f"403 for https://b.s3.test/k?X-Amz-Signature=abc123{tail}")

    harness.run("setup", "build", "verify", "publish")
    harness.namespace["onelake_delta_rows"] = broken
    harness.run("onelake", "finish")
    assert len(harness.exits) == 1
    tables = json.loads(harness.exits[0])["onelake_interop"]["tables"]
    expected = f"403 for https://b.s3.test/k?X-Amz-Signature=***{tail}"
    assert {item.get("error_details") for item in tables.values()} == {expected}
    output = capsys.readouterr()
    written = b"".join(harness.fs.files.values()).decode("utf-8", "replace")
    assert "abc123" not in harness.exits[0] + output.out + output.err + written


@pytest.mark.parametrize("cut", range(5))
def test_onelake_error_cut_near_a_signed_url_keeps_the_receipt(
    harness: Harness, capsys: pytest.CaptureFixture, cut: int
) -> None:
    """Shortening the error inside or just after the masked signature must not turn a check error into a refusal."""
    harness.define()
    url = "https://b.s3.test/k?X-Amz-Signature="
    message = "x" * (497 - len(url) - cut) + url + "abc123 " + "y" * 600

    def broken(*_args, **_kwargs):
        raise OSError(message)

    harness.run("setup", "build", "verify", "publish")
    harness.namespace["onelake_delta_rows"] = broken
    harness.run("onelake", "finish")
    assert len(harness.exits) == 1
    tables = json.loads(harness.exits[0])["onelake_interop"]["tables"]
    details = {item.get("error_details") for item in tables.values()}
    assert len(details) == 1
    (detail,) = details
    assert len(detail) <= harness.namespace["MAX_REPORTED_TEXT"]
    assert "?X-Amz-Signature=***" in detail
    output = capsys.readouterr()
    written = b"".join(harness.fs.files.values()).decode("utf-8", "replace")
    assert "abc123" not in harness.exits[0] + output.out + output.err + written

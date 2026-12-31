"""Actual notebook cells driving a stub dbtRunner, a real local PyIceberg catalog and in-memory Fabric files.

The stubs prove the notebook's orchestration, verification, output and secret handling. They are NOT evidence for
dbt-spark, the Scala trust cell, Polaris, S3 or Fabric; package A tests the dbt project itself.
"""

import base64
from collections import Counter
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
from types import SimpleNamespace
import zipfile

import pytest

from ..inventory_polars.support import execute as polars_execute
from .support import (
    CLIENT_ID,
    CLIENT_SECRET,
    MODELS,
    SNAPSHOT_KEYS,
    TOKEN,
    FakeResponse,
    FakeSpark,
    execute,
    payload_zip,
    run_flow,
    synthetic_members,
)

SECRETS = (CLIENT_ID, CLIENT_SECRET, TOKEN)
JWT_VALUE = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0ZXN0LXVzZXIifQ.c2lnbmF0dXJlLXZhbHVl"


def _clean(text: str) -> None:
    assert not any(secret in text for secret in SECRETS), text


def _published(namespace: dict) -> dict[str, str]:
    return namespace["files"].files


def _option(args: list[str], name: str) -> str:
    return args[args.index(name) + 1]


def test_end_to_end_outcome(make_run, capsys: pytest.CaptureFixture) -> None:  # pylint: disable=too-many-locals
    """Fixed counts, one receipt exit, tables committed by this execution and every output published once."""
    namespace = make_run()
    source_before = {path.name: path.read_bytes() for path in namespace["raw_folder"].iterdir()}
    run_flow(namespace)
    receipt = namespace["receipt"]
    assert receipt["counts"] == {
        "raw": 146,
        "duplicate": 1,
        "rejected": 1,
        "silver": 144,
        "site_summary": 6,
        "proposals": 7,
    }
    assert json.loads(namespace["exits"][0]) == receipt and len(namespace["exits"]) == 1
    assert receipt["verified_final_output"]["proposed_units"] == 373
    assert receipt["onelake_interop"]["status"] == "passed"
    assert source_before == {path.name: path.read_bytes() for path in namespace["raw_folder"].iterdir()}
    invocation = namespace["dbt_build_invocation"]
    assert receipt["dbt"]["invocation_id"] == invocation and receipt["dbt"]["success"] is True
    assert receipt["dbt"]["docs_generated"] is True
    assert [node["status"] for node in receipt["dbt"]["nodes"]] == ["success"] * 5 + ["pass"] * 8
    exports = namespace["exports"]
    expected = {f"{exports['dbt']}/{name}" for name in ("manifest.json", "run_results.json", "catalog.json")}
    assert set(_published(namespace)) == expected | {exports["lineage"]}
    assert sorted(receipt["dbt"]["published"]) == sorted(_published(namespace))
    assert json.loads(_published(namespace)[f"{exports['dbt']}/run_results.json"])["metadata"] == {
        "invocation_id": invocation
    }
    events = json.loads(_published(namespace)[exports["lineage"]])
    assert [event["run"]["runId"] for event in events] == [invocation]
    assert receipt["lineage"] == {"uri": exports["lineage"], "events": 1, "error": None}
    root = namespace["local_iceberg_root"]
    for schema, name in MODELS:
        table = namespace["local_catalog"].load_table((schema, name))
        summary = table.current_snapshot().summary.additional_properties
        assert summary["execution_id"] == namespace["EXECUTION_ID"]
        assert summary["table_identifier"] == f"{schema}.{name}"
        assert table.location() == f"{root}/{schema}/{name}"
        commit = receipt["polaris_commits"][f"{schema}.{name}"]
        assert commit["snapshot_id"] == table.current_snapshot().snapshot_id
        assert commit["row_count"] == len(table.scan().to_arrow())
    assert [action for action, _ in namespace["calls"]] == ["read"] * 5
    output = capsys.readouterr()
    _clean(output.out + output.err + json.dumps(receipt) + "".join(_published(namespace).values()))


def test_rerun_rebuilds_in_place(make_run) -> None:
    """A second execution replaces the tables left by a first one instead of refusing them."""
    namespace = make_run()
    run_flow(namespace)
    first = namespace["receipt"]["polaris_commits"]
    namespace["EXECUTION_ID"] = ""
    namespace["SECRETS"].clear()
    execute(namespace, "setup")
    namespace["iceberg_root"] = namespace["local_iceberg_root"]
    run_flow(namespace)
    second = namespace["receipt"]["polaris_commits"]
    assert len(namespace["exits"]) == 2 and namespace["receipt"]["execution_id"] == namespace["EXECUTION_ID"]
    assert all(second[name]["snapshot_id"] != first[name]["snapshot_id"] for name in first)


def test_raw_is_staged_as_exactly_the_fifteen_strings(make_run) -> None:
    """One global temp view per validated export, the raw fields only, in file order; dbt has not started yet."""
    namespace = make_run()
    run_flow(namespace, "raw")
    raw_fields = list(namespace["RAW_FIELDS"])
    for index, view in enumerate(("stock_001", "stock_002")):
        frame = namespace["spark"].views[view]
        assert frame.columns == raw_fields and len(frame.rows) == 73
        uri = namespace["source_files"][index]["uri"]
        expected = [
            {name: row[name] for name in raw_fields}
            for row in namespace["raw_data"].to_pylist()
            if row["_source_file"] == uri
        ]
        assert Counter(tuple(row.values()) for row in frame.rows) == Counter(tuple(row.values()) for row in expected)
    assert namespace["source_views"] == [
        {"view": f"global_temp.stock_00{index}", "uri": namespace["source_files"][index - 1]["uri"], "rows": 73}
        for index in (1, 2)
    ]
    assert not namespace["dbt_invocations"]
    assert (
        "inventory_public_ca" not in namespace["spark"].views and "inventory_jvm_trust" not in namespace["spark"].views
    )
    assert "spark.inventory.public_ca_pem" not in namespace["spark"].conf.values


@pytest.mark.parametrize("overflow", [1001, 1050])
def test_raw_overflow_never_reaches_dbt(make_run, overflow: int) -> None:
    """Both combined input and single-file bounds fail, never truncate to a plausible result."""

    def extra(exports: dict[str, list[dict]]) -> None:
        first = next(iter(exports.values()))
        first.extend(dict(first[0]) for _ in range(overflow - sum(len(rows) for rows in exports.values())))

    namespace = make_run(extra)
    with pytest.raises(ValueError, match="bound"):
        run_flow(namespace)
    assert not namespace["dbt_invocations"] and not namespace["exits"] and not _published(namespace)


@pytest.mark.parametrize("problem", ["header", "short", "long", "quote", "extra_file", "filename"])
def test_raw_structure_errors_block_dbt(make_run, problem: str) -> None:
    """Strict header, arity, quoting and file-selection checks run before dbt starts."""
    namespace = make_run()
    folder = namespace["raw_folder"]
    path = sorted(folder.glob("*.csv"))[0]
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    if problem == "header":
        lines[0] = lines[0].replace("site_id", "wrong_id")
    elif problem == "short":
        lines[1] = ",".join(lines[1].rstrip().split(",")[:-1]) + "\n"
    elif problem == "long":
        lines[1] = lines[1].rstrip() + ",extra\n"
    elif problem == "quote":
        lines[1] = '"unterminated\n'
    elif problem == "extra_file":
        (folder / "unexpected.json").write_text("{}", encoding="utf-8")
    else:
        path.rename(folder / "inventory_stock_20260831_000000_001.csv")
    if problem != "filename":
        path.write_text("".join(lines), encoding="utf-8")
    with pytest.raises(ValueError, match="CSV|export"):
        run_flow(namespace)
    assert not namespace["dbt_invocations"] and not namespace["exits"]


def test_csv_parser_difference_is_not_silent(make_run) -> None:
    """The exact-record check detects Spark-side loss even if a reader returns success."""
    namespace = make_run()
    original = namespace["bounded_rows"]

    def changed(frame, maximum: int) -> list[dict]:
        rows = original(frame, maximum)
        return rows[:-1] if frame.columns == namespace["RAW_SCHEMA"].names else rows

    namespace["bounded_rows"] = changed
    with pytest.raises(ValueError, match="Spark CSV values/counts"):
        run_flow(namespace)
    assert not namespace["dbt_invocations"]


@pytest.mark.parametrize("suffix", ["?transport_context=example", "#fragment"])
def test_transport_metadata_does_not_enter_staging(make_run, suffix: str) -> None:
    """Fabric transport tails never change the logical file URI that keys the staged rows."""
    namespace = make_run()
    collect = namespace["bounded_rows"]

    def transport_rows(frame, maximum: int) -> list[dict]:
        rows = collect(frame, maximum)
        if frame.columns == namespace["RAW_SCHEMA"].names:
            return [row | {"_source_file": row["_source_file"] + suffix} for row in rows]
        return rows

    namespace["bounded_rows"] = transport_rows
    run_flow(namespace, "raw")
    assert [item["rows"] for item in namespace["source_views"]] == [73, 73]
    assert "transport_context" not in json.dumps(namespace["source_views"])


def test_profile_holds_no_credential(make_run) -> None:
    """A session-method profile: no host secret, token, client ID or env_var indirection is needed or written."""
    namespace = make_run()
    run_flow(namespace, "payload")
    text = (namespace["profiles_dir"] / "profiles.yml").read_text(encoding="utf-8")
    assert json.loads(text) == {
        "inventory": {
            "target": namespace["DBT_TARGET"],
            "outputs": {
                namespace["DBT_TARGET"]: {
                    "type": "spark",
                    "method": "session",
                    "host": "localhost",
                    "schema": "bronze",
                    "threads": 1,
                }
            },
        }
    }
    _clean(text)


def test_profile_refuses_secret_material(helpers: dict, scratch: Path) -> None:
    """The profile is scanned before it is written, so a remembered secret in it is refused."""
    helpers["remember"](CLIENT_SECRET)
    helpers["DBT_TARGET"] = CLIENT_SECRET
    with pytest.raises(helpers["SanitizedError"], match="profiles.yml"):
        helpers["write_profile"](scratch / "profiles")
    assert not (scratch / "profiles" / "profiles.yml").exists()


def test_dbt_invocations_and_vars(make_run) -> None:
    """dbt build, then docs generate into a separate target path; both from the project dir with the I1 vars."""
    namespace = make_run()
    run_flow(namespace, "build")
    build, docs = namespace["dbt_invocations"]
    project_dir = namespace["project_dir"]
    for invocation, command, target in (
        (build, ["build"], namespace["target_dir"]),
        (docs, ["docs", "generate"], namespace["docs_target_dir"]),
    ):
        args = invocation["args"]
        assert args[: len(command)] == command
        assert Path(invocation["cwd"]).resolve() == project_dir.resolve()
        assert _option(args, "--project-dir") == str(project_dir)
        assert _option(args, "--profiles-dir") == str(namespace["profiles_dir"])
        assert _option(args, "--target") == namespace["DBT_TARGET"]
        assert _option(args, "--target-path") == str(target)
        assert _option(args, "--log-level") == "none"
        assert json.loads(_option(args, "--vars")) == {
            "snapshot_date": namespace["SNAPSHOT_DATE"],
            "execution_id": namespace["EXECUTION_ID"],
            "raw_uri_root": namespace["source_uri"],
            "guard": True,
            "raw_fields": list(namespace["RAW_FIELDS"]),
        }
    assert namespace["target_dir"] != namespace["docs_target_dir"]
    assert os.environ["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
    assert Path(os.getcwd()).resolve() != project_dir.resolve()
    assert namespace["spark"].catalog.history[0] == namespace["SPARK_CATALOG"]


def test_build_artifacts_are_frozen_before_docs(make_run) -> None:
    """docs generate writes a fresh manifest, but only into its own target path; the frozen build pair is published."""
    namespace = make_run()
    run_flow(namespace, "publish")
    build = namespace["dbt_build_invocation"]
    docs_manifest = json.loads((namespace["docs_target_dir"] / "manifest.json").read_text(encoding="utf-8"))
    assert docs_manifest["metadata"]["invocation_id"] != build
    for folder in (namespace["target_dir"], namespace["frozen_dir"]):
        manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
        assert manifest["metadata"]["invocation_id"] == build
    published = json.loads(_published(namespace)[f"{namespace['exports']['dbt']}/manifest.json"])
    assert published["metadata"]["invocation_id"] == build
    assert namespace["inventory_lineage"].CALLS[0]["target_dir"] == str(namespace["frozen_dir"])


def test_lineage_call_is_exactly_i5(make_run) -> None:
    """The shared lineage module is loaded from the payload and called with the I5 arguments."""
    namespace = make_run()
    run_flow(namespace, "lineage")
    module = namespace["inventory_lineage"]
    assert Path(module.__file__).resolve().parent == (namespace["payload_root"] / "lineage").resolve()
    assert module.CALLS == [
        {
            "project_dir": str(namespace["project_dir"]),
            "target_dir": str(namespace["frozen_dir"]),
            "engine": "spark",
            "catalog_uri": namespace["POLARIS_URI"],
            "warehouse": namespace["POLARIS_CATALOG"],
            "raw_namespace": f"abfss://{namespace['WORKSPACE_ID']}@onelake.dfs.fabric.microsoft.com",
            "raw_root": f"{namespace['LAKEHOUSE_ID']}/{namespace['RAW_SHORTCUT_PATH']}",
            "profiles_dir": str(namespace["profiles_dir"]),
            "target": namespace["DBT_TARGET"],
        }
    ]


def test_a_regional_onelake_endpoint_names_outputs_and_raw_lineage(make_run) -> None:
    """Outputs, the OneLake check and the raw files' lineage namespace all use the runtime's own OneLake host."""
    host = "westeurope-onelake.dfs.fabric.microsoft.com"
    namespace = make_run(onelake_host=host)
    run_flow(namespace)
    raw_namespace = f"abfss://{namespace['WORKSPACE_ID']}@{host}"
    assert namespace["inventory_lineage"].CALLS[0]["raw_namespace"] == raw_namespace
    assert namespace["exports"]["dbt"].startswith(f"{raw_namespace}/{namespace['LAKEHOUSE_ID']}/Files/exports/")
    assert namespace["receipt"]["onelake_interop"]["status"] == "passed"


@pytest.mark.parametrize("key", ["dbt", "lineage"])
def test_existing_outputs_are_refused(make_run, key: str) -> None:
    """Published outputs are never overwritten; the refusal happens in setup and names the fix."""
    namespace = make_run()
    namespace["files"].folders.add(namespace["exports"][key])
    with pytest.raises(FileExistsError, match="fresh EXECUTION_ID"):
        execute(namespace, "setup")
    assert not namespace["dbt_invocations"]


def _assert_hygiene(namespace: dict) -> None:
    assert not set(SNAPSHOT_KEYS) & set(namespace["spark"].conf.values)
    assert namespace["spark"].catalog.current == "spark_catalog"


def test_failed_node_publishes_evidence_and_raises_sanitized(make_run, capsys: pytest.CaptureFixture) -> None:
    """Artifacts and lineage of a failed build are published, docs skipped, then the original failure, scrubbed."""
    namespace = make_run()
    namespace["dbt_faults"]["fail_node"] = "model.inventory.sl_inventory"
    with pytest.raises(namespace["SanitizedError"]) as failure:
        run_flow(namespace)
    message = str(failure.value)
    assert "dbt build failed" in message and "model.inventory.sl_inventory" in message
    assert "fresh EXECUTION_ID" in message and "Published 3 output file(s)" in message
    _clean(message)
    exports = namespace["exports"]
    assert set(_published(namespace)) == {
        f"{exports['dbt']}/manifest.json",
        f"{exports['dbt']}/run_results.json",
        exports["lineage"],
    }
    assert len(namespace["dbt_invocations"]) == 1 and not namespace["exits"] and "receipt" not in namespace
    assert namespace["inventory_lineage"].CATALOGS == [None]
    failed = next(node for node in namespace["dbt_build"]["nodes"] if node["status"] == "error")
    assert "***" in failed["message"]
    _clean(json.dumps(namespace["dbt_build"]))
    _assert_hygiene(namespace)
    output = capsys.readouterr()
    _clean(output.out + output.err)


def test_raised_invocation_publishes_nothing_and_skips_lineage(make_run) -> None:
    """A dbt raise before any artifact: nothing to publish, lineage skipped, scrubbed original error re-raised."""
    namespace = make_run()
    namespace["dbt_faults"]["raise"] = RuntimeError(f"adapter said {CLIENT_ID}:{CLIENT_SECRET} with {TOKEN}")
    with pytest.raises(namespace["SanitizedError"]) as failure:
        run_flow(namespace)
    message = str(failure.value)
    assert "RuntimeError: adapter said ***" in message and "Published 0 output file(s)" in message
    assert "fresh EXECUTION_ID" in message
    _clean(message)
    assert not _published(namespace) and not namespace["inventory_lineage"].CALLS
    assert namespace["lineage_error"].startswith("Lineage skipped")
    _assert_hygiene(namespace)


def test_corrupt_artifact_is_not_published_and_lineage_skipped(make_run) -> None:
    """Only artifacts that exist and parse are frozen and published; lineage needs the pair."""
    namespace = make_run()
    namespace["dbt_faults"].update(fail_node="model.inventory.br_inventory_stock", corrupt="manifest.json")
    with pytest.raises(namespace["SanitizedError"], match="Published 1 output file"):
        run_flow(namespace)
    assert set(_published(namespace)) == {f"{namespace['exports']['dbt']}/run_results.json"}
    assert not namespace["inventory_lineage"].CALLS


def test_publish_failure_is_reported_with_the_original_failure(make_run) -> None:
    """A failed upload is added to, never substituted for, the dbt failure."""
    namespace = make_run()
    namespace["dbt_faults"]["fail_node"] = "model.inventory.gd_fct_replenishment"
    namespace["files"].put_error = OSError(f"upload refused for {TOKEN}")
    with pytest.raises(namespace["SanitizedError"]) as failure:
        run_flow(namespace)
    message = str(failure.value)
    assert message.startswith("dbt build failed") and "Publishing the outputs also failed: OSError" in message
    _clean(message)


def test_publish_failure_after_success_stops_before_verification(make_run) -> None:
    """A good build whose outputs cannot be published fails with a retry instruction and no receipt."""
    namespace = make_run()
    namespace["files"].put_error = OSError("disk full")
    with pytest.raises(namespace["SanitizedError"], match="Publishing the dbt outputs failed.*fresh EXECUTION_ID"):
        run_flow(namespace)
    assert not namespace["exits"] and "receipt" not in namespace and not namespace["calls"]


def test_secret_in_build_artifact_refuses_every_upload(make_run) -> None:
    """All outputs are scanned before the first upload, so nothing is partially published."""
    namespace = make_run()
    namespace["dbt_faults"]["manifest_secret"] = True
    with pytest.raises(namespace["SanitizedError"], match="Refusing to write manifest.json") as failure:
        run_flow(namespace)
    _clean(str(failure.value))
    assert not _published(namespace) and not namespace["files"].folders and not namespace["exits"]


@pytest.mark.parametrize("fault", ["docs_fail", "docs_secret"])
def test_docs_are_best_effort(make_run, fault: str) -> None:
    """A failed or unsafe catalog.json is skipped, for lineage too; the run still verifies and exits."""
    namespace = make_run()
    namespace["dbt_faults"][fault] = True
    run_flow(namespace)
    receipt = namespace["receipt"]
    assert receipt["dbt"]["docs_generated"] is False and len(namespace["exits"]) == 1
    assert not any(path.endswith("/catalog.json") for path in _published(namespace))
    module = namespace["inventory_lineage"]
    assert len(module.CALLS) == 1 and module.CATALOGS == [None]
    assert namespace["lineage_error"] is None and namespace["exports"]["lineage"] in _published(namespace)
    _clean(json.dumps(namespace["dbt_docs"]) + json.dumps(receipt))


def test_lineage_reads_the_published_catalog(make_run) -> None:
    """With docs generated and safe, the emitter's target dir holds exactly the published catalog.json."""
    namespace = make_run()
    run_flow(namespace)
    exports = namespace["exports"]
    published = json.loads(_published(namespace)[f"{exports['dbt']}/catalog.json"])
    generated = json.loads((namespace["docs_target_dir"] / "catalog.json").read_text(encoding="utf-8"))
    assert published == generated
    assert namespace["inventory_lineage"].CATALOGS == [published]
    assert set(namespace["frozen_files"]) == set(namespace["FROZEN_ARTIFACTS"])
    assert set(_published(namespace)) == {
        f"{exports['dbt']}/manifest.json",
        f"{exports['dbt']}/run_results.json",
        f"{exports['dbt']}/catalog.json",
        exports["lineage"],
    }
    assert namespace["receipt"]["dbt"]["docs_generated"] is True and len(namespace["exits"]) == 1


@pytest.mark.parametrize("events", [[{"facet": JWT_VALUE}], [{"facet": CLIENT_SECRET}]])
def test_unsafe_lineage_is_refused_and_raised_after_verification(make_run, events: list) -> None:
    """Lineage carrying token material is never written; the verified run then fails with a scrubbed message."""
    namespace = make_run()
    run_flow(namespace, "build")
    namespace["inventory_lineage"] = SimpleNamespace(openlineage_events=lambda *_args, **_kwargs: events)
    with pytest.raises(namespace["SanitizedError"], match="OpenLineage failed.*fresh EXECUTION_ID") as failure:
        execute(namespace, "lineage", "publish", "verify", "onelake")
    assert namespace["exports"]["lineage"] not in _published(namespace)
    assert namespace["receipt"]["lineage"]["uri"] is None and not namespace["exits"]
    _clean(str(failure.value))
    assert JWT_VALUE not in str(failure.value)


def test_lineage_exception_text_is_scrubbed_in_the_receipt(make_run) -> None:
    """An exception from the lineage module is reported scrubbed, and the receipt is scanned before it is printed."""
    namespace = make_run()
    run_flow(namespace, "build")

    def failing(*_args, **_kwargs):
        raise ValueError(f"bad manifest near {TOKEN} and Bearer {JWT_VALUE}")

    namespace["inventory_lineage"] = SimpleNamespace(openlineage_events=failing)
    with pytest.raises(namespace["SanitizedError"], match="OpenLineage failed"):
        execute(namespace, "lineage", "publish", "verify", "onelake")
    assert namespace["receipt"]["lineage"]["error"] == "ValueError: bad manifest near *** and Bearer ***jwt***"


def test_secret_scan_and_scrub(helpers: dict) -> None:
    """Refuse known values and token shapes; scrub them in reported text; ignore values too short to matter."""
    helpers["remember"](CLIENT_SECRET)
    helpers["remember"]("short")
    refused = (
        f"value {CLIENT_SECRET}",
        f"Authorization: Bearer {JWT_VALUE}",
        "Authorization: Bearer opaque.access-token_0006",
        "https://bucket.example/key?X-Amz-Signature=abcdef0123",
        "https://account.blob.core.windows.net/c/b?sv=2024&sig=abcdef0123",
    )
    for text in refused:
        with pytest.raises(helpers["SanitizedError"], match="Refusing to write label"):
            helpers["scan_for_secrets"](text, "label")
        assert "***" in helpers["scrub_text"](text)
    scrubbed = helpers["scrub_text"]("Authorization: Bearer opaque.access-token_0006")
    assert helpers["scan_for_secrets"](scrubbed, "label") == "Authorization: Bearer ***"
    assert helpers["scan_for_secrets"]("short and harmless", "label") == "short and harmless"
    message = helpers["sanitized_error"](RuntimeError(f"{CLIENT_SECRET} " + "x" * 600))
    assert message.startswith("RuntimeError: *** ") and len(message) == helpers["MAX_REPORTED_TEXT"]


@pytest.mark.parametrize("secret", ['synthetic"quoted\\secret-0004', "synthetic-s\u00e9cret\u2013value-0005"])
def test_secret_is_refused_in_its_json_escaped_form(helpers: dict, secret: str) -> None:
    """Receipts and artifacts are JSON, where a quote, backslash or non-ASCII character is escaped."""
    helpers["remember"](secret)
    for serialized in (json.dumps({"v": secret}), json.dumps({"v": secret}, ensure_ascii=False)):
        with pytest.raises(helpers["SanitizedError"], match="Refusing to write label"):
            helpers["scan_for_secrets"](serialized, "label")
        assert "***" in helpers["scrub_text"](serialized)


SIGNED_NAMES = ("X-Amz-Security-Token", "X-Amz-Credential", "X-Amz-Signature", "Signature", "sig")
SERIALIZED = (
    str,
    json.dumps,
    lambda text: json.dumps({"error": text}, indent=1),
    lambda text: json.dumps({"error": text}, indent=2, ensure_ascii=False),
)


@pytest.fixture(name="engine", params=["spark", "polars"])
def engine_fixture(request: pytest.FixtureRequest, helpers: dict) -> tuple:
    """(scrub, scan) of either notebook, from its own committed secret cell: both must honour one contract."""
    if request.param == "spark":
        return helpers["scrub_text"], helpers["scan_for_secrets"]
    namespace = {"re": re, "json": json}
    polars_execute(namespace, "secret-tools")
    return namespace["sanitize"], namespace["check_no_secrets"]


def _refused(scan, text: str) -> bool:
    try:
        scan(text, "label")
    except (PermissionError, RuntimeError) as error:
        assert str(error) == "Refusing to write label: it contains credential or token material."
        return True
    return False


@pytest.mark.parametrize("name", SIGNED_NAMES + ("x-amz-signature", "SIG"))
@pytest.mark.parametrize("separator", ["?", "&"])
def test_signed_query_value_is_refused_raw_or_serialized(engine: tuple, name: str, separator: str) -> None:
    """Any value but the mask itself is refused, also after json.dumps; the mask, however it is followed, is not."""
    scrub, scan = engine
    url = f"https://b.s3.test/k?a=1&{name}=" if separator == "&" else f"https://b.s3.test/k?{name}="
    for value in ("abc123", "***abc", "****"):
        for suffix in ("", "\n", " ", "&b=2", '"'):
            for serialize in SERIALIZED:
                assert _refused(scan, serialize(f"403 for {url}{value}{suffix}")), (value, suffix, serialize)
    for suffix in ("", "\n", "\r\n", "\t", " ", "\u2028", "&b=2", '"', "'", "\\", "\x01", "/x"):
        raw = f"403 for {url}abc123{suffix}next"
        masked = scrub(raw)
        assert f"{separator}{name}=***" in masked and "abc123" not in masked, masked
        for serialize in SERIALIZED:
            assert not _refused(scan, serialize(masked)), (suffix, serialize(masked))
    for escape in ("\\n", '\\"', "\\\\", "\\t", "\\u0026", "\\/"):
        assert not _refused(scan, f'{{"e": "{url}***{escape}x"}}'), escape


def test_signed_values_are_masked_in_every_form_and_plain_text_passes(engine: tuple) -> None:
    """The SigV4 Authorization header has no query separator; it is masked, and text like design=1 is not refused."""
    scrub, scan = engine
    header = "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20260901/s3, SignedHeaders=host, Signature=fe5f80f77d5f"
    assert scrub(header).endswith(", Signature=***")
    for name in SIGNED_NAMES:
        assert scrub(f"{name}=abc123 rest") == f"{name}=*** rest"
    for text in ("select 1 as design=2", "-- Signature=checked in docs", "config(sig=1)", "Bearer of bad news"):
        refused = _refused(scan, text) or _refused(scan, json.dumps({"q": text}))
        # The prose false positive of the Bearer shape is deliberate: the scan fails closed.
        assert refused == text.startswith("Bearer"), text


def test_build_failure_scrubs_whatever_it_is_given(make_run) -> None:
    """The final dbt failure is scrubbed itself, even if a caller passes unsanitized text."""
    namespace = make_run()
    run_flow(namespace, "raw")
    failure = namespace["build_failure"](
        {"error": f"boom {CLIENT_SECRET}", "nodes": []}, [], f"upload rejected {CLIENT_SECRET}"
    )
    assert "***" in str(failure)
    _clean(str(failure))


def test_receipt_with_credential_material_is_refused(make_run) -> None:
    """The receipt is scanned before it leaves the notebook as the exit value."""
    namespace = make_run()
    run_flow(namespace, "verify")
    namespace["receipt"]["catalog"]["uri"] += f"?token={CLIENT_SECRET}"
    with pytest.raises(namespace["SanitizedError"], match="Refusing to write receipt"):
        execute(namespace, "onelake")
    assert not namespace["exits"]


def test_catalog_loads_without_sql_and_drops_the_token(make_run) -> None:
    """The catalog reads the token at load time; the session configuration never keeps it."""
    namespace = make_run()
    run_flow(namespace, "catalog")
    spark = namespace["spark"]
    prefix = f"spark.sql.catalog.{namespace['SPARK_CATALOG']}"
    ((name, conf_at_load),) = spark._jsparkSession.loads  # pylint: disable=protected-access
    assert name == namespace["SPARK_CATALOG"] and conf_at_load[f"{prefix}.token"] == TOKEN
    assert conf_at_load["spark.sql.redaction.options.regex"] == namespace["OPTIONS_REDACTION"]
    assert conf_at_load[f"{prefix}.header.X-Iceberg-Access-Delegation"] == "vended-credentials"
    assert f"{prefix}.token" not in spark.conf.values and ("unset", f"{prefix}.token") in spark.conf.history
    _clean(json.dumps(spark.conf.values))
    assert not hasattr(spark, "sql")
    ((url, request),) = namespace["posts"]
    endpoint = namespace["polaris_endpoint"](namespace["POLARIS_URI"], namespace["POLARIS_CATALOG"])
    assert url == f"{endpoint}/v1/oauth/tokens"
    assert request["data"]["client_secret"] == CLIENT_SECRET and request["verify"] == namespace["ca_bundle"]


def test_token_is_unset_when_the_catalog_load_fails(make_run) -> None:
    """The finally block removes the token even when the JVM raises, and the raised text is scrubbed."""
    namespace = make_run()
    namespace["spark"]._jsparkSession.load_error = RuntimeError(f"py4j: token={TOKEN}")  # pylint: disable=protected-access
    with pytest.raises(namespace["SanitizedError"], match="failed to load") as failure:
        run_flow(namespace, "catalog")
    _clean(str(failure.value))
    assert f"spark.sql.catalog.{namespace['SPARK_CATALOG']}.token" not in namespace["spark"].conf.values


@pytest.mark.parametrize(
    "response",
    [
        FakeResponse(401, {"error": CLIENT_SECRET}),
        FakeResponse(200, {"access_token": ""}),
        FakeResponse(200, ValueError("not json")),
    ],
)
def test_oauth_failures_are_sanitized(make_run, response: FakeResponse) -> None:
    """No token, no catalog; the error never repeats the response body."""
    namespace = make_run()
    namespace["oauth_response"] = lambda: response
    with pytest.raises(namespace["SanitizedError"], match="Polaris OAuth") as failure:
        run_flow(namespace, "catalog")
    _clean(str(failure.value))
    assert not namespace["spark"]._jsparkSession.loads  # pylint: disable=protected-access


def test_session_hygiene_after_dbt(make_run) -> None:
    """dbt's snapshot-property pre-hooks are removed and the default catalog is current again."""
    namespace = make_run()
    run_flow(namespace, "build")
    assert namespace["dbt_hygiene"] == {"snapshot_confs_unset": list(SNAPSHOT_KEYS), "current_catalog": "spark_catalog"}
    _assert_hygiene(namespace)


def test_dbt_must_share_the_notebook_session(make_run) -> None:
    """dbt-spark's session method calls getOrCreate(); a different session is refused before dbt runs."""
    namespace = make_run()
    run_flow(namespace, "catalog")
    namespace["dbt_session_override"] = FakeSpark(namespace["raw_folder"], namespace["source_uri"])
    with pytest.raises(namespace["SanitizedError"], match="would not use this notebook's Spark session"):
        execute(namespace, "build")
    assert not namespace["dbt_invocations"]


def test_unparseable_dbt_event_stops_setup_before_any_io(make_run, monkeypatch: pytest.MonkeyPatch) -> None:
    """The Runtime 2.0 protobuf mismatch stops setup with its remedy before any read, write or credential use."""
    namespace = make_run()
    touched = []

    def record(label: str, result: object = None):
        def stand_in(*_args):
            touched.append(label)
            return result

        return stand_in

    # Working stand-ins, so a setup that skipped the check would run to completion instead of failing elsewhere.
    namespace.update(
        configure_tls=record("trust bundle", "bundle.pem"),
        polaris_credentials=record("key vault", dict(namespace["principal"])),
        open_catalog=record("catalog"),
    )
    monkeypatch.setattr(namespace["files"], "exists", record("exports check", False))

    def stale_native_module(_data, _message):
        raise AttributeError("'google._upb._message.FieldDescriptor' object has no attribute 'is_repeated'")

    monkeypatch.setattr(sys.modules["google.protobuf.json_format"], "ParseDict", stale_native_module)
    monkeypatch.setattr(sys.modules["google.protobuf.internal.api_implementation"], "Type", lambda: "upb")
    expected = r"protobuf \(upb\) cannot parse dbt events \(AttributeError: .*is_repeated.*IMPLEMENTATION=python"
    with pytest.raises(namespace["SanitizedError"], match=expected):
        execute(namespace, "setup")
    assert not touched and not namespace["dbt_invocations"]


def test_two_ca_bundle_is_reported(make_run) -> None:
    """Both rollover CAs are in the trust evidence, in bundle order."""
    namespace = make_run()
    run_flow(namespace, "trust-check")
    assert namespace["jvm_trust"] == {
        "ca_sha256": namespace["ca_sha256"],
        "session_anchors": 140,
        "anchors": 142,
    }
    assert len(namespace["ca_sha256"]) == 2 and len(set(namespace["ca_sha256"])) == 2


@pytest.mark.parametrize(
    "override",
    [
        {"installed": "FAILED: KeyStoreException"},
        {"ca_count": "1"},
        {"ca_count": "1", "anchors": "141"},
        {"anchors": "141"},
        {"session_anchors": "0", "anchors": "2"},
        {"ca_sha256": "0" * 64},
        {"ca_count": "two"},
    ],
)
def test_jvm_trust_evidence_must_cover_every_ca(make_run, override: dict) -> None:
    """The Scala cell never throws; the Python check refuses incomplete or partial trust evidence."""
    namespace = make_run()
    namespace["jvm_trust_overrides"] = override
    with pytest.raises(namespace["SanitizedError"], match="JVM trust store"):
        run_flow(namespace, "trust-check")


def test_payload_extracts_only_the_verified_zip(helpers: dict, scratch: Path) -> None:
    """The verified payload is extracted byte for byte into a fresh folder."""
    members = synthetic_members()
    encoded, digest = payload_zip(members)
    root = helpers["extract_payload"](encoded, digest, str(scratch))
    assert {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()} == set(members)
    assert all((root / name).read_text(encoding="utf-8") == text for name, text in members.items())


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ("placeholder", "still a placeholder"),
        ("sha", "does not match DBT_PROJECT_SHA256"),
        ("uppercase", "lowercase SHA-256"),
        ("base64", "not valid base64"),
        ("profiles", "outside the allowlist"),
        ("traversal", "outside the allowlist"),
        ("lineage", "lacks dbt/dbt_project.yml or the lineage module"),
        ("run_evidence", "lacks dbt/dbt_project.yml or the lineage module"),
    ],
)
def test_payload_refusals(helpers: dict, scratch: Path, change: str, message: str) -> None:
    """Placeholder, tampered, malformed or out-of-allowlist payloads never extract."""
    members = synthetic_members()
    if change == "profiles":
        members["dbt/profiles.yml"] = "inventory: {}\n"
    elif change == "traversal":
        members["dbt/../evil.py"] = "x = 1\n"
    elif change == "lineage":
        del members["lineage/inventory_lineage.py"]
    elif change == "run_evidence":
        del members["lineage/run_evidence.py"]
    encoded, digest = payload_zip(members)
    if change == "placeholder":
        encoded, digest = "", ""
    elif change == "sha":
        digest = payload_zip(synthetic_members() | {"dbt/models/extra.sql": "select 2\n"})[1]
    elif change == "uppercase":
        digest = digest.upper()
    elif change == "base64":
        encoded = encoded[:-4] + "!!!!"
    with pytest.raises(ValueError, match=message):
        helpers["extract_payload"](encoded, digest, str(scratch))
    assert not list(scratch.iterdir())


def test_payload_refuses_a_repeated_member(helpers: dict, scratch: Path) -> None:
    """A zip naming the same file twice is ambiguous and refused."""
    encoded, _ = payload_zip(synthetic_members())
    buffer = io.BytesIO(base64.b64decode(encoded))
    with zipfile.ZipFile(buffer, "a") as archive, pytest.warns(UserWarning):
        archive.writestr("dbt/dbt_project.yml", "name: other\n")
    data = buffer.getvalue()
    with pytest.raises(ValueError, match="repeats a file"):
        helpers["extract_payload"](base64.b64encode(data).decode(), hashlib.sha256(data).hexdigest(), str(scratch))


@pytest.mark.parametrize(
    ("edit", "message"),
    [
        ({"tables": ("bronze/br_inventory_stock", lambda table: table.slice(1))}, "Persisted Bronze differs"),
        ({"tables": ("silver/sl_inventory", lambda table: table.slice(1))}, "complete 144-pair domain"),
        ({"tables": ("gold/gd_fct_replenishment", lambda table: table.slice(1))}, "do not reconcile"),
        ({"snapshot": ("silver.sl_inventory", {"execution_id": "other"})}, "not committed by this execution"),
        ({"snapshot": ("gold.gd_agg_inventory_site", {"table_identifier": "gold.x"})}, "not committed by this"),
    ],
)
def test_verification_rejects_what_dbt_committed_wrongly(make_run, edit: dict, message: str) -> None:
    """The independent readback catches wrong rows or a snapshot from another execution; no receipt or exit."""
    namespace = make_run()
    if "tables" in edit:
        name, change = edit["tables"]
        namespace["dbt_table_edits"][name] = change
    else:
        name, properties = edit["snapshot"]
        namespace["dbt_snapshot_edits"][name] = properties
    with pytest.raises(ValueError, match=message):
        run_flow(namespace)
    assert not namespace["exits"] and "receipt" not in namespace

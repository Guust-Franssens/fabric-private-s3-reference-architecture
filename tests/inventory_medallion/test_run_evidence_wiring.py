"""The Spark notebook's S3 run-evidence copy, driven through the actual cells.

The publisher is the real lineage/run_evidence.py shipped in the payload; Entra, the STS and S3 are the
tests/evidence_support.py stand-in, which recomputes every SigV4 signature with botocore. Nothing here exercises real
Entra, RustFS or Fabric.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from ..evidence_support import (
    CLIENT_SECRET as WRITER_SECRET,
    EVIDENCE_ORDER,
    S3_FAILURES,
    SECRETS as EVIDENCE_SECRETS,
    WRITER,
    check_s3_evidence,
)
from .support import CLIENT_ID, CLIENT_SECRET, TOKEN, execute, run_flow

SECRETS = (CLIENT_ID, CLIENT_SECRET, TOKEN, *EVIDENCE_SECRETS)
JOB_ID = str(uuid4())


@pytest.fixture(name="make_run")
def job_run_fixture(make_run):
    """Every run here has a real platform job id (distinct from its execution id), so it must reach the receipt."""

    def create(*args, **kwargs) -> dict:
        namespace = make_run(*args, **kwargs)
        namespace["PLATFORM_JOB_ID"] = JOB_ID
        return namespace

    return create


def _clean(*texts: str) -> None:
    for text in texts:
        assert not any(secret in text for secret in SECRETS), text


def _prefix(namespace: dict) -> str:
    run_date = namespace["started_at"].astimezone(timezone.utc).date().isoformat()
    return f"run-evidence/v1/engine=spark/run_date={run_date}/execution_id={namespace['EXECUTION_ID']}/"


def _lakehouse(namespace: dict) -> dict[str, bytes]:
    """The Lakehouse outputs by their run-evidence name, in upload order."""
    exports, files = namespace["exports"], namespace["files"].files
    paths = [f"{exports['dbt']}/{name.removeprefix('dbt/')}" for name in EVIDENCE_ORDER[:3]] + [exports["lineage"]]
    return {name: files[path].encode("utf-8") for name, path in zip(EVIDENCE_ORDER, paths) if path in files}


def _puts(namespace: dict) -> list[str]:
    return [name for kind, name in namespace["evidence"].calls if kind == "put"]


def _assert_mirrored(namespace: dict, status: str) -> dict:
    """S3 holds the exact Lakehouse bytes, then receipt.json; returns the parsed receipt."""
    evidence, lakehouse = namespace["evidence"], _lakehouse(namespace)
    stored = evidence.files()
    assert evidence.allowed_prefix() == _prefix(namespace)
    assert set(evidence.objects) == {_prefix(namespace) + name for name in stored}
    assert stored == lakehouse | {"receipt.json": stored["receipt.json"]}
    assert _puts(namespace) == [*lakehouse, "receipt.json"]
    assert set(evidence.ca_bundles) == {namespace["ca_bundle"]} and not evidence.violations
    document = json.loads(stored["receipt.json"])
    assert document["status"] == status
    assert (document["engine"], document["execution_id"]) == ("spark", namespace["EXECUTION_ID"])
    assert document["platform_job_id"] == JOB_ID
    assert document["files"] == {
        name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()} for name, data in lakehouse.items()
    }
    return document


def test_success_copies_the_lakehouse_outputs_then_the_receipt(make_run, capsys: pytest.CaptureFixture) -> None:
    """Token, STS, the four Lakehouse texts byte for byte, then receipt.json; the exit receipt names the copy."""
    namespace = make_run()
    run_flow(namespace)
    assert namespace["evidence"].calls[:2] == [("token", ""), ("sts", "")]
    document = _assert_mirrored(namespace, "succeeded")
    assert _puts(namespace) == [*EVIDENCE_ORDER, "receipt.json"]
    (exit_text,) = namespace["exits"]
    uri = f"s3://{namespace['S3_BUCKET']}/{_prefix(namespace)}"
    files = [*EVIDENCE_ORDER, "receipt.json"]
    assert check_s3_evidence(json.loads(exit_text), namespace["evidence"], uri, files) == document
    expected_identity = (namespace["SNAPSHOT_DATE"], JOB_ID)
    assert (document["snapshot_date"], document["platform_job_id"]) == expected_identity
    assert json.loads(exit_text)["platform_job_id"] == JOB_ID
    assert set(EVIDENCE_SECRETS) <= namespace["SECRETS"]
    output = capsys.readouterr()
    assert f"Run evidence (succeeded) written to {uri}" in output.out
    _clean(exit_text, output.out + output.err, *namespace["files"].files.values())
    _clean(*(data.decode("utf-8") for data in namespace["evidence"].files().values()))


def test_the_run_date_is_the_utc_date_the_run_started(make_run) -> None:
    """A start late in the evening west of UTC lands under the next UTC date, in the prefix and the receipt."""
    namespace = make_run()
    namespace["started_at"] = datetime(2026, 9, 1, 21, 30, 5, 123, tzinfo=timezone(timedelta(hours=-5)))
    run_flow(namespace)
    prefix = f"run-evidence/v1/engine=spark/run_date=2026-09-02/execution_id={namespace['EXECUTION_ID']}/"
    assert namespace["evidence"].allowed_prefix() == prefix
    document = json.loads(namespace["evidence"].files()["receipt.json"])
    assert (document["run_date"], document["started_at"]) == ("2026-09-02", "2026-09-02T02:30:05+00:00")


def test_the_writer_secret_is_masked_before_dbt_runs(make_run) -> None:
    """The payload cell reads the writer secret and registers it for masking before any dbt output exists."""
    namespace = make_run()
    run_flow(namespace, "payload")
    assert WRITER_SECRET in namespace["SECRETS"] and not namespace["dbt_invocations"]
    assert not namespace["evidence"].calls


def _fail_a_model(namespace: dict) -> str:
    """Run with a failing silver model; returns the sanitized failure the notebook raised."""
    namespace["dbt_faults"]["fail_node"] = "model.inventory.sl_inventory"
    with pytest.raises(namespace["SanitizedError"]) as raised:
        run_flow(namespace)
    return str(raised.value)


def test_a_failed_build_mirrors_what_reached_the_lakehouse(make_run) -> None:
    """A failed dbt node: the published outputs and a status-failed receipt go to S3; the dbt failure is raised."""
    namespace = make_run()
    message = _fail_a_model(namespace)
    assert message.startswith("dbt build failed") and "S3" not in message
    document = _assert_mirrored(namespace, "failed")
    assert set(document["files"]) == {"dbt/manifest.json", "dbt/run_results.json", "openlineage/events.json"}
    assert document["notebook_receipt"] == {
        "execution_id": namespace["EXECUTION_ID"],
        "platform_job_id": JOB_ID,
        "engine": "spark",
        "snapshot_date": namespace["SNAPSHOT_DATE"],
        "error": message,
        "published": sorted(namespace["files"].files),
    }
    assert not namespace["exits"]
    _clean(message)


def test_a_partial_lakehouse_upload_is_mirrored_as_it_stands(make_run) -> None:
    """When the Lakehouse upload stops after manifest.json, exactly that file and the receipt reach S3."""
    namespace = make_run()
    files = namespace["files"]
    original = files.put

    def put(path: str, text: str, overwrite: bool) -> bool:
        if path.endswith("/run_results.json"):
            raise OSError(f"upload refused for {TOKEN}")
        return original(path, text, overwrite)

    files.put = put
    with pytest.raises(namespace["SanitizedError"], match="Publishing the dbt outputs failed") as failure:
        run_flow(namespace)
    document = _assert_mirrored(namespace, "failed")
    assert set(document["files"]) == {"dbt/manifest.json"}
    assert document["notebook_receipt"]["error"] == str(failure.value)
    _clean(str(failure.value))


@pytest.mark.parametrize("fault", ["raise", "put_error", "manifest_secret"])
def test_nothing_reaches_s3_when_nothing_reached_the_lakehouse(make_run, fault: str) -> None:
    """Without any published output there is nothing to mirror: no token request, no STS call, no PUT."""
    namespace = make_run()
    if fault == "raise":
        namespace["dbt_faults"]["raise"] = RuntimeError("adapter crashed")
    elif fault == "put_error":
        namespace["files"].put_error = OSError("disk full")
    else:
        namespace["dbt_faults"]["manifest_secret"] = True
    with pytest.raises(namespace["SanitizedError"]) as failure:
        run_flow(namespace)
    assert not namespace["files"].files and namespace["evidence"].calls == []
    assert "S3" not in str(failure.value)


def test_a_failed_verification_is_mirrored_and_keeps_its_type(make_run) -> None:
    """The readback's ValueError is raised unchanged after the four published outputs are mirrored as failed."""
    namespace = make_run()
    namespace["dbt_table_edits"]["silver/sl_inventory"] = lambda table: table.slice(1)
    with pytest.raises(ValueError, match="complete 144-pair domain") as failure:
        run_flow(namespace)
    assert type(failure.value) is ValueError  # pylint: disable=unidiomatic-typecheck
    document = _assert_mirrored(namespace, "failed")
    assert set(document["files"]) == set(EVIDENCE_ORDER)
    assert document["notebook_receipt"]["error"] == f"ValueError: {failure.value}"
    assert not namespace["exits"]


def test_a_lineage_failure_uploads_a_failed_receipt_without_events(make_run) -> None:
    """Verified tables but no lineage: the dbt files and a status-failed receipt are copied, then the run fails."""
    namespace = make_run()
    run_flow(namespace, "build")

    def failing(*_args, **_kwargs):
        raise ValueError(f"bad manifest near {TOKEN}")

    namespace["inventory_lineage"] = SimpleNamespace(openlineage_events=failing)
    with pytest.raises(namespace["SanitizedError"], match="OpenLineage failed") as failure:
        execute(namespace, "lineage", "publish", "verify", "onelake")
    assert "S3" not in str(failure.value)
    document = _assert_mirrored(namespace, "failed")
    assert set(document["files"]) == set(EVIDENCE_ORDER[:3])
    uri = f"s3://{namespace['S3_BUCKET']}/{_prefix(namespace)}"
    files = [*EVIDENCE_ORDER[:3], "receipt.json"]
    assert check_s3_evidence(dict(namespace["receipt"]), namespace["evidence"], uri, files) == document
    assert namespace["receipt"]["lineage"]["error"].startswith("ValueError")
    assert not namespace["exits"]


@pytest.mark.parametrize("case", list(S3_FAILURES))
def test_an_s3_failure_keeps_the_lakehouse_copy_and_fails_the_run(
    make_run, capsys: pytest.CaptureFixture, case: str
) -> None:
    """A verified build whose S3 copy fails: the Lakehouse outputs stay, no receipt.json, the run fails sanitized."""
    namespace = make_run()
    arrange, reason, written = S3_FAILURES[case]
    arrange(namespace["evidence"], _prefix(namespace))
    before = dict(namespace["evidence"].objects)
    with pytest.raises(namespace["SanitizedError"]) as failure:
        run_flow(namespace)
    message = str(failure.value)
    exports = namespace["exports"]
    assert message.startswith(
        f"The build is verified and its artifacts are under {exports['dbt']}, but Publishing the run evidence to S3 "
        f"failed: EvidenceError: {reason}"
    )
    assert f"Written before the failure: {written};" in message
    assert f"The Lakehouse copy under {exports['dbt']} is retained; rerun with a fresh EXECUTION_ID." in message
    assert list(_lakehouse(namespace)) == list(EVIDENCE_ORDER)
    stored = namespace["evidence"].objects
    assert _prefix(namespace) + "receipt.json" not in stored
    if case == "existing":
        assert stored == before
    assert "s3_evidence" not in namespace["receipt"] and not namespace["exits"]
    output = capsys.readouterr()
    assert '"s3_evidence"' not in output.out
    _clean(message, output.out + output.err)


def test_a_dbt_failure_stays_first_when_its_s3_mirror_fails(make_run) -> None:
    """The dbt failure is reported first, then why its S3 mirror failed and that the Lakehouse copy remains."""
    namespace = make_run()
    arrange, reason, _ = S3_FAILURES["receipt-denied"]
    arrange(namespace["evidence"], "")
    message = _fail_a_model(namespace)
    assert message.startswith("dbt build failed")
    assert f" Publishing the run evidence to S3 failed: EvidenceError: {reason}" in message
    assert "is retained; rerun with a fresh EXECUTION_ID." in message
    assert len(namespace["files"].files) == 3
    _clean(message)


@pytest.mark.parametrize(
    ("secret", "message"),
    [
        (f"not json {WRITER_SECRET}", "must contain valid credential JSON"),
        (json.dumps({"tenant_id": WRITER["tenant_id"], "client_id": WRITER["client_id"]}), "requires exactly"),
        (json.dumps(WRITER | {"tenant_id": "contoso.onmicrosoft.com"}), "with GUID tenant and client IDs"),
    ],
    ids=["invalid-json", "missing-field", "non-guid-tenant"],
)
def test_a_bad_writer_secret_fails_before_dbt(make_run, secret: str, message: str) -> None:
    """A malformed run-evidence-writer secret stops the run in the payload cell, before dbt or any network call."""
    namespace = make_run()
    namespace["key_vault"]["run-evidence-writer"] = secret
    with pytest.raises((ValueError, RuntimeError), match=message) as failure:
        run_flow(namespace)
    assert WRITER_SECRET not in str(failure.value)
    assert not namespace["dbt_invocations"] and not namespace["evidence"].calls and not namespace["files"].files


@pytest.mark.parametrize("leak", ["file", "receipt"])
def test_the_published_texts_are_scanned_before_any_request(make_run, leak: str) -> None:
    """A secret in a mirrored file or in the receipt is refused by the notebook's scan before the token request."""
    namespace = make_run()
    if leak == "receipt":
        namespace["PLATFORM_JOB_ID"] = WRITER_SECRET
    run_flow(namespace, "verify")
    if leak == "file":
        path = next(path for path in namespace["published_texts"] if path.endswith("/manifest.json"))
        namespace["published_texts"][path] += f" {WRITER_SECRET}"
    with pytest.raises(namespace["SanitizedError"], match="Refusing to write the S3 evidence") as failure:
        execute(namespace, "onelake")
    assert namespace["evidence"].calls == [] and not namespace["evidence"].objects
    _clean(str(failure.value))

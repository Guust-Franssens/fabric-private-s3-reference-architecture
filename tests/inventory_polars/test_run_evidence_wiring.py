"""The Python (Polars) notebook's S3 run-evidence copy, driven through the actual cells.

The publisher is the real lineage/run_evidence.py shipped in the payload; Entra, the STS and S3 are the
tests/evidence_support.py stand-in, which recomputes every SigV4 signature with botocore. Nothing here exercises real
Entra, RustFS or Fabric.
"""

from datetime import datetime, timedelta, timezone
import hashlib
import json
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
from .support import BEARER_TOKEN, CLIENT_ID, CLIENT_SECRET, STORAGE_TOKEN, Harness

SECRETS = (CLIENT_ID, CLIENT_SECRET, BEARER_TOKEN, STORAGE_TOKEN, "vended-secret-key-1", *EVIDENCE_SECRETS)
AFTER_SETUP = ("build", "verify", "publish", "onelake", "finish")
JOB_ID = str(uuid4())


@pytest.fixture(name="harness")
def job_harness_fixture(harness: Harness) -> Harness:
    """Every run here has a real platform job id (distinct from its execution id), so it must reach the receipt."""
    define = harness.define
    harness.define = lambda **parameters: define(**{"PLATFORM_JOB_ID": JOB_ID} | parameters)
    return harness


def _clean(*texts: str) -> None:
    for text in texts:
        assert not any(secret in text for secret in SECRETS), text


def _prefix(harness: Harness) -> str:
    namespace = harness.namespace
    run_date = namespace["started_at"].astimezone(timezone.utc).date().isoformat()
    return f"run-evidence/v1/engine=polars/run_date={run_date}/execution_id={namespace['execution_id']}/"


def _lakehouse(harness: Harness) -> dict[str, bytes]:
    """The Lakehouse outputs by their run-evidence name, in upload order."""
    execution_id, published = harness.namespace["execution_id"], harness.published()
    paths = [f"Files/exports/dbt/polars/{execution_id}/{name.removeprefix('dbt/')}" for name in EVIDENCE_ORDER[:3]]
    paths.append(f"Files/exports/openlineage/polars/{execution_id}.json")
    return {name: published[path].encode("utf-8") for name, path in zip(EVIDENCE_ORDER, paths) if path in published}


def _puts(harness: Harness) -> list[str]:
    return [name for kind, name in harness.evidence.calls if kind == "put"]


def _assert_mirrored(harness: Harness, status: str) -> dict:
    """S3 holds the exact Lakehouse bytes, then receipt.json; returns the parsed receipt."""
    evidence, lakehouse = harness.evidence, _lakehouse(harness)
    stored = evidence.files()
    assert evidence.allowed_prefix() == _prefix(harness)
    assert set(evidence.objects) == {_prefix(harness) + name for name in stored}
    assert stored == lakehouse | {"receipt.json": stored["receipt.json"]}
    assert _puts(harness) == [*lakehouse, "receipt.json"]
    assert set(evidence.ca_bundles) == {harness.namespace["ca_bundle"]} and not evidence.violations
    document = json.loads(stored["receipt.json"])
    assert document["status"] == status
    assert (document["engine"], document["execution_id"]) == ("polars", harness.namespace["execution_id"])
    assert document["files"] == {
        name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()} for name, data in lakehouse.items()
    }
    return document


def test_success_copies_the_lakehouse_outputs_then_the_receipt(harness: Harness, capsys: pytest.CaptureFixture) -> None:
    """Token, STS, the four Lakehouse texts byte for byte, then receipt.json; the exit receipt names the copy."""
    namespace = harness.define()
    harness.run()
    assert harness.evidence.calls[:2] == [("token", ""), ("sts", "")]
    document = _assert_mirrored(harness, "succeeded")
    assert _puts(harness) == [*EVIDENCE_ORDER, "receipt.json"]
    (exit_text,) = harness.exits
    uri = f"s3://{namespace['S3_BUCKET']}/{_prefix(harness)}"
    assert (
        check_s3_evidence(json.loads(exit_text), harness.evidence, uri, [*EVIDENCE_ORDER, "receipt.json"]) == document
    )
    identity = (document["snapshot_date"], document["platform_job_id"])
    assert identity == (namespace["SNAPSHOT_DATE"], JOB_ID)
    assert json.loads(exit_text)["platform_job_id"] == JOB_ID
    assert set(EVIDENCE_SECRETS) <= namespace["known_secrets"]
    output = capsys.readouterr()
    assert f"Run evidence (succeeded) written to {uri}" in output.out
    _clean(exit_text, output.out + output.err, *harness.published().values())
    _clean(*(data.decode("utf-8") for data in harness.evidence.files().values()))


def test_the_run_date_is_the_utc_date_the_run_started(harness: Harness) -> None:
    """A start late in the evening west of UTC lands under the next UTC date, in the prefix and the receipt."""
    namespace = harness.define()
    harness.run("setup")
    namespace["started_at"] = datetime(2026, 9, 1, 21, 30, 5, 123, tzinfo=timezone(timedelta(hours=-5)))
    harness.run(*AFTER_SETUP)
    prefix = f"run-evidence/v1/engine=polars/run_date=2026-09-02/execution_id={namespace['execution_id']}/"
    assert harness.evidence.allowed_prefix() == prefix
    document = json.loads(harness.evidence.files()["receipt.json"])
    assert (document["run_date"], document["started_at"]) == ("2026-09-02", "2026-09-02T02:30:05+00:00")


def test_the_writer_secret_is_masked_before_dbt_runs(harness: Harness) -> None:
    """The build cell reads the writer secret and registers it for masking before dbt is invoked."""
    namespace = harness.define()
    harness.dbt.mode = "no-artifacts"
    harness.run("setup")
    assert WRITER_SECRET not in namespace["known_secrets"]
    with pytest.raises(RuntimeError):
        harness.run("build")
    assert WRITER_SECRET in namespace["known_secrets"] and harness.dbt.calls
    assert not harness.evidence.calls


def test_a_failed_build_mirrors_what_reached_the_lakehouse(harness: Harness) -> None:
    """A failed dbt test: the published outputs and a status-failed receipt go to S3; the dbt failure is raised."""
    namespace = harness.define()
    harness.dbt.mode = "test-fail"
    harness.run("setup")
    with pytest.raises(RuntimeError) as raised:
        harness.run("build")
    message = str(raised.value)
    assert message.startswith("dbt build failed: no exception; nodes {") and "S3" not in message
    document = _assert_mirrored(harness, "failed")
    assert set(document["files"]) == {"dbt/manifest.json", "dbt/run_results.json", "openlineage/events.json"}
    assert document["notebook_receipt"] == {
        "execution_id": namespace["execution_id"],
        "platform_job_id": JOB_ID,
        "snapshot_date": namespace["SNAPSHOT_DATE"],
        "engine": "polars",
        "error": message,
        "published": sorted(path for path, _ in harness.fs.puts),
    }
    assert not harness.exits
    _clean(message)


def test_a_partial_lakehouse_set_is_mirrored_as_it_stands(harness: Harness) -> None:
    """Only the parseable manifest.json reached the Lakehouse, so exactly that file and the receipt reach S3."""
    harness.define()
    harness.dbt.mode = "bad-run-results"
    harness.run("setup")
    with pytest.raises(RuntimeError, match="no parseable manifest.json and run_results.json pair") as raised:
        harness.run("build")
    document = _assert_mirrored(harness, "failed")
    assert set(document["files"]) == {"dbt/manifest.json"}
    assert document["notebook_receipt"]["error"] == str(raised.value)


def test_nothing_reaches_s3_when_nothing_reached_the_lakehouse(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refused uploads (a leaking lineage event) leave nothing to mirror: no token request, no STS call, no PUT."""
    monkeypatch.setenv("FAKE_LINEAGE_MODE", "leak")
    harness.define()
    with pytest.raises(RuntimeError, match="Refusing to write the OpenLineage events") as raised:
        harness.run()
    assert not harness.published() and harness.evidence.calls == []
    assert "S3" not in str(raised.value)


def test_a_build_without_artifacts_sends_nothing_to_s3(harness: Harness) -> None:
    """dbt failing before it writes artifacts: nothing is published to either store."""
    harness.define()
    harness.dbt.mode = "no-artifacts"
    harness.run("setup")
    with pytest.raises(RuntimeError, match="No artifacts were published") as raised:
        harness.run("build")
    assert not harness.published() and harness.evidence.calls == []
    assert str(raised.value).endswith("No artifacts were published.")


def test_a_failed_verification_is_mirrored_as_failed(harness: Harness) -> None:
    """A stale execution id fails verification after the four outputs are published; they are mirrored as failed."""
    harness.define()
    harness.dbt.mode = "stale"
    with pytest.raises(RuntimeError, match="differs from this EXECUTION_ID") as raised:
        harness.run()
    document = _assert_mirrored(harness, "failed")
    assert set(document["files"]) == set(EVIDENCE_ORDER)
    assert document["notebook_receipt"]["error"] == str(raised.value)
    assert not harness.exits


def test_a_lineage_failure_uploads_a_failed_receipt_without_events(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verified tables but no lineage: the dbt files and a status-failed receipt are copied, then the run fails."""
    monkeypatch.setenv("FAKE_LINEAGE_MODE", "raise")
    namespace = harness.define()
    with pytest.raises(RuntimeError, match="^OpenLineage generation failed after a verified build") as raised:
        harness.run()
    assert "S3" not in str(raised.value)
    document = _assert_mirrored(harness, "failed")
    assert set(document["files"]) == set(EVIDENCE_ORDER[:3])
    uri = f"s3://{namespace['S3_BUCKET']}/{_prefix(harness)}"
    files = [*EVIDENCE_ORDER[:3], "receipt.json"]
    assert check_s3_evidence(dict(namespace["receipt"]), harness.evidence, uri, files) == document
    assert namespace["receipt"]["lineage"]["error"].startswith("RuntimeError")
    assert not harness.exits


@pytest.mark.parametrize("case", list(S3_FAILURES))
def test_an_s3_failure_keeps_the_lakehouse_copy_and_fails_the_run(
    harness: Harness, capsys: pytest.CaptureFixture, case: str
) -> None:
    """A verified build whose S3 copy fails: the Lakehouse outputs stay, no receipt.json, the run fails sanitized."""
    namespace = harness.define()
    harness.run("setup")
    arrange, reason, written = S3_FAILURES[case]
    arrange(harness.evidence, _prefix(harness))
    before = dict(harness.evidence.objects)
    with pytest.raises(RuntimeError) as raised:
        harness.run(*AFTER_SETUP)
    message = str(raised.value)
    assert message.startswith(f"Publishing the run evidence to S3 failed: EvidenceError: {reason}")
    assert f"Written before the failure: {written};" in message
    assert f"The Lakehouse copy under {namespace['outputs']['artifacts']} is retained; a retry needs a fresh" in message
    assert list(_lakehouse(harness)) == list(EVIDENCE_ORDER)
    stored = harness.evidence.objects
    assert _prefix(harness) + "receipt.json" not in stored
    if case == "existing":
        assert stored == before
    assert "s3_evidence" not in namespace["receipt"] and not harness.exits
    output = capsys.readouterr()
    assert '"s3_evidence"' not in output.out
    _clean(message, output.out + output.err)


def test_a_dbt_failure_stays_first_when_its_s3_mirror_fails(harness: Harness) -> None:
    """The dbt failure is reported first, then why its S3 mirror failed and that the Lakehouse copy remains."""
    harness.define()
    harness.dbt.mode = "test-fail"
    arrange, reason, _ = S3_FAILURES["receipt-denied"]
    arrange(harness.evidence, "")
    harness.run("setup")
    with pytest.raises(RuntimeError) as raised:
        harness.run("build")
    message = str(raised.value)
    assert message.startswith("dbt build failed: no exception; nodes {")
    assert f" Publishing the run evidence to S3 failed: EvidenceError: {reason}" in message
    assert "is retained; a retry needs a fresh EXECUTION_ID" in message
    assert len(harness.published()) == 3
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
def test_a_bad_writer_secret_fails_before_dbt(harness: Harness, secret: str, message: str) -> None:
    """A malformed run-evidence-writer secret stops the build cell before the raw staging, dbt or any network call."""
    harness.define()
    polaris = json.dumps(harness.secret)
    harness.notebookutils.credentials.getSecret = lambda _url, name: (
        secret if name == "run-evidence-writer" else polaris
    )
    harness.run("setup")
    with pytest.raises(RuntimeError, match=f"reading the run-evidence writer secret failed: .*{message}") as raised:
        harness.run("build")
    assert str(raised.value).endswith("No artifacts were published.") and WRITER_SECRET not in str(raised.value)
    assert not harness.dbt.calls and not harness.evidence.calls and not harness.published()


@pytest.mark.parametrize("leak", ["file", "receipt"])
def test_the_published_texts_are_scanned_before_any_request(harness: Harness, leak: str) -> None:
    """A secret in a mirrored file or in the receipt is refused by the notebook's scan before the token request."""
    namespace = harness.define()
    harness.run("setup")
    if leak == "receipt":
        namespace["PLATFORM_JOB_ID"] = WRITER_SECRET
    harness.run(*AFTER_SETUP[:-1])
    if leak == "file":
        path = next(path for path in namespace["published_texts"] if path.endswith("/manifest.json"))
        namespace["published_texts"][path] += f" {WRITER_SECRET}"
    with pytest.raises((RuntimeError, PermissionError), match="Refusing to write the S3 evidence") as failure:
        harness.run("finish")
    assert harness.evidence.calls == [] and not harness.evidence.objects
    _clean(str(failure.value))

"""Offline tests for governance.evidence: choosing a run's S3 evidence, verifying it against its receipt, and the
dbt task that ingests it.

The real boto3 client is used; a before-send hook answers its signed requests like a path-style S3 endpoint would
(ListObjectsV2 with paging and URL-encoded keys, GetObject, S3 error documents), so no request leaves the process.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, HTTPServer
import io
import json
from pathlib import Path
import ssl
import sys
from threading import Thread
from types import ModuleType, SimpleNamespace
from typing import Any, Iterator
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.sax.saxutils import escape

from botocore.awsrequest import AWSResponse
from botocore.exceptions import BotoCoreError, ClientError, ConnectTimeoutError, EndpointConnectionError, SSLError
import pytest

from governance import __main__ as governance_cli
from governance import dbt, evidence
from governance.evidence import EvidenceError, Run, Settings
from tests.support import tls_pair

BUCKET = "fabric-inventory-demo"
ENDPOINT = "https://s3.example.com:9000"
ACCESS_KEY = "inventory-reader"
SECRET = "Sup3r-s3cret-reader-key/never+leak"
MANIFEST = b'{"metadata": {"dbt_version": "1.9.0"}, "nodes": {}}'
RUN_RESULTS = b'{"results": [{"unique_id": "model.inventory.fct", "status": "success"}]}'
CATALOG = b'{"nodes": {"model.inventory.fct": {"columns": {}}}}'
EVENTS = b'[{"eventType": "COMPLETE"}]'
# Execution ids ordered so that every wrong notion of "latest" picks a different run than the receipt clock does.
RUN_A = ("2025-12-30", "5a000000-0000-4000-8000-000000000000", "2025-12-31T10:00:00")  # receipt stored last
RUN_B = ("2025-12-31", "0b000000-0000-4000-8000-000000000000", "2025-12-31T09:00:00")  # later run_date, smallest id
RUN_C = ("2025-12-31", "ac000000-0000-4000-8000-000000000000", "2025-12-31T11:00:00")  # newest objects, no receipt
RUN_D = ("2025-12-29", "9d000000-0000-4000-8000-000000000000", "2025-12-29T08:00:00")  # oldest, largest complete id


def _time(value: str) -> datetime:
    return datetime.fromisoformat(value).replace(tzinfo=timezone.utc)


def _prefix(engine: str, run_date: str, execution_id: str) -> str:
    return f"run-evidence/v1/engine={engine}/run_date={run_date}/execution_id={execution_id}/"


class _Raw(io.BytesIO):
    """The raw HTTP body botocore reads: a stream that counts what was read."""

    consumed = 0

    def read(self, size: int | None = -1) -> bytes:
        """Read like BytesIO and remember how far the reader got."""
        data = super().read(size)
        self.consumed += len(data)
        return data

    def stream(self, **_kwargs: Any) -> Any:
        """Yield the whole body in chunks (non-streaming responses)."""
        while chunk := self.read(4096):
            yield chunk


class FakeS3:
    """A path-style S3 endpoint holding objects in memory; it records every request it is sent."""

    def __init__(self, page_size: int = 1000) -> None:
        self.objects: dict[str, tuple[bytes, datetime]] = {}
        self.errors: dict[str, tuple[int, str]] = {}
        self.page_size = page_size
        self.requests: list[Any] = []
        self.bodies: list[_Raw] = []

    def put(self, key: str, data: bytes, modified: str) -> None:
        """Store one object with its LastModified time."""
        self.objects[key] = (data, _time(modified))

    def object_gets(self) -> list[str]:
        """Keys of GetObject requests (list requests excluded)."""
        return [
            unquote(urlsplit(r.url).path)[len(f"/{BUCKET}/") :]
            for r in self.requests
            if "list-type=2" not in (urlsplit(r.url).query or "")
        ]

    @staticmethod
    def _response(url: str, status: int, body: bytes, content_type: str = "application/xml") -> AWSResponse:
        raw = _Raw(body)
        headers = {"Content-Length": str(len(body)), "Content-Type": content_type}
        return AWSResponse(url, status, headers, raw)

    def _error(self, url: str, status: int, code: str) -> AWSResponse:
        body = f"<?xml version='1.0' encoding='UTF-8'?><Error><Code>{code}</Code><Message>m</Message></Error>"
        return self._response(url, status, body.encode())

    def _list(self, url: str, query: dict[str, list[str]]) -> AWSResponse:
        prefix = query.get("prefix", [""])[0]
        keys = sorted(key for key in self.objects if key.startswith(prefix))
        start = int(query.get("continuation-token", ["0"])[0])
        page = keys[start : start + self.page_size]
        truncated = start + self.page_size < len(keys)
        encode = query.get("encoding-type", [""])[0] == "url"
        contents = "".join(
            f"<Contents><Key>{escape(quote(key, safe='/') if encode else key)}</Key>"
            f"<LastModified>{self.objects[key][1].strftime('%Y-%m-%dT%H:%M:%S.000Z')}</LastModified>"
            f'<ETag>"e"</ETag><Size>{len(self.objects[key][0])}</Size><StorageClass>STANDARD</StorageClass></Contents>'
            for key in page
        )
        body = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<Name>{BUCKET}</Name><Prefix>{escape(quote(prefix, safe='/') if encode else prefix)}</Prefix>"
            f"<KeyCount>{len(page)}</KeyCount><MaxKeys>1000</MaxKeys>"
            + ("<EncodingType>url</EncodingType>" if encode else "")
            + f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
            + (f"<NextContinuationToken>{start + self.page_size}</NextContinuationToken>" if truncated else "")
            + contents
            + "</ListBucketResult>"
        )
        return self._response(url, 200, body.encode())

    def __call__(self, request: Any, **_kwargs: Any) -> AWSResponse:
        self.requests.append(request)
        parts = urlsplit(request.url)
        assert f"{parts.scheme}://{parts.netloc}" == ENDPOINT, "requests go to the configured endpoint only"
        assert parts.path == f"/{BUCKET}" or parts.path.startswith(f"/{BUCKET}/"), "path-style addressing"
        query = parse_qs(parts.query)
        if request.method == "GET" and parts.path == f"/{BUCKET}" and query.get("list-type") == ["2"]:
            return self._list(request.url, query)
        key = unquote(parts.path[len(f"/{BUCKET}/") :])
        if key in self.errors:
            return self._error(request.url, *self.errors[key])
        if request.method != "GET" or key not in self.objects:
            return self._error(request.url, 404, "NoSuchKey")
        raw = _Raw(self.objects[key][0])
        self.bodies.append(raw)
        headers = {"Content-Length": str(len(self.objects[key][0])), "Content-Type": "application/json"}
        return AWSResponse(request.url, 200, headers, raw)


def _settings() -> Settings:
    return Settings(ENDPOINT, BUCKET, "us-east-1", ACCESS_KEY, SECRET)


_real_s3_client = evidence.s3_client


def _client(fake: FakeS3) -> Any:
    client = _real_s3_client(_settings())
    client.meta.events.register("before-send.s3", fake)
    return client


def _receipt(engine: str, run_date: str, execution_id: str, files: dict[str, bytes], fields: dict[str, Any]) -> bytes:
    receipt = {
        "evidence_version": 1,
        "engine": engine,
        "execution_id": execution_id,
        "run_date": run_date,
        "started_at": f"{run_date}T05:00:00Z",
        "published_at": f"{run_date}T05:10:00Z",
        "snapshot_date": run_date,
        "platform_job_id": "job-1",
        "status": "succeeded",
        "files": {
            name: {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()} for name, data in files.items()
        },
        "notebook_receipt": {"status": "succeeded"},
    }
    receipt.update(fields)
    return json.dumps(receipt).encode()


def _publish(  # pylint: disable=too-many-arguments
    fake: FakeS3,
    run: tuple[str, str, str],
    *,
    engine: str = "spark",
    files: dict[str, bytes] | None = None,
    receipt: bool = True,
    fields: dict[str, Any] | None = None,
) -> str:
    """Store one run like the notebooks do: every file first, receipt.json last; return its prefix."""
    run_date, execution_id, modified = run
    files = (
        {"dbt/manifest.json": MANIFEST, "dbt/run_results.json": RUN_RESULTS, "openlineage/events.json": EVENTS}
        if files is None
        else files
    )
    prefix = _prefix(engine, run_date, execution_id)
    for name, data in files.items():
        fake.put(prefix + name, data, modified)
    if receipt:
        fake.put(prefix + "receipt.json", _receipt(engine, run_date, execution_id, files, fields or {}), modified)
    return prefix


def _four_runs(page_size: int = 2) -> FakeS3:
    fake = FakeS3(page_size=page_size)
    for run in (RUN_A, RUN_B, RUN_D):
        _publish(fake, run)
    _publish(fake, RUN_C, receipt=False)
    return fake


def _fetch(fake: FakeS3, target: Path, execution_id: str | None = None, engine: str = "spark") -> dict[str, Any]:
    return evidence.fetch(engine, target, execution_id, client=_client(fake), settings=_settings())


def test_latest_complete_run_is_fetched_verified_and_written(tmp_path: Path) -> None:
    """Across pages, the run whose receipt was stored last wins; only its receipt-listed dbt files are read."""
    fake = _four_runs(page_size=2)
    summary = _fetch(fake, tmp_path)
    run_date, execution_id, _ = RUN_A
    assert summary["execution_id"] == execution_id and summary["run_date"] == run_date
    assert summary["source"] == f"s3://{BUCKET}/{_prefix('spark', run_date, execution_id)}"
    assert summary["selected"] == "latest ingestible run" and summary["run_status"] == "succeeded"
    assert summary["incomplete_runs_ignored"] == 1
    assert set(summary["verified"]) == {"dbt/manifest.json", "dbt/run_results.json"}
    assert sorted(path.name for path in tmp_path.iterdir()) == ["manifest.json", "run_results.json"]
    assert (tmp_path / "manifest.json").read_bytes() == MANIFEST
    assert (tmp_path / "run_results.json").read_bytes() == RUN_RESULTS
    prefix = _prefix("spark", run_date, execution_id)
    assert fake.object_gets() == [
        prefix + "receipt.json",
        prefix + "dbt/manifest.json",
        prefix + "dbt/run_results.json",
    ]
    assert len(fake.requests) - len(fake.object_gets()) > 1, "the listing must have been paged"


def _run(run: tuple[str, str, str], complete: bool = True) -> Run:
    run_date, execution_id, modified = run
    name = "receipt.json" if complete else "dbt/manifest.json"
    return Run("spark", run_date, execution_id, {name: (10, _time(modified))})


def test_latest_ignores_run_date_ids_and_listing_order() -> None:
    """Receipt time decides; a later run_date, a larger id, newer objects without a receipt or list order do not."""
    runs = [_run(RUN_D), _run(RUN_A), _run(RUN_B), _run(RUN_C, complete=False)]
    for ordering in (runs, runs[::-1]):
        assert evidence.complete_runs_newest_first(ordering, "spark")[0].execution_id == RUN_A[1]


@pytest.mark.parametrize("reverse", [False, True])
def test_equal_receipt_times_fall_back_to_run_date_then_execution_id(reverse: bool) -> None:
    """Ties on the server clock are broken deterministically, whatever order the listing returned."""
    same = "2025-12-31T10:00:00"
    later_date = _run(("2025-12-31", "1", same))
    earlier_date_larger_id = _run(("2025-12-30", "z", same))
    pair = [later_date, earlier_date_larger_id]
    assert evidence.complete_runs_newest_first(pair[::-1] if reverse else pair, "spark")[0] is later_date
    small, large = _run(("2025-12-31", "b", same)), _run(("2025-12-31", "c", same))
    pair = [small, large]
    assert evidence.complete_runs_newest_first(pair[::-1] if reverse else pair, "spark")[0] is large


def test_requested_execution_id_is_fetched_even_when_older(tmp_path: Path) -> None:
    """--execution-id picks that run rather than the latest."""
    summary = _fetch(_four_runs(), tmp_path, RUN_D[1])
    assert summary["execution_id"] == RUN_D[1] and summary["selected"] == "requested"


def test_run_without_receipt_is_refused(tmp_path: Path) -> None:
    """A run without receipt.json is incomplete: refused by id, and never chosen as latest."""
    with pytest.raises(EvidenceError, match="incomplete"):
        _fetch(_four_runs(), tmp_path, RUN_C[1])
    fake = FakeS3()
    _publish(fake, RUN_C, receipt=False)
    with pytest.raises(EvidenceError, match="No complete run"):
        _fetch(fake, tmp_path)
    assert not list(tmp_path.iterdir())
    assert not fake.object_gets()


def test_unknown_or_ambiguous_execution_id_is_refused(tmp_path: Path) -> None:
    """An id that is not there, or that appears under two run dates, is refused rather than guessed."""
    fake = _four_runs()
    with pytest.raises(EvidenceError, match="No evidence of execution"):
        _fetch(fake, tmp_path, "ffffffff-0000-4000-8000-000000000000")
    _publish(fake, ("2025-12-28", RUN_A[1], "2025-12-28T08:00:00"))
    with pytest.raises(EvidenceError, match="more than one run_date"):
        _fetch(fake, tmp_path, RUN_A[1])


def test_hash_mismatch_is_refused_and_nothing_is_written(tmp_path: Path) -> None:
    """A file with the receipt's size but other content is refused; no partial set reaches the folder."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    tampered = RUN_RESULTS.replace(b"success", b"failure")
    assert len(tampered) == len(RUN_RESULTS)
    fake.put(prefix + "dbt/run_results.json", tampered, RUN_A[2])
    with pytest.raises(EvidenceError, match="SHA-256"):
        _fetch(fake, tmp_path)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("change", [b" ", b"x" * (2 << 20)])
def test_longer_file_is_refused_without_reading_it_all(tmp_path: Path, change: bytes) -> None:
    """More bytes than the receipt says is refused, and at most one byte past the expected size is read."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.put(prefix + "dbt/manifest.json", MANIFEST + change, RUN_A[2])
    with pytest.raises(EvidenceError, match=f"more than {len(MANIFEST)} bytes"):
        _fetch(fake, tmp_path)
    assert fake.bodies[-1].consumed <= len(MANIFEST) + 1
    assert not list(tmp_path.iterdir())


def test_shorter_file_is_refused(tmp_path: Path) -> None:
    """Fewer bytes than the receipt says is refused (a truncated upload)."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.put(prefix + "dbt/manifest.json", MANIFEST[:-1], RUN_A[2])
    with pytest.raises(EvidenceError, match=f"{len(MANIFEST) - 1} bytes, expected {len(MANIFEST)}"):
        _fetch(fake, tmp_path)


def test_catalog_is_optional_and_used_when_listed(tmp_path: Path) -> None:
    """Without catalog.json the workflow gets no catalog path; when the receipt lists it, it is verified and used."""
    fake = FakeS3()
    _publish(fake, RUN_A)
    files = {"dbt/manifest.json": MANIFEST, "dbt/run_results.json": RUN_RESULTS, "dbt/catalog.json": CATALOG}
    _publish(fake, RUN_B[:2] + ("2026-01-01T00:00:00",), files=files)
    (tmp_path / "with").mkdir()
    summary = _fetch(fake, tmp_path / "with")
    assert "dbt/catalog.json" in summary["verified"]
    assert (tmp_path / "with" / "catalog.json").read_bytes() == CATALOG
    config = dbt.workflow_config(tmp_path / "with", "token", "http://om:8585")["source"]["sourceConfig"]["config"]
    assert config["dbtConfigSource"]["dbtCatalogFilePath"].endswith("catalog.json")


def test_missing_catalog_leaves_it_out_of_the_workflow(tmp_path: Path) -> None:
    """A run without catalog.json is complete; an unlisted catalog object in S3 is never read."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.put(prefix + "dbt/catalog.json", CATALOG, RUN_A[2])  # present, but not covered by the receipt
    summary = _fetch(fake, tmp_path)
    assert "dbt/catalog.json" not in summary["verified"]
    assert not (tmp_path / "catalog.json").exists()
    assert prefix + "dbt/catalog.json" not in fake.object_gets()
    config = dbt.workflow_config(tmp_path, "token", "http://om:8585")["source"]["sourceConfig"]["config"]
    assert "dbtCatalogFilePath" not in config["dbtConfigSource"]


@pytest.mark.parametrize("missing", ["dbt/manifest.json", "dbt/run_results.json"])
def test_receipt_must_list_manifest_and_run_results(tmp_path: Path, missing: str) -> None:
    """Both required dbt files must be covered by the receipt."""
    fake = FakeS3()
    files = {"dbt/manifest.json": MANIFEST, "dbt/run_results.json": RUN_RESULTS}
    del files[missing]
    _publish(fake, RUN_A, files=files)
    with pytest.raises(EvidenceError, match=f"lists no {missing}"):
        _fetch(fake, tmp_path)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"engine": "polars"}, "different engine"),
        ({"run_date": "2025-12-31"}, "different run_date"),
        ({"execution_id": RUN_B[1]}, "different execution_id"),
        ({"evidence_version": 2}, "evidence_version 2"),
        ({"evidence_version": True}, "evidence_version True"),
        ({"status": "running"}, "no valid status"),
        ({"files": []}, "no files map"),
        ({"files": {"../dbt/manifest.json": {"bytes": 1, "sha256": "0" * 64}}}, "invalid file name"),
        ({"files": {"dbt/manifest.json": {"bytes": True, "sha256": "0" * 64}}}, "no valid size"),
        ({"files": {"dbt/manifest.json": {"bytes": -1, "sha256": "0" * 64}}}, "no valid size"),
        ({"files": {"dbt/manifest.json": {"bytes": 1, "sha256": "A" * 64}}}, "no valid SHA-256"),
    ],
)
def test_receipt_must_describe_this_run(tmp_path: Path, overrides: dict[str, Any], message: str) -> None:
    """A receipt that names another run, an unknown version or status, or a malformed entry is refused."""
    fake = FakeS3()
    _publish(fake, RUN_A, fields=overrides)
    with pytest.raises(EvidenceError, match=message):
        _fetch(fake, tmp_path)
    assert not list(tmp_path.iterdir())


def test_receipt_that_is_not_json_is_refused(tmp_path: Path) -> None:
    """A torn or foreign receipt is refused."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.put(prefix + "receipt.json", b'{"evidence_version": 1, "files": ', RUN_A[2])
    with pytest.raises(EvidenceError, match="not UTF-8 JSON"):
        _fetch(fake, tmp_path)


def test_failed_run_with_receipt_is_ingested_and_reports_its_status(tmp_path: Path) -> None:
    """A complete run whose dbt build failed is still evidence; its status is reported."""
    fake = FakeS3()
    _publish(fake, RUN_A, fields={"status": "failed"})
    assert _fetch(fake, tmp_path)["run_status"] == "failed"


OLD_GOOD = ("2025-12-30", "a1", "2025-12-30T10:00:00")
NEW_PARTIAL = ("2025-12-31", "b1", "2025-12-31T10:00:00")
ONLY_RESULTS = {"dbt/run_results.json": RUN_RESULTS}


def test_newest_failed_run_without_manifest_is_skipped_and_reported(tmp_path: Path) -> None:
    """A newer run that cannot be ingested never hides the older good run; it is named in the summary."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD)
    _publish(fake, NEW_PARTIAL, files=ONLY_RESULTS, fields={"status": "failed"})
    summary = _fetch(fake, tmp_path)
    assert summary["execution_id"] == "a1" and summary["run_status"] == "succeeded"
    assert len(summary["skipped_runs"]) == 1
    skipped = summary["skipped_runs"][0]
    assert (skipped["execution_id"], skipped["run_date"], skipped["status"]) == ("b1", NEW_PARTIAL[0], "failed")
    assert "dbt/manifest.json" in skipped["reason"]
    assert (tmp_path / "manifest.json").read_bytes() == MANIFEST
    assert _prefix("spark", NEW_PARTIAL[0], "b1") + "dbt/run_results.json" not in fake.object_gets()


def test_skipped_runs_is_empty_when_the_newest_run_is_ingested(tmp_path: Path) -> None:
    """Nothing is reported as skipped when the newest complete run is ingestible."""
    assert _fetch(_four_runs(), tmp_path)["skipped_runs"] == []  # pylint: disable=use-implicit-booleaness-not-comparison


def test_newest_failed_run_with_both_files_is_ingested_and_its_status_reported(tmp_path: Path) -> None:
    """A failed run that carries both required files is the latest run: ingested, status failed."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD)
    _publish(fake, NEW_PARTIAL, fields={"status": "failed"})
    summary = _fetch(fake, tmp_path)
    assert (summary["execution_id"], summary["run_status"], summary["skipped_runs"]) == ("b1", "failed", [])


def test_no_ingestible_run_lists_what_was_skipped_and_writes_nothing(tmp_path: Path) -> None:
    """When every complete run lacks a required file, the error names each run, why, and --execution-id."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD, files={"dbt/manifest.json": MANIFEST})
    _publish(fake, NEW_PARTIAL, files=ONLY_RESULTS, fields={"status": "failed"})
    with pytest.raises(EvidenceError) as raised:
        _fetch(fake, tmp_path)
    message = str(raised.value)
    assert "No ingestible run" in message and "--execution-id" in message
    assert "b1 (its receipt lists no dbt/manifest.json)" in message
    assert "a1 (its receipt lists no dbt/run_results.json)" in message
    assert not list(tmp_path.iterdir())


def test_explicit_execution_id_of_an_uningestible_run_keeps_its_precise_error(tmp_path: Path) -> None:
    """--execution-id never skips: the named run's own problem is reported."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD)
    _publish(fake, NEW_PARTIAL, files=ONLY_RESULTS, fields={"status": "failed"})
    with pytest.raises(EvidenceError, match="execution_id=b1/ lists no dbt/manifest.json"):
        _fetch(fake, tmp_path, "b1")


def test_malformed_receipt_of_a_newer_run_is_an_error_not_a_skip(tmp_path: Path) -> None:
    """Only a receipt that omits a required file is skipped; an invalid one is refused loudly."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD)
    _publish(fake, NEW_PARTIAL, fields={"evidence_version": 2})
    with pytest.raises(EvidenceError, match="evidence_version 2"):
        _fetch(fake, tmp_path)


def test_latest_refuses_a_newest_execution_id_that_appears_under_two_run_dates(tmp_path: Path) -> None:
    """Consistent with --execution-id: an ambiguous newest run is refused, not resolved to one run_date."""
    fake = FakeS3()
    _publish(fake, ("2025-12-28", "a1", "2025-12-28T08:00:00"))
    _publish(fake, OLD_GOOD)
    with pytest.raises(EvidenceError, match="a1 appears under more than one run_date.*newest ingestible run"):
        _fetch(fake, tmp_path)
    assert not list(tmp_path.iterdir())
    assert not [key for key in fake.object_gets() if key.endswith(("manifest.json", "run_results.json"))]


def test_duplicate_id_on_an_older_run_does_not_block_a_newer_unique_run(tmp_path: Path) -> None:
    """Only the selected run's id must be unambiguous."""
    fake = FakeS3()
    _publish(fake, ("2025-12-28", "a1", "2025-12-28T08:00:00"))
    _publish(fake, OLD_GOOD)
    _publish(fake, NEW_PARTIAL)
    assert _fetch(fake, tmp_path)["execution_id"] == "b1"


def test_engine_is_validated_before_any_request(tmp_path: Path) -> None:
    """An unknown engine is refused without touching S3."""
    fake = _four_runs()
    with pytest.raises(EvidenceError, match="engine must be one of spark, polars"):
        _fetch(fake, tmp_path, engine="duckdb")
    assert not fake.requests


def test_receipt_cannot_list_itself(tmp_path: Path) -> None:
    """A receipt that claims to cover receipt.json is refused (it cannot attest itself)."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fields = {"files": {"receipt.json": {"bytes": 1, "sha256": "0" * 64}}}
    fake.put(prefix + "receipt.json", _receipt("spark", RUN_A[0], RUN_A[1], {}, fields), RUN_A[2])
    with pytest.raises(EvidenceError, match="invalid file name"):
        _fetch(fake, tmp_path)


def test_receipt_size_is_bounded(tmp_path: Path) -> None:
    """A receipt that promises a file larger than MAX_FILE_BYTES is refused before anything is downloaded."""
    too_big = {"bytes": evidence.MAX_FILE_BYTES + 1, "sha256": "0" * 64}
    fake = FakeS3()
    _publish(fake, RUN_A, fields={"files": {"dbt/manifest.json": too_big}})
    with pytest.raises(EvidenceError, match="no valid size"):
        _fetch(fake, tmp_path)
    ok = {"bytes": evidence.MAX_FILE_BYTES, "sha256": "0" * 64}
    assert evidence._file_entry(Run("spark", "d", "e"), "dbt/manifest.json", ok) is None  # pylint: disable=protected-access


def test_existing_target_file_is_never_overwritten(tmp_path: Path) -> None:
    """The evidence is written exclusively: a file already in the folder is an error and keeps its content."""
    (tmp_path / "manifest.json").write_bytes(b"operator file")
    with pytest.raises(FileExistsError):
        _fetch(_four_runs(), tmp_path)
    assert (tmp_path / "manifest.json").read_bytes() == b"operator file"


@pytest.mark.parametrize(
    "error",
    [
        ClientError(
            {"Error": {"Code": "Weird", "Message": f"boom {SECRET}"}, "ResponseMetadata": {"HTTPStatusCode": 500}},
            "GetObject",
        ),
        BotoCoreError(),
        EndpointConnectionError(endpoint_url=f"https://x/?sig={SECRET}"),
    ],
)
def test_s3_failure_message_never_carries_the_underlying_text(error: Exception) -> None:
    """Whatever the S3 or transport error says (a canary secret here), the raised message holds none of it."""
    if isinstance(error, BotoCoreError):
        error.kwargs = {"detail": SECRET}
        error.fmt = f"transport said {SECRET}"
    message = str(evidence._s3_failure("read", "s3://b/k", error))  # pylint: disable=protected-access
    assert "S3 read of s3://b/k failed" in message
    assert SECRET not in message and SECRET[:12] not in message and "boom" not in message


def test_listed_file_missing_from_s3_is_reported(tmp_path: Path) -> None:
    """A receipt entry without an object fails with the key and the S3 code."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    del fake.objects[prefix + "dbt/run_results.json"]
    with pytest.raises(EvidenceError, match=r"dbt/run_results\.json failed: NoSuchKey \(HTTP 404\)"):
        _fetch(fake, tmp_path)


def test_foreign_keys_under_the_engine_prefix_are_ignored(tmp_path: Path) -> None:
    """Keys that do not follow the run layout (bad date, nested ids, no run) never become runs."""
    fake = FakeS3()
    _publish(fake, RUN_A)
    fake.put("run-evidence/v1/engine=spark/run_date=2025-13-40/execution_id=x/receipt.json", b"{}", "2026-02-01T00:00")
    fake.put("run-evidence/v1/engine=spark/stray.json", b"{}", "2026-02-01T00:00:00")
    fake.put("run-evidence/v1/engine=spark/run_date=2026-02-01/execution_id=-x/receipt.json", b"{}", "2026-02-01T00:00")
    fake.put("run-evidence/v1/engine=polars/run_date=2026-02-01/execution_id=p/receipt.json", b"{}", "2026-02-01T00:00")
    assert _fetch(fake, tmp_path)["execution_id"] == RUN_A[1]


def test_requests_are_path_style_sigv4_for_the_reader_key(tmp_path: Path) -> None:
    """Every request is signed with SigV4 for service s3 in the configured region, path-style, without the secret."""
    fake = _four_runs()
    _fetch(fake, tmp_path)
    for request in fake.requests:
        headers = {
            key.lower(): value.decode() if isinstance(value, bytes) else value for key, value in request.headers.items()
        }
        authorization = headers["authorization"]
        assert authorization.startswith(f"AWS4-HMAC-SHA256 Credential={ACCESS_KEY}/")
        assert "/us-east-1/s3/aws4_request, SignedHeaders=" in authorization
        assert "host" in authorization.split("SignedHeaders=")[1].split(",")[0].split(";")
        assert len(authorization.rsplit("Signature=", 1)[1]) == 64
        assert headers["x-amz-content-sha256"] and headers["x-amz-date"]
        assert urlsplit(request.url).netloc == "s3.example.com:9000"
        assert SECRET not in request.url and all(SECRET not in value for value in headers.values())


def test_errors_and_output_never_hold_the_secret(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """AccessDenied explains the policy, names no credential; the summary and repr hold none either."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.errors[prefix + "receipt.json"] = (403, "AccessDenied")
    with pytest.raises(EvidenceError) as raised:
        _fetch(fake, tmp_path)
    assert "AccessDenied (HTTP 403)" in str(raised.value) and "run-evidence/*" in str(raised.value)
    del fake.errors[prefix + "receipt.json"]
    summary = _fetch(fake, tmp_path)
    captured = capsys.readouterr()
    for text in (
        str(raised.value),
        repr(raised.value),
        json.dumps(summary),
        repr(_settings()),
        captured.out,
        captured.err,
    ):
        assert SECRET not in text and SECRET[:12] not in text


def test_settings_come_from_the_staged_credential() -> None:
    """S3_READER_JSON gives the key; the endpoint falls back to S3_FQDN; problems are reported without the value."""
    staged = json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET})
    settings = evidence.load_settings({"S3_READER_JSON": staged, "S3_FQDN": "s3.example.com"})
    assert (settings.endpoint, settings.bucket, settings.region) == (ENDPOINT, BUCKET, "us-east-1")
    assert (settings.access_key_id, settings.secret_access_key) == (ACCESS_KEY, SECRET)
    explicit = json.dumps(
        {"access_key_id": ACCESS_KEY, "secret_access_key": SECRET, "endpoint": "https://s3.lab:9000/", "bucket": "b"}
    )
    assert evidence.load_settings({"S3_READER_JSON": explicit}).endpoint == "https://s3.lab:9000"
    problems = {
        "": "is not set",
        f"not json {SECRET}": "not valid JSON",
        "[1]": "not a JSON object",
        json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": ""}): "lacks: secret_access_key",
        json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET}): "https:// URL",
        json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET, "endpoint": "http://s3:9000"}): "https",
        json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET, "endpoint": "https://s3/x"}): "path",
    }
    for raw, message in problems.items():
        with pytest.raises(EvidenceError, match=message) as raised:
            evidence.load_settings({"S3_READER_JSON": raw})
        assert SECRET not in str(raised.value)


@pytest.mark.parametrize(
    ("error", "hint"),
    [
        (SSLError(endpoint_url=ENDPOINT, error=f"certificate verify failed {SECRET}"), "chain to the CA in"),
        (EndpointConnectionError(endpoint_url=ENDPOINT), "port 9000"),
        (ConnectTimeoutError(endpoint_url=ENDPOINT), "port 9000"),
    ],
)
def test_transport_failures_say_what_to_check(error: Exception, hint: str) -> None:
    """A TLS or connection failure names what the operator must fix, not the underlying text."""
    message = str(evidence._s3_failure("listing", "s3://b/p/", error))  # pylint: disable=protected-access
    assert hint in message and type(error).__name__ in message and SECRET not in message


@contextmanager
def _tls_s3(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """A loopback HTTPS endpoint answering ListObjectsV2 with no keys; yields its URL and the CA that issued it."""
    certificate, key, ca = tls_pair("localhost")
    (tmp_path / "server.pem").write_text(certificate, encoding="ascii")
    (tmp_path / "server.key").write_text(key, encoding="ascii")
    (tmp_path / "ca.pem").write_text(ca, encoding="ascii")

    class Handler(BaseHTTPRequestHandler):
        """Answer every GET with an empty ListBucketResult, without request logging."""

        def do_GET(self) -> None:  # noqa: N802  # pylint: disable=invalid-name
            """Reply as an empty bucket would."""
            body = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                f"<Name>{BUCKET}</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # pylint: disable=redefined-builtin
            """Suppress HTTP request logs."""

    class Server(HTTPServer):
        """Drop connections whose TLS handshake the client rejected, quietly."""

        def handle_error(self, request: Any, client_address: Any) -> None:
            """Ignore failed handshakes."""

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "server.pem", tmp_path / "server.key")
    server = Server(("127.0.0.1", 0), Handler)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield f"https://localhost:{server.server_address[1]}", tmp_path / "ca.pem"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_only_the_lab_ca_is_trusted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The client verifies the endpoint against CA_BUNDLE: the issuing CA is accepted, any other CA is refused."""
    _, _, other_ca = tls_pair("localhost")
    (tmp_path / "other-ca.pem").write_text(other_ca, encoding="ascii")
    with _tls_s3(tmp_path) as (endpoint, lab_ca):
        settings = Settings(endpoint, BUCKET, "us-east-1", ACCESS_KEY, SECRET)
        monkeypatch.setattr(evidence, "CA_BUNDLE", str(lab_ca))
        assert not evidence.list_runs(evidence.s3_client(settings), BUCKET, "spark")
        monkeypatch.setattr(evidence, "CA_BUNDLE", str(tmp_path / "other-ca.pem"))
        with pytest.raises(EvidenceError, match="SSLError; the endpoint certificate must chain") as raised:
            evidence.list_runs(evidence.s3_client(settings), BUCKET, "spark")
        assert SECRET not in str(raised.value)


@pytest.mark.parametrize("execution_id", ["../receipt", "a/b", "", ".hidden", "x" * 129])
def test_execution_id_is_one_safe_segment(tmp_path: Path, execution_id: str) -> None:
    """An id that could steer the key elsewhere is refused before any request is sent."""
    fake = _four_runs()
    with pytest.raises(EvidenceError, match="one path segment"):
        _fetch(fake, tmp_path, execution_id)
    assert not fake.requests


class _FakeWorkflow:
    """Stands in for metadata.workflow.metadata.MetadataWorkflow and records what the dbt source would read."""

    seen: dict[str, Any] = {}

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.steps: list[Any] = []

    @classmethod
    def create(cls, config: dict[str, Any]) -> _FakeWorkflow:
        """Keep the config like the real workflow factory."""
        return cls(config)

    def execute(self) -> None:
        """Read the artifact files while they exist, as the dbt source does."""
        source = self.config["source"]["sourceConfig"]["config"]["dbtConfigSource"]
        _FakeWorkflow.seen = {
            key: (Path(value), Path(value).read_bytes()) for key, value in source.items() if key.endswith("FilePath")
        }

    def stop(self) -> None:
        """Nothing to release."""


@pytest.fixture(name="fake_workflow")
def _fake_workflow(monkeypatch: pytest.MonkeyPatch) -> type[_FakeWorkflow]:
    module = ModuleType("metadata.workflow.metadata")
    module.MetadataWorkflow = _FakeWorkflow  # type: ignore[attr-defined]
    for name in ("metadata", "metadata.workflow"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    monkeypatch.setitem(sys.modules, "metadata.workflow.metadata", module)
    om = SimpleNamespace(_http=SimpleNamespace(headers={"Authorization": "Bearer om-token"}))
    monkeypatch.setattr(dbt, "OpenMetadata", lambda: om)
    monkeypatch.setenv("OM_URL", "http://openmetadata-server:8585")
    _FakeWorkflow.seen = {}
    return _FakeWorkflow


def _serve_s3(monkeypatch: pytest.MonkeyPatch, fake: FakeS3) -> None:
    """Stage the reader credential like om_govern does and point the client at the fake endpoint."""
    monkeypatch.setenv("S3_READER_JSON", json.dumps({"access_key_id": ACCESS_KEY, "secret_access_key": SECRET}))
    monkeypatch.setenv("S3_FQDN", "s3.example.com")
    monkeypatch.setattr(evidence, "s3_client", lambda settings: _client(fake))


def test_dbt_task_ingests_verified_s3_bytes_then_removes_them(
    monkeypatch: pytest.MonkeyPatch, fake_workflow: type[_FakeWorkflow], capsys: pytest.CaptureFixture[str]
) -> None:
    """`python -m governance dbt spark` reads the latest run from S3; the workflow sees exactly the verified bytes."""
    fake = _four_runs()
    _serve_s3(monkeypatch, fake)
    assert governance_cli.main(["dbt", "spark"]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["source"] == "s3" and output["evidence"]["execution_id"] == RUN_A[1]
    seen = fake_workflow.seen
    assert seen["dbtManifestFilePath"][1] == MANIFEST and seen["dbtRunResultsFilePath"][1] == RUN_RESULTS
    assert "dbtCatalogFilePath" not in seen
    assert not seen["dbtManifestFilePath"][0].parent.exists(), "the temporary folder is removed afterwards"
    assert SECRET not in json.dumps(output)


def test_dbt_task_ingests_the_requested_execution(
    monkeypatch: pytest.MonkeyPatch, fake_workflow: type[_FakeWorkflow], capsys: pytest.CaptureFixture[str]
) -> None:
    """--execution-id reaches the S3 fetch: that older run is ingested instead of the latest complete one."""
    fake = _four_runs()
    _serve_s3(monkeypatch, fake)
    assert governance_cli.main(["dbt", "spark", "--execution-id", RUN_D[1]]) == 0
    fetched = json.loads(capsys.readouterr().out)["evidence"]
    assert (fetched["execution_id"], fetched["run_date"], fetched["selected"]) == (RUN_D[1], RUN_D[0], "requested")
    assert fake.object_gets()[0] == _prefix("spark", RUN_D[0], RUN_D[1]) + "receipt.json"
    assert fake_workflow.seen["dbtManifestFilePath"][1] == MANIFEST


def test_dbt_task_reports_unverifiable_evidence_as_an_error(
    monkeypatch: pytest.MonkeyPatch, fake_workflow: type[_FakeWorkflow], capsys: pytest.CaptureFixture[str]
) -> None:
    """A mismatching run stops the task (exit 1, one JSON error line) before the workflow starts."""
    fake = FakeS3()
    prefix = _publish(fake, RUN_A)
    fake.put(prefix + "dbt/manifest.json", MANIFEST.replace(b"1.9.0", b"1.9.9"), RUN_A[2])
    _serve_s3(monkeypatch, fake)
    assert governance_cli.main(["dbt", "spark", "--execution-id", RUN_A[1]]) == 1
    assert "SHA-256" in json.loads(capsys.readouterr().out)["error"]
    assert not fake_workflow.seen


def test_dbt_task_prints_run_status_and_skipped_runs_at_the_top_level(
    monkeypatch: pytest.MonkeyPatch, fake_workflow: type[_FakeWorkflow], capsys: pytest.CaptureFixture[str]
) -> None:
    """A failed run is ingested with exit 0, but run_status is a top-level key and skipped runs are listed."""
    fake = FakeS3()
    _publish(fake, OLD_GOOD)
    _publish(fake, ("2025-12-31", "c1", "2025-12-31T09:00:00"), fields={"status": "failed"})
    _publish(fake, NEW_PARTIAL, files=ONLY_RESULTS, fields={"status": "failed"})
    _serve_s3(monkeypatch, fake)
    assert governance_cli.main(["dbt", "spark"]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["run_status"] == "failed" and output["evidence"]["execution_id"] == "c1"
    assert [item["execution_id"] for item in output["evidence"]["skipped_runs"]] == ["b1"]
    assert fake_workflow.seen["dbtManifestFilePath"][1] == MANIFEST


def test_dbt_task_still_reads_a_staged_folder(fake_workflow: type[_FakeWorkflow], tmp_path: Path) -> None:
    """--artifacts keeps the operator-staged path and never touches S3."""
    folder = tmp_path / "polars"
    folder.mkdir()
    for name, data in (("manifest.json", MANIFEST), ("run_results.json", RUN_RESULTS), ("catalog.json", CATALOG)):
        (folder / name).write_bytes(data)
    summary = dbt.run("polars", tmp_path)
    assert summary["source"] == "local"
    assert fake_workflow.seen["dbtCatalogFilePath"] == (folder / "catalog.json", CATALOG)
    with pytest.raises(ValueError, match="cannot be combined"):
        dbt.run("polars", tmp_path, RUN_A[1])
    with pytest.raises(SystemExit):
        governance_cli.main(["dbt", "polars", "--artifacts", str(tmp_path), "--execution-id", RUN_A[1]])

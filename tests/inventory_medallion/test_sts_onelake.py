"""Vended-credential enforcement and the non-fatal OneLake interoperability check, through the actual cells.

The local catalog stands in for Polaris and FakeOneLake for the virtual Delta log; neither is live STS or OneLake.
"""

import json
import threading

import pytest

from .support import execute, run_flow

BRONZE = "bronze.br_inventory_stock"
SILVER = "silver.sl_inventory"
GOLD = "gold.gd_fct_replenishment"
REFUSAL = r"Polaris/MinIO STS did not vend S3 credentials for bronze\.br_inventory_stock; .* refuses any static-key"


@pytest.mark.parametrize("table", ["bronze.br_inventory_stock", "silver.sl_inventory", "gold.gd_fct_replenishment"])
def test_missing_vended_credentials_refuse_verification(make_run, capsys: pytest.CaptureFixture, table: str) -> None:
    """Each independent readback requires vended STS credentials; no receipt or exit without them."""
    namespace = make_run()
    namespace["vend"] = lambda action, key: not (action == "load" and key == table)
    run_flow(namespace, "publish")
    with pytest.raises(PermissionError, match="did not vend S3 credentials for " + table.replace(".", r"\.")):
        execute(namespace, "verify")
    assert not namespace["exits"] and "receipt" not in namespace
    output = capsys.readouterr()
    assert "vended-" not in output.out + output.err


def test_static_catalog_key_is_refused(make_run) -> None:
    """A static S3 key on the verification catalog is never used as a fallback, even when credentials are vended."""
    namespace = make_run()
    namespace["local_catalog"].properties["s3.access-key-id"] = "STATIC_SENTINEL"
    with pytest.raises(PermissionError, match="static S3 key") as failure:
        run_flow(namespace)
    assert "STATIC_SENTINEL" not in str(failure.value)
    assert not namespace["exits"] and "receipt" not in namespace


def test_vended_credentials_check_is_presence_only(helpers: dict) -> None:
    """Every vended key must be a non-empty string; the error never contains credential values."""

    class Holder:  # pylint: disable=too-few-public-methods
        """Minimal attribute holder for table.io and table.catalog."""

        def __init__(self, **values) -> None:
            self.__dict__.update(values)

    vended = {
        "s3.access-key-id": "ACCESS_SENTINEL",
        "s3.secret-access-key": "SECRET_SENTINEL",
        "s3.session-token": "TOKEN_SENTINEL",
    }
    catalog = Holder(properties={"uri": "https://polaris.local.test:8181/api/catalog"})
    helpers["require_vended_credentials"](Holder(io=Holder(properties=vended), catalog=catalog), ("gold", "t"))
    for key in vended:
        for value in ("", " ", None):
            table = Holder(io=Holder(properties=vended | {key: value}), catalog=catalog)
            with pytest.raises(PermissionError, match="did not vend") as failure:
                helpers["require_vended_credentials"](table, ("gold", "t"))
            assert "SENTINEL" not in str(failure.value)


def test_onelake_check_passes_when_snapshot_and_rows_match(make_run, capsys: pytest.CaptureFixture) -> None:
    """Every shortcut names the committed metadata file at the first poll and returns the Polaris row count."""
    namespace = make_run()
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    commits = namespace["receipt"]["polaris_commits"]
    assert interop["status"] == "passed" and list(interop["tables"]) == list(commits)
    for key, result in interop["tables"].items():
        assert result["status"] == "passed"
        assert result["latest_metadata"] == commits[key]["metadata_location"].rsplit("/", 1)[-1]
        assert result["onelake_row_count"] == result["polaris_row_count"] == commits[key]["row_count"]
        assert result["delay_seconds"] >= 0
        assert result["path"].endswith("/Tables/" + key.replace(".", "/"))
    assert not namespace["clock"].sleeps
    assert "OneLake interoperability check passed" in capsys.readouterr().out


def test_onelake_reads_overlap(make_run) -> None:
    """One pass reads all five Delta views at the same time; reading them one at a time would break the barrier."""
    namespace = make_run()
    onelake = namespace["onelake"]
    barrier, row_count = threading.Barrier(5, timeout=10), onelake.row_count

    def overlapping(path: str) -> int:
        barrier.wait()
        return row_count(path)

    onelake.row_count = overlapping
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert [result["status"] for result in interop["tables"].values()] == ["passed"] * 5, interop


def test_onelake_check_polls_until_conversion_catches_up(make_run) -> None:
    """An older Latest Metadata keeps polling every 10 seconds until the committed file appears."""
    namespace = make_run()
    onelake = namespace["onelake"]
    committed = onelake.default_log

    def lagging(key: str) -> str:
        if onelake.observations.count(key) <= 3:
            return "Status: Succeeded\nLatest Metadata: 00000-older.metadata.json\n"
        return committed(key)

    onelake.logs[SILVER] = lagging
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert interop["status"] == "passed" and interop["tables"][SILVER]["status"] == "passed"
    assert namespace["clock"].sleeps == [10, 10, 10]
    assert onelake.observations.count(SILVER) == 4 and onelake.observations.count(BRONZE) == 1


def test_onelake_timeout_is_shared_and_never_fails_the_etl(make_run, capsys: pytest.CaptureFixture) -> None:
    """Two lagging tables share one deadline; the receipt reports timeout and the notebook still exits."""
    namespace = make_run()
    namespace["onelake"].logs[SILVER] = "Status: Succeeded\nLatest Metadata: 00000-older.metadata.json\n"
    namespace["onelake"].logs[GOLD] = None
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert interop["status"] == "failed" and interop["timeout_seconds"] == 600
    assert interop["tables"][SILVER]["status"] == interop["tables"][GOLD]["status"] == "timeout"
    assert interop["tables"][SILVER]["latest_metadata"] == "00000-older.metadata.json"
    assert interop["tables"][SILVER]["delay_seconds"] is None
    assert interop["tables"][BRONZE]["status"] == "passed"
    assert sum(namespace["clock"].sleeps) == 600 and max(namespace["clock"].sleeps) == 10
    assert len(namespace["exits"]) == 1 and namespace["receipt"]["counts"]["proposals"] == 7
    assert "OneLake interoperability check FAILED; v2 stays experimental" in capsys.readouterr().out


def test_onelake_conversion_failure_is_reported_bounded(make_run) -> None:
    """A Failed log for the committed metadata reports its category and a bounded error excerpt."""
    namespace = make_run()
    onelake = namespace["onelake"]

    def failed(key: str) -> str:
        name = onelake.default_log(key).split("Latest Metadata:")[1].strip()
        return (
            "Status:             Failed\n"
            "Timestamp (UTC):    2025-07-29T19:04:11Z\n"
            f"Latest Metadata:    {name}\n"
            "Error Code:         UnsupportedType\n"
            "Error Category:     USER\n"
            f"Error Details:      {'x' * 2000}\n"
        )

    onelake.logs[GOLD] = failed
    run_flow(namespace)
    result = namespace["receipt"]["onelake_interop"]["tables"][GOLD]
    assert namespace["receipt"]["onelake_interop"]["status"] == "failed"
    assert result["status"] == "conversion_failed" and result["conversion_status"] == "Failed"
    assert result["error_category"] == "USER" and len(result["error_details"]) <= 500
    assert result["onelake_row_count"] is None and not namespace["clock"].sleeps
    assert len(namespace["exits"]) == 1


def test_onelake_failed_log_for_older_metadata_is_conversion_failure(make_run) -> None:
    """A Failed log that never reaches the committed metadata ends as conversion_failed after the deadline."""
    namespace = make_run()
    namespace["onelake"].logs[GOLD] = (
        "Status:             Failed\nLatest Metadata:    00000-older.metadata.json\nError Category:     SYSTEM\n"
    )
    run_flow(namespace)
    result = namespace["receipt"]["onelake_interop"]["tables"][GOLD]
    assert result["status"] == "conversion_failed" and result["error_category"] == "SYSTEM"
    assert sum(namespace["clock"].sleeps) == 600 and len(namespace["exits"]) == 1


def test_onelake_row_mismatch_is_reported(make_run) -> None:
    """The committed snapshot is visible, but the Delta view count differs from the Polaris count."""
    namespace = make_run()
    namespace["onelake"].rows[SILVER] = 143
    run_flow(namespace)
    result = namespace["receipt"]["onelake_interop"]["tables"][SILVER]
    assert namespace["receipt"]["onelake_interop"]["status"] == "failed"
    assert (result["status"], result["polaris_row_count"], result["onelake_row_count"]) == ("row_mismatch", 144, 143)
    assert len(namespace["exits"]) == 1


def test_onelake_missing_shortcut_is_reported(make_run) -> None:
    """An absent table shortcut is reported at once, without waiting for the deadline."""
    namespace = make_run()
    namespace["onelake"].missing.add(BRONZE)
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert interop["status"] == "failed" and interop["tables"][BRONZE]["status"] == "missing_shortcut"
    assert all(result["status"] == "passed" for key, result in interop["tables"].items() if key != BRONZE)
    assert not namespace["clock"].sleeps and len(namespace["exits"]) == 1


def test_onelake_read_error_is_evidence_not_failure(make_run) -> None:
    """An unexpected OneLake error is check_error for that table only; the others and the ETL still complete."""
    namespace = make_run()
    head = namespace["notebookutils"].fs.head

    def broken(path: str, max_bytes: int) -> str:
        if "/gold/gd_fct_replenishment/" in path:
            raise OSError("transport " + "y" * 2000)
        return head(path, max_bytes)

    namespace["notebookutils"].fs.head = broken
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert interop["status"] == "failed"
    result = interop["tables"][GOLD]
    assert (result["status"], result["error_type"], len(result["error_details"])) == ("check_error", "OSError", 500)
    assert all(result["status"] == "passed" for key, result in interop["tables"].items() if key != GOLD)
    assert len(namespace["exits"]) == 1


@pytest.mark.parametrize("tail", ["", "\nnext line"])
def test_onelake_error_with_a_signed_url_keeps_the_receipt(make_run, capsys: pytest.CaptureFixture, tail: str) -> None:
    """The scan accepts the mask it left in a OneLake error, so the receipt, scanned as JSON, is still written."""
    namespace = make_run()
    head = namespace["notebookutils"].fs.head

    def broken(path: str, max_bytes: int) -> str:
        if "/gold/gd_fct_replenishment/" in path:
            raise OSError(f"403 for https://b.s3.test/k?X-Amz-Signature=abc123{tail}")
        return head(path, max_bytes)

    namespace["notebookutils"].fs.head = broken
    run_flow(namespace)
    assert len(namespace["exits"]) == 1
    result = json.loads(namespace["exits"][0])["onelake_interop"]["tables"][GOLD]
    assert result["status"] == "check_error"
    assert result["error_details"] == f"403 for https://b.s3.test/k?X-Amz-Signature=***{tail}"
    output = capsys.readouterr()
    written = "".join(namespace["notebookutils"].fs.files.values())
    assert "abc123" not in namespace["exits"][0] + output.out + output.err + written


def test_onelake_unexpected_error_never_fails_the_etl(make_run, capsys: pytest.CaptureFixture) -> None:
    """Even an error outside the per-table guard is recorded, and the notebook still exits with the receipt."""
    namespace = make_run()

    def broken(_commits: dict, _timeout: int) -> dict:
        raise RuntimeError("unexpected")

    namespace["check_onelake_interop"] = broken
    run_flow(namespace)
    interop = namespace["receipt"]["onelake_interop"]
    assert (interop["status"], interop["error_type"], interop["tables"]) == ("failed", "RuntimeError", {})
    assert len(namespace["exits"]) == 1
    assert "OneLake interoperability check FAILED; v2 stays experimental" in capsys.readouterr().out


@pytest.mark.parametrize(("value", "expected"), [("180", 180), ("0", 0), ("3600", 3600), (90, 90)])
def test_onelake_timeout_parameter(helpers: dict, value: object, expected: int) -> None:
    """Whole seconds from 0 to 3600, as the string parameter the binder writes."""
    assert helpers["onelake_timeout_seconds"](value) == expected


@pytest.mark.parametrize("value", ["", "-1", "3601", "1.5", "18O", None, True, 1.0])
def test_bad_onelake_timeout_parameter(helpers: dict, value: object) -> None:
    """No negative, fractional, boolean or unbounded deadline."""
    with pytest.raises(ValueError, match="ONELAKE_TIMEOUT_SECONDS"):
        helpers["onelake_timeout_seconds"](value)


def test_table_shortcut_path_and_log_parsing(helpers: dict) -> None:
    """Shortcut paths follow Tables/<layer>/<table>; the documented failure block parses tolerantly."""
    workspace, lakehouse = "6f1c2a8e-0b1d-4e2f-9a3b-5c6d7e8f9a0b", "0a9b8c7d-6e5f-4a3b-8c1d-2e3f4a5b6c7d"
    assert helpers["table_shortcut_path"](workspace, lakehouse, "gold/gd_fct_replenishment") == (
        f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}/Tables/gold/gd_fct_replenishment"
    )
    with pytest.raises(ValueError):
        helpers["table_shortcut_path"](workspace, workspace, "gold/gd_fct_replenishment")
    log = (
        "Status:             Failed\n"
        "Timestamp (UTC):    2025-07-29T19:04:11Z\n"
        "Latest Metadata:    00000000000000000012.metadata.json\n"
        "Error Code:\n"
        "Error Category:     USER\n"
    )
    assert helpers["parse_conversion_log"](log) == {
        "status": "Failed",
        "timestamp (utc)": "2025-07-29T19:04:11Z",
        "latest metadata": "00000000000000000012.metadata.json",
        "error code": "",
        "error category": "USER",
    }

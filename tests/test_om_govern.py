"""Offline tests for the governance task runner: nothing here starts ssh or touches a lab."""

from pathlib import Path
import re
import sys
import tarfile

import pytest

from scripts import om_govern


class _Recorder:  # pylint: disable=too-few-public-methods
    """Fake process runner that records every command and the script sent on stdin."""

    def __init__(self, codes: tuple[int, ...] = (0, 0)) -> None:
        self.calls: list[tuple[list[str], str | None]] = []
        self._codes = list(codes)

    def __call__(self, argv: list[str], stdin: str | None = None) -> int:
        self.calls.append((argv, stdin))
        return self._codes.pop(0) if self._codes else 0


def _artifacts(root: Path, engine: str = "spark", names: tuple[str, ...] = om_govern.ARTIFACT_FILES) -> Path:
    folder = root / "dbt" / engine
    folder.mkdir(parents=True)
    for name in names:
        (folder / name).write_text("{}", encoding="utf-8")
    return root


def test_catalog_changing_tasks_are_a_plan_without_confirm(config_file: Path, tmp_path: Path) -> None:
    """register, dbt and glossary change the catalog, so without --confirm nothing is copied or run."""
    root = _artifacts(tmp_path / "artifacts")
    recorder = _Recorder()
    for task in (["register"], ["glossary"], ["dbt", "spark", "--artifacts-root", str(root)]):
        assert om_govern.main([*task, "--config", str(config_file)], run=recorder) == 0
    assert not recorder.calls


def test_read_only_tasks_run_without_confirm_and_the_script_holds_no_secret(config_file: Path) -> None:
    """explain copies the package and runs one script that reads the credentials on the VM, not locally."""
    recorder = _Recorder()
    assert om_govern.main(["explain", "--units", "373", "--config", str(config_file)], run=recorder) == 0
    assert len(recorder.calls) == 2
    scp_command, ssh_command = recorder.calls[0][0], recorder.calls[1][0]
    script = recorder.calls[1][1] or ""
    assert scp_command[0] == "scp" and ssh_command[:1] == ["ssh"] and ssh_command[-3:] == ["sudo", "sh", "-s"]
    assert "StrictHostKeyChecking=accept-new" in ssh_command and "BatchMode=yes" in ssh_command
    assert 'test "$(hostname)" = inventory-om' in script
    assert "python3 -m governance explain --engine spark --units 373" in script
    assert "-e POLARIS_FQDN=polaris.example.com -e S3_FQDN=s3.example.com" in script
    assert "OM_ADMIN_PASSWORD=" in script and "password" not in script.replace("admin-password", "")
    assert "S3_READER_JSON" not in script and "s3-reader.json" not in script


def test_task_arguments_are_shell_quoted() -> None:
    """A value with shell metacharacters reaches the remote shell as one quoted word."""
    config = {"polaris_fqdn": "a b", "s3_fqdn": "s3.example.com"}
    script = om_govern.remote_script(config, ["register", "--snapshot-date", "2026; rm -rf /"])
    assert "--snapshot-date '2026; rm -rf /'" in script
    assert "-e POLARIS_FQDN='a b'" in script


def test_package_holds_the_governance_modules_and_the_artifacts_but_no_bytecode(tmp_path: Path) -> None:
    """The tarball carries governance/ and the artifacts as extra/, with neutral modes and no .pyc files."""
    root = _artifacts(tmp_path / "artifacts")
    target = tmp_path / "gov.tgz"
    om_govern.build_package(target, root)
    with tarfile.open(target) as archive:
        names = archive.getnames()
        modes = {member.mode for member in archive.getmembers() if member.isfile()}
    assert "governance/__main__.py" in names
    assert "extra/dbt/spark/run_results.json" in names
    assert not [name for name in names if "__pycache__" in name or name.endswith(".pyc")]
    assert modes == {0o644}


def test_dbt_refuses_incomplete_artifacts_before_any_connection(
    config_file: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """dbt checks the engine's three artifacts locally and opens no connection when one is missing."""
    root = _artifacts(tmp_path / "artifacts", names=("manifest.json",))
    recorder = _Recorder()
    code = om_govern.main(
        ["dbt", "spark", "--artifacts-root", str(root), "--config", str(config_file), "--confirm"], run=recorder
    )
    assert code == 1 and not recorder.calls
    assert "catalog.json, run_results.json" in capsys.readouterr().err


def test_the_script_reaches_the_remote_shell_with_unix_line_endings() -> None:
    """A Windows host must not turn the script's newlines into CRLF, which a remote sh rejects."""
    probe = "import sys; sys.exit(1 if b'\\r' in sys.stdin.buffer.read() else 0)"
    assert om_govern.run_process([sys.executable, "-c", probe], "set -eu\ntrue\n") == 0


def test_a_failed_copy_stops_before_the_script_runs(config_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """When scp fails (for example, no tunnel), its exit code is returned and the script is never sent."""
    recorder = _Recorder(codes=(255,))
    assert om_govern.main(["check", "--config", str(config_file)], run=recorder) == 255
    assert len(recorder.calls) == 1
    assert "Bastion tunnel" in capsys.readouterr().err


def _dbt(config_file: Path, monkeypatch: pytest.MonkeyPatch, *options: str) -> tuple[_Recorder, list[Path | None]]:
    """Run a confirmed dbt task against the recorder; return it and the artifact folders that were packaged."""
    packaged: list[Path | None] = []
    monkeypatch.setattr(om_govern, "build_package", lambda target, artifacts: packaged.append(artifacts))
    recorder = _Recorder()
    assert om_govern.main(["dbt", *options, "--config", str(config_file), "--confirm"], run=recorder) == 0
    return recorder, packaged


def test_dbt_reads_the_latest_s3_run_by_default(config_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without options nothing local is packaged and the container gets the root-only S3 reader credential by name."""
    recorder, packaged = _dbt(config_file, monkeypatch, "spark")
    assert packaged == [None]
    script = recorder.calls[1][1] or ""
    assert "python3 -m governance dbt spark\n" in script
    assert "test -r /etc/inventory-openmetadata/s3-reader.json || {" in script
    assert 'export S3_READER_JSON="$(cat /etc/inventory-openmetadata/s3-reader.json)"' in script
    assert re.search(r"docker exec -w /tmp/gov [^\n]* -e S3_READER_JSON [^\n]*python3 -m governance dbt", script)


def test_dbt_passes_a_chosen_execution_id(config_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """--execution-id selects one run; it reaches the container as one argument."""
    recorder, packaged = _dbt(config_file, monkeypatch, "polars", "--execution-id", "5a-run_2.1")
    script = recorder.calls[1][1] or ""
    assert packaged == [None] and "python3 -m governance dbt polars --execution-id 5a-run_2.1\n" in script
    assert "-e S3_READER_JSON" in script


def test_dbt_staged_folder_stays_an_explicit_alternative(
    config_file: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """--artifacts-root packages the folder and points governance at it; no S3 credential is handed over."""
    root = _artifacts(tmp_path / "artifacts")
    recorder, packaged = _dbt(config_file, monkeypatch, "spark", "--artifacts-root", str(root))
    script = recorder.calls[1][1] or ""
    assert packaged == [root] and "python3 -m governance dbt spark --artifacts /tmp/gov/extra/dbt\n" in script
    assert "S3_READER_JSON" not in script


@pytest.mark.parametrize("execution_id", ["../spark", "a/b", "x; rm -rf /", "-rf", ".hidden", "a" * 129, ""])
def test_unsafe_execution_ids_are_refused_before_any_connection(
    config_file: Path, capsys: pytest.CaptureFixture[str], execution_id: str
) -> None:
    """An id that is not one plain path segment never reaches the VM, with or without --confirm."""
    for confirm in ([], ["--confirm"]):
        recorder = _Recorder()
        argv = ["dbt", "spark", f"--execution-id={execution_id}", "--config", str(config_file), *confirm]
        assert om_govern.main(argv, run=recorder) == 1
        assert not recorder.calls
        assert "--execution-id must be one path segment" in capsys.readouterr().err


def test_dbt_sources_are_mutually_exclusive(config_file: Path, tmp_path: Path) -> None:
    """An execution id names an S3 run, so it cannot be combined with a staged folder."""
    with pytest.raises(SystemExit) as raised:
        om_govern.main(
            ["dbt", "spark", "--execution-id", "x1", "--artifacts-root", str(tmp_path), "--config", str(config_file)],
            run=_Recorder(),
        )
    assert raised.value.code == 2


def test_dbt_plan_says_which_s3_run_it_would_ingest(config_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """The plan names the run selection and the receipt check."""
    recorder = _Recorder()
    assert om_govern.main(["dbt", "spark", "--config", str(config_file)], run=recorder) == 0
    assert om_govern.main(["dbt", "polars", "--execution-id", "x1", "--config", str(config_file)], run=recorder) == 0
    out = capsys.readouterr().out
    assert "reads the latest ingestible run of spark from S3" in out
    assert "reads execution x1 of polars from S3" in out and "matches the run's receipt" in out
    assert not recorder.calls

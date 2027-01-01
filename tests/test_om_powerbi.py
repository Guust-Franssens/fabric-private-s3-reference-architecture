"""The driver plans by default, keeps the scanner secret off command lines and targets only the OM VM."""

import base64
import json
import re

import pytest

from scripts import om_powerbi, powerbi_identity

LAB = {
    "subscription_id": "11111111-1111-4111-8111-111111111111",
    "resource_group": "rg",
    "lab_id": "lab",
    "location": "westeurope",
    "polaris_fqdn": "polaris.lab.internal",
    "s3_fqdn": "s3.lab.internal",
    "storage_vm": "inventory-minio",
    "storage_ip": "10.0.0.4",
    "om_ip": "10.0.0.5",
    "admin_username": "azureuser",
    "ssh_public_key_file": "key.pub",
    "vm_size": "Standard_B2s",
}


class Recorder:  # pylint: disable=too-few-public-methods
    """Stands in for ssh and scp and remembers every command and stdin."""

    def __init__(self, code=0):
        self.code = code
        self.calls = []

    def __call__(self, argv, stdin=None):
        self.calls.append((argv, stdin))
        return self.code


@pytest.fixture(name="config")
def config_fixture(tmp_path):
    """A lab configuration file that passes validation."""
    path = tmp_path / "lab.json"
    path.write_text(json.dumps(LAB), encoding="utf-8")
    return str(path)


@pytest.mark.parametrize("task", [["secret"], ["ingest", "--workspace-name", "Lab"], ["cleanup"]])
def test_writing_commands_only_plan_without_confirm(config, task, capsys):
    """Without --confirm nothing is copied or executed."""
    recorder = Recorder()
    assert om_powerbi.main([*task, "--config", config], recorder) == 0
    assert not recorder.calls
    assert "Plan only" in capsys.readouterr().out


def test_ingest_copies_the_script_then_runs_it_on_the_om_vm_with_the_secret_file(config):
    """The secret file is referenced by path on the VM; the scanner's CA override is set for Microsoft endpoints."""
    recorder = Recorder()
    code = om_powerbi.main(["ingest", "--workspace-name", "Inventory-Lab", "--confirm", "--config", config], recorder)
    assert code == 0
    copy, run = recorder.calls[0], recorder.calls[1]
    assert copy[0][0] == "scp" and copy[0][-1].endswith(":/tmp/powerbi_ingest.py")
    script = run[1]
    assert 'test "$(hostname)" = inventory-om' in script
    assert f"--env-file {om_powerbi.SECRET_FILE}" in script
    assert "REQUESTS_CA_BUNDLE=/etc/ssl/certs/ca-certificates.crt" in script
    assert "ingest --workspace-name Inventory-Lab" in script


def test_trace_needs_no_scanner_secret(config):
    """Tracing reads only the OpenMetadata API, so the secret file is not handed to the container."""
    recorder = Recorder()
    assert om_powerbi.main(["trace", "--metric", "Suggested Units", "--config", config], recorder) == 0
    script = recorder.calls[1][1]
    assert "--env-file" not in script and "REQUESTS_CA_BUNDLE" not in script
    assert "trace --metric 'Suggested Units'" in script


def test_a_failed_copy_stops_before_running_anything(config, capsys):
    """If the tunnel is closed the remote step is not attempted."""
    recorder = Recorder(code=255)
    assert om_powerbi.main(["trace", "--metric", "x", "--config", config], recorder) == 255
    assert len(recorder.calls) == 1 and "Bastion tunnel" in capsys.readouterr().err


def test_cleanup_removes_the_secret_file_only_after_the_service_is_gone(config):
    """A failed service delete keeps the secret so it can be retried."""
    recorder = Recorder()
    om_powerbi.main(["cleanup", "--confirm", "--config", config], recorder)
    assert len(recorder.calls) == 3 and f"rm -f {om_powerbi.SECRET_FILE}" in recorder.calls[2][1]
    failing = Recorder(code=2)
    om_powerbi.main(["cleanup", "--confirm", "--config", config], failing)
    assert len(failing.calls) == 1


def test_the_secret_travels_on_stdin_and_never_in_the_command(config, monkeypatch, tmp_path):
    """The command line holds a base64 script; the secret is only in the stdin that the VM writes to a 600 file."""
    monkeypatch.setattr(powerbi_identity, "run_az", lambda args: "tenant-guid\n")
    monkeypatch.setattr(powerbi_identity, "read_state", lambda path: {"application": {"app_id": "client-guid"}})
    monkeypatch.setattr(powerbi_identity, "create_secret", lambda *args: "the-secret-value")
    recorder = Recorder()
    code = om_powerbi.main(
        ["secret", "--confirm", "--config", config, "--identity-state", str(tmp_path / "s")], recorder
    )
    assert code == 0
    argv, stdin = recorder.calls[0]
    assert "the-secret-value" not in " ".join(argv)
    assert (
        stdin
        == "POWERBI_TENANT_ID=tenant-guid\nPOWERBI_CLIENT_ID=client-guid\nPOWERBI_CLIENT_SECRET=the-secret-value\n"
    )
    encoded = argv[-1].split()[1]
    script = base64.b64decode(encoded).decode("utf-8")
    assert "umask 077" in script and "chmod 600" in script and 'test "$(hostname)" = inventory-om' in script


def test_a_failed_store_says_the_secret_was_created_but_not_kept(config, monkeypatch, tmp_path, capsys):
    """The operator learns the secret exists, that it expires and how it goes away."""
    monkeypatch.setattr(powerbi_identity, "run_az", lambda args: "tenant-guid\n")
    monkeypatch.setattr(powerbi_identity, "read_state", lambda path: {"application": {"app_id": "client-guid"}})
    monkeypatch.setattr(powerbi_identity, "create_secret", lambda *args: "the-secret-value")
    code = om_powerbi.main(
        ["secret", "--confirm", "--config", config, "--identity-state", str(tmp_path / "s")], Recorder(code=255)
    )
    assert code == 255 and "expires on its own" in capsys.readouterr().err


class Scripted:  # pylint: disable=too-few-public-methods
    """Like Recorder, but each call returns the next exit code."""

    def __init__(self, *codes):
        self.codes = list(codes)
        self.calls = []

    def __call__(self, argv, stdin=None):
        self.calls.append((argv, stdin))
        return self.codes.pop(0)


def test_the_om_admin_password_is_never_in_any_command_line(config):
    """The VM reads it from its own root-only file; ssh and scp argv and the docker exec line carry no value."""
    recorder = Recorder()
    om_powerbi.main(["ingest", "--workspace-name", "Lab", "--confirm", "--config", config], recorder)
    for argv, _ in recorder.calls:
        assert not any(word in " ".join(argv).upper() for word in ("PASSWORD", "SECRET"))
    script = recorder.calls[1][1]
    assert re.search(r"-e OM_ADMIN_PASSWORD(?![=\w])", script) and "-e OM_ADMIN_PASSWORD=" not in script
    assert "POWERBI_CLIENT_SECRET=" not in script


def test_a_failed_cleanup_step_keeps_the_secret_file_only_because_a_retry_needs_it(config):
    """The retry reads the client ID from that file; it is removed in the same run once the service is gone."""
    failing = Scripted(0, 2)
    assert om_powerbi.main(["cleanup", "--confirm", "--config", config], failing) == 2
    assert not any(f"rm -f {om_powerbi.SECRET_FILE}" in (stdin or "") for _, stdin in failing.calls)
    succeeding = Scripted(0, 0, 0)
    assert om_powerbi.main(["cleanup", "--confirm", "--config", config], succeeding) == 0
    assert f"rm -f {om_powerbi.SECRET_FILE}" in succeeding.calls[2][1]

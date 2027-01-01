"""Offline tests for infra/rustfs/run_evidence_vm.py against a fake systemd, Docker, rc and STS endpoint.

The configurations come from scripts/setup_run_evidence.py itself, so these tests also pin the contract between the
operator workstation and the VM helper.
"""

# pylint: disable=protected-access,missing-function-docstring

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

import pytest

from infra.rustfs import run_evidence_vm as vm
from scripts import setup_run_evidence as sre

TENANT = "a3bf65f3-481b-404c-b69d-67e5bd9911af"
CLIENT = "0f5d8f43-31d4-4c1b-9f8b-2f6d8a1b9c11"
OTHER_CLIENT = "7a7e8c55-6a3e-4c55-8c1a-0e7b3a52c2aa"
VAULT = "kv-aoaj3i3wmxrms"
S3 = "s3-b1048abd.lab.test"
LAB = sre.Lab("cc9f6448-e472-43f7-a79f-bf640fb7d761", TENANT, "b1048abd68564412b6d713ff08247c9e", "swedencentral", S3)
TARGETS = sre.Targets(VAULT, f"https://{VAULT}.vault.azure.net", "vm-id", "10.76.1.5", "labminio")
UNIT_ENV = f"RUSTFS_VAULT_URL=https://{VAULT}.vault.azure.net/ STORAGE_HOST_IP=10.76.1.5 S3_FQDN={S3}"
LIVE = "<Error><Code>InvalidParameterValue</Code><Message>token verification failed: invalid audience</Message></Error>"
OFF = "<Error><Code>InvalidParameterValue</Code><Message>token verification failed: untrusted issuer</Message></Error>"


def _config(mode: str, **changes: Any) -> dict[str, Any]:
    config = sre._vm_config(sre.Context(LAB), TARGETS, mode)
    config.update(changes)
    return json.loads(json.dumps(config))


def apply_config(restart: bool = True, client: str = CLIENT) -> dict[str, Any]:
    """The configuration setup_run_evidence.apply sends."""
    return _config(
        "apply",
        policies={sre.ROLE: sre._policy("run-evidence"), sre.READER_POLICY: sre._policy("reader")},
        restart=restart,
        openid=sre.openid_environment(LAB, client),
    )


def teardown_config() -> dict[str, Any]:
    """The configuration setup_run_evidence.teardown sends."""
    config = _config("teardown", policies={sre.READER_POLICY: sre.reader_v24()}, remove=[sre.ROLE], expect="oidc-off")
    del config["start_script"]
    return config


class FakeHost:  # pylint: disable=too-many-instance-attributes
    """inventory-minio: the unit, the container's settings, RustFS policies and its STS endpoint."""

    def __init__(self) -> None:
        self.unit_env = UNIT_ENV
        self.policies: dict[str, Any] = {sre.READER_POLICY: sre.reader_v24(), "readwrite": {"Version": "2012-10-17"}}
        self.container: dict[str, str] = {}
        # What rustfs_start.py would derive from the vault on the next restart.
        self.vault_openid: dict[str, str] = {}
        self.calls: list[list[str]] = []
        self.inputs: list[str] = []
        self.restarts = 0
        self.mangle = False
        self.sts: str | None = None
        self.pending = ""

    def run(self, args: list[str], data: str = "", timeout: int = 60) -> subprocess.CompletedProcess:
        del timeout
        self.calls.append(list(args))
        self.inputs.append(data)
        code, out = self._dispatch(args, data)
        return subprocess.CompletedProcess(args, code, out, "")

    def _dispatch(self, args: list[str], data: str) -> tuple[int, str]:  # pylint: disable=too-many-return-statements
        if args == ["systemctl", "show", vm.UNIT, "-p", "Environment", "--value"]:
            return 0, self.unit_env + "\n"
        if args == ["systemctl", "restart", vm.UNIT]:
            self.restarts += 1
            self.container = dict(self.vault_openid)
            return 0, ""
        if args[0] == "curl":
            if self.sts is not None:
                return 0, self.sts
            return 0, LIVE if self.container.get("RUSTFS_IDENTITY_OPENID_CLIENT_ID") else OFF
        if args == ["docker", "inspect", "--format", "{{json .Config.Env}}", vm.CONTAINER]:
            env = ["PATH=/usr/local/bin:/usr/bin", "RUSTFS_VOLUMES=/data"]
            return 0, json.dumps(env + [f"{key}={value}" for key, value in self.container.items()])
        assert args[:4] == ["docker", "exec", "-i", "-e"] and args[4].startswith("HOME=/dev/shm/inventory-")
        assert args[5] == vm.CONTAINER
        return self._rc(args[6:], data)

    def _rc(self, command: list[str], data: str) -> tuple[int, str]:  # pylint: disable=too-many-return-statements
        if command[0] in {"mkdir", "rm"} or command[:4] == ["sh", "-ec", vm.ALIAS, "alias"]:
            return 0, ""
        if command[:2] == ["sh", "-ec"] and "policy.json" in command[2]:
            self.pending = data
            return 0, ""
        if command == ["rc", "--json", "admin", "policy", "list", "admin"]:
            return 0, json.dumps({"policies": sorted(self.policies)})
        if command[:5] == ["rc", "--json", "admin", "policy", "info"]:
            if command[6] not in self.policies:
                return 5, ""
            return 0, json.dumps({"policy": {"name": command[6], "policy": self.policies[command[6]]}})
        if command[:4] == ["rc", "admin", "policy", "create"]:
            document = json.loads(self.pending)
            if self.mangle:
                document["Statement"] = document["Statement"][:1]
            self.policies[command[5]] = document
            return 0, ""
        if command[:4] == ["rc", "admin", "policy", "rm"]:
            self.policies.pop(command[5], None)
            return 0, ""
        raise AssertionError(f"unexpected container command {command}")

    def docker_exec(self) -> list[list[str]]:
        """Every command run inside the container."""
        return [call[6:] for call in self.calls if call[:2] == ["docker", "exec"]]


@pytest.fixture(name="host")
def _host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeHost:
    host = FakeHost()
    monkeypatch.setattr(vm, "_run", host.run)
    monkeypatch.setattr(vm, "START_SCRIPT", tmp_path / "inventory-rustfs-start.py")
    monkeypatch.setattr(vm, "BACKUP", tmp_path / "backup" / "inventory-rustfs-start.py.before-v25")
    monkeypatch.setattr(vm, "PROBE_DELAY_SECONDS", 0)
    vm.START_SCRIPT.write_text("print('v2.4 start script')\n", encoding="utf-8")
    return host


def _live(host: FakeHost, client: str = CLIENT) -> None:
    host.vault_openid = sre.openid_environment(LAB, client)
    host.container = dict(host.vault_openid)


def outcome(config: dict[str, Any]) -> str:
    """The status token main() would print."""
    try:
        return vm.execute(config)
    except vm.StageError as error:
        return str(error)


def test_apply_installs_creates_and_restarts_until_the_provider_is_live(host: FakeHost) -> None:
    host.vault_openid = sre.openid_environment(LAB, CLIENT)
    assert vm.execute(apply_config()) == "ok_policies-2_script-1_restart-1_oidc-live"
    assert host.policies[sre.ROLE] == sre._policy("run-evidence")
    assert host.policies[sre.READER_POLICY] == sre._policy("reader")
    installed = vm.START_SCRIPT.read_bytes()
    assert b"\r" not in installed
    assert installed.decode("utf-8") == (sre.ROOT / "infra" / "rustfs_start.py").read_text(encoding="utf-8")
    assert vm.BACKUP.read_text(encoding="utf-8") == "print('v2.4 start script')\n"
    assert host.restarts == 1 and host.container["RUSTFS_IDENTITY_OPENID_ROLES_CLAIM"] == "roles"


def test_apply_is_idempotent_without_a_restart(host: FakeHost) -> None:
    _live(host)
    vm.execute(apply_config())
    host.restarts = 0
    assert vm.execute(apply_config(restart=False)) == "ok_policies-0_script-0_restart-0_oidc-live"
    assert host.restarts == 0


def test_restart_flag_forces_a_restart_even_when_everything_looks_current(host: FakeHost) -> None:
    _live(host)
    assert vm.execute(apply_config(restart=True)).endswith("_restart-1_oidc-live")
    assert host.restarts == 1


def test_apply_restarts_when_the_container_uses_another_client(host: FakeHost) -> None:
    _live(host, OTHER_CLIENT)
    host.vault_openid = sre.openid_environment(LAB, CLIENT)
    assert vm.execute(apply_config(restart=False)).endswith("_restart-1_oidc-live")
    assert host.container["RUSTFS_IDENTITY_OPENID_CLIENT_ID"] == CLIENT


def test_apply_fails_when_the_restarted_container_lacks_the_expected_settings(host: FakeHost) -> None:
    _live(host, OTHER_CLIENT)
    assert outcome(apply_config(restart=False)) == "failed-openid"
    assert host.restarts == 1
    host.vault_openid = sre.openid_environment(LAB, CLIENT)
    host.sts = OFF
    token = vm.execute(apply_config())
    assert token == "ok_policies-0_script-0_restart-1_oidc-off"
    with pytest.raises(sre.LabError, match="oidc-off"):
        sre._vm_result(token, "oidc-live")


def test_teardown_removes_the_policy_restores_the_reader_and_disables_openid(host: FakeHost) -> None:
    _live(host)
    vm.execute(apply_config())
    host.vault_openid = {}
    vm.START_SCRIPT.write_text("print('kept')\n", encoding="utf-8")
    assert vm.execute(teardown_config()) == "ok_policies-2_script-0_restart-1_oidc-off"
    assert sre.ROLE not in host.policies and host.policies[sre.READER_POLICY] == sre.reader_v24()
    assert host.container == {} and vm.START_SCRIPT.read_text(encoding="utf-8") == "print('kept')\n"
    assert vm.execute(teardown_config()) == "ok_policies-0_script-0_restart-0_oidc-off"


@pytest.mark.parametrize(
    "unit_env",
    [
        UNIT_ENV.replace(VAULT, "kv-zzzzzzzzzzzzz"),
        UNIT_ENV.replace("10.76.1.5", "10.76.1.6"),
        UNIT_ENV.replace(f"S3_FQDN={S3}", ""),
        "",
    ],
)
def test_unit_mismatch_fails_before_any_change(host: FakeHost, unit_env: str) -> None:
    host.unit_env = unit_env
    assert outcome(apply_config()) == "failed-unit"
    assert host.calls == [["systemctl", "show", vm.UNIT, "-p", "Environment", "--value"]]
    assert vm.START_SCRIPT.read_text(encoding="utf-8") == "print('v2.4 start script')\n"


def test_missing_reader_policy_or_mangled_policy_fails(host: FakeHost) -> None:
    del host.policies[sre.READER_POLICY]
    assert outcome(apply_config()) == "failed-policy"
    assert sre.ROLE not in host.policies and host.restarts == 0
    host.policies[sre.READER_POLICY] = sre.reader_v24()
    host.mangle = True
    assert outcome(apply_config()) == "failed-policy"
    assert host.restarts == 0


def test_container_commands_carry_no_credentials_and_clean_up(host: FakeHost) -> None:
    _live(host)
    vm.execute(apply_config())
    commands = host.docker_exec()
    homes = {call[4] for call in host.calls if call[:2] == ["docker", "exec"]}
    assert len(homes) == 1
    home = homes.pop().removeprefix("HOME=")
    assert commands[0] == ["mkdir", "-m", "700", home] and commands[-1] == ["rm", "-rf", "--", home]
    assert ["sh", "-ec", vm.ALIAS, "alias", f"https://{S3}:9000"] in commands
    assert "cat /run/rustfs/access_key" in vm.ALIAS and "cat /run/rustfs/secret_key" in vm.ALIAS
    assert all(len(data) == 0 or json.loads(data)["Version"] == "2012-10-17" for data in host.inputs)


def test_install_keeps_the_first_backup_and_checks_the_digest(host: FakeHost) -> None:
    del host
    first = b"print('v2.5')\n"
    assert vm.install_start(base64.b64encode(first).decode(), hashlib.sha256(first).hexdigest())
    assert not vm.install_start(base64.b64encode(first).decode(), hashlib.sha256(first).hexdigest())
    second = b"print('v2.6')\n"
    assert vm.install_start(base64.b64encode(second).decode(), hashlib.sha256(second).hexdigest())
    assert vm.BACKUP.read_text(encoding="utf-8") == "print('v2.4 start script')\n"
    with pytest.raises(vm.StageError, match="failed-install"):
        vm.install_start(base64.b64encode(first).decode(), hashlib.sha256(second).hexdigest())
    assert vm.START_SCRIPT.read_bytes() == second


def test_broken_start_script_is_not_installed(host: FakeHost) -> None:
    broken = b"def broken(:\n"
    config = apply_config()
    config.update(start_script=base64.b64encode(broken).decode(), start_sha256=hashlib.sha256(broken).hexdigest())
    assert outcome(config) == "failed-install"
    assert vm.START_SCRIPT.read_text(encoding="utf-8") == "print('v2.4 start script')\n"
    assert not [call for call in host.calls if call[0] == "docker"]


def test_probe_sends_an_unsigned_lab_issuer_token_to_the_private_endpoint(
    host: FakeHost, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert vm.probe(apply_config()["environment"], TENANT) == "oidc-off"
    _live(host)
    assert vm.probe(apply_config()["environment"], TENANT) == "oidc-live"
    (call, _) = [item for item in host.calls if item[0] == "curl"]
    assert call[call.index("--resolve") + 1] == f"{S3}:9000:10.76.1.5"
    assert call[call.index("--cacert") + 1] == str(vm.CA_FILE) and call[-1] == f"https://{S3}:9000/"
    token = next(item.split("=", 1)[1] for item in call if item.startswith("WebIdentityToken="))
    header, payload, signature = token.split(".")
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    assert claims["iss"] == f"https://login.microsoftonline.com/{TENANT}/v2.0" and claims["aud"] == "inventory-probe"
    assert json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))["alg"] == "RS256" and signature
    monkeypatch.setattr(vm, "_run", lambda args, data="", timeout=60: subprocess.CompletedProcess(args, 7, "", ""))
    assert vm.probe(apply_config()["environment"], TENANT) == "oidc-unknown"


def test_status_summarizes_without_changes(host: FakeHost) -> None:
    config = _config("status")
    assert vm.execute(config) == "start-other_evidence-none_reader-v24_oidc-off"
    _live(host)
    vm.execute(apply_config())
    host.calls.clear()
    assert vm.execute(config) == "start-current_evidence-ok_reader-v25_oidc-live"
    assert not [call for call in host.calls if call[:2] == ["systemctl", "restart"] or "create" in call]


def test_main_prints_only_the_status_and_marker(host: FakeHost, capsys: pytest.CaptureFixture[str]) -> None:
    host.unit_env = ""
    vm.main(apply_config())
    assert capsys.readouterr().out == f"STATUS=failed-unit\n{vm.MARKER}\n"
    assert vm.MARKER == sre.MARKER


def test_embedded_script_runs_standalone_and_fails_closed(tmp_path: Path) -> None:
    script = sre.vm_script(apply_config())
    lines = script.splitlines()
    start = next(index for index, line in enumerate(lines) if "<<'PY'" in line) + 1
    source = "\n".join(lines[start : lines.index("PY")]) + "\n"
    # No systemd here, so the isolated interpreter must reach main() and report the unit stage, nothing else.
    result = subprocess.run(
        [sys.executable, "-I", "-"], input=source, text=True, capture_output=True, check=False, cwd=tmp_path, timeout=60
    )
    assert (result.returncode, result.stdout, result.stderr) == (0, f"STATUS=failed-unit\n{vm.MARKER}\n", "")

"""Offline regression tests for the one-shot MinIO VM caller."""

# pylint: disable=duplicate-code, protected-access, missing-function-docstring, redefined-outer-name, too-many-lines

import contextlib
import copy
from functools import partial
import importlib.util
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import types
from unittest import mock

import pytest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))

from scripts.build_inventory_raw_dumps import build  # noqa: E402  # pylint: disable=wrong-import-position

SPEC = importlib.util.spec_from_file_location("minio_caller", ROOT / "scripts" / "setup_minio.py")
CALLER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CALLER)
LAB = types.SimpleNamespace(
    s3_fqdn="minio.example.invalid",
    polaris_fqdn="polaris.example.invalid",
    resource_group="rg-synthetic",
    subscription_id="synthetic-subscription",
    lab_id="synthetic-lab",
    state_path=HERE / "not-written.json",
)
PORT = 18443
REAL_SUBPROCESS = (subprocess.run, subprocess.Popen)
WORKER_TESTS = {
    "test_actual_worker_redacts_exception_and_unexpected_output",
    "test_worker_output_after_completion_keeps_record_and_blocks_retry",
    "test_worker_custom_exception_is_not_emitted",
    "test_worker_bootstrap_returns_completion",
    "test_worker_failure_preserves_ambiguous_write",
    "test_isolated_worker_blocks_external_actions",
}
SHELL_TESTS = {
    "test_shell_cleanup_precedes_completion_marker",
    "test_shell_suppresses_unexpected_python_failure",
    "test_shell_rejects_other_working_directory",
}


@pytest.mark.parametrize("fault", [None, "incomplete", "already-retried", "already-complete", "ambiguous"])
def test_inspected_setup_retry_reuses_existing_identities(monkeypatch, fault):
    stored = {
        "minio_service_ready": True,
        "minio_identity_attempted": True,
        "minio_identities_provisioned": True,
        "minio_setup_attempted": True,
    }
    if fault == "incomplete":
        stored["minio_identities_provisioned"] = False
    elif fault == "already-retried":
        stored["minio_recovery_attempted"] = True
    elif fault == "already-complete":
        stored["minio_setup_complete"] = True
    calls = []

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    def run_vm(*_args):
        assert stored["minio_recovery_attempted"] is True
        calls.append("setup")
        if fault == "ambiguous":
            raise RuntimeError("ambiguous response")

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", lambda *_args: {"accessToken": "synthetic-token"})
    monkeypatch.setattr(
        CALLER, "_clean_vault", lambda *_args, **kwargs: calls.append(("vault", kwargs["identities_expected"]))
    )
    monkeypatch.setattr(CALLER, "_setup_script", lambda *_args: "synthetic-script")
    monkeypatch.setattr(CALLER, "_run_vm", run_vm)
    monkeypatch.setattr(CALLER, "_vault_request", lambda *_args, **_kwargs: pytest.fail("identity rewritten"))

    if fault is None:
        CALLER.apply(LAB, {}, {}, PORT, retry_inspected_setup=True)
        assert calls == [("vault", True), "setup"]
        assert stored["minio_setup_complete"] is True
    else:
        with pytest.raises((ValueError, RuntimeError)):
            CALLER.apply(LAB, {}, {}, PORT, retry_inspected_setup=True)
        assert "minio_setup_complete" not in stored or fault == "already-complete"
        assert calls == ([("vault", True), "setup"] if fault == "ambiguous" else [])
        if fault == "ambiguous":
            with pytest.raises(ValueError):
                CALLER.apply(LAB, {}, {}, PORT, retry_inspected_setup=True)


WORKER_GUARD = """
import os, socket, subprocess
def _deny_external(*args, **kwargs):
    raise AssertionError("Blocked external operation")
for _name in ("connect", "connect_ex", "bind", "send", "sendall", "sendto"):
    setattr(socket.socket, _name, _deny_external)
socket.create_connection = socket.getaddrinfo = _deny_external
subprocess.run = subprocess.Popen = _deny_external
for _name in ("system", "popen", "startfile", "spawnl", "spawnle", "spawnv", "spawnve",
              "execl", "execle", "execlp", "execlpe", "execv", "execve", "execvp", "execvpe"):
    if hasattr(os, _name):
        setattr(os, _name, _deny_external)
"""


def _safe_shell_scripts() -> set[str]:
    prefix = """#!/bin/sh
set -eu
umask 077
mkdir -m 700 admin-work
cleanup() {
    rm -f -- admin-work/lab_admin.go admin-work/go.mod admin-work/go.sum admin-work/lab-admin
    rmdir -- admin-work
}
trap cleanup EXIT
"""
    cleanup = f"true\ntrap - EXIT\ncleanup\nprintf '%s\\n' '{CALLER.MARKER}'\n"
    failure = """if python3 - <<'PY' >/dev/null 2>&1
from pathlib import Path
Path('executed').write_text('yes')
print('synthetic-secret')
raise RuntimeError('synthetic-secret')
PY
then
    :
else
    printf '%s\\n' 'Private VM setup failed; inspect the dedicated bucket and identities before retrying.' >&2
    exit 1
fi
trap - EXIT
cleanup
"""
    failure += f"printf '%s\\n' '{CALLER.MARKER}'\n"
    return {
        prefix + cleanup,
        prefix.replace("set -eu\n", "set -eu\nrmdir() { return 1; }\n", 1) + cleanup,
        prefix.replace("set -eu\n", f"set -eu\npython3() {{ '{sys.executable}' -B -; }}\n", 1) + failure,
    }


def _isolated_run(command, *, scratch, **kwargs):
    """Run only synthetic local test commands, with external actions blocked."""
    worker = (
        isinstance(command, list)
        and len(command) == 5
        and command[:3] == [sys.executable, "-B", "-c"]
        and command[4] == str(ROOT / "scripts" / "setup_minio.py")
        and kwargs.keys() == {"input", "capture_output", "check", "cwd"}
        and kwargs["cwd"] == ROOT
        and kwargs["capture_output"] is True
        and kwargs["check"] is False
    )
    shell = (
        command == [r"C:\Program Files\Git\bin\sh.exe"]
        and kwargs.keys() == {"input", "cwd", "text", "capture_output", "check"}
        and kwargs["input"] in _safe_shell_scripts()
        and Path(kwargs["cwd"]).resolve() == scratch.resolve()
        and kwargs["text"] is True
        and kwargs["capture_output"] is True
        and kwargs["check"] is False
    )
    if not worker and not shell:
        raise AssertionError("Only isolated local test commands are permitted")
    if worker:
        command = command.copy()
        command[3] = WORKER_GUARD + "\n" + command[3]
    env = {name: os.environ[name] for name in ("SYSTEMROOT", "WINDIR") if name in os.environ}
    if shell:
        env["PATH"] = str(Path(command[0]).parent)
    del kwargs["check"]
    with mock.patch.object(subprocess, "Popen", REAL_SUBPROCESS[1]):
        return REAL_SUBPROCESS[0](command, env=env, check=False, **kwargs)


@pytest.fixture(autouse=True)
def isolate_lab_state(tmp_path, monkeypatch, request):
    monkeypatch.setattr(LAB, "state_path", tmp_path / "state.json")
    deny = mock.Mock(side_effect=AssertionError("Unmocked external operation"))
    monkeypatch.setattr(CALLER, "_raw_az", deny)
    monkeypatch.setattr(CALLER, "_raw_vault_request", deny)
    subprocess_run = (
        partial(_isolated_run, scratch=tmp_path) if request.node.originalname in WORKER_TESTS | SHELL_TESTS else deny
    )
    monkeypatch.setattr(subprocess, "run", subprocess_run)
    monkeypatch.setattr(subprocess, "Popen", deny)
    monkeypatch.setattr(socket.socket, "connect", deny)
    monkeypatch.setattr(socket.socket, "connect_ex", deny)
    monkeypatch.setattr(socket.socket, "bind", deny)
    monkeypatch.setattr(socket, "create_connection", deny)


@pytest.fixture
def allow_direct_help(monkeypatch):
    def run(command, **kwargs):
        if command != [sys.executable, "-E", "-m", "scripts.setup_minio", "--help"] or kwargs != {
            "cwd": ROOT,
            "capture_output": True,
            "text": True,
            "check": False,
        }:
            raise AssertionError("Only the exact direct help command is permitted")
        del kwargs["check"]
        with mock.patch.object(subprocess, "Popen", REAL_SUBPROCESS[1]):
            return REAL_SUBPROCESS[0](command, check=False, **kwargs)

    monkeypatch.setattr(subprocess, "run", run)


@pytest.mark.usefixtures("allow_direct_help")
def test_direct_help_with_clean_python_path():
    result = subprocess.run(
        [sys.executable, "-E", "-m", "scripts.setup_minio", "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "--confirm" in result.stdout
    assert result.stderr == ""
    with pytest.raises(AssertionError, match="Only the exact direct help command"):
        subprocess.run([sys.executable, "-E", "-m", "scripts.setup_minio", "--confirm"], check=False)
    with pytest.raises(AssertionError, match="Unmocked external operation"):
        subprocess.Popen([sys.executable])  # pylint: disable=consider-using-with


def test_isolated_worker_blocks_external_actions():
    code = """
import os, socket, subprocess
for operation, args in (
    (socket.socket.connect, (None, ("example.invalid", 443))),
    (socket.getaddrinfo, ("example.invalid", 443)),
    (subprocess.Popen, (["synthetic-command"],)),
    (os.system, ("synthetic-command",)),
):
    try:
        operation(*args)
    except AssertionError as error:
        assert str(error) == "Blocked external operation"
    else:
        raise AssertionError("External operation was not blocked")
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", code, str(ROOT / "scripts" / "setup_minio.py")],
        input=b"",
        capture_output=True,
        check=False,
        cwd=ROOT,
    )
    assert result.returncode == 0, result.stderr
    with pytest.raises(AssertionError, match="Only isolated local test commands"):
        subprocess.run(["synthetic-command"], capture_output=True, check=False)


def test_shell_rejects_other_working_directory(tmp_path, monkeypatch):
    launch = mock.Mock(side_effect=AssertionError("Unexpected shell launch"))
    monkeypatch.setitem(globals(), "REAL_SUBPROCESS", (launch, launch))
    for other in (ROOT, tmp_path.parent):
        with pytest.raises(AssertionError, match="Only isolated local test commands"):
            subprocess.run(
                [r"C:\Program Files\Git\bin\sh.exe"],
                input=next(iter(_safe_shell_scripts())),
                cwd=other,
                text=True,
                capture_output=True,
                check=False,
            )
    launch.assert_not_called()


def test_plan_and_confirmation_are_explicit(monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({}, {}))
    worker = mock.Mock(return_value=True)
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    azure = mock.Mock()
    vault = mock.Mock()
    monkeypatch.setattr(CALLER, "_raw_az", azure)
    monkeypatch.setattr(CALLER, "_raw_vault_request", vault)
    args = ["--config", "config", "--ca-bundle", "ca", "--seeds", "seeds"]
    assert CALLER.main(args) == 0
    assert CALLER.main(args + ["--exclusive-lab"]) == 0
    azure.assert_not_called()
    vault.assert_not_called()
    assert CALLER.main(args + ["--confirm"]) == 1
    assert CALLER.main(args + ["--confirm", "--vault-tunnel-port", str(PORT)]) == 1
    assert CALLER.main(args + ["--confir", "--exclusive-lab", "--vault-tunnel-port", str(PORT)]) == 1
    worker.assert_not_called()
    assert CALLER.main(args + ["--confirm", "--exclusive-lab", "--vault-tunnel-port", str(PORT)]) == 0
    worker.assert_called_once_with({"config": "config", "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT})


@pytest.mark.parametrize("port", [None, "0", "65536", "-1", "invalid"])
def test_confirm_requires_valid_tunnel_before_preflight_or_network(port, monkeypatch, capsys):
    preflight = mock.Mock()
    worker = mock.Mock()
    monkeypatch.setattr(CALLER, "_safe_output", preflight)
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    args = ["--config", "config", "--ca-bundle", "ca", "--seeds", "seeds", "--confirm", "--exclusive-lab"]
    if port is not None:
        args += ["--vault-tunnel-port", port]
    assert CALLER.main(args) == 1
    preflight.assert_not_called()
    worker.assert_not_called()
    assert "invalid" not in capsys.readouterr().err


@pytest.mark.parametrize("port", [None, 0, 65536, -1, True, "18443"])
def test_internal_tunnel_gate_precedes_state_and_network(port, monkeypatch):
    lock = mock.Mock()
    preflight = mock.Mock()
    transport = mock.Mock()
    azure = mock.Mock()
    state_write = mock.Mock()
    identity_write = mock.Mock()
    monkeypatch.setattr(CALLER, "_state_lock", lock)
    monkeypatch.setattr(CALLER, "_safe_output", preflight)
    monkeypatch.setattr(CALLER, "_raw_vault_request", transport)
    monkeypatch.setattr(CALLER, "_az", azure)
    monkeypatch.setattr(CALLER, "_write_state", state_write)
    monkeypatch.setattr(CALLER, "_identity_values", identity_write)
    with pytest.raises(ValueError):
        CALLER.apply(LAB, {}, {}, port)
    with pytest.raises(ValueError):
        CALLER._worker_entry({"vault_tunnel_port": port})
    with pytest.raises(CALLER.SafeOperationError):
        CALLER._vault_request("vault", "token", "GET", "secrets", tunnel_port=port)
    lock.assert_not_called()
    preflight.assert_not_called()
    transport.assert_not_called()
    azure.assert_not_called()
    state_write.assert_not_called()
    identity_write.assert_not_called()


@pytest.mark.parametrize("port", [1, 65535])
def test_valid_tunnel_port_reaches_worker(port, monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({}, {}))
    worker = mock.Mock(return_value=True)
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    args = ["--config", "config", "--ca-bundle", "ca", "--seeds", "seeds", "--confirm", "--exclusive-lab"]
    assert CALLER.main(args + ["--vault-tunnel-port", str(port)]) == 0
    assert worker.call_args.args[0]["vault_tunnel_port"] == port


def test_worker_entry_forwards_port_to_apply(monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({"public": 1}, {"source": "synthetic"}))
    apply = mock.Mock()
    monkeypatch.setattr(CALLER, "apply", apply)
    CALLER._worker_entry({"config": "config", "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT})
    apply.assert_called_once_with(LAB, {"public": 1}, {"source": "synthetic"}, PORT)


@pytest.mark.parametrize("polaris_provisioned", [False, True])
def test_apply_forwards_tunnel_to_all_vault_requests(polaris_provisioned, monkeypatch):
    stored = {"minio_service_ready": True}
    vault_names = list(CALLER.SECRET_NAMES)
    if polaris_provisioned:
        stored.update(polaris_secrets_attempted=True, polaris_secrets_provisioned=True)
        vault_names.extend(CALLER.POLARIS_SECRET_NAMES)
    calls = []

    def vault(_vault, _token, method, path, value=None, *, tunnel_port):
        calls.append((method, path, value, tunnel_port))
        if path == "secrets":
            return {"value": [{"id": f"https://vault.vault.azure.net/secrets/{name}"} for name in vault_names]}
        if path == "deletedsecrets":
            return {"value": []}
        return None

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"accessToken": "synthetic-token"})
    monkeypatch.setattr(CALLER, "_run_vm", lambda *_: None)
    monkeypatch.setattr(CALLER, "_raw_vault_request", vault)
    CALLER.apply(LAB, {"endpoint": "synthetic.invalid:9000"}, {}, PORT)
    assert [(method, path) for method, path, _, _ in calls] == [
        ("GET", "secrets"),
        ("GET", "deletedsecrets"),
        ("PUT", "secrets/inventory-s3-reader-secret-key"),
        ("PUT", "secrets/inventory-s3-writer"),
        ("PUT", "secrets/inventory-s3-reset"),
    ]
    assert calls[2][2] and not calls[2][2].startswith("{")
    assert all(port == PORT for _, _, _, port in calls)
    assert stored["minio_setup_complete"] is True


@pytest.mark.parametrize("last_page", [[], [{"id": "deleted"}]])
def test_deleted_secret_inventory_follows_empty_page(monkeypatch, last_page):
    link = "https://vault.vault.azure.net:443/deletedsecrets?api-version=7.4&$skiptoken=a%2Fb"
    request = mock.Mock(side_effect=[{"value": [], "nextLink": link}, {"value": last_page}])
    monkeypatch.setattr(CALLER, "_vault_request", request)
    if last_page:
        with pytest.raises(ValueError, match="deleted secrets"):
            CALLER._check_deleted_secrets("vault", "token", PORT)
    else:
        CALLER._check_deleted_secrets("vault", "token", PORT)
    request.assert_called_with("vault", "token", "GET", "deletedsecrets?$skiptoken=a%2Fb", tunnel_port=PORT)


def test_reader_upgrade_plans_without_cloud_calls(tmp_path, monkeypatch, capsys):
    ca = tmp_path / "ca.pem"
    ca.write_text("public", encoding="ascii")
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "public_ca", lambda text: text)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    args = ["--config", "config", "--ca-bundle", str(ca), "--upgrade-reader"]
    assert CALLER.main(args) == 0
    assert "Plan only: add inventory-reader and inventory-s3-reader-secret-key" in capsys.readouterr().out
    assert CALLER.main([*args, "--confirm", "--vault-tunnel-port", str(PORT)]) == 1
    assert CALLER.main([*args, "--polaris"]) == 1
    upgrade = mock.Mock()
    monkeypatch.setattr(CALLER, "upgrade_reader", upgrade)
    monkeypatch.setattr(CALLER, "_run_worker", lambda payload: CALLER._worker_entry(payload) is None)
    assert CALLER.main([*args, "--confirm", "--exclusive-lab", "--vault-tunnel-port", str(PORT)]) == 0
    upgrade.assert_called_once_with(LAB, "public", PORT)


def test_reader_upgrade_preserves_legacy_secret_and_never_rotates_on_retry(monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    state = {"minio_setup_complete": True, "polaris_setup_complete": True}
    names = {
        *CALLER.SECRET_NAMES,
        *CALLER.POLARIS_SECRET_NAMES,
        CALLER.POLARIS_PRINCIPAL_SECRET,
        "inventory-s3-reader",
        "inventory-s3-writer",
        "inventory-s3-reset",
    }
    LAB.state_path.write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(CALLER, "_read_state", lambda _: json.loads(LAB.state_path.read_text(encoding="utf-8")))
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"accessToken": "synthetic-token"})
    monkeypatch.setattr(CALLER, "_vault_names", lambda *_: names)

    def check_attempt_recorded(*_args, **_kwargs):
        saved = json.loads(LAB.state_path.read_text(encoding="utf-8"))
        assert saved["reader_upgrade_attempted"] is True and "reader_upgrade_complete" not in saved

    write = mock.Mock(side_effect=check_attempt_recorded)
    run = mock.Mock()
    monkeypatch.setattr(CALLER, "_vault_request", write)
    monkeypatch.setattr(CALLER, "_run_vm", run)
    names.add(CALLER.READER_SECRET)
    with pytest.raises(ValueError, match="original v2.0 vault"):
        CALLER.upgrade_reader(LAB, "public", PORT)
    write.assert_not_called()
    names.remove(CALLER.READER_SECRET)
    CALLER.upgrade_reader(LAB, "public", PORT)
    assert write.call_args.args[2:4] == ("PUT", "secrets/inventory-s3-reader-secret-key")
    password = write.call_args.args[4]
    script = run.call_args.args[2]
    assert password and password not in script and password not in LAB.state_path.read_text(encoding="utf-8")
    assert json.loads(LAB.state_path.read_text(encoding="utf-8"))["reader_upgrade_complete"] is True
    with pytest.raises(ValueError, match="previous reader upgrade"):
        CALLER.upgrade_reader(LAB, "public", PORT)
    write.assert_called_once()
    run.assert_called_once()


@pytest.mark.parametrize("policy_matches", [True, False])
def test_reader_vm_only_attaches_verified_policy(tmp_path, monkeypatch, policy_matches):
    script = CALLER._reader_script(LAB, "vault", "public")
    embedded = script.split("2>&1\n", 1)[1].split("\nPY\n", 1)[0]
    values = {
        "minio-root-user": "root",
        "minio-root-password": "root-secret",
        "inventory-s3-reader": '{"access_key":"legacy"}',
        "inventory-s3-reader-secret-key": "new-secret",
    }
    startup = {
        "_token": lambda: "token",
        "_read_json": lambda url, _: {"value": values[url.split("/secrets/")[1].split("?")[0]]},
    }
    changes = []

    def mc(command, **kwargs):
        args = command[4:]
        if args[:3] == ["admin", "user", "list"]:
            return types.SimpleNamespace(stdout='{"accessKey":"legacy"}')
        if args[:3] == ["admin", "policy", "info"]:
            policy = json.loads((ROOT / "infra" / "minio" / "reader-policy.json").read_text(encoding="utf-8"))
            if not policy_matches:
                policy["Statement"][1]["Action"].append("s3:PutObject")
            Path(args[-1]).write_text(json.dumps(policy), encoding="utf-8")
        elif args[0] == "admin":
            changes.append((args, kwargs["input"]))
        elif args[0] == "ls":
            assert "inventory-reader:" in kwargs["env"]["MC_HOST_inventory"]
            return types.SimpleNamespace(stdout="seed.csv")
        return types.SimpleNamespace(stdout="")

    monkeypatch.setattr("runpy.run_path", lambda _: startup)
    monkeypatch.setattr(subprocess, "run", mc)
    monkeypatch.setattr(tempfile, "TemporaryDirectory", lambda **_: contextlib.nullcontext(str(tmp_path)))
    if policy_matches:
        exec(embedded, {})  # pylint: disable=exec-used
        assert changes == [
            (["admin", "user", "add", "inventory", "inventory-reader"], "new-secret\n"),
            (["admin", "policy", "attach", "inventory", "inventory-lab-reader", "--user", "inventory-reader"], None),
        ]
    else:
        with pytest.raises(ValueError, match="Unexpected reader policy"):
            exec(embedded, {})  # pylint: disable=exec-used
        assert not changes


def test_apply_blocks_incomplete_polaris_secret_attempt(monkeypatch):
    stored = {"polaris_secrets_attempted": True}
    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: pytest.fail("vault was accessed"))

    with pytest.raises(ValueError, match="Polaris secret attempt is incomplete"):
        CALLER.apply(LAB, {}, {}, PORT)


@pytest.mark.parametrize("bad_setting", ["missing", "public", "bypass", "default"])
def test_real_vault_network_gate_precedes_secret_access(bad_setting, monkeypatch):
    vault_name = "kv-1234567890123"
    group = {"id": "/synthetic/group"}
    state = {
        "phase": "azure-ready",
        "exclusive_deployment": True,
        "outputs": {"keyVaultName": {"value": vault_name}},
    }
    vault = {
        "id": f"{group['id']}/providers/Microsoft.KeyVault/vaults/{vault_name}",
        "tags": {"managedBy": CALLER.OWNER, "labId": LAB.lab_id},
        "properties": {"publicNetworkAccess": "Disabled", "networkAcls": {"bypass": "None", "defaultAction": "Deny"}},
    }

    def azure(_lab, resource, *_args):
        return group if resource == "group" else vault

    scope = CALLER._lab_vault.__globals__
    monkeypatch.setitem(scope, "_az", azure)
    monkeypatch.setitem(scope, "_check_group", lambda *_: None)
    assert CALLER._lab_vault(LAB, state) == vault_name
    if bad_setting == "missing":
        del vault["properties"]
    elif bad_setting == "public":
        vault["properties"]["publicNetworkAccess"] = "Enabled"
    elif bad_setting == "bypass":
        vault["properties"]["networkAcls"]["bypass"] = "AzureServices"
    else:
        vault["properties"]["networkAcls"]["defaultAction"] = "Allow"
    writes, transport, account = mock.Mock(), mock.Mock(), mock.Mock()
    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(state))
    monkeypatch.setattr(CALLER, "_write_state", writes)
    monkeypatch.setattr(CALLER, "_raw_vault_request", transport)
    monkeypatch.setattr(CALLER, "_az", account)
    with pytest.raises(CALLER.SafeOperationError):
        CALLER.apply(LAB, {}, {}, PORT)
    writes.assert_not_called()
    transport.assert_not_called()
    account.assert_not_called()


def test_public_inputs_read_helper_from_infra(tmp_path, monkeypatch):
    source_dir = tmp_path / "infra" / "minio"
    source_dir.mkdir(parents=True)
    for role in CALLER.ROLES:
        (source_dir / f"{role}-policy.json").write_text("{}", encoding="utf-8")
    for name in ("lab_admin.go", "go.mod", "go.sum"):
        (source_dir / name).write_text(name, encoding="utf-8")
    ca = tmp_path / "ca"
    ca.write_text("synthetic-public-ca", encoding="ascii")
    monkeypatch.setattr(CALLER, "ROOT", tmp_path)
    monkeypatch.setattr(CALLER, "public_ca", lambda value: value)
    monkeypatch.setattr(CALLER, "_seeds", lambda _: {})
    _, sources = CALLER._public_inputs(LAB, ca, tmp_path)
    assert sources == {name: name for name in ("lab_admin.go", "go.mod", "go.sum")}


def test_seed_generator_matches_preflight(tmp_path):
    seeds = tmp_path / "seeds"
    build(ROOT / "data" / "inventory" / "source_snapshot.json", seeds)
    loaded = CALLER._seeds(seeds)
    assert len(loaded) == 2
    for key, value in loaded.items():
        assert value == (seeds / Path(key).name).read_text(encoding="utf-8")
    next(seeds.glob("*.csv")).write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="Seed contents"):
        CALLER._seeds(seeds)


def test_invalid_seeds_fail_before_any_cloud_call(tmp_path, monkeypatch):
    seeds = tmp_path / "seeds"
    build(ROOT / "data" / "inventory" / "source_snapshot.json", seeds)
    next(seeds.glob("*.csv")).write_text("invalid synthetic data", encoding="utf-8")
    ca = tmp_path / "ca"
    ca.write_text("public-ca", encoding="ascii")
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "public_ca", lambda value: value)
    preflight = mock.Mock(wraps=CALLER._seeds)
    monkeypatch.setattr(CALLER, "_seeds", preflight)
    azure = mock.Mock()
    monkeypatch.setattr(CALLER, "_az", azure)
    worker = mock.Mock()
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    args = [
        "--config",
        "config",
        "--ca-bundle",
        str(ca),
        "--seeds",
        str(seeds),
        "--confirm",
        "--exclusive-lab",
        "--vault-tunnel-port",
        str(PORT),
    ]
    assert CALLER.main(args) == 1
    preflight.assert_called_once_with(seeds)
    worker.assert_not_called()
    azure.assert_not_called()


@pytest.mark.parametrize(
    ("values", "success"),
    [
        (
            [
                {"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER},
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            True,
        ),
        (
            [
                {"code": "ComponentStatus/StdOut/succeeded", "message": f" \n{CALLER.MARKER}\n\t\n"},
                {"code": "ComponentStatus/StdErr/succeeded", "message": " \n\t"},
            ],
            True,
        ),
        (
            [
                {"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER},
                {"code": "ComponentStatus/StdErr/succeeded", "message": "fatal diagnostic"},
            ],
            False,
        ),
        (
            [
                {"code": "ComponentStatus/StdOut/succeeded", "message": f"{CALLER.MARKER}\n{CALLER.MARKER}"},
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            False,
        ),
        (
            [
                {
                    "code": "ComponentStatus/StdOut/succeeded",
                    "message": f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\nfatal diagnostic",
                },
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            False,
        ),
        ([{"code": "ComponentStatus/StdOut/failed", "message": CALLER.MARKER}], False),
        (
            [
                {"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER},
                {"code": "ComponentStatus/StdErr/failed", "message": "synthetic-secret"},
            ],
            False,
        ),
        ([{"code": "ComponentStatus/StdErr/succeeded", "message": CALLER.MARKER}], False),
        ([{"code": "ComponentStatus/StdOut/succeeded", "message": "missing"}], False),
        ([{"message": CALLER.MARKER}], False),
        ([{"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER}] * 2, False),
        (
            [
                {
                    "code": "ComponentStatus/StdOut/succeeded",
                    "message": f"Enable succeeded: \n[stdout]\n{CALLER.MARKER}\n[stderr]\n",
                },
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            True,
        ),
        (
            [
                {
                    "code": "ComponentStatus/StdOut/succeeded",
                    "message": f"Enable succeeded: \n[stdout]\n\n[stderr]\n{CALLER.MARKER}\n",
                },
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            False,
        ),
        (
            [
                {
                    "code": "ComponentStatus/StdOut/succeeded",
                    "message": f"[stdout]\n{CALLER.MARKER}\n[stderr]\n[stdout]\n",
                },
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ],
            False,
        ),
        ([{"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER}], False),
    ],
)
def test_run_result_status_and_marker(values, success, monkeypatch, capsys):
    paths = []

    def azure(_lab, *args):
        paths.append(Path(next(arg[1:] for arg in args if arg.startswith("@"))))
        return {"value": values}

    monkeypatch.setattr(CALLER, "_az", azure)
    if success:
        CALLER._run_vm(LAB, "inventory-minio", "public script")
    else:
        with pytest.raises(RuntimeError):
            CALLER._run_vm(LAB, "inventory-minio", "public script")
    assert not paths[0].exists()
    assert paths[0].parent == LAB.state_path.parent
    assert "synthetic-secret" not in capsys.readouterr().err


def test_run_command_script_uses_state_directory_and_is_removed_on_error(monkeypatch):
    paths = []

    def azure(_lab, *args):
        path = Path(next(arg[1:] for arg in args if arg.startswith("@")))
        paths.append(path)
        assert path.parent == LAB.state_path.parent
        assert path.read_text(encoding="utf-8") == "public script"
        raise RuntimeError("synthetic-secret")

    monkeypatch.setattr(CALLER, "_az", azure)
    with pytest.raises(RuntimeError):
        CALLER._run_vm(LAB, "inventory-minio", "public script")
    assert len(paths) == 1 and not paths[0].exists()


@pytest.mark.parametrize(
    ("code", "message", "success"),
    [
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\n", True),
        ("ProvisioningState/succeeded", f"Enable succeeded: \n[stdout]\n{CALLER.MARKER}\n\n[stderr]\n", True),
        ("ProvisioningState/succeeded", f"Enable succeeded:\r\n[stdout]\r\n{CALLER.MARKER}\r\n[stderr]\r\n", True),
        ("ProvisioningState/succeeded", f"Enable succeeded: \n[stdout]\nlog\n{CALLER.MARKER}\n[stderr]\n", False),
        ("ProvisioningState/failed", f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\n", False),
        ("ProvisioningState/succeeded", "Enable succeeded:\n[stdout]\nmissing\n[stderr]\n", False),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout]\n[stderr]\n{CALLER.MARKER}\n", False),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\nerror\n", False),
        (
            "ProvisioningState/succeeded",
            f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n{CALLER.MARKER}\n[stderr]",
            False,
        ),
        (
            "ProvisioningState/succeeded",
            f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\nprefix {CALLER.MARKER}\n[stderr]",
            False,
        ),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stderr]\n[stdout]\n{CALLER.MARKER}", False),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\n[stdout]", False),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[other]\n[stderr]", False),
        ("ProvisioningState/succeeded", f"Enable succeeded:\n[stdout] extra\n{CALLER.MARKER}\n[stderr]", False),
        ("ProvisioningState/succeeded", f"unexpected\n[stdout]\n{CALLER.MARKER}\n[stderr]", False),
        ("ProvisioningState/succeeded", CALLER.MARKER, False),
    ],
)
def test_linux_run_command_envelope(code, message, success, monkeypatch):
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"value": [{"code": code, "message": message}]})
    if success:
        CALLER._run_vm(LAB, "inventory-minio", "public script")
    else:
        with pytest.raises(RuntimeError):
            CALLER._run_vm(LAB, "inventory-minio", "public script")


@pytest.mark.parametrize("shape", ["envelope", "split_stdout", "split_stderr"])
@pytest.mark.parametrize(
    ("metadata", "success"),
    [
        ({"level": "Info", "displayStatus": "Provisioning succeeded"}, True),
        ({"level": "Info", "displayStatus": "Bereitstellung erfolgreich"}, False),
        *(({"level": value}, False) for value in ("Error", "Warning", None)),
        ({"displayStatus": " Provisioning Failed "}, False),
        *(
            ({"displayStatus": value}, False)
            for value in (
                "Provisioning canceled",
                "Provisioning cancelled",
                "Provisioning failed: command failed",
                "Provisioning succeeded: error",
                "Failed",
                "Error",
                "",
                None,
            )
        ),
    ],
)
def test_status_metadata(shape, metadata, success, monkeypatch):
    envelope = {
        "code": "ProvisioningState/succeeded",
        "message": f"Enable succeeded: \n[stdout]\n{CALLER.MARKER}\n\n[stderr]\n",
    }
    split = [
        {"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER},
        {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
    ]
    values = [envelope] if shape == "envelope" else split
    values[1 if shape == "split_stderr" else 0].update(metadata)
    if success and len(values) == 2:
        values[0 if shape == "split_stderr" else 1].update(metadata)
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"value": values})
    if success:
        CALLER._run_vm(LAB, "inventory-minio", "public script")
    else:
        with pytest.raises(RuntimeError):
            CALLER._run_vm(LAB, "inventory-minio", "public script")


@pytest.mark.parametrize("prefix", ["", "Enable succeeded:\n", "Enable succeeded:\nEnable succeeded:\n"])
def test_split_framing_has_at_most_one_prefix(prefix, monkeypatch):
    message = f"{prefix}[stdout]\n{CALLER.MARKER}\n[stderr]\n"
    values = [
        {"code": "ComponentStatus/StdOut/succeeded", "message": message},
        {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
    ]
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"value": values})
    if prefix.count("Enable succeeded:") < 2:
        CALLER._run_vm(LAB, "inventory-minio", "public script")
    else:
        with pytest.raises(RuntimeError):
            CALLER._run_vm(LAB, "inventory-minio", "public script")


@pytest.mark.parametrize("stage", ["readiness", "setup"])
@pytest.mark.parametrize("failure", ["level", "display", "display_details", "duplicate_prefix"])
def test_contradictory_status_preserves_attempt_state(stage, failure, monkeypatch):
    stored = {"minio_service_ready": True} if stage == "setup" else {}
    writes = []
    item = {
        "code": "ProvisioningState/succeeded",
        "message": f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\n",
    }
    if failure == "level":
        item["level"] = "Error"
    elif failure == "display":
        item["displayStatus"] = "Provisioning failed"
    elif failure == "display_details":
        item["displayStatus"] = "Provisioning failed: command failed"
    else:
        item = {
            "code": "ComponentStatus/StdOut/succeeded",
            "message": f"Enable succeeded:\nEnable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\n",
        }
    values = [item]
    if failure == "duplicate_prefix":
        values.append({"code": "ComponentStatus/StdErr/succeeded", "message": ""})

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    def azure(_lab, *args):
        return {"accessToken": "synthetic-token"} if args[0] == "account" else {"value": values}

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", azure)
    monkeypatch.setattr(CALLER, "_clean_vault", lambda *_: None)
    monkeypatch.setattr(CALLER, "_vault_request", lambda *args, **kwargs: writes.append((args, kwargs)))
    public = {"ca_pem": "public-ca", "endpoint": "synthetic.invalid:9000"}
    with pytest.raises(RuntimeError):
        CALLER.apply(LAB, public, {}, PORT)
    assert stored[f"minio_{stage}_attempted"] is True
    assert "minio_setup_complete" not in stored
    if stage == "readiness":
        assert "minio_service_ready" not in stored
        assert "minio_identities_provisioned" not in stored
        assert not writes
    else:
        # Identity secrets are inputs to the setup command, so they precede its status.
        assert len(writes) == len(CALLER.ROLES)
    before = len(writes)
    with pytest.raises(ValueError, match="previous"):
        CALLER.apply(LAB, public, {}, PORT)
    assert len(writes) == before


@pytest.mark.parametrize(
    "values",
    [
        [],
        [{"code": "ProvisioningState/succeeded", "message": None}],
        [{"code": "ProvisioningState/succeeded", "message": f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]"}]
        * 2,
        [
            {
                "code": "ProvisioningState/succeeded",
                "message": f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]",
            },
            {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
        ],
    ],
)
def test_linux_envelope_rejects_ambiguous_values(values, monkeypatch):
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"value": values})
    with pytest.raises(RuntimeError):
        CALLER._run_vm(LAB, "inventory-minio", "public script")


@pytest.mark.parametrize("stage", ["readiness", "setup"])
def test_linux_envelope_failure_preserves_attempt_state(stage, monkeypatch):
    stored = {"minio_service_ready": True} if stage == "setup" else {}

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    def azure(_lab, *args):
        if args[0] == "account":
            return {"accessToken": "synthetic-token"}
        return {
            "value": [
                {
                    "code": "ProvisioningState/succeeded",
                    "message": f"Enable succeeded:\n[stdout]\n{CALLER.MARKER}\n[stderr]\nfailure",
                }
            ]
        }

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", azure)
    monkeypatch.setattr(CALLER, "_clean_vault", lambda *_: None)
    monkeypatch.setattr(CALLER, "_vault_request", lambda *_, **_kwargs: None)
    public = {"ca_pem": "public-ca", "endpoint": "minio.example.invalid:9000"}
    with pytest.raises(RuntimeError):
        CALLER.apply(LAB, public, {}, PORT)
    assert stored[f"minio_{stage}_attempted"] is True
    assert "minio_setup_complete" not in stored
    if stage == "readiness":
        assert "minio_service_ready" not in stored
    with pytest.raises(ValueError, match="previous"):
        CALLER.apply(LAB, public, {}, PORT)


@pytest.mark.parametrize(
    "message",
    [
        CALLER.MARKER,
        f"Enable succeeded: \n[stdout]\n\n[stderr]\n{CALLER.MARKER}",
        f"{CALLER.MARKER}\n{CALLER.MARKER}",
        "stderr",
    ],
)
def test_failed_status_never_persists_completion(monkeypatch, message):
    stored = {"minio_service_ready": True}

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    def azure(_lab, *args):
        if args[0] == "account":
            return {"accessToken": "synthetic-token"}
        code = "ComponentStatus/StdOut/failed" if message == CALLER.MARKER else "ComponentStatus/StdOut/succeeded"
        stdout = CALLER.MARKER if message == "stderr" else message
        stderr = "fatal diagnostic" if message == "stderr" else ""
        return {
            "value": [
                {"code": code, "message": stdout},
                {"code": "ComponentStatus/StdErr/succeeded", "message": stderr},
            ]
        }

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "synthetic-vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", azure)
    monkeypatch.setattr(CALLER, "_clean_vault", lambda *_: None)
    monkeypatch.setattr(CALLER, "_vault_request", lambda *_, **_kwargs: None)
    with pytest.raises(RuntimeError):
        CALLER.apply(LAB, {"endpoint": "minio.example.invalid:9000"}, {}, PORT)
    assert stored["minio_setup_attempted"] is True
    assert "minio_setup_complete" not in stored
    with pytest.raises(ValueError, match="previous"):
        CALLER.apply(LAB, {"endpoint": "minio.example.invalid:9000"}, {}, PORT)


def test_stderr_never_persists_readiness(monkeypatch):
    stored = {}

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(
        CALLER,
        "_az",
        lambda *_: {
            "value": [
                {"code": "ComponentStatus/StdOut/succeeded", "message": CALLER.MARKER},
                {"code": "ComponentStatus/StdErr/succeeded", "message": "fatal diagnostic"},
            ]
        },
    )
    with pytest.raises(RuntimeError, match="diagnostics"):
        CALLER.apply(LAB, {"ca_pem": "public-ca"}, {}, PORT)
    assert stored["minio_readiness_attempted"] is True
    assert "minio_service_ready" not in stored
    assert "minio_setup_complete" not in stored


@pytest.mark.parametrize("stage", ["readiness", "setup"])
@pytest.mark.parametrize("envelope", [False, True])
def test_fatal_stdout_never_persists_completion(stage, envelope, monkeypatch):
    stored = {"minio_service_ready": True} if stage == "setup" else {}
    writes = []

    def save(_path, state):
        stored.clear()
        stored.update(copy.deepcopy(state))

    def azure(_lab, *args):
        if args[0] == "account":
            return {"accessToken": "synthetic-token"}
        message = f"fatal synthetic diagnostic\n{CALLER.MARKER}\n"
        if envelope:
            return {
                "value": [
                    {
                        "code": "ProvisioningState/succeeded",
                        "message": f"Enable succeeded:\n[stdout]\n{message}[stderr]\n",
                    }
                ]
            }
        return {
            "value": [
                {"code": "ComponentStatus/StdOut/succeeded", "message": message},
                {"code": "ComponentStatus/StdErr/succeeded", "message": ""},
            ]
        }

    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "_read_state", lambda _: copy.deepcopy(stored))
    monkeypatch.setattr(CALLER, "_write_state", save)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", azure)
    monkeypatch.setattr(CALLER, "_clean_vault", lambda *_: None)
    monkeypatch.setattr(CALLER, "_vault_request", lambda *args, **kwargs: writes.append((args, kwargs)))
    public = {"ca_pem": "public-ca", "endpoint": "synthetic.invalid:9000"}
    with pytest.raises(RuntimeError):
        CALLER.apply(LAB, public, {}, PORT)
    assert stored[f"minio_{stage}_attempted"] is True
    assert not stored.get("minio_setup_complete")
    if stage == "readiness":
        assert not stored.get("minio_service_ready")
    prior_writes = len(writes)
    with pytest.raises(ValueError, match="previous"):
        CALLER.apply(LAB, public, {}, PORT)
    assert len(writes) == prior_writes


@pytest.mark.parametrize("function", ["load_lab", "_public_inputs"])
@pytest.mark.parametrize("error_type", [KeyError, Exception, SystemExit])
def test_preflight_exception_is_secret_free(monkeypatch, capsys, function, error_type):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({}, {}))
    monkeypatch.setattr(CALLER, function, mock.Mock(side_effect=error_type("synthetic-secret")))
    worker = mock.Mock()
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    args = [
        "--config",
        "config",
        "--ca-bundle",
        "ca",
        "--seeds",
        "seeds",
        "--confirm",
        "--exclusive-lab",
        "--vault-tunnel-port",
        str(PORT),
    ]
    assert CALLER.main(args) == 1
    output = capsys.readouterr()
    assert "synthetic-secret" not in output.out + output.err
    assert "Input validation failed" in output.err
    worker.assert_not_called()


def test_preflight_system_exit_zero_is_not_success(monkeypatch, capsys):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", mock.Mock(side_effect=SystemExit(0)))
    args = ["--config", "config", "--ca-bundle", "ca", "--seeds", "seeds"]
    assert CALLER.main(args) == 1
    assert "Input validation failed" in capsys.readouterr().err


def test_preflight_keyboard_interrupt_propagates(monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", mock.Mock(side_effect=KeyboardInterrupt))
    args = ["--config", "config", "--ca-bundle", "ca", "--seeds", "seeds"]
    with pytest.raises(KeyboardInterrupt):
        CALLER.main(args)


def test_parent_failure_after_worker_success_does_not_claim_remote_failure(monkeypatch, capsys):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({}, {}))
    worker = mock.Mock(return_value=True)
    monkeypatch.setattr(CALLER, "_run_worker", worker)
    real_print = print

    def fail_success_print(*args, **kwargs):
        if args and str(args[0]).startswith("Dedicated MinIO"):
            raise OSError("synthetic-secret")
        real_print(*args, **kwargs)

    monkeypatch.setattr(CALLER, "print", fail_success_print, raising=False)
    args = [
        "--config",
        "config",
        "--ca-bundle",
        "ca",
        "--seeds",
        "seeds",
        "--confirm",
        "--exclusive-lab",
        "--vault-tunnel-port",
        str(PORT),
    ]
    assert CALLER.main(args) == 1
    output = capsys.readouterr()
    assert "synthetic-secret" not in output.out + output.err
    assert "completed" in output.err.lower()
    assert "Lab setup failed" not in output.err
    worker.assert_called_once()


def test_invalid_arguments_are_not_echoed(capsys):
    assert CALLER.main(["--synthetic-secret"]) == 1
    output = capsys.readouterr()
    assert "synthetic-secret" not in output.out + output.err
    assert "Input validation failed" in output.err


@pytest.mark.parametrize("failure", ["exception", "system_exit", "stdout", "stderr"])
def test_actual_worker_redacts_exception_and_unexpected_output(monkeypatch, failure):
    command = CALLER._worker_command()
    injection = f"""
import runpy, sys
def worker(payload):
    if {failure!r} == "exception":
        raise KeyError("synthetic-secret")
    if {failure!r} == "system_exit":
        raise SystemExit("synthetic-secret")
    print("synthetic-secret", file=sys.stdout if {failure!r} == "stdout" else sys.stderr)
runpy.run_path = lambda *a, **k: {{"_worker_entry": worker}}
"""
    command[3] = injection + command[3]
    original_run = subprocess.run
    captured = []

    def run(*args, **kwargs):
        result = original_run(*args, check=kwargs.pop("check"), **kwargs)
        captured.append(result)
        return result

    monkeypatch.setattr(CALLER, "_worker_command", lambda: command)
    monkeypatch.setattr(CALLER.subprocess, "run", run)
    assert not CALLER._run_worker({"config": "config", "ca": "ca", "seeds": "seeds"})
    assert captured[0].returncode != 0
    assert b"synthetic-secret" not in captured[0].stdout + captured[0].stderr
    assert b"Traceback" not in captured[0].stderr
    assert b"inspect the lab" in captured[0].stderr


def test_worker_output_after_completion_keeps_record_and_blocks_retry(tmp_path, monkeypatch):
    state_path = tmp_path / "state.json"
    writes_path = tmp_path / "writes.txt"
    command = CALLER._worker_command()
    injection = f"""
import contextlib, json, runpy, types
from pathlib import Path
real_run_path = runpy.run_path
def patched_run_path(*args, **kwargs):
    result = real_run_path(*args, **kwargs)
    scope = result["_worker_entry"].__globals__
    scope["_safe_output"] = lambda path: path
    scope["load_lab"] = lambda path: types.SimpleNamespace(state_path=path)
    scope["_public_inputs"] = lambda *_: ({{"endpoint": "synthetic.invalid:9000"}}, {{}})
    scope["_state_lock"] = lambda _: contextlib.nullcontext()
    scope["_read_state"] = lambda lab: json.loads(lab.state_path.read_text()) if lab.state_path.exists() else {{"minio_service_ready": True}}
    scope["_write_state"] = lambda path, state: path.write_text(json.dumps(state))
    scope["_lab_vault"] = lambda *_: "vault"
    scope["_owned_vm"] = lambda *_: "inventory-minio"
    scope["_az"] = lambda *_: {{"accessToken": "synthetic-token"}}
    scope["_clean_vault"] = lambda *_: None
    scope["_identity_values"] = lambda _: {{"synthetic": "synthetic"}}
    def vault(*_args, **_kwargs):
        path = Path({str(writes_path)!r})
        path.write_text((path.read_text() if path.exists() else "") + "write\\n")
    scope["_vault_request"] = vault
    scope["_run_vm"] = lambda *_: None
    real_apply = scope["apply"]
    def apply(*args):
        real_apply(*args)
        print("unexpected output")
    scope["apply"] = apply
    return result
runpy.run_path = patched_run_path
"""
    command[3] = injection + command[3]
    monkeypatch.setattr(CALLER, "_worker_command", lambda: command)
    payload = {"config": str(state_path), "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT}
    assert not CALLER._run_worker(payload)
    state = json.loads(state_path.read_text())
    assert state["minio_setup_attempted"] is True and state["minio_setup_complete"] is True
    assert writes_path.read_text() == "write\n"
    assert not CALLER._run_worker(payload)
    assert json.loads(state_path.read_text()) == state
    assert writes_path.read_text() == "write\n"


@pytest.mark.parametrize("error_type", [RuntimeError, TypeError, KeyError])
def test_azure_failure_does_not_expose_stderr(monkeypatch, error_type):
    monkeypatch.setattr(CALLER, "_raw_az", mock.Mock(side_effect=error_type("synthetic-secret")))
    with pytest.raises(RuntimeError) as error:
        CALLER._az(LAB, "vm", "show")
    assert "synthetic-secret" not in str(error.value)
    assert error.value.__suppress_context__


def test_vault_external_exception_is_sanitized(monkeypatch):
    monkeypatch.setattr(CALLER, "_raw_vault_request", mock.Mock(side_effect=TypeError("synthetic-secret")))
    with pytest.raises(CALLER.SafeOperationError) as error:
        CALLER._vault_request("vault", "token", "GET", "secrets", tunnel_port=PORT)
    assert "synthetic-secret" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("error_type", [RuntimeError, TypeError])
def test_vault_verification_failure_does_not_expose_stderr(monkeypatch, error_type):
    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_read_state", lambda _: {})
    monkeypatch.setattr(CALLER, "_lab_vault", mock.Mock(side_effect=error_type("synthetic-secret")))
    with pytest.raises(RuntimeError) as error:
        CALLER.apply(LAB, {}, {}, PORT)
    assert "synthetic-secret" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize("method", ["GET", "PUT"])
@pytest.mark.parametrize("error_type", [RuntimeError, TypeError])
def test_vault_error_output_is_safe(monkeypatch, capsys, method, error_type):
    calls = []

    def vault(_vault, _token, actual_method, path, _value, *, tunnel_port):
        assert tunnel_port == PORT
        calls.append((actual_method, path))
        if actual_method == method:
            raise error_type("synthetic-secret")
        if path == "secrets":
            return {"value": [{"id": f"https://vault.vault.azure.net/secrets/{name}"} for name in CALLER.SECRET_NAMES]}
        return {"value": []}

    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({"endpoint": "minio.example.invalid:9000"}, {}))
    monkeypatch.setattr(CALLER, "_state_lock", lambda _: contextlib.nullcontext())
    monkeypatch.setattr(CALLER, "_read_state", lambda _: {"minio_service_ready": True})
    monkeypatch.setattr(CALLER, "_write_state", lambda *_: None)
    monkeypatch.setattr(CALLER, "_lab_vault", lambda *_: "vault")
    monkeypatch.setattr(CALLER, "_owned_vm", lambda *_: "inventory-minio")
    monkeypatch.setattr(CALLER, "_az", lambda *_: {"accessToken": "synthetic-token"})
    monkeypatch.setattr(CALLER, "_identity_values", lambda _: {"inventory-s3-reader": "synthetic-value"})
    monkeypatch.setattr(CALLER, "_raw_vault_request", vault)
    with pytest.raises(CALLER.SafeOperationError) as error:
        CALLER.apply(LAB, {"endpoint": "minio.example.invalid:9000"}, {}, PORT)
    assert calls[-1][0] == method
    output = capsys.readouterr()
    assert "synthetic-secret" not in output.out + output.err
    assert f"Key Vault {method} operation failed" in str(error.value)


def test_worker_custom_exception_is_not_emitted(monkeypatch, capsys):
    secret = "synthetic-" + "worker-value"
    code = """
import json, runpy, sys
payload = json.load(sys.stdin)
entry = runpy.run_path(sys.argv[1], run_name="minio_worker")["_worker_entry"]
scope = entry.__globals__
class UnexpectedExternalError(Exception):
    pass
def fail(*args, **kwargs):
    raise UnexpectedExternalError(payload["seeds"])
def apply(*args):
    scope["_vault_request"]("vault", payload["seeds"], "GET", "secrets", tunnel_port=payload["vault_tunnel_port"])
scope["_safe_output"] = lambda path: path
scope["load_lab"] = lambda _: None
scope["_public_inputs"] = lambda *_: ({}, {})
scope["_raw_vault_request"] = fail
scope["apply"] = apply
print(payload["seeds"])
print(payload["seeds"], file=sys.stderr)
entry(payload)
"""
    command = [sys.executable, "-B", "-c", code, str(ROOT / "scripts" / "setup_minio.py")]
    monkeypatch.setattr(CALLER, "_worker_command", lambda: command)
    original_run = subprocess.run
    completed = []

    def run(*args, **kwargs):
        assert secret not in repr(args)
        assert secret.encode() in kwargs["input"]
        result = original_run(*args, check=kwargs.pop("check"), **kwargs)
        completed.append(result)
        return result

    monkeypatch.setattr(CALLER.subprocess, "run", run)
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    monkeypatch.setattr(CALLER, "_public_inputs", lambda *_: ({}, {}))
    args = [
        "--config",
        "config",
        "--ca-bundle",
        "ca",
        "--seeds",
        secret,
        "--confirm",
        "--exclusive-lab",
        "--vault-tunnel-port",
        str(PORT),
    ]
    assert CALLER.main(args) == 1
    assert completed[0].returncode != 0
    assert secret.encode() in completed[0].stdout and secret.encode() in completed[0].stderr
    assert b"Key Vault GET operation failed" in completed[0].stderr
    output = capsys.readouterr()
    assert secret not in output.out + output.err
    assert "Lab setup failed or is ambiguous" in output.err


def test_worker_revalidates_inputs_before_apply(monkeypatch):
    monkeypatch.setattr(CALLER, "_safe_output", lambda path: path)
    monkeypatch.setattr(CALLER, "load_lab", lambda _: LAB)
    validate = mock.Mock(side_effect=ValueError("invalid"))
    apply = mock.Mock()
    monkeypatch.setattr(CALLER, "_public_inputs", validate)
    monkeypatch.setattr(CALLER, "apply", apply)
    with pytest.raises(ValueError):
        CALLER._worker_entry({"config": "config", "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT})
    validate.assert_called_once_with(LAB, Path("ca"), Path("seeds"))
    apply.assert_not_called()


def test_worker_bootstrap_returns_completion(monkeypatch):
    command = CALLER._worker_command()
    command[3] = "import runpy; runpy.run_path = lambda *a, **k: {'_worker_entry': lambda p: None}; " + command[3]
    monkeypatch.setattr(CALLER, "_worker_command", lambda: command)
    assert CALLER._run_worker({"config": "config", "ca": "ca", "seeds": "seeds"})


def test_worker_failure_preserves_ambiguous_write(tmp_path, monkeypatch, capsys):
    command = CALLER._worker_command()
    injection = """
import contextlib, json, runpy, secrets, types
real_run_path = runpy.run_path
def patched_run_path(*args, **kwargs):
    result = real_run_path(*args, **kwargs)
    scope = result["_worker_entry"].__globals__
    class UnexpectedExternalError(Exception):
        pass
    def fail(_vault, token, *_args, **_kwargs):
        raise UnexpectedExternalError(token)
    scope["_safe_output"] = lambda path: path
    scope["load_lab"] = lambda path: types.SimpleNamespace(state_path=path)
    scope["_public_inputs"] = lambda *_: ({"endpoint": "synthetic.invalid:9000"}, {})
    scope["_state_lock"] = lambda _: contextlib.nullcontext()
    scope["_read_state"] = lambda _: {"minio_service_ready": True}
    scope["_write_state"] = lambda path, state: path.write_text(json.dumps(state), encoding="utf-8")
    scope["_lab_vault"] = lambda *_: "vault"
    scope["_owned_vm"] = lambda *_: "inventory-minio"
    scope["_az"] = lambda *_: {"accessToken": secrets.token_hex(16)}
    scope["_clean_vault"] = lambda *_: None
    scope["_identity_values"] = lambda _: {"inventory-s3-reader": secrets.token_hex(16)}
    scope["_raw_vault_request"] = fail
    return result
runpy.run_path = patched_run_path
"""
    command[3] = injection + command[3]
    monkeypatch.setattr(CALLER, "_worker_command", lambda: command)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    state_path = tmp_path / "state.json"
    assert not CALLER._run_worker({"config": str(state_path), "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT})
    stored = json.loads(state_path.read_text(encoding="utf-8"))
    assert stored["minio_identity_attempted"] is True
    assert "minio_setup_complete" not in stored
    assert set(stored) == {"minio_service_ready", "minio_identity_attempted"}
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize(
    ("exit_code", "stdout", "stderr", "success"),
    [(0, "nonce", "", True), (0, "", "", False), (0, "nonce", "diagnostic", False), (1, "nonce", "", False)],
)
def test_worker_requires_exit_and_exact_completion(monkeypatch, exit_code, stdout, stderr, success):
    monkeypatch.setattr(CALLER.secrets, "token_hex", lambda _: "nonce")
    result = types.SimpleNamespace(returncode=exit_code, stdout=stdout.encode(), stderr=stderr.encode())
    run = mock.Mock(return_value=result)
    monkeypatch.setattr(CALLER.subprocess, "run", run)
    payload = {"config": "config", "ca": "ca", "seeds": "seeds", "vault_tunnel_port": PORT}
    assert CALLER._run_worker(payload) is success
    assert json.loads(run.call_args.kwargs["input"]) == payload | {"nonce": "nonce"}


@pytest.mark.parametrize("removed", [None, "GOPATH", "GOCACHE"])
def test_remote_build_uses_explicit_caches_without_home(tmp_path, removed):
    sources = {"lab_admin.go": "source", "go.mod": "module", "go.sum": "checksums"}
    script = CALLER._setup_script("synthetic-vault", {}, sources)
    embedded = script.split("if python3 - <<'PY' >/dev/null 2>&1\n", 1)[1].split("\nPY\n", 1)[0]
    embedded = embedded.replace('Path("/tmp/inventory-demo-admin")', f"Path({str(tmp_path)!r})")
    if removed:
        embedded = "\n".join(line for line in embedded.splitlines() if not line.startswith(f'env["{removed}"] ='))

    calls = []

    def run(command, **kwargs):
        calls.append(command)
        env = kwargs["env"]
        if env.get("GOPATH") != "/var/cache/inventory-minio-go" or env.get("GOCACHE") != (
            "/var/cache/inventory-minio-build"
        ):
            raise RuntimeError("Go cache configuration unavailable")
        return types.SimpleNamespace(returncode=0)

    fake_subprocess = types.ModuleType("subprocess")
    fake_subprocess.run = run
    fake_runpy = types.ModuleType("runpy")
    startup = mock.Mock(side_effect=RuntimeError("startup reached"))
    fake_runpy.run_path = startup
    with (
        mock.patch.dict(os.environ, {}, clear=True),
        mock.patch.dict(sys.modules, {"runpy": fake_runpy, "subprocess": fake_subprocess}),
        pytest.raises(
            RuntimeError, match="startup reached" if removed is None else "Go cache configuration unavailable"
        ),
    ):
        exec(compile(embedded, "remote-script", "exec"), {})  # pylint: disable=exec-used
    assert len(calls) == 1 and calls[0][:2] == ["go", "build"]
    assert startup.call_count == (1 if removed is None else 0)


def test_remote_helper_failure_does_not_emit_stderr(tmp_path):
    public = {"endpoint": "minio.example.invalid:9000", "ca_pem": "public-ca", "seeds": {}, "policies": {}}
    sources = {"lab_admin.go": "public source", "go.mod": "public module", "go.sum": "public checksums"}
    script = CALLER._setup_script("synthetic-vault", public, sources)
    embedded = script.split("if python3 - <<'PY' >/dev/null 2>&1\n", 1)[1].split("\nPY\n", 1)[0]
    embedded = embedded.replace('Path("/tmp/inventory-demo-admin")', f"Path({str(tmp_path)!r})")
    values = {
        "minio-root-user": "synthetic-root",
        "minio-root-password": "synthetic-secret",
        "inventory-s3-reader-secret-key": "synthetic-secret",
        "inventory-s3-reset": json.dumps({"access_key": "reset", "secret_key": "synthetic-secret"}),
        "inventory-s3-polaris": json.dumps({"access_key": "polaris", "secret_key": "synthetic-secret"}),
        "inventory-s3-writer": json.dumps(
            {
                "access_key": "writer",
                "secret_key": "synthetic-secret",
                "region": "us-east-1",
                "endpoint_url": "https://minio.example.invalid:9000",
            }
        ),
    }

    def read(url, _headers):
        return {"value": values[url.split("/secrets/")[1].split("?")[0]]}

    calls = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        return types.SimpleNamespace(returncode=1, stderr="synthetic-secret")

    fake_runpy = types.ModuleType("runpy")
    fake_runpy.run_path = lambda _: {"_token": lambda: "synthetic-token", "_read_json": read}
    fake_subprocess = types.ModuleType("subprocess")
    fake_subprocess.run = run
    fake_subprocess.SubprocessError = subprocess.SubprocessError
    stdout, stderr = io.StringIO(), io.StringIO()
    with (
        mock.patch.dict(sys.modules, {"runpy": fake_runpy, "subprocess": fake_subprocess}),
        contextlib.redirect_stdout(stdout),
        contextlib.redirect_stderr(stderr),
        pytest.raises(SystemExit) as error,
    ):
        exec(compile(embedded, "remote-script", "exec"), {})  # pylint: disable=exec-used
    assert error.value.code == 1
    assert len(calls) == 2
    assert calls[0][1]["capture_output"] is True
    assert calls[1][0][1:] == ["--confirm"]
    assert json.loads(calls[1][1]["input"])["users"]["reader"] == {
        "access_key": "inventory-reader",
        "secret_key": "synthetic-secret",
    }
    assert "synthetic-secret" not in stdout.getvalue() + stderr.getvalue() + script
    assert "Private VM setup failed" in script


@pytest.mark.parametrize("fail", [False, True])
def test_shell_cleanup_precedes_completion_marker(tmp_path, fail):
    shell = Path(r"C:\Program Files\Git\bin\sh.exe")
    if not shell.is_file():
        pytest.skip("Git shell not available")
    script = CALLER._setup_script("vault", {}, {})
    before, after = script.split("if python3 - <<'PY' >/dev/null 2>&1\n", 1)
    _, after = after.split("\nfi\ntrap - EXIT\n", 1)
    script = before + "true\ntrap - EXIT\n" + after
    script = script.replace("/tmp/inventory-demo-admin", "admin-work")
    if fail:
        script = script.replace("set -eu\n", "set -eu\nrmdir() { return 1; }\n", 1)
    result = subprocess.run([str(shell)], input=script, cwd=tmp_path, text=True, capture_output=True, check=False)
    assert (result.returncode != 0) is fail
    assert (CALLER.MARKER in result.stdout) is not fail


def test_shell_suppresses_unexpected_python_failure(tmp_path):
    shell = Path(r"C:\Program Files\Git\bin\sh.exe")
    if not shell.is_file():
        pytest.skip("Git shell not available")
    script = CALLER._setup_script("vault", {}, {})
    before, after = script.split("if python3 - <<'PY' >/dev/null 2>&1\n", 1)
    _, after = after.split("\nPY\n", 1)
    script = before + "if python3 - <<'PY' >/dev/null 2>&1\n"
    script += (
        "from pathlib import Path\nPath('executed').write_text('yes')\n"
        "print('synthetic-secret')\nraise RuntimeError('synthetic-secret')\nPY\n" + after
    )
    script = script.replace("/tmp/inventory-demo-admin", "admin-work")
    script = script.replace("set -eu\n", f"set -eu\npython3() {{ '{sys.executable}' -B -; }}\n", 1)
    result = subprocess.run([str(shell)], input=script, cwd=tmp_path, text=True, capture_output=True, check=False)
    assert (tmp_path / "executed").read_text(encoding="utf-8") == "yes"
    assert result.returncode != 0
    assert "synthetic-secret" not in result.stdout + result.stderr
    assert "Private VM setup failed" in result.stderr
    assert CALLER.MARKER not in result.stdout

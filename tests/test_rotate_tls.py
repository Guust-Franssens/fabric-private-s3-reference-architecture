"""Certificate rotation: issuance, ordering guards and an end-to-end trust, swap and retire flow on fakes."""

# pylint: disable=protected-access,missing-function-docstring

import base64
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
import socket
import ssl
import subprocess
import sys
import threading
from typing import Any, Iterator

from cryptography import x509
from cryptography.hazmat.primitives import serialization
import pytest

from scripts import deploy_lab, rotate_tls, setup_rustfs
from tests.support import isolated_lab, public_certificate, tls_pair, write_lab_record

S3 = "s3.example.com"
POLARIS = "polaris.example.com"


@contextmanager
def _tls_server(tmp_path: Path, certificate: str, key: str) -> Iterator[int]:
    """Serve one TLS handshake per connection on loopback with the given server certificate."""
    (tmp_path / "server.crt").write_text(certificate, encoding="ascii")
    (tmp_path / "server.key").write_text(key, encoding="ascii")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "server.crt", tmp_path / "server.key")
    listener = socket.create_server(("127.0.0.1", 0))
    stop = threading.Event()

    def serve() -> None:
        listener.settimeout(0.2)
        while not stop.is_set():
            try:
                connection, _ = listener.accept()
            except OSError:
                continue
            try:
                with context.wrap_socket(connection, server_side=True):
                    pass
            except (OSError, ssl.SSLError):
                pass

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1]
    finally:
        stop.set()
        thread.join()
        listener.close()


def _handshake(port: int, ca_pem: str, hostname: str) -> None:
    context = ssl.create_default_context(cadata=ca_pem)
    with socket.create_connection(("127.0.0.1", port), timeout=5) as raw:
        with context.wrap_socket(raw, server_hostname=hostname):
            pass


def test_issued_certificate_passes_a_real_tls_handshake_only_for_its_host(tmp_path: Path) -> None:
    now = datetime.now(timezone.utc)
    ca, ca_key = rotate_tls.create_ca("0123456789abcdef0123456789abcdef", now)
    leaf, key = rotate_tls.issue_leaf(ca, ca_key, S3, now)
    assert timedelta(days=364) < leaf.not_valid_after_utc - now <= timedelta(days=365)
    assert ca.not_valid_after_utc - now > timedelta(days=3650)
    assert ca.extensions.get_extension_for_class(x509.BasicConstraints).value.path_length == 0
    assert key.startswith("-----BEGIN PRIVATE KEY-----")
    _, _, unrelated = tls_pair(S3)
    with _tls_server(tmp_path, rotate_tls.to_pem([leaf]), key) as port:
        _handshake(port, rotate_tls.to_pem([ca]), S3)
        _handshake(port, unrelated + rotate_tls.to_pem([ca]), S3)
        with pytest.raises(ssl.SSLCertVerificationError):
            _handshake(port, rotate_tls.to_pem([ca]), POLARIS)
        with pytest.raises(ssl.SSLCertVerificationError):
            _handshake(port, unrelated, S3)


def test_leaf_never_outlives_its_ca_and_a_nearly_expired_ca_is_refused() -> None:
    now = datetime.now(timezone.utc)
    ca, ca_key = rotate_tls.create_ca("0123456789abcdef0123456789abcdef", now - timedelta(days=3652 - 100))
    leaf, _ = rotate_tls.issue_leaf(ca, ca_key, S3, now)
    assert leaf.not_valid_after_utc == ca.not_valid_after_utc
    with pytest.raises(ValueError, match="30 days"):
        rotate_tls.issue_leaf(ca, ca_key, S3, ca.not_valid_after_utc - timedelta(days=10))


def test_trusted_bundle_keeps_valid_cas_once_and_drops_expired_ones() -> None:
    now = datetime.now(timezone.utc)
    old = x509.load_pem_x509_certificate(tls_pair(S3)[2].encode())
    new, _ = rotate_tls.create_ca("0123456789abcdef0123456789abcdef", now)
    bundle, dropped = rotate_tls.trusted_bundle([old, old, new], new, now)
    assert [rotate_tls.fingerprint(item) for item in bundle] == [
        rotate_tls.fingerprint(old),
        rotate_tls.fingerprint(new),
    ]
    assert not dropped
    bundle, dropped = rotate_tls.trusted_bundle([old], new, now + timedelta(days=60))
    assert bundle == [new] and dropped == [old]
    leaf = x509.load_pem_x509_certificate(tls_pair(S3)[0].encode())
    with pytest.raises(ValueError, match="not a CA"):
        rotate_tls.trusted_bundle([leaf], new, now)


@pytest.mark.parametrize(
    ("action", "rotation", "flag", "error"),
    [
        ("swap", None, True, "Run trust"),
        ("retire", None, False, "Run trust"),
        ("swap", {"phase": "trusted", "ca_sha256": "other"}, True, "Run trust"),
        (
            "swap",
            {"phase": "trusted", "ca_sha256": "ca"},
            False,
            "Rebind both notebooks .inventory_nb_000_medallion and inventory_nb_000_medallion_polars.",
        ),
        ("retire", {"phase": "trusted", "ca_sha256": "ca"}, False, "Swap the server certificates"),
        ("retire", {"phase": "swapped", "ca_sha256": "ca", "swap_attempted": True}, False, "did not finish"),
        ("trust", {"phase": "swapped", "ca_sha256": "other"}, False, "Finish the current rollover"),
        ("trust", {"phase": "unknown"}, False, "invalid"),
    ],
)
def test_phases_run_in_order(action: str, rotation: Any, flag: bool, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        rotate_tls.check_phase(action, rotation, "ca", notebooks_trust_ca=flag)


@pytest.mark.parametrize(
    ("action", "rotation", "flag"),
    [
        ("trust", None, False),
        ("swap", {"phase": "trusted", "ca_sha256": "ca"}, True),
        ("swap", {"phase": "retired", "ca_sha256": "ca"}, False),
        ("retire", {"phase": "swapped", "ca_sha256": "ca"}, False),
    ],
)
def test_allowed_phase_transitions(action: str, rotation: Any, flag: bool) -> None:
    rotate_tls.check_phase(action, rotation, "ca", notebooks_trust_ca=flag)


@pytest.fixture(name="lab")
def _lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> deploy_lab.Lab:
    base, _ = isolated_lab(tmp_path, monkeypatch)
    lab = replace(base, polaris_fqdn=POLARIS)
    monkeypatch.setattr(rotate_tls, "_safe_output", lambda path: path)
    monkeypatch.setattr(rotate_tls, "load_lab", lambda _: lab)
    monkeypatch.setattr(rotate_tls, "_az", lambda *_: pytest.fail("unexpected Azure call"))
    monkeypatch.setattr(rotate_tls, "_vault_request", lambda *_, **_kw: pytest.fail("unexpected vault request"))
    monkeypatch.setattr(rotate_tls, "_run_vm", lambda *_, **_kw: pytest.fail("unexpected VM command"))
    outputs = {
        "minioVmName": {"value": "inventory-minio"},
        "gatewayVmName": {"value": "inventory-gw"},
        "minioPrivateIp": {"value": "10.76.1.5"},
    }
    write_lab_record(lab, phase="azure-ready", outputs=outputs)
    state = deploy_lab._read_state(lab)
    state.update(rustfs_setup_complete=True, polaris_setup_complete=True, fabric={"workspace_name": "Ops-Lab Dev"})
    deploy_lab._write_state(lab.state_path, state)
    return lab


def test_new_ca_protects_the_key_and_refuses_silent_replacement(lab: deploy_lab.Lab) -> None:
    cert_path, key_path = rotate_tls.ca_paths(lab)
    rotate_tls.new_ca(lab, replace=False, confirm=False)
    assert not cert_path.exists() and not key_path.exists()
    rotate_tls.new_ca(lab, replace=False, confirm=True)
    assert b"PRIVATE KEY" not in key_path.read_bytes()
    ca, _ = rotate_tls.load_ca(lab)
    with pytest.raises(ValueError, match="already exists"):
        rotate_tls.new_ca(lab, replace=False, confirm=True)
    state = deploy_lab._read_state(lab)
    state["tls_rotation"] = {"phase": "swapped", "ca_sha256": rotate_tls.fingerprint(ca)}
    deploy_lab._write_state(lab.state_path, state)
    with pytest.raises(ValueError, match="in progress"):
        rotate_tls.new_ca(lab, replace=True, confirm=True)
    state["tls_rotation"]["phase"] = "retired"
    deploy_lab._write_state(lab.state_path, state)
    rotate_tls.new_ca(lab, replace=True, confirm=True)
    assert rotate_tls.fingerprint(rotate_tls.load_ca(lab)[0]) != rotate_tls.fingerprint(ca)
    assert len(list(cert_path.parent.glob(f"{cert_path.name}.replaced-*"))) == 1


def test_plans_make_no_azure_calls(lab: deploy_lab.Lab, capsys: pytest.CaptureFixture[str]) -> None:
    rotate_tls.new_ca(lab, replace=False, confirm=True)
    assert rotate_tls.main(["trust", "--config", "x"]) == 0
    assert "Plan only" in capsys.readouterr().out
    assert rotate_tls.main(["trust", "--config", "x", "--confirm", "--vault-tunnel-port", "18443"]) == 1
    assert "--exclusive-lab" in capsys.readouterr().err


class _FakeLab:
    """Key Vault secrets plus a record of every VM command, standing in for Azure."""

    def __init__(self, lab: deploy_lab.Lab) -> None:
        s3_cert, s3_key, s3_ca = tls_pair(S3)
        polaris_cert, polaris_key, polaris_ca = tls_pair(POLARIS)
        self.old_cas = [x509.load_pem_x509_certificate(pem.encode()) for pem in (s3_ca, polaris_ca)]
        self.secrets = {
            "polaris-ca-bundle": s3_ca + polaris_ca,
            "minio-tls-cert": s3_cert,
            "minio-tls-key": s3_key,
            "polaris-tls-cert": polaris_cert,
            "polaris-tls-key": polaris_key,
        }
        self.commands: list[tuple[str, str, bool]] = []
        self.fail_storage = False
        self.fail_script = ""
        self.fail_puts: set[str] = set()
        self.lab = lab

    def expire(self) -> None:
        """Replace the current chain with lab-named certificates whose CA expired two days ago."""
        past = datetime.now(timezone.utc) - timedelta(days=rotate_tls.CA_DAYS + 2)
        ca, ca_key = rotate_tls.create_ca(self.lab.lab_id, past)
        self.old_cas = [ca]
        self.secrets["polaris-ca-bundle"] = rotate_tls.to_pem([ca])
        for host, secret in ((S3, "minio-tls"), (POLARIS, "polaris-tls")):
            leaf, key = rotate_tls.issue_leaf(ca, ca_key, host, past + timedelta(days=1))
            self.secrets[f"{secret}-cert"], self.secrets[f"{secret}-key"] = rotate_tls.to_pem([leaf]), key

    def az(self, _lab: deploy_lab.Lab, *arguments: str) -> Any:
        if arguments[:2] == ("account", "get-access-token"):
            return {"accessToken": "token"}
        name = arguments[arguments.index("--name") + 1]
        return {
            "id": f"/subscriptions/{self.lab.subscription_id}/resourceGroups/{self.lab.resource_group}"
            f"/providers/Microsoft.Compute/virtualMachines/{name}",
            "tags": {"managedBy": deploy_lab.OWNER, "labId": self.lab.lab_id},
            "powerState": "VM running",
        }

    def vault(self, _vault: str, _token: str, method: str, path: str, value: str | None = None, **_: Any) -> Any:
        name = path.removeprefix("secrets/")
        if method == "GET":
            return {"value": self.secrets[name]}
        if name in self.fail_puts or "*" in self.fail_puts:
            self.fail_puts.discard(name)  # one-shot, unless "+" makes every later PUT fail
            if "+" in self.fail_puts:
                self.fail_puts.add("*")
            raise setup_rustfs.SafeOperationError("Key Vault PUT operation failed; inspect before retrying.")
        self.secrets[name] = value
        return None

    def run(self, _lab: deploy_lab.Lab, name: str, script: str, *, windows: bool = False, **_: Any) -> None:
        self.commands.append((name, script, windows))
        if (name == "inventory-minio" and self.fail_storage) or (self.fail_script and self.fail_script in script):
            raise RuntimeError("The VM command reported diagnostics; inspect the VM before retrying.")

    def storage_payload(self) -> dict[str, Any]:
        script = [script for name, script, _ in self.commands if name == "inventory-minio"][-1]
        return json.loads(base64.b64decode(re.search(r'b64decode\("([^"]+)"\)', script).group(1)))


@pytest.fixture(name="fake")
def _fake(lab: deploy_lab.Lab, monkeypatch: pytest.MonkeyPatch) -> _FakeLab:
    fake = _FakeLab(lab)
    monkeypatch.setattr(rotate_tls, "_lab_vault", lambda *_: "kv-abcdefghijklm")
    monkeypatch.setattr(rotate_tls, "_az", fake.az)
    monkeypatch.setattr(rotate_tls, "_vault_request", fake.vault)
    monkeypatch.setattr(rotate_tls, "_run_vm", fake.run)
    rotate_tls.new_ca(lab, replace=False, confirm=True)
    return fake


def _confirmed(action: str, *extra: str) -> list[str]:
    return [action, "--config", "x", "--confirm", "--exclusive-lab", "--vault-tunnel-port", "18443", *extra]


def test_rollover_never_leaves_a_client_without_trust(
    lab: deploy_lab.Lab, fake: _FakeLab, capsys: pytest.CaptureFixture[str]
) -> None:
    ca, _ = rotate_tls.load_ca(lab)
    old = [rotate_tls.fingerprint(item) for item in fake.old_cas]
    old_leaves = {key: fake.secrets[key] for key in ("minio-tls-cert", "polaris-tls-cert")}

    assert rotate_tls.main(_confirmed("trust")) == 0
    bundle = [rotate_tls.fingerprint(item) for item in rotate_tls.parse_bundle(fake.secrets["polaris-ca-bundle"])]
    assert bundle == [*old, rotate_tls.fingerprint(ca)]
    assert {key: fake.secrets[key] for key in old_leaves} == old_leaves
    gateway = [script for name, script, windows in fake.commands if name == "inventory-gw" and windows]
    assert rotate_tls.thumbprint(ca) in gateway[0] and "Remove-Item" not in "".join(gateway)
    assert "Invoke-WebRequest" in gateway[-1]
    payload = fake.storage_payload()
    assert payload["ca"] == fake.secrets["polaris-ca-bundle"]
    assert [target["sha256"] for target in payload["targets"]] == [
        rotate_tls.fingerprint(rotate_tls._served_leaf(old_leaves[key])) for key in old_leaves
    ]
    assert rotate_tls.bundle_path(lab).read_text(encoding="ascii") == fake.secrets["polaris-ca-bundle"]
    capsys.readouterr()
    rotate_tls.status(lab)
    assert (
        f"Earliest CA expiry in the trusted bundle: {min(c.not_valid_after_utc for c in fake.old_cas).isoformat()}."
        in capsys.readouterr().out
    )

    assert rotate_tls.main(_confirmed("swap")) == 1
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 0
    for host, secret in ((S3, "minio-tls"), (POLARIS, "polaris-tls")):
        leaf = rotate_tls._served_leaf(fake.secrets[f"{secret}-cert"])
        rotate_tls.verify_leaf(leaf, [ca], host)
        key = serialization.load_pem_private_key(fake.secrets[f"{secret}-key"].encode(), password=None)
        assert key.public_key().public_numbers() == leaf.public_key().public_numbers()
    payload = fake.storage_payload()
    assert payload["ca"] == rotate_tls.to_pem([ca])
    assert {target["host"]: target["sha256"] for target in payload["targets"]} == {
        S3: rotate_tls.fingerprint(rotate_tls._served_leaf(fake.secrets["minio-tls-cert"])),
        POLARIS: rotate_tls.fingerprint(rotate_tls._served_leaf(fake.secrets["polaris-tls-cert"])),
    }
    assert any("Invoke-WebRequest" in script for name, script, _ in fake.commands if name == "inventory-gw")
    assert len(rotate_tls.parse_bundle(fake.secrets["polaris-ca-bundle"])) == 3

    fake.commands.clear()
    assert rotate_tls.main(_confirmed("retire")) == 0
    assert fake.storage_payload()["ca"] == rotate_tls.to_pem([ca])
    assert fake.secrets["polaris-ca-bundle"] == rotate_tls.to_pem([ca])
    removal = next(script for _, script, _ in fake.commands if "Remove-Item" in script)
    removed = set(re.search(r"@\(([^)]*)\)", removal).group(1).replace("'", "").split(", "))
    assert removed == {rotate_tls.thumbprint(item) for item in fake.old_cas}
    assert deploy_lab._read_state(lab)["tls_rotation"]["phase"] == "retired"
    assert rotate_tls.bundle_path(lab).read_text(encoding="ascii") == rotate_tls.to_pem([ca])


def test_failed_swap_is_recorded_and_blocks_retire(lab: deploy_lab.Lab, fake: _FakeLab) -> None:
    assert rotate_tls.main(_confirmed("trust")) == 0
    fake.fail_storage = True
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 1
    rotation = deploy_lab._read_state(lab)["tls_rotation"]
    assert rotation["swap_attempted"] is True and rotation["phase"] == "trusted"
    assert rotate_tls.main(_confirmed("retire")) == 1
    fake.fail_storage = False
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 0
    assert "swap_attempted" not in deploy_lab._read_state(lab)["tls_rotation"]


def test_renewal_under_an_unchanged_ca_is_swap_only(lab: deploy_lab.Lab, fake: _FakeLab) -> None:
    for action in ("trust", "swap", "retire"):
        extra = ("--notebooks-trust-ca",) if action == "swap" else ()
        assert rotate_tls.main(_confirmed(action, *extra)) == 0
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("swap")) == 0
    assert all("Remove-Item" not in script and "X509Store" not in script for _, script, _ in fake.commands)
    assert deploy_lab._read_state(lab)["tls_rotation"]["phase"] == "retired"
    assert rotate_tls.main(_confirmed("trust")) == 0
    assert deploy_lab._read_state(lab)["tls_rotation"]["phase"] == "retired"


def _run_check(check: str, ca: x509.Certificate, port: int, expected: str) -> bool:
    data = {
        "ca": rotate_tls.to_pem([ca]),
        "ip": "127.0.0.1",
        "targets": [{"host": S3, "port": port, "sha256": expected}],
    }
    encoded = base64.b64encode(json.dumps(data).encode()).decode()
    source = re.sub(r'b64decode\("[^"]+"\)', f'b64decode("{encoded}")', check)
    result = subprocess.run([sys.executable, "-c", source], capture_output=True, text=True, check=False)
    return result.returncode == 0 and result.stdout.strip() == rotate_tls.MARKER


def test_vm_verification_rejects_an_unexpected_certificate(lab: deploy_lab.Lab, tmp_path: Path) -> None:
    now = datetime.now(timezone.utc)
    ca, ca_key = rotate_tls.create_ca(lab.lab_id, now)
    leaf, key = rotate_tls.issue_leaf(ca, ca_key, S3, now)
    script = rotate_tls.storage_script(lab, "10.76.1.5", rotate_tls.to_pem([ca]), {S3: "0" * 64, POLARIS: "0" * 64})
    check = script.split("<<'PY'\n", 1)[1].rsplit("PY\n", 1)[0]
    with _tls_server(tmp_path, rotate_tls.to_pem([leaf]), key) as port:
        assert _run_check(check, ca, port, rotate_tls.fingerprint(leaf))
        assert not _run_check(check, ca, port, "0" * 64)


def test_retire_never_removes_the_current_ca() -> None:
    ca, _ = rotate_tls.create_ca("0123456789abcdef0123456789abcdef", datetime.now(timezone.utc))
    with pytest.raises(ValueError, match="current CA"):
        rotate_tls.gateway_retire_script(ca, [rotate_tls.thumbprint(ca)])
    with pytest.raises(ValueError, match="invalid thumbprint"):
        rotate_tls.gateway_retire_script(ca, ["'; Remove-Item Cert:\\ -Recurse; '"])


def test_an_expired_chain_needs_explicit_recovery_and_the_key_is_needed_only_to_swap(
    lab: deploy_lab.Lab, fake: _FakeLab, capsys: pytest.CaptureFixture[str]
) -> None:
    fake.expire()
    before = dict(fake.secrets)
    assert rotate_tls.main(_confirmed("trust")) == 1
    assert "--current-expired" in capsys.readouterr().err
    assert fake.secrets == before and not fake.commands
    assert rotate_tls.main(_confirmed("trust", "--current-expired")) == 0
    assert "clients are already broken" in capsys.readouterr().out
    assert not [name for name, _, _ in fake.commands if name == "inventory-minio"]
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 0
    rotate_tls.ca_paths(lab)[1].unlink()
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("retire")) == 0
    removal = next(script for _, script, _ in fake.commands if "Remove-Item" in script)
    assert rotate_tls.thumbprint(fake.old_cas[0]) in removal
    assert rotate_tls.main(_confirmed("swap")) == 1
    assert "trust and retire still run" in capsys.readouterr().err


def test_a_broken_but_unexpired_chain_refuses_recovery(lab: deploy_lab.Lab, fake: _FakeLab) -> None:
    stranger, key = rotate_tls.create_ca(lab.lab_id, datetime.now(timezone.utc))
    leaf, _ = rotate_tls.issue_leaf(stranger, key, lab.s3_fqdn, datetime.now(timezone.utc))
    fake.secrets["minio-tls-cert"] = rotate_tls.to_pem([leaf])
    assert rotate_tls.main(_confirmed("trust", "--current-expired")) == 1
    assert not fake.commands


def test_valid_certificates_refuse_the_recovery_flag(fake: _FakeLab) -> None:
    assert rotate_tls.main(_confirmed("trust", "--current-expired")) == 1
    assert "polaris-ca-bundle" in fake.secrets and not fake.commands


@pytest.mark.parametrize(
    ("fail_puts", "message"),
    [({"polaris-tls-cert"}, "again holds the previous certificates"), ({"polaris-tls-cert", "+"}, "also failed")],
)
def test_a_failed_swap_restores_every_touched_secret(
    fake: _FakeLab, capsys: pytest.CaptureFixture[str], fail_puts: set[str], message: str
) -> None:
    assert rotate_tls.main(_confirmed("trust")) == 0
    before = dict(fake.secrets)
    fake.fail_puts = set(fail_puts)
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 1
    assert message in capsys.readouterr().err
    if "+" not in fail_puts:
        assert fake.secrets == before


@pytest.mark.parametrize(
    ("action", "breakage"),
    [
        ("swap", "does not trust the lab CA"),
        ("swap", "Invoke-WebRequest"),
        ("swap", "bundle"),
        ("retire", "Invoke-WebRequest"),
        ("retire", "Remove-Item"),
        ("retire", "leaf"),
    ],
)
def test_swap_and_retire_stop_on_a_failed_check(
    lab: deploy_lab.Lab, fake: _FakeLab, action: str, breakage: str
) -> None:
    old_leaf = fake.secrets["minio-tls-cert"]
    assert rotate_tls.main(_confirmed("trust")) == 0
    if action == "retire":
        assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 0
    if breakage == "bundle":
        fake.secrets["polaris-ca-bundle"] = rotate_tls.to_pem(fake.old_cas)
    elif breakage == "leaf":
        fake.secrets["minio-tls-cert"] = old_leaf
    else:
        fake.fail_script = breakage
    before = dict(fake.secrets)
    phase = deploy_lab._read_state(lab)["tls_rotation"]["phase"]
    assert rotate_tls.main(_confirmed(action, "--notebooks-trust-ca") if action == "swap" else _confirmed(action)) == 1
    assert deploy_lab._read_state(lab)["tls_rotation"]["phase"] == phase
    if action == "swap":
        assert fake.secrets == before


def test_trust_needs_only_the_ca_certificate(lab: deploy_lab.Lab, fake: _FakeLab) -> None:
    rotate_tls.ca_paths(lab)[1].unlink()
    assert rotate_tls.main(_confirmed("trust")) == 0
    assert deploy_lab._read_state(lab)["tls_rotation"]["phase"] == "trusted"
    assert len(rotate_tls.parse_bundle(fake.secrets["polaris-ca-bundle"])) == 3


def test_a_trust_rerun_after_swap_keeps_the_previous_cas_for_retire(fake: _FakeLab) -> None:
    for action in ("trust", "swap", "trust"):
        assert rotate_tls.main(_confirmed(action, *(["--notebooks-trust-ca"] if action == "swap" else []))) == 0
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("retire")) == 0
    removal = next(script for _, script, _ in fake.commands if "Remove-Item" in script)
    assert all(rotate_tls.thumbprint(item) in removal for item in fake.old_cas)


def test_retire_removes_only_lab_cas_from_the_gateway(lab: deploy_lab.Lab, fake: _FakeLab) -> None:
    assert rotate_tls.main(_confirmed("trust")) == 0
    assert rotate_tls.main(_confirmed("swap", "--notebooks-trust-ca")) == 0
    lab_ca, _ = rotate_tls.create_ca(lab.lab_id, datetime.now(timezone.utc))
    other = x509.load_pem_x509_certificate(public_certificate().encode())
    fake.secrets["polaris-ca-bundle"] += rotate_tls.to_pem([lab_ca, other])
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("retire")) == 0
    removal = next(script for _, script, _ in fake.commands if "Remove-Item" in script)
    assert rotate_tls.thumbprint(lab_ca) in removal and rotate_tls.thumbprint(other) not in removal


def test_an_expired_local_ca_is_refused(lab: deploy_lab.Lab) -> None:
    ca, key = rotate_tls.create_ca(lab.lab_id, datetime.now(timezone.utc) - timedelta(days=rotate_tls.CA_DAYS + 1))
    cert_path, key_path = rotate_tls.ca_paths(lab)
    cert_path.write_text(rotate_tls.to_pem([ca]), encoding="ascii")
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    rotate_tls.local_secrets.write_secret(key_path, pem.decode("ascii"))
    with pytest.raises(ValueError, match="not a currently valid CA"):
        rotate_tls.load_ca(lab)


_SH = shutil.which("sh")
_STUBS = {
    "systemctl": 'echo "systemctl $*" >> "$LOG"\n'
    'case "$*" in "is-active inventory-minio.service") echo "$MINIO"; [ "$MINIO" = active ];;\n'
    # RustFS is enabled but restart-looping, so it is never active.
    "*is-active*inventory-rustfs*) exit 3;; esac\n",
    "docker": 'echo docker >> "$LOG"\nn=$(cat "$LOG.n"); echo $((n - 1)) > "$LOG.n"; [ "$n" -gt 0 ]\n',
    "sleep": "exit 0\n",
    "python3": 'cat > "$LOG.py"\n',
}


def _run_storage(tmp_path: Path, lab: deploy_lab.Lab, minio: str, present: int) -> tuple[int, list[str]]:
    for name, body in _STUBS.items():
        stub = tmp_path / name
        stub.write_text("#!/bin/sh\n" + body, encoding="ascii", newline="\n")
        # Linux PATH lookup skips files without the execute bit and would run the real tools instead.
        stub.chmod(0o755)
    log = tmp_path / "log"
    log.write_text("", encoding="ascii")
    (tmp_path / "log.n").write_text(str(present), encoding="ascii")
    script = tmp_path / "storage.sh"
    script.write_text(
        rotate_tls.storage_script(lab, "10.76.1.5", "ca", {S3: "a", POLARIS: "b"}).replace("seq 60", "seq 3"),
        newline="\n",
    )
    env = {**os.environ, "PATH": f"{tmp_path}{os.pathsep}{os.environ['PATH']}", "LOG": str(log), "MINIO": minio}
    result = subprocess.run([_SH, str(script)], env=env, capture_output=True, check=False)
    return result.returncode, log.read_text(encoding="ascii").splitlines()


@pytest.mark.skipif(_SH is None, reason="needs a POSIX sh (for example Git's) to run the generated VM script")
def test_storage_script_restarts_rustfs_safely(tmp_path: Path, lab: deploy_lab.Lab) -> None:
    code, log = _run_storage(tmp_path, lab, "inactive", 2)
    stop, start = (
        log.index("systemctl stop inventory-rustfs.service"),
        log.index("systemctl start inventory-rustfs.service"),
    )
    assert code == 0 and stop < start and log[stop + 1 : start] == ["docker"] * 4
    assert log[-1] == "systemctl restart inventory-polaris.service" and (tmp_path / "log.py").exists()
    code, log = _run_storage(tmp_path, lab, "active", 0)
    assert code != 0 and "systemctl stop inventory-rustfs.service" not in log
    code, log = _run_storage(tmp_path, lab, "inactive", 100)
    assert code == 1 and log[-1] == "systemctl start --no-block inventory-rustfs.service"


def test_trust_hint_and_swap_attestation_cover_both_notebooks(
    lab: deploy_lab.Lab, fake: _FakeLab, capsys: pytest.CaptureFixture[str]
) -> None:
    capsys.readouterr()
    assert rotate_tls.main(_confirmed("trust")) == 0
    hint = next(line for line in capsys.readouterr().out.splitlines() if line.startswith("Rebind"))
    assert "both notebooks (inventory_nb_000_medallion and inventory_nb_000_medallion_polars)" in hint
    assert "scripts.deploy_fabric deploy" in hint
    fake.commands.clear()
    assert rotate_tls.main(_confirmed("swap", "--notebook-trusts-ca")) == 1
    assert "replaced by --notebooks-trust-ca" in capsys.readouterr().err
    assert not fake.commands
    assert "swap_attempted" not in deploy_lab._read_state(lab)["tls_rotation"]

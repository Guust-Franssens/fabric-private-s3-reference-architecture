"""Offline tests of RustFS setup, cutover, and the Run Command boundary."""

# pylint: disable=protected-access,missing-function-docstring

from dataclasses import replace
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from infra.rustfs import lab_admin
from scripts import deploy_lab, provision_rustfs, setup_run_evidence, setup_rustfs as setup
from scripts.build_inventory_raw_dumps import build
from tests.support import isolated_lab, public_certificate, write_lab_record

PORT = 18443
HOST = "kv-abcdefghijklm"


@pytest.fixture(name="lab")
def _lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> deploy_lab.Lab:
    base, _ = isolated_lab(tmp_path, monkeypatch)
    lab = replace(base, polaris_fqdn="polaris.example.com")
    monkeypatch.setattr(setup, "_safe_output", lambda path: path)
    monkeypatch.setattr(setup, "load_lab", lambda _: lab)
    monkeypatch.setattr(setup, "_lab_vault", lambda *_: HOST)
    monkeypatch.setattr(setup, "_raw_az", lambda *_: pytest.fail("unexpected Azure call"))
    monkeypatch.setattr(setup, "_raw_vault_request", lambda *_, **_kw: pytest.fail("unexpected secret request"))
    monkeypatch.setattr(provision_rustfs, "_vault_request", lambda *_, **_kw: pytest.fail("unexpected vault inventory"))
    write_lab_record(lab, phase="azure-ready", outputs={"minioVmName": {"value": "inventory-minio"}})
    state = deploy_lab._read_state(lab)
    state.update(
        rustfs_cutover=False,
        rustfs_secrets_provisioned=True,
        polaris_secrets_attempted=True,
        polaris_secrets_provisioned=True,
    )
    deploy_lab._write_state(lab.state_path, state)
    return lab


@pytest.fixture(name="inputs")
def _inputs(tmp_path: Path, lab: deploy_lab.Lab) -> tuple[list[str], dict]:
    ca = tmp_path / "ca.pem"
    ca.write_text(public_certificate(), encoding="ascii")
    seeds = tmp_path / "seeds"
    build(setup.ROOT / "data" / "inventory" / "source_snapshot.json", seeds)
    args = ["--config", "config", "--ca-bundle", str(ca), "--seeds", str(seeds)]
    return args, setup._public_inputs(lab, ca, seeds)


def test_exact_confirmation_and_synthetic_seeds(inputs: tuple, monkeypatch: pytest.MonkeyPatch) -> None:
    args, _ = inputs
    worker = Mock(return_value=True)
    monkeypatch.setattr(setup, "_run_worker", worker)
    confirmed = [*args, "--cutover", "--confirm", "--exclusive-lab", "--vault-tunnel-port", str(PORT)]
    assert setup.main([*args, "--cutover"]) == 0
    for bad in (
        confirmed[:-2],
        confirmed[:-1] + ["0"],
        [*args, "--confir"],
        [*args, "--upgrade-reader"],
        [*confirmed, "--polaris"],
        [*args, "--confirm", "--vault-tunnel-port", str(PORT)],
    ):
        assert setup.main(bad) == 1
    worker.assert_not_called()
    assert setup.main(confirmed) == 0
    assert worker.call_args.args[0]["cutover"] is True
    next(Path(args[-1]).glob("*.csv")).write_text("not synthetic", encoding="ascii")
    assert setup.main(confirmed) == 1
    worker.assert_called_once()


@pytest.mark.parametrize("cutover", [False, True])
def test_setup_provisions_only_missing_identities(
    lab: deploy_lab.Lab, inputs: tuple, monkeypatch: pytest.MonkeyPatch, cutover: bool
) -> None:
    args, public = inputs
    original = deploy_lab._read_state(lab)
    names = set(setup.BOOTSTRAP_NAMES)
    if cutover:
        original.update(
            rustfs_cutover=True,
            minio_secrets_provisioned=True,
            minio_setup_complete=True,
            polaris_setup_complete=True,
            reader_upgrade_complete=True,
        )
        deploy_lab._write_state(lab.state_path, original)
        names = {*setup.V21_NAMES, *setup.ADMIN_NAMES}
    commands, writes = [], {}

    def azure(_lab: deploy_lab.Lab, *command: str) -> dict:
        if command[:2] == ("account", "get-access-token"):
            return {"accessToken": "synthetic-token"}
        if command[:2] == ("vm", "show"):
            return {
                "id": f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
                "/providers/Microsoft.Compute/virtualMachines/inventory-minio",
                "tags": {"managedBy": deploy_lab.OWNER, "labId": lab.lab_id},
            }
        assert command[:3] == ("vm", "run-command", "invoke")
        commands.append(Path(command[-1][1:]).read_text(encoding="utf-8"))
        message = f"Enable succeeded:\n[stdout]\n{setup.MARKER}\n[stderr]\n"
        return {"value": [{"code": "ProvisioningState/succeeded", "message": message}]}

    def vault(host: str, token: str, method: str, path: str, *values: str, tunnel_port: int) -> dict:
        assert (host, token, tunnel_port) == (HOST, "synthetic-token", PORT)
        if method == "GET":
            assert path in ("secrets", "deletedsecrets")
            rows = [{"id": f"https://{host}.vault.azure.net/secrets/{name}"} for name in names]
            return {"value": rows if path == "secrets" else []}
        assert not cutover and method == "PUT" and deploy_lab._read_state(lab)["rustfs_identity_attempted"]
        writes[path] = values[0]
        return {}

    monkeypatch.setattr(setup, "_raw_az", azure)
    monkeypatch.setattr(provision_rustfs, "_vault_request", vault)
    monkeypatch.setattr(setup, "_raw_vault_request", vault)
    setup._worker_entry(
        {"config": args[1], "ca": args[3], "seeds": args[5], "cutover": cutover, "vault_tunnel_port": PORT}
    )
    assert len(commands) == 2
    assert ("systemctl start" in commands[0]) is not cutover
    assert ("inventory-minio.service" in commands[0]) is cutover
    assert commands[1] == setup._setup_script(HOST, public)
    compile(commands[1].split("\n", 4)[4].split("\nPY\n")[0], "<vm>", "exec")
    state = deploy_lab._read_state(lab)
    assert state["rustfs_setup_complete"] and all(state[k] == v for k, v in original.items())
    if not cutover:
        assert set(writes) == {"secrets/inventory-s3-reader-secret-key", "secrets/inventory-s3-reset"}
        assert len(writes["secrets/inventory-s3-reader-secret-key"]) == 40
        assert set(json.loads(writes["secrets/inventory-s3-reset"])) == {"access_key", "secret_key"}
    assert all(value not in str(commands) + str(state) for value in ["synthetic-token", *writes.values()])
    assert not list(lab.state_path.parent.glob("inventory-run-*.sh"))
    with pytest.raises(ValueError):
        setup.apply(lab, public, PORT, cutover=cutover)
    assert len(commands) == 2


def test_missing_polaris_or_mismatched_mode_stops_before_azure(lab: deploy_lab.Lab) -> None:
    with pytest.raises(ValueError, match="mode"):
        setup.apply(lab, {}, PORT, cutover=True)
    state = deploy_lab._read_state(lab)
    del state["polaris_secrets_provisioned"]
    deploy_lab._write_state(lab.state_path, state)
    with pytest.raises(ValueError, match="Polaris"):
        setup.apply(lab, {}, PORT)


def test_inspected_retry_never_rotates_credentials(
    lab: deploy_lab.Lab, inputs: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, public = inputs
    state = deploy_lab._read_state(lab)
    state.update(
        rustfs_service_ready=True,
        rustfs_identity_attempted=True,
        rustfs_identities_provisioned=True,
        rustfs_setup_attempted=True,
    )
    deploy_lab._write_state(lab.state_path, state)
    targets = Mock(return_value=(HOST, "inventory-minio", "token"))
    monkeypatch.setattr(setup, "_targets", targets)
    monkeypatch.setattr(setup, "_run_vm", Mock(side_effect=[None, RuntimeError("ambiguous")]))
    with pytest.raises(RuntimeError, match="ambiguous"):
        setup.apply(lab, public, PORT, retry_inspected_setup=True)
    targets.assert_called_once()
    assert targets.call_args.args[-1] == setup.SETUP_NAMES
    assert "rustfs_setup_complete" not in deploy_lab._read_state(lab)
    with pytest.raises(ValueError, match="retry"):
        setup.apply(lab, public, PORT, retry_inspected_setup=True)


def test_vm_resolves_three_distinct_roles(inputs: tuple, monkeypatch: pytest.MonkeyPatch) -> None:
    _, public = inputs
    values = {
        "rustfs-root-user": "admin",
        "rustfs-root-password": "admin-password",
        "inventory-s3-reader-secret-key": "reader-password",
        "inventory-s3-reset": json.dumps({"access_key": "reset", "secret_key": "reset-password"}),
        "polaris-storage-identity": json.dumps({"access_key": "polaris", "secret_key": "polaris-password"}),
    }

    def read(url: str, headers: dict) -> dict:
        assert headers == {"Authorization": "Bearer token"}
        return {"value": values[url.split("/")[-1].split("?")[0]]}

    startup = {"_token": lambda: "token", "_read_json": read}
    monkeypatch.setattr(lab_admin.runpy, "run_path", lambda _: startup)
    bootstrap = Mock()
    monkeypatch.setattr(lab_admin, "provision", bootstrap)
    lab_admin.from_vault(HOST, public)
    container, _, root, users = bootstrap.call_args.args
    assert container == "inventory-rustfs"
    assert users["reader"] == {"access_key": "inventory-reader", "secret_key": "reader-password"}
    lab_admin._validate(public, root, users)
    public["policies"]["reset"]["Statement"][0]["Action"].append("s3:DeleteObject")
    with pytest.raises(ValueError, match="policy"):
        lab_admin._validate(public, root, users)


class _Bootstrap:
    """A fake rc client that records the bootstrap order and stores (optionally altered) policies."""

    alter = False
    last: "_Bootstrap"

    def __init__(self, container: str) -> None:
        assert container == "inventory-rustfs"
        self.home = "/dev/shm/inventory-test"
        self.calls: list[tuple] = []
        self.stored: dict[str, dict] = {}
        _Bootstrap.last = self

    def run(self, *args: str, data: str = "") -> str:
        del data
        self.calls.append(args[:3])
        return ""

    def alias(self, role: str, *_: object) -> None:
        self.calls.append(("alias", role))

    def require_empty(self) -> None:
        self.calls.append(("require_empty",))

    def policy(self, role: str, document: dict) -> None:
        self.calls.append(("policy", role))
        stored = json.loads(json.dumps(document))
        if self.alter:
            stored["Statement"][0]["Action"].append("s3:GetObject")
        self.stored[f"inventory-lab-{role}"] = stored

    def query(self, *args: str) -> dict:
        assert args[:4] == ("admin", "policy", "info", "admin")
        return {"policy": {"name": args[4], "policy": self.stored[args[4]]}}

    def check_access(self, _: dict) -> None:
        self.calls.append(("check_access",))


@pytest.mark.parametrize("alter", [False, True])
def test_bootstrap_creates_and_verifies_the_userless_policy(
    inputs: tuple, monkeypatch: pytest.MonkeyPatch, alter: bool
) -> None:
    _, public = inputs
    root = {"access_key": "admin", "secret_key": "admin-password"}
    users = {
        "reader": {"access_key": "inventory-reader", "secret_key": "reader-password"},
        "reset": {"access_key": "reset", "secret_key": "reset-password"},
        "polaris": {"access_key": "polaris", "secret_key": "polaris-password"},
    }
    monkeypatch.setattr(lab_admin, "_Client", _Bootstrap)
    monkeypatch.setattr(_Bootstrap, "alter", alter)
    if alter:
        with pytest.raises(ValueError, match="user-less policy"):
            lab_admin.provision("inventory-rustfs", public, root, users)
    else:
        lab_admin.provision("inventory-rustfs", public, root, users)
    client = _Bootstrap.last
    if not alter:
        assert client.stored["inventory-lab-run-evidence"] == public["policies"]["run-evidence"]
    policies = [call[1] for call in client.calls if call[0] == "policy"]
    assert policies == (["run-evidence"] if alter else ["run-evidence", "reader", "reset", "polaris"])
    assert client.calls.index(("require_empty",)) < client.calls.index(("policy", "run-evidence"))
    assert client.calls[-1] == ("rm", "-rf", "--")


@pytest.mark.parametrize("fault", ["missing", "altered", "v24-reader"])
def test_bootstrap_rejects_unreviewed_run_evidence_policies(inputs: tuple, fault: str) -> None:
    _, public = inputs
    root = {"access_key": "admin", "secret_key": "admin-password"}
    users = {
        "reader": {"access_key": "inventory-reader", "secret_key": "reader-password"},
        "reset": {"access_key": "reset", "secret_key": "reset-password"},
        "polaris": {"access_key": "polaris", "secret_key": "polaris-password"},
    }
    lab_admin._validate(public, root, users)
    if fault == "missing":
        del public["policies"]["run-evidence"]
    elif fault == "altered":
        public["policies"]["run-evidence"]["Statement"][0]["Action"].append("s3:GetObject")
    else:
        public["policies"]["reader"] = setup_run_evidence.reader_v24()
    with pytest.raises(ValueError, match="policy"):
        lab_admin._validate(public, root, users)


@pytest.mark.parametrize("fault", ["stderr", "extra", "failed", "level"])
def test_ambiguous_vm_results_fail_closed(lab: deploy_lab.Lab, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    stdout = {"code": "ComponentStatus/StdOut/succeeded", "message": setup.MARKER}
    stderr = {"code": "ComponentStatus/StdErr/succeeded", "message": ""}
    if fault == "stderr":
        stderr["message"] = "unexpected"
    elif fault == "extra":
        stdout["message"] += "\nextra"
    elif fault == "failed":
        stdout["code"] = "ComponentStatus/StdOut/failed"
    else:
        stdout["level"] = "Error"
    monkeypatch.setattr(setup, "_raw_az", lambda *_: {"value": [stdout, stderr]})
    with pytest.raises(RuntimeError):
        setup._run_vm(lab, "inventory-minio", "synthetic")
    assert not list(lab.state_path.parent.glob("inventory-run-*.sh"))


def test_windows_vm_commands_run_as_powershell(lab: deploy_lab.Lab, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def azure(_lab: deploy_lab.Lab, *arguments: str) -> dict:
        script = Path(arguments[arguments.index("--scripts") + 1].removeprefix("@"))
        calls.append((arguments[arguments.index("--command-id") + 1], script.suffix))
        stdout = {"code": "ComponentStatus/StdOut/succeeded", "message": setup.MARKER}
        return {"value": [stdout, {"code": "ComponentStatus/StdErr/succeeded", "message": ""}]}

    monkeypatch.setattr(setup, "_raw_az", azure)
    setup._run_vm(lab, "inventory-gw", "Write-Output marker", windows=True)
    setup._run_vm(lab, "inventory-minio", "echo marker")
    assert calls == [("RunPowerShellScript", ".ps1"), ("RunShellScript", ".sh")]

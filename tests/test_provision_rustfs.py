"""Verify RustFS secret provisioning gates and TLS identity checks."""

import json
from pathlib import Path
from typing import Any
from urllib.error import HTTPError

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
import pytest

from scripts import deploy_lab, provision_rustfs
from tests.support import isolated_lab, tls_pair, write_lab_record


def _ready_lab(lab: deploy_lab.Lab) -> None:
    write_lab_record(lab, phase="azure-ready", outputs={"keyVaultName": {"value": "kv-abcdefghijklm"}})
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["exclusive_deployment"] = True
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")


@pytest.fixture(name="rustfs_inputs")
def _rustfs_inputs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[deploy_lab.Lab, list[str]]:
    lab, config_path = isolated_lab(tmp_path, monkeypatch)
    cache = config_path.parent
    monkeypatch.setattr(provision_rustfs, "_safe_output", lambda path: path)
    certificate, key, ca = tls_pair(lab.s3_fqdn)
    (cache / "server.crt").write_text(certificate, encoding="ascii")
    (cache / "ca.crt").write_text(ca, encoding="ascii")
    (cache / "server.key").write_text(key, encoding="ascii")
    return lab, [
        "--config",
        str(config_path),
        "--certificate",
        str(cache / "server.crt"),
        "--private-key",
        str(cache / "server.key"),
        "--ca-bundle",
        str(cache / "ca.crt"),
        "--vault-tunnel-port",
        "18443",
    ]


def _azure(lab: deploy_lab.Lab, *args: str) -> dict[str, Any]:
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    tags = {"managedBy": deploy_lab.OWNER, "labId": lab.lab_id}
    if args[:2] == ("group", "show"):
        return {"id": group_id, "tags": tags}
    if args[:2] == ("keyvault", "show"):
        return {
            "id": f"{group_id}/providers/Microsoft.KeyVault/vaults/kv-abcdefghijklm",
            "tags": tags,
            "properties": {
                "publicNetworkAccess": "Disabled",
                "networkAcls": {"bypass": "None", "defaultAction": "Deny"},
            },
        }
    if args[:2] == ("account", "get-access-token"):
        return {"accessToken": "test-token"}
    raise AssertionError(f"Unexpected Azure call: {args[:2]}")


def test_lab_vault_rejects_foreign_resource_group(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A correctly tagged vault cannot authorize provisioning in another lab's group."""
    lab, _ = isolated_lab(tmp_path, monkeypatch)
    state = {
        "phase": "azure-ready",
        "exclusive_deployment": True,
        "outputs": {"keyVaultName": {"value": "kv-abcdefghijklm"}},
    }

    def foreign_group(lab: deploy_lab.Lab, *args: str) -> dict[str, Any]:
        result = _azure(lab, *args)
        if args[:2] == ("group", "show"):
            result["tags"]["labId"] = "foreign-lab"
        return result

    monkeypatch.setattr(provision_rustfs, "_az", foreign_group)
    with pytest.raises(ValueError, match="resource group does not have this lab's ownership tags"):
        provision_rustfs._lab_vault(lab, state)  # pylint: disable=protected-access


@pytest.mark.parametrize("problem", ["public", "bypass", "default", "missing"])
def test_lab_vault_rejects_non_private_effective_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    """A policy-altered or ambiguous vault cannot receive demo secrets."""
    lab, _ = isolated_lab(tmp_path, monkeypatch)
    state = {
        "phase": "azure-ready",
        "exclusive_deployment": True,
        "outputs": {"keyVaultName": {"value": "kv-abcdefghijklm"}},
    }

    def altered(lab: deploy_lab.Lab, *args: str) -> dict[str, Any]:
        result = _azure(lab, *args)
        if args[:2] == ("keyvault", "show"):
            properties = result["properties"]
            if problem == "public":
                properties["publicNetworkAccess"] = "Enabled"
            elif problem == "bypass":
                properties["networkAcls"]["bypass"] = "AzureServices"
            elif problem == "default":
                properties["networkAcls"]["defaultAction"] = "Allow"
            else:
                del result["properties"]
        return result

    monkeypatch.setattr(provision_rustfs, "_az", altered)
    with pytest.raises(ValueError, match="public access"):
        provision_rustfs._lab_vault(lab, state)  # pylint: disable=protected-access


def test_plan_validates_tls_without_cloud_calls(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A valid local plan does not create secrets, tokens, state or network calls."""
    lab, args = rustfs_inputs

    def forbidden(*_args: object) -> None:
        raise AssertionError("The plan must not contact Azure.")

    monkeypatch.setattr(provision_rustfs, "_az", forbidden)
    assert provision_rustfs.main(args) == 0
    assert provision_rustfs.main([*args, "--exclusive-lab"]) == 0
    assert "Plan only" in capsys.readouterr().out
    with pytest.raises(SystemExit) as error:
        provision_rustfs.main([*args, "--confir"])
    assert error.value.code == 2
    assert not lab.state_path.exists()


@pytest.mark.parametrize("problem", ["hostname", "key", "ca"])
def test_invalid_tls_stops_before_provisioning(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    """A wrong name, mismatched key or unrelated CA cannot be stored."""
    _, args = rustfs_inputs
    if problem == "hostname":
        config_path = Path(args[args.index("--config") + 1])
        config = json.loads(config_path.read_text(encoding="utf-8"))
        config["s3_fqdn"] = "other.example.com"
        config_path.write_text(json.dumps(config), encoding="utf-8")
    elif problem == "key":
        other = ec.generate_private_key(ec.SECP256R1())
        Path(args[args.index("--private-key") + 1]).write_bytes(
            other.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
            )
        )
    else:
        Path(args[args.index("--ca-bundle") + 1]).write_text("not a certificate", encoding="ascii")

    def forbidden(*_args: object) -> None:
        raise AssertionError("Invalid TLS must not contact Azure.")

    monkeypatch.setattr(provision_rustfs, "_az", forbidden)
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1


def test_confirmed_provisioning_requires_exclusive_opt_in(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Cost confirmation alone does not accept the external exclusivity precondition."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    original = lab.state_path.read_bytes()
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: pytest.fail("Azure called"))
    assert provision_rustfs.main([*args, "--confirm"]) == 1
    output = capsys.readouterr()
    assert "--exclusive-lab" in output.err
    assert "PRIVATE KEY" not in output.out + output.err
    assert lab.state_path.read_bytes() == original


@pytest.mark.parametrize("port", [None, "0", "65536"])
def test_confirmed_provisioning_requires_valid_tunnel(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]],
    monkeypatch: pytest.MonkeyPatch,
    port: str | None,
) -> None:
    """A missing or invalid tunnel is rejected before contacting Azure or storing secrets."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    original = lab.state_path.read_bytes()
    args = args[:-2] + ([] if port is None else ["--vault-tunnel-port", port])
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: pytest.fail("Azure called"))
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    assert lab.state_path.read_bytes() == original


def test_direct_provision_rejects_invalid_tunnel_before_azure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The programmatic entry point also rejects an invalid tunnel without a cloud call."""
    lab, _ = isolated_lab(tmp_path, monkeypatch)
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: pytest.fail("Azure called"))
    with pytest.raises(ValueError, match="tunnel port"):
        provision_rustfs.provision(lab, "public certificate", "private key", 0)


def test_legacy_record_cannot_authorize_secret_writes(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A previous record with only tags and outputs is not proof of exclusive creation."""
    lab, args = rustfs_inputs
    write_lab_record(lab, phase="azure-ready", outputs={"keyVaultName": {"value": "kv-abcdefghijklm"}})
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: pytest.fail("Azure called"))
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1


@pytest.mark.parametrize("status", [301, 403, 404, 429, 500])
def test_vault_request_does_not_treat_http_errors_as_empty(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    """A missing vault, redirect or permission failure cannot establish secret absence."""

    class Opener:  # pylint: disable=too-few-public-methods
        """Return a controlled Key Vault HTTP error."""

        def open(self, request: Any, timeout: int) -> None:
            """Reject the request without making a network call."""
            assert request.full_url == "https://kv-abcdefghijklm.vault.azure.net/deletedsecrets?api-version=7.4"
            assert timeout == 30
            raise HTTPError(request.full_url, status, "failure", {}, None)

    monkeypatch.setattr(provision_rustfs, "build_opener", lambda *_args: Opener())
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        provision_rustfs._vault_request(  # pylint: disable=protected-access
            "kv-abcdefghijklm", "token", "GET", "deletedsecrets", tunnel_port=18443
        )


def test_new_empty_vault_provisions_secrets_once(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Both inventories are checked before durable attempt state and four secret writes."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    requests: list[tuple[str, str]] = []
    monkeypatch.setattr(provision_rustfs, "_az", _azure)

    def fake_request(
        _vault: str, token: str, method: str, path: str, value: str | None = None, *, tunnel_port: int
    ) -> Any:
        assert token == "test-token"
        assert tunnel_port == 18443
        requests.append((method, path))
        if method == "GET":
            return {"value": []}
        assert json.loads(lab.state_path.read_text(encoding="utf-8"))["rustfs_secrets_attempted"] is True
        assert value
        return None

    monkeypatch.setattr(provision_rustfs, "_vault_request", fake_request)
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 0
    assert requests == [("GET", "secrets"), ("GET", "deletedsecrets")] + [
        ("PUT", f"secrets/{name}") for name in provision_rustfs.SECRET_NAMES
    ]
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["rustfs_secrets_provisioned"] is True
    output = capsys.readouterr()
    assert "PRIVATE KEY" not in output.out + output.err
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    assert len(requests) == 6


@pytest.mark.parametrize("inventory", ["secrets", "deletedsecrets"])
@pytest.mark.parametrize("page", [{"value": [{"id": "existing"}]}, {"value": [], "nextLink": "next"}, {}])
def test_existing_or_incomplete_inventory_prevents_all_writes(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]],
    monkeypatch: pytest.MonkeyPatch,
    inventory: str,
    page: dict[str, Any],
) -> None:
    """Live and deleted names, and incomplete or invalid listings, all fail closed."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    original = lab.state_path.read_bytes()
    requests = []
    monkeypatch.setattr(provision_rustfs, "_az", _azure)

    def fake_request(
        _vault: str, _token: str, method: str, path: str, _value: str | None = None, *, tunnel_port: int
    ) -> Any:
        assert tunnel_port == 18443
        requests.append(method)
        assert method == "GET"
        return page if path == inventory else {"value": []}

    monkeypatch.setattr(provision_rustfs, "_vault_request", fake_request)
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    assert "PUT" not in requests
    assert lab.state_path.read_bytes() == original


@pytest.mark.parametrize("fail_at", range(4))
def test_partial_or_unknown_secret_write_is_never_retried(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, fail_at: int
) -> None:
    """Any failed write keeps the pending marker and prevents all subsequent writes."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    writes = []
    monkeypatch.setattr(provision_rustfs, "_az", _azure)

    def fake_request(
        _vault: str, _token: str, method: str, path: str, _value: str | None = None, *, tunnel_port: int
    ) -> Any:
        assert tunnel_port == 18443
        if method == "GET":
            return {"value": []}
        writes.append(path)
        if len(writes) == fail_at + 1:
            raise RuntimeError("lost response")
        return None

    monkeypatch.setattr(provision_rustfs, "_vault_request", fake_request)
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["rustfs_secrets_attempted"] is True
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    assert len(writes) == fail_at + 1


@pytest.mark.parametrize("field", ["rustfs_secrets_attempted", "rustfs_secrets_provisioned"])
def test_previous_secret_attempt_is_never_retried(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    field: str,
) -> None:
    """An earlier ambiguous or successful run cannot be mistaken for an empty vault."""
    lab, args = rustfs_inputs
    _ready_lab(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state[field] = True
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    original = lab.state_path.read_bytes()
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: (_ for _ in ()).throw(AssertionError("Azure called")))
    assert provision_rustfs.main([*args, "--confirm", "--exclusive-lab"]) == 1
    expected = "previous" if field.endswith("attempted") else "already recorded"
    assert expected in capsys.readouterr().err.lower()
    assert lab.state_path.read_bytes() == original


@pytest.mark.parametrize("problem", [None, "not-upgraded", "missing-reader", "existing-admin"])
def test_cutover_only_adds_admin_secrets(
    rustfs_inputs: tuple[deploy_lab.Lab, list[str]], monkeypatch: pytest.MonkeyPatch, problem: str | None
) -> None:
    """Require the upgraded record and exact inventory; never replace the original identities or TLS."""
    _, args = rustfs_inputs
    config = Path(args[1])
    data = json.loads(config.read_text(encoding="utf-8"))
    data["polaris_fqdn"] = "polaris.example.com"
    config.write_text(json.dumps(data), encoding="utf-8")
    lab = deploy_lab.load_lab(config)
    _ready_lab(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state.update(
        minio_secrets_provisioned=True,
        minio_setup_complete=True,
        polaris_secrets_provisioned=True,
        polaris_setup_complete=True,
        reader_upgrade_complete=problem != "not-upgraded",
    )
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    names = set(provision_rustfs.V21_NAMES)
    if problem == "missing-reader":
        names.remove("inventory-s3-reader")
    if problem == "existing-admin":
        names.add("rustfs-root-user")
    writes = []

    def request(vault: str, _token: str, method: str, path: str, *_args: str, tunnel_port: int) -> dict:
        assert tunnel_port == 18443
        if method == "PUT":
            writes.append(path)
        return {
            "value": [{"id": f"https://{vault}.vault.azure.net/secrets/{key}"} for key in names]
            if path == "secrets"
            else []
        }

    monkeypatch.setattr(provision_rustfs, "_az", _azure)
    monkeypatch.setattr(provision_rustfs, "_vault_request", request)
    command = [*args[:2], "--cutover", "--confirm", "--exclusive-lab", *args[-2:]]
    assert provision_rustfs.main(command) == (1 if problem else 0)
    assert provision_rustfs.main(command) == 1
    assert writes == ([] if problem else ["secrets/rustfs-root-user", "secrets/rustfs-root-password"])
    current = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert {k: v for k, v in current.items() if not k.startswith("rustfs_")} == state

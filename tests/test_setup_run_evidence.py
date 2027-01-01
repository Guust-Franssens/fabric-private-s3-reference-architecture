"""Offline tests for scripts/setup_run_evidence.py: Azure CLI, Graph, Key Vault and Run Command are fakes."""

# pylint: disable=protected-access,missing-function-docstring

from __future__ import annotations

import base64
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any
from urllib.parse import unquote, urlsplit
from urllib.request import Request
import uuid

import pytest

from infra.rustfs import lab_admin
from scripts import setup_run_evidence as sre
from scripts.openmetadata_lab import LabError

TENANT = "a3bf65f3-481b-404c-b69d-67e5bd9911af"
SUBSCRIPTION = "cc9f6448-e472-43f7-a79f-bf640fb7d761"
LAB_ID = "b1048abd68564412b6d713ff08247c9e"
VAULT = "kv-aoaj3i3wmxrms"
GROUP = f"rg-inventory-s3-{LAB_ID}"
GROUP_ID = f"/subscriptions/{SUBSCRIPTION}/resourceGroups/{GROUP}"
TAGS = {"managedBy": sre.OWNER, "labId": LAB_ID}
SECRET = "Fake~Writer.Secret_value-0123456789abcdefXYZ"
NOW = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
HOST_KEY = (len(b"ssh-ed25519").to_bytes(4, "big") + b"ssh-ed25519" + (32).to_bytes(4, "big") + bytes(range(32))).hex()
READER_V24_DIGEST = "02ee0784c8200032a4c768892b2af27fceb6b3655721e196103d6806b777216b"


def _digest(document: Any) -> str:
    return hashlib.sha256(json.dumps(document, sort_keys=True).encode("utf-8")).hexdigest()


class FakeCloud:  # pylint: disable=too-many-instance-attributes
    """Azure CLI, Microsoft Graph (through az rest), Run Command and the Key Vault tunnel in one place."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.scripts: list[str] = []
        self.vault_calls: list[tuple[str, str, bytes | None]] = []
        self.account = {"id": SUBSCRIPTION, "tenantId": TENANT}
        self.group = {"id": GROUP_ID, "location": "swedencentral", "tags": dict(TAGS)}
        self.vaults = [{"name": VAULT}]
        self.vault = {
            "id": f"{GROUP_ID}/providers/Microsoft.KeyVault/vaults/{VAULT}",
            "tags": dict(TAGS),
            "properties": {
                "tenantId": TENANT,
                "vaultUri": f"https://{VAULT}.vault.azure.net/",
                "publicNetworkAccess": "Disabled",
                "networkAcls": {"bypass": "None", "defaultAction": "Deny"},
            },
        }
        self.vm = {
            "id": f"{GROUP_ID}/providers/Microsoft.Compute/virtualMachines/inventory-minio",
            "tags": dict(TAGS),
            "powerState": "VM running",
            "privateIps": "10.76.1.5",
            "osProfile": {"adminUsername": "labminio"},
        }
        self.apps: list[dict[str, Any]] = []
        self.principals: list[dict[str, Any]] = []
        self.assignments: list[dict[str, Any]] = []
        self.deleted_apps: list[dict[str, Any]] = []
        self.secrets: dict[str, dict[str, Any]] = {
            name: {"value": "setup-value", "tags": {}} for name in sorted(sre.REQUIRED_SECRETS)
        }
        self.deleted: dict[str, dict[str, Any]] = {}
        self.vault_failures: dict[tuple[str, str], int] = {}
        self.vm_status: str | None = None
        self.graph_failures: set[tuple[str, str]] = set()

    # Azure CLI -------------------------------------------------------------------------------------------------
    def az(self, args: list[str]) -> str:
        self.calls.append(list(args))
        if args[:2] == ["account", "show"]:
            return json.dumps(self.account)
        assert args[-4:] == ["--subscription", SUBSCRIPTION, "--output", "json"], args
        args = args[:-4]
        if args[0] == "rest":
            return json.dumps(self.graph(args))
        replies = {
            ("group", "show"): self.group,
            ("keyvault", "list"): self.vaults,
            ("keyvault", "show"): self.vault,
            ("vm", "show"): self.vm,
            ("account", "get-access-token"): {"accessToken": "header.payload.signature"},
        }
        if tuple(args[:2]) in replies:
            return json.dumps(replies[tuple(args[:2])])
        assert args[:3] == ["vm", "run-command", "invoke"], args
        script = Path(args[args.index("--scripts") + 1].removeprefix("@")).read_text(encoding="utf-8")
        self.scripts.append(script)
        return json.dumps({"value": [{"code": "ProvisioningState/succeeded", "message": self.run_command(script)}]})

    def run_command(self, script: str) -> str:
        if "HOST_KEY" in script:
            value = f"HOST_KEY={HOST_KEY}"
        else:
            config = vm_config(script)
            if self.vm_status is not None:
                value = f"STATUS={self.vm_status}"
            elif config["mode"] == "status":
                value = "STATUS=start-current_evidence-ok_reader-v25_oidc-live"
            elif config["mode"] == "apply":
                value = f"STATUS=ok_policies-2_script-1_restart-{int(config['restart'])}_oidc-live"
            else:
                value = "STATUS=ok_policies-2_script-0_restart-1_oidc-off"
        return f"Enable succeeded:\n[stdout]\n{value}\n{sre.MARKER}\n[stderr]\n"

    # Microsoft Graph -------------------------------------------------------------------------------------------
    def graph(self, args: list[str]) -> Any:  # pylint: disable=too-many-return-statements,too-many-branches
        method = args[args.index("--method") + 1]
        url = args[args.index("--url") + 1]
        assert url.startswith(sre.GRAPH)
        body = json.loads(args[args.index("--body") + 1]) if "--body" in args else None
        parts = urlsplit(url.removeprefix(sre.GRAPH))
        path, query = parts.path, unquote(parts.query)
        if any(method == m and path.startswith(prefix) for m, prefix in self.graph_failures):
            raise LabError(f"injected Graph failure {method} {path}")
        if (method, path) == ("GET", "applications"):
            name = re.search(r"displayName eq '([^']+)'", query).group(1)
            return {"value": [app for app in self.apps if app["displayName"] == name]}
        if (method, path) == ("POST", "applications"):
            app = {**copy.deepcopy(body), "id": str(uuid.uuid4()), "appId": str(uuid.uuid4())}
            app["passwordCredentials"] = []
            self.apps.append(app)
            return app
        if (method, path) == ("GET", "servicePrincipals"):
            app_id = re.search(r"appId eq '([^']+)'", query).group(1)
            return {"value": [item for item in self.principals if item["appId"] == app_id]}
        if (method, path) == ("POST", "servicePrincipals"):
            principal = {"id": str(uuid.uuid4()), "appId": body["appId"], "tags": body["tags"]}
            self.principals.append(principal)
            return principal
        if path.endswith("/appRoleAssignedTo"):
            resource = path.split("/")[1]
            if method == "GET":
                return {"value": [item for item in self.assignments if item["resourceId"] == resource]}
            self.assignments.append(dict(body))
            return {**body, "id": "assignment"}
        if path.endswith("/addPassword"):
            app = self._app(path.split("/")[1])
            key_id = str(uuid.uuid4())
            app["passwordCredentials"].append(
                {
                    "keyId": key_id,
                    "displayName": body["passwordCredential"]["displayName"],
                    **body["passwordCredential"],
                }
            )
            return {"keyId": key_id, "secretText": SECRET, **body["passwordCredential"]}
        if path.endswith("/removePassword"):
            app = self._app(path.split("/")[1])
            app["passwordCredentials"] = [item for item in app["passwordCredentials"] if item["keyId"] != body["keyId"]]
            return None
        if method == "DELETE" and path.startswith("applications/"):
            app = self._app(path.split("/")[1])
            self.apps.remove(app)
            self.principals = [item for item in self.principals if item["appId"] != app["appId"]]
            self.deleted_apps.append(app)
            return None
        if (method, path) == ("GET", "directory/deletedItems/microsoft.graph.application"):
            return {"value": list(self.deleted_apps)}
        if method == "DELETE" and path.startswith("directory/deletedItems/"):
            self.deleted_apps = [item for item in self.deleted_apps if item["id"] != path.split("/")[-1]]
            return None
        raise AssertionError(f"unexpected Graph call {method} {path}")

    def _app(self, object_id: str) -> dict[str, Any]:
        return next(app for app in self.apps if app["id"] == object_id)

    # Key Vault through the tunnel ------------------------------------------------------------------------------
    def send(self, request: Request) -> tuple[int, bytes]:  # pylint: disable=too-many-return-statements
        method = request.get_method()
        parts = urlsplit(request.full_url)
        assert parts.netloc == f"{VAULT}.vault.azure.net" and "api-version=7.4" in parts.query
        assert request.get_header("Authorization") == "Bearer header.payload.signature"
        self.vault_calls.append((method, parts.path, request.data))
        failure = self.vault_failures.get((method, parts.path))
        if failure:
            return failure, b""
        collection, _, name = parts.path.strip("/").partition("/")
        store = self.secrets if collection == "secrets" else self.deleted
        if not name:
            prefix = f"https://{VAULT}.vault.azure.net/secrets/"
            rows = [{"id": prefix + key, "tags": value["tags"]} for key, value in store.items()]
            return 200, json.dumps({"value": rows, "nextLink": None}).encode()
        if method == "GET":
            if name not in store:
                return 404, b""
            return 200, json.dumps(store[name]).encode()
        if method == "PUT":
            body = json.loads(request.data)
            assert body["contentType"] == "application/json"
            self.secrets[name] = {"value": body["value"], "tags": body["tags"]}
            return 200, b"{}"
        if method == "DELETE" and collection == "secrets":
            self.deleted[name] = self.secrets.pop(name)
            return 200, b'{"value": "not parsed"}'
        if method == "DELETE":
            del self.deleted[name]
            return 204, b""
        raise AssertionError(f"unexpected Key Vault call {method} {parts.path}")

    def mutations(self) -> list[str]:
        """Every Graph or Key Vault call that could change the tenant or the vault (Run Command is checked apart)."""
        found = [f"vault {method} {path}" for method, path, _ in self.vault_calls if method != "GET"]
        for args in self.calls:
            if args[0] == "rest" and args[args.index("--method") + 1] != "GET":
                found.append(" ".join(args[:5]))
        return found


def vm_config(script: str) -> dict[str, Any]:
    encoded = re.search(r'b64decode\("([A-Za-z0-9+/=]+)"\)', script).group(1)
    return json.loads(base64.b64decode(encoded))


@pytest.fixture(name="cloud")
def _cloud() -> FakeCloud:
    return FakeCloud()


@pytest.fixture(name="config")
def _config(tmp_path: Path) -> Path:
    path = tmp_path / "lab.json"
    data = {
        "subscription_id": SUBSCRIPTION,
        "lab_id": LAB_ID,
        "location": "swedencentral",
        "s3_fqdn": "s3-b1048abd.lab.test",
        "polaris_fqdn": "polaris-b1048abd.lab.test",
    }
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


def _context(cloud: FakeCloud, tmp_path: Path, lab: sre.Lab | None = None, tunnel: sre.Tunnel | None = None):
    lab = lab or sre.Lab(SUBSCRIPTION, TENANT, LAB_ID, "swedencentral", "s3-b1048abd.lab.test")
    return sre.Context(
        lab,
        tunnel or sre.Tunnel(vault_port=18443),
        run=cloud.az,
        popen=_forbidden,
        sleep=lambda _: None,
        now=lambda: NOW,
        transport=lambda port: cloud.send,
        work_dir=tmp_path / "work",
    )


def _forbidden(*_: Any, **__: Any) -> Any:
    raise AssertionError("unexpected external call")


def _main(cloud: FakeCloud, tmp_path: Path, *argv: str) -> int:
    return sre.main(list(argv), build=lambda lab, tunnel: _context(cloud, tmp_path, lab, tunnel))


def _args(config: Path, command: str, *extra: str) -> list[str]:
    return [command, "--config", str(config), "--tenant-id", TENANT, "--vault-tunnel-port", "18443", *extra]


def _log(tmp_path: Path) -> list[str]:
    path = tmp_path / "work" / "changes.log"
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


@pytest.mark.parametrize("command", ["apply", "teardown"])
def test_plan_mode_contacts_nothing(
    config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    context = sre.Context(
        sre.load_lab(config, TENANT),
        run=_forbidden,
        popen=_forbidden,
        sleep=_forbidden,
        transport=_forbidden,
        work_dir=tmp_path / "work",
    )
    assert sre.main(_args(config, command), build=lambda *_: context) == 0
    output = capsys.readouterr().out
    assert f"Plan ({command}); nothing was contacted or changed" in output
    assert sre.ROLE in output and sre.WRITER_SECRET in output
    assert not (tmp_path / "work").exists()


def test_confirmed_run_requires_a_tunnel(cloud: FakeCloud, config: Path, tmp_path: Path) -> None:
    argv = ["apply", "--config", str(config), "--tenant-id", TENANT, "--confirm"]
    assert _main(cloud, tmp_path, *argv) == 1
    assert not cloud.calls


@pytest.mark.parametrize("account", [{"tenantId": "11111111-1111-1111-1111-111111111111"}, {"id": TENANT}])
def test_tenant_or_subscription_mismatch_refuses_before_anything_else(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str], account: dict[str, str]
) -> None:
    cloud.account.update(account)
    assert _main(cloud, tmp_path, *_args(config, "apply", "--confirm")) == 1
    assert cloud.calls == [["account", "show", "--output", "json"]]
    assert "tenant" in capsys.readouterr().err
    assert not _log(tmp_path)


def _two_vaults(cloud: FakeCloud) -> None:
    cloud.vaults.append({"name": "kv-zzzzzzzzzzzzz"})


@pytest.mark.parametrize(
    "fault",
    [
        _two_vaults,
        lambda cloud: cloud.group.update(location="westeurope"),
        lambda cloud: cloud.group["tags"].update(labId="0" * 32),
        lambda cloud: cloud.vault["properties"].update(publicNetworkAccess="Enabled"),
        lambda cloud: cloud.vault["properties"].update(tenantId="11111111-1111-1111-1111-111111111111"),
        lambda cloud: cloud.vault["properties"]["networkAcls"].update(bypass="AzureServices"),
        lambda cloud: cloud.vault["tags"].pop("managedBy"),
        lambda cloud: cloud.vm.update(powerState="VM deallocated"),
        lambda cloud: cloud.vm.update(privateIps="10.76.1.5,10.76.1.6"),
        lambda cloud: cloud.vm["tags"].update(labId="0" * 32),
    ],
)
def test_unvalidated_lab_resources_refuse_before_graph(cloud: FakeCloud, tmp_path: Path, fault: Any) -> None:
    fault(cloud)
    with pytest.raises(LabError):
        sre.apply(_context(cloud, tmp_path))
    assert not [args for args in cloud.calls if args[0] == "rest"] and not cloud.vault_calls


def test_apply_creates_identity_secrets_and_vm_settings(cloud: FakeCloud, tmp_path: Path) -> None:
    sre.apply(_context(cloud, tmp_path))
    (app,) = cloud.apps
    assert app["displayName"] == f"inventory-run-evidence-writer-{LAB_ID[:8]}"
    assert app["signInAudience"] == "AzureADMyOrg" and app["api"] == {"requestedAccessTokenVersion": 2}
    (role,) = app["appRoles"]
    assert role["value"] == "inventory-lab-run-evidence" and role["allowedMemberTypes"] == ["Application"]
    assert next(iter(lab_admin.USERLESS_POLICIES)) == role["value"].removeprefix("inventory-lab-")
    (principal,) = cloud.principals
    assert cloud.assignments == [
        {"principalId": principal["id"], "resourceId": principal["id"], "appRoleId": role["id"]}
    ]
    oidc = json.loads(cloud.secrets["run-evidence-oidc"]["value"])
    assert oidc == {"config_url": f"https://login.microsoftonline.com/{TENANT}/v2.0", "client_id": app["appId"]}
    writer = cloud.secrets["run-evidence-writer"]
    assert json.loads(writer["value"]) == {"tenant_id": TENANT, "client_id": app["appId"], "client_secret": SECRET}
    (password,) = app["passwordCredentials"]
    assert writer["tags"] == {"client_id": app["appId"], "key_id": password["keyId"], "expires": "2026-10-01T12:00:00Z"}
    assert password["endDateTime"] == "2026-10-01T12:00:00Z"
    (script,) = cloud.scripts
    settings = vm_config(script)
    assert settings["mode"] == "apply" and settings["restart"] is True and settings["expect"] == "oidc-live"
    assert settings["environment"] == {
        "RUSTFS_VAULT_URL": f"https://{VAULT}.vault.azure.net",
        "STORAGE_HOST_IP": "10.76.1.5",
        "S3_FQDN": "s3-b1048abd.lab.test",
    }
    assert settings["openid"]["RUSTFS_IDENTITY_OPENID_CLIENT_ID"] == app["appId"]
    assert settings["openid"]["RUSTFS_IDENTITY_OPENID_ROLES_CLAIM"] == "roles"
    assert set(settings["policies"]) == {"inventory-lab-run-evidence", "inventory-lab-reader"}
    start = (sre.ROOT / "infra" / "rustfs_start.py").read_text(encoding="utf-8").encode("utf-8")
    assert base64.b64decode(settings["start_script"]) == start and b"\r" not in start
    assert settings["start_sha256"] == hashlib.sha256(start).hexdigest()
    assert not list((tmp_path / "work").glob("*.sh"))
    log = _log(tmp_path)
    assert log and all(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ .+ \| rollback: .+", line) for line in log)
    assert any("created Entra app" in line for line in log)


def test_apply_is_idempotent(cloud: FakeCloud, tmp_path: Path) -> None:
    sre.apply(_context(cloud, tmp_path))
    before = len(_log(tmp_path))
    cloud.calls.clear()
    cloud.vault_calls.clear()
    sre.apply(_context(cloud, tmp_path))
    assert cloud.mutations() == []
    assert vm_config(cloud.scripts[-1])["restart"] is False
    assert len(_log(tmp_path)) == before + 1  # only the VM step, which is itself idempotent
    assert len(cloud.apps) == 1 and len(cloud.apps[0]["passwordCredentials"]) == 1


@pytest.mark.parametrize("days, rotate", [(24, False), (1, True)])
def test_writer_secret_renews_when_expiring_or_rotated(
    cloud: FakeCloud, tmp_path: Path, days: int, rotate: bool
) -> None:
    sre.apply(_context(cloud, tmp_path))
    old = cloud.apps[0]["passwordCredentials"][0]["keyId"]
    context = _context(cloud, tmp_path)
    context.now = lambda: NOW + timedelta(days=days)
    sre.apply(context, rotate=rotate)
    (password,) = cloud.apps[0]["passwordCredentials"]
    assert password["keyId"] != old
    assert cloud.secrets["run-evidence-writer"]["tags"]["key_id"] == password["keyId"]
    assert vm_config(cloud.scripts[-1])["restart"] is False


def test_secret_never_leaves_graph_and_the_vault_put(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _main(cloud, tmp_path, *_args(config, "apply", "--confirm")) == 0
    assert _main(cloud, tmp_path, *_args(config, "apply", "--confirm", "--rotate-secret")) == 0
    assert _main(cloud, tmp_path, *_args(config, "status")) == 0
    output = capsys.readouterr()
    assert SECRET not in output.out + output.err
    assert all(SECRET not in item for args in cloud.calls for item in args)
    assert all(SECRET not in script for script in cloud.scripts)
    assert SECRET not in (tmp_path / "work" / "changes.log").read_text(encoding="utf-8")
    carriers = [(method, path) for method, path, data in cloud.vault_calls if data and SECRET.encode() in data]
    assert carriers == [("PUT", "/secrets/run-evidence-writer")] * 2


def test_unstored_password_is_removed_when_the_vault_write_fails(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cloud.vault_failures[("PUT", "/secrets/run-evidence-writer")] = 403
    assert _main(cloud, tmp_path, *_args(config, "apply", "--confirm")) == 1
    assert cloud.apps[0]["passwordCredentials"] == []
    assert "run-evidence-writer" not in cloud.secrets
    assert any("removed unstored password" in line for line in _log(tmp_path))
    assert not cloud.scripts
    assert SECRET not in capsys.readouterr().err


@pytest.mark.parametrize("missing", ["rustfs-root-user", "inventory-s3-reset", "polaris-fabric-principal"])
def test_apply_refuses_before_setup_rustfs(cloud: FakeCloud, tmp_path: Path, missing: str) -> None:
    assert missing in sre.REQUIRED_SECRETS
    del cloud.secrets[missing]
    with pytest.raises(LabError, match="setup_rustfs"):
        sre.apply(_context(cloud, tmp_path))
    assert not cloud.mutations() and not cloud.apps and not cloud.scripts


def test_apply_refuses_soft_deleted_run_evidence_secrets(cloud: FakeCloud, tmp_path: Path) -> None:
    cloud.deleted["run-evidence-oidc"] = {"value": "old", "tags": {}}
    with pytest.raises(LabError, match="teardown"):
        sre.apply(_context(cloud, tmp_path))
    assert not cloud.mutations() and not cloud.apps


@pytest.mark.parametrize(
    "change",
    [
        lambda app: app.update(signInAudience="AzureADMultipleOrgs"),
        lambda app: app.update(api={"requestedAccessTokenVersion": None}),
        lambda app: app["appRoles"][0].update(allowedMemberTypes=["User"]),
    ],
)
def test_foreign_or_altered_app_refuses(cloud: FakeCloud, tmp_path: Path, change: Any) -> None:
    sre.apply(_context(cloud, tmp_path))
    change(cloud.apps[0])
    cloud.calls.clear()
    cloud.vault_calls.clear()
    with pytest.raises(LabError, match="inspect"):
        sre.apply(_context(cloud, tmp_path))
    assert not cloud.mutations()


def test_teardown_purges_secrets_and_the_app(cloud: FakeCloud, tmp_path: Path) -> None:
    sre.apply(_context(cloud, tmp_path))
    app_id = cloud.apps[0]["id"]
    sre.teardown(_context(cloud, tmp_path))
    # provision_rustfs.check_vault needs exactly setup_rustfs's names and nothing soft-deleted.
    assert set(cloud.secrets) == sre.REQUIRED_SECRETS and cloud.deleted == {}
    purged = {path for method, path, _ in cloud.vault_calls if method == "DELETE" and "deletedsecrets" in path}
    assert purged == {"/deletedsecrets/run-evidence-oidc", "/deletedsecrets/run-evidence-writer"}
    assert not cloud.apps and not cloud.principals and not cloud.deleted_apps
    assert any(f"directory/deletedItems/{app_id}" in " ".join(args) for args in cloud.calls)
    assert any(f"permanently deleted Entra app object {app_id}" in line for line in _log(tmp_path))
    settings = vm_config(cloud.scripts[-1])
    assert settings["mode"] == "teardown" and "start_script" not in settings
    assert settings["remove"] == ["inventory-lab-run-evidence"] and settings["openid"] == {}
    assert settings["policies"] == {"inventory-lab-reader": sre.reader_v24()} and settings["expect"] == "oidc-off"
    cloud.vault_calls.clear()
    sre.teardown(_context(cloud, tmp_path))
    assert not [call for call in cloud.vault_calls if call[0] != "GET"]


def test_teardown_purges_already_deleted_copies(cloud: FakeCloud, tmp_path: Path) -> None:
    cloud.deleted["run-evidence-writer"] = {"value": "old", "tags": {}}
    sre.teardown(_context(cloud, tmp_path))
    assert cloud.deleted == {}


def test_failed_or_unexpected_vm_results_refuse(cloud: FakeCloud, tmp_path: Path) -> None:
    for token, match in (("failed-unit", "failed-unit"), ("ok_policies-0_script-0_restart-1_oidc-off", "oidc-off")):
        cloud.vm_status = token
        with pytest.raises(LabError, match=match):
            sre.apply(_context(cloud, tmp_path))


def test_status_is_read_only(cloud: FakeCloud, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    sre.apply(_context(cloud, tmp_path))
    cloud.calls.clear()
    cloud.vault_calls.clear()
    cloud.scripts.clear()
    sre.status(_context(cloud, tmp_path))
    assert cloud.mutations() == []
    assert vm_config(cloud.scripts[0])["mode"] == "status"
    output = capsys.readouterr().out
    assert "Key Vault run-evidence-writer: present" in output and "oidc-live" in output


STATUS = "start-current_evidence-ok_reader-v25_{}"


@pytest.mark.parametrize(
    "secret, probe, code, stream, text",
    [
        (True, "oidc-live", 0, "out", "OpenID provider LIVE: RustFS trusts"),
        (True, "oidc-off", 1, "err", "OpenID provider NOT LIVE"),
        (True, "oidc-unknown", 1, "err", "OpenID provider UNKNOWN"),
        (False, "oidc-off", 0, "out", "OpenID provider off, as intended"),
        (False, "oidc-live", 1, "err", "LIVE although run-evidence-oidc is absent"),
        (False, "oidc-unknown", 1, "err", "OpenID provider UNKNOWN"),
    ],
)
def test_status_reports_whether_the_openid_provider_is_live(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    cloud: FakeCloud,
    config: Path,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    secret,
    probe,
    code,
    stream,
    text,
) -> None:
    if secret:
        cloud.secrets["run-evidence-oidc"] = {"value": "{}", "tags": {}}
    cloud.vm_status = STATUS.format(probe)
    assert _main(cloud, tmp_path, *_args(config, "status")) == code
    output = capsys.readouterr()
    assert text in (output.out if stream == "out" else output.err)
    assert text not in (output.err if stream == "out" else output.out)
    assert not cloud.mutations()


def test_status_without_a_tunnel_reports_the_probe_but_cannot_compare_the_secret(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["status", "--config", str(config), "--tenant-id", TENANT]
    for probe, text in (
        ("oidc-live", "OpenID provider LIVE (Key Vault not checked"),
        ("oidc-off", "not live (Key Vault"),
    ):
        cloud.vm_status = STATUS.format(probe)
        assert _main(cloud, tmp_path, *argv) == 0
        assert text in capsys.readouterr().out
    assert not cloud.vault_calls


def test_status_fails_when_the_vm_step_fails(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cloud.vm_status = "failed-unit"
    assert _main(cloud, tmp_path, *_args(config, "status")) == 1
    assert "status step failed (failed-unit)" in capsys.readouterr().err


def test_a_foreign_app_with_the_lab_name_refuses_with_a_manual_resolution(cloud: FakeCloud, tmp_path: Path) -> None:
    sre.apply(_context(cloud, tmp_path))
    app = cloud.apps[0]
    app["tags"] = []
    for action in (sre.apply, sre.teardown):
        with pytest.raises(LabError, match=rf"object id {app['id']}\).*Delete or rename it manually") as error:
            action(_context(cloud, tmp_path))
        assert "without this lab's tags" in str(error.value)
    assert cloud.apps == [app]


def _warnings(capsys: pytest.CaptureFixture[str], tmp_path: Path) -> tuple[str, list[str]]:
    return capsys.readouterr().err, [line for line in _log(tmp_path) if "WARNING" in line]


def test_teardown_survives_a_failed_deleted_apps_listing_and_converges(
    cloud: FakeCloud, config: Path, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sre.apply(_context(cloud, tmp_path))
    app_id = cloud.apps[0]["id"]
    cloud.graph_failures = {("GET", "directory/deletedItems"), ("DELETE", "directory/deletedItems")}
    assert _main(cloud, tmp_path, *_args(config, "teardown", "--confirm")) == 0
    err, logged = _warnings(capsys, tmp_path)
    assert not cloud.apps and [item["id"] for item in cloud.deleted_apps] == [app_id]
    assert "listing deleted apps failed" in err and f"app object {app_id} stays soft-deleted" in err
    assert f"az rest --method DELETE --url {sre.GRAPH}directory/deletedItems/{app_id}" in err
    assert len(logged) == 2 and app_id in logged[1]
    cloud.graph_failures.clear()
    assert _main(cloud, tmp_path, *_args(config, "teardown", "--confirm")) == 0
    assert cloud.deleted_apps == [] and not _warnings(capsys, tmp_path)[0]


def test_teardown_purges_known_apps_when_only_the_listing_fails(
    cloud: FakeCloud, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sre.apply(_context(cloud, tmp_path))
    cloud.graph_failures = {("GET", "directory/deletedItems")}
    sre.teardown(_context(cloud, tmp_path))
    err, logged = _warnings(capsys, tmp_path)
    assert cloud.deleted_apps == [] and "listing deleted apps failed" in err and len(logged) == 1
    assert "stays soft-deleted" not in err


def test_teardown_reports_unpurged_apps_in_its_summary(
    cloud: FakeCloud, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sre.apply(_context(cloud, tmp_path))
    cloud.graph_failures = {("DELETE", "directory/deletedItems")}
    sre.teardown(_context(cloud, tmp_path))
    assert "1 soft-deleted app object(s) left to expire" in capsys.readouterr().out
    cloud.graph_failures.clear()
    sre.teardown(_context(cloud, tmp_path))
    assert "left to expire" not in capsys.readouterr().out and cloud.deleted_apps == []


@pytest.mark.parametrize(
    "code, message", [(409, "kept conflicting"), (500, r"purge of run-evidence-writer failed \(HTTP 500\)")]
)
def test_secret_purge_conflicts_and_failures_refuse(cloud: FakeCloud, tmp_path: Path, code: int, message: str) -> None:
    cloud.deleted["run-evidence-writer"] = {"value": "old", "tags": {}}
    cloud.vault_failures[("DELETE", "/deletedsecrets/run-evidence-writer")] = code
    with pytest.raises(LabError, match=message):
        sre.teardown(_context(cloud, tmp_path))
    assert not cloud.scripts and "run-evidence-writer" in cloud.deleted


def test_openid_environment_mirrors_what_the_start_script_derives(
    cloud: FakeCloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    del cloud
    lab = sre.Lab(SUBSCRIPTION, TENANT, LAB_ID, "swedencentral", "s3-b1048abd.lab.test")
    client = str(uuid.uuid4())
    secret = json.dumps({"config_url": lab.issuer, "client_id": client})
    monkeypatch.setattr(sre.rustfs_start, "_token", lambda: "synthetic-token")
    monkeypatch.setattr(sre.rustfs_start, "_read_json", lambda url, headers: {"value": secret})
    derived = dict(item.removeprefix("--env=").split("=", 1) for item in sre.rustfs_start._oidc("https://v.test"))
    assert derived == sre.openid_environment(lab, client)
    assert derived["RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI"] == "on"


def test_bastion_tunnel_refreshes_the_host_key_and_checks_it_strictly(  # pylint: disable=too-many-locals
    cloud: FakeCloud, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = tmp_path / "id_ed25519"
    key.write_text("private", encoding="utf-8")
    known_hosts = tmp_path / "known_hosts"
    alias = f"inventory-minio-{LAB_ID}"
    known_hosts.write_text(f"other ssh-ed25519 AAAA\n{alias} ssh-ed25519 STALE\n", encoding="utf-8")
    started: list[list[str]] = []

    class Process:
        """A running ssh client."""

        terminated = False

        def poll(self) -> None:
            return None

        def terminate(self) -> None:
            Process.terminated = True

        def wait(self, timeout: int) -> int:
            del timeout
            return 0

    def popen(args: list[str], **_: Any) -> Process:
        started.append(args)
        return Process()

    monkeypatch.setattr(sre, "_port_free", lambda _: True)
    monkeypatch.setattr(sre, "_port_open", lambda _: True)
    context = _context(cloud, tmp_path, tunnel=sre.Tunnel(bastion_port=50022, ssh_key=key, known_hosts=known_hosts))
    context.popen = popen
    targets = sre.resolve_targets(context)
    with sre.vault_port(context, targets) as port:
        assert port == 18443
    lines = known_hosts.read_text(encoding="utf-8").splitlines()
    blob = base64.b64encode(bytes.fromhex(HOST_KEY)).decode()
    assert lines == ["other ssh-ed25519 AAAA", f"{alias} ssh-ed25519 {blob}"]
    assert len(started) == 1
    args = started[0]
    for option in (
        "StrictHostKeyChecking=yes",
        f"HostKeyAlias={alias}",
        "IdentitiesOnly=yes",
        "GlobalKnownHostsFile=none",
    ):
        assert args[args.index(option) - 1] == "-o"
    assert f"UserKnownHostsFile={known_hosts.resolve()}" in args
    assert args[-3:] == ["-L", f"127.0.0.1:18443:{VAULT}.vault.azure.net:443", "labminio@127.0.0.1"]
    assert args[args.index("-p") + 1] == "50022" and Process.terminated
    assert "/etc/ssh/ssh_host_ed25519_key.pub" in cloud.scripts[0]


@pytest.mark.parametrize(
    "hex_key",
    [
        "zz",
        HOST_KEY[:-2],
        (len(b"ssh-rsa").to_bytes(4, "big") + b"ssh-rsa" + bytes(40)).hex(),
    ],
)
def test_invalid_host_keys_refuse(hex_key: str) -> None:
    with pytest.raises(LabError, match="host key"):
        sre.known_host_line("alias", hex_key)


def test_paths_with_spaces_or_options_refuse(tmp_path: Path) -> None:
    with pytest.raises(LabError, match="no spaces"):
        sre._validate_path(tmp_path / "a b", "--ssh-key")
    with pytest.raises(LabError, match="required"):
        sre._validate_path(None, "--ssh-key")


@pytest.mark.parametrize(
    "change",
    [
        {"lab_id": "B1048ABD68564412B6D713FF08247C9E"},
        {"lab_id": "0" * 32},
        {"subscription_id": "not-a-guid"},
        {"resource_group": "rg-other"},
        {"storage_vm": "inventory-other"},
        {"storage_ip": "10.76.1.300"},
    ],
)
def test_lab_configuration_is_validated(config: Path, change: dict[str, str]) -> None:
    data = json.loads(config.read_text(encoding="utf-8"))
    config.write_text(json.dumps({**data, **change}), encoding="utf-8")
    with pytest.raises(LabError):
        sre.load_lab(config, TENANT)


def test_tenant_id_must_be_a_canonical_guid(config: Path) -> None:
    with pytest.raises(LabError, match="tenant"):
        sre.load_lab(config, TENANT.upper())


def test_policy_documents_match_the_pinned_digests() -> None:
    assert _digest(sre.reader_v24()) == READER_V24_DIGEST
    assert _digest(sre._policy("reader")) == lab_admin.POLICIES["reader"]
    evidence = sre._policy("run-evidence")
    assert _digest(evidence) == lab_admin.USERLESS_POLICIES["run-evidence"]


def test_vm_script_embeds_only_reviewed_inputs(cloud: FakeCloud, tmp_path: Path) -> None:
    context = _context(cloud, tmp_path)
    targets = sre.resolve_targets(context)
    script = sre.vm_script(sre._vm_config(context, targets, "status"))
    assert script.startswith("#!/bin/sh\numask 077\npython3 -I - 2>/dev/null <<'PY' || printf 'STATUS=failed-python")
    assert (sre.POLICY_DIR / "run_evidence_vm.py").read_text(encoding="utf-8") in script
    assert vm_config(script)["references"]["reader-v24"] == sre.reader_v24()


def test_vault_continuation_links_must_stay_on_the_vault(cloud: FakeCloud, tmp_path: Path) -> None:
    vault = sre.Vault(_context(cloud, tmp_path), VAULT, "token", cloud.send)
    good = f"https://{VAULT}.vault.azure.net/secrets?api-version=7.4&$skiptoken=abc&maxresults=25"
    assert vault._next(good, "secrets") == "secrets?$skiptoken=abc&maxresults=25"
    for link in (good.replace(VAULT, "kv-attacker0000"), good.replace("/secrets?", "/keys?"), "http://x/secrets"):
        with pytest.raises(LabError):
            vault._next(link, "secrets")

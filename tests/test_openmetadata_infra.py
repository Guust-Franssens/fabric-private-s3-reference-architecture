"""Offline checks for the OpenMetadata VM, its start script, the Polaris reader and the lab driver's gates."""

import base64
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import types
from typing import Any
import urllib.error
import urllib.request
from urllib.parse import urlsplit

import pytest

from infra import openmetadata_start, polaris_reader
from scripts import openmetadata_lab

INFRA = Path(__file__).resolve().parents[1] / "infra"
COMPOSE = (INFRA / "openmetadata-compose.yaml").read_text(encoding="utf-8").replace("\r", "")
BICEP = (INFRA / "openmetadata.bicep").read_text(encoding="utf-8")
CLOUD_INIT = (INFRA / "openmetadata-cloud-init.yaml").read_text(encoding="utf-8").replace("\r", "")
SECRET = "S" * 40


# ---- Compose and cloud-init contract ------------------------------------------------------------------------------


def test_every_image_is_pinned_by_version_and_digest() -> None:
    """A floating tag could change the catalog between restarts."""
    images = re.findall(r"^\s+image:\s*(\S+)\s*$", COMPOSE, flags=re.MULTILINE)
    assert len(images) == 5
    for image in images:
        assert re.fullmatch(r"[a-z0-9./-]+:[0-9][0-9a-z.-]*@sha256:[0-9a-f]{64}", image), image


def test_only_the_web_ui_is_published_and_only_on_loopback() -> None:
    """MySQL, Elasticsearch and Airflow stay on the Compose network; the UI is reached through a Bastion forward."""
    published = re.findall(r"^\s+- \"?([0-9.:]+:[0-9]+)\"?\s*$", COMPOSE, flags=re.MULTILINE)
    assert published == ["127.0.0.1:8585:8585"]


def test_stack_secrets_come_from_the_generated_environment_file() -> None:
    """The MySQL root password and the Fernet key are required variables, never literals."""
    assert "MYSQL_ROOT_PASSWORD: ${MYSQL_ROOT_PASSWORD:?}" in COMPOSE
    assert COMPOSE.count("FERNET_KEY: ${FERNET_KEY:?}") == 2
    assert 'AUTHENTICATION_ENABLE_SELF_SIGNUP: "false"' in COMPOSE
    for variable in ("REQUESTS_CA_BUNDLE", "SSL_CERT_FILE", "AWS_CA_BUNDLE"):
        assert f"{variable}: /etc/inventory-ca/ca.pem" in COMPOSE


def _render_cloud_init() -> str:
    """Repeat the Bicep substitutions: strip CR, indent every embedded line by six spaces."""
    start = (INFRA / "openmetadata_start.py").read_text(encoding="utf-8").replace("\r", "").replace("\n", "\n      ")
    compose = COMPOSE.replace("\n", "\n      ")
    return CLOUD_INIT.replace("__OPENMETADATA_START_SCRIPT__", start).replace("__OPENMETADATA_COMPOSE__", compose)


def test_cloud_init_embeds_both_files_at_the_literal_block_indent() -> None:
    """Every embedded line must keep the block's indentation or the rendered YAML would end the literal early."""
    rendered = _render_cloud_init()
    assert "__OPENMETADATA_START_SCRIPT__" not in rendered and "__OPENMETADATA_COMPOSE__" not in rendered
    body = rendered.split(
        "/usr/local/bin/inventory-openmetadata-start.py\n    permissions: '0700'\n    content: |\n", 1
    )[1]
    block = body.split("\n  - path:", 1)[0].splitlines()
    assert all(line.startswith("      ") or not line.strip() for line in block)
    assert "\n      name: inventory-openmetadata\n" in rendered
    assert "ExecStart=/usr/bin/python3 /usr/local/bin/inventory-openmetadata-start.py" in rendered


def test_bicep_adds_resources_without_touching_the_existing_lab() -> None:
    """Existing VNet is referenced, not declared; no role assignment, key vault or main-template resource is created."""
    assert "resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' existing" in BICEP
    declared = re.findall(r"^resource \w+ '([^@']+)@[^']+' =", BICEP, flags=re.MULTILINE)
    assert declared == [
        "Microsoft.Network/networkSecurityGroups",
        "Microsoft.Network/networkInterfaces",
        "Microsoft.Compute/virtualMachines",
    ]
    assert "publicIPAddresses" not in BICEP and "'Deny'" in BICEP
    assert "purpose: 'v2.4-openmetadata'" in BICEP


# ---- Start script -------------------------------------------------------------------------------------------------


def test_stack_environment_is_generated_once_and_kept_private(tmp_path: Path) -> None:
    """First boot creates a 0600 file with both secrets; a restart keeps it."""
    assert openmetadata_start.ensure_env(tmp_path) is True
    env_file = tmp_path / "stack.env"
    first = env_file.read_text(encoding="utf-8")
    assert re.fullmatch(r"MYSQL_ROOT_PASSWORD=\S{40,}\nFERNET_KEY=\S{43}=\n", first)
    if os.name == "posix":
        assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
    assert openmetadata_start.ensure_env(tmp_path) is False
    assert env_file.read_text(encoding="utf-8") == first


class _FakeServer:  # pylint: disable=too-few-public-methods
    """Stands in for the OpenMetadata API on the VM: accepts the default or the recorded password."""

    def __init__(self, password: str = "admin", change_status: int = 200) -> None:
        self.password = password
        self.change_status = change_status
        self.calls: list[tuple[str, str]] = []

    def __call__(self, method: str, path: str, body: dict | None = None, token: str | None = None) -> Any:
        self.calls.append((method, path))
        if path == "/api/v1/users/login":
            sent = base64.b64decode(body["password"]).decode("utf-8")
            return (200, {"accessToken": "jwt"}) if sent == self.password else (401, None)
        if path == "/api/v1/users/changePassword":
            assert token == "jwt" and body["oldPassword"] == "admin" and body["newPassword"] == body["confirmPassword"]
            if self.change_status == 200:
                self.password = body["newPassword"]
            return self.change_status, None
        return 200, {}


def test_default_admin_password_is_replaced_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The vendor default works only until the first start finishes; the new password lives in a root-only file."""
    server = _FakeServer()
    monkeypatch.setattr(openmetadata_start, "_request", server)
    assert openmetadata_start.rotate_admin_password(tmp_path) is True
    recorded = (tmp_path / "admin-password").read_text(encoding="utf-8").strip()
    assert recorded != "admin" and server.password == recorded
    assert openmetadata_start.rotate_admin_password(tmp_path) is False


def test_failed_password_change_leaves_no_misleading_record(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A rejected change must not leave a file that claims a password the server never accepted."""
    monkeypatch.setattr(openmetadata_start, "_request", _FakeServer(change_status=500))
    with pytest.raises(openmetadata_start.StartupError, match="HTTP 500"):
        openmetadata_start.rotate_admin_password(tmp_path)
    assert not (tmp_path / "admin-password").exists()


def test_unknown_admin_password_is_not_guessed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """With neither the default nor a recorded password working, start fails instead of retrying."""
    monkeypatch.setattr(openmetadata_start, "_request", _FakeServer(password="someone-else"))
    with pytest.raises(openmetadata_start.StartupError, match="default administrator password"):
        openmetadata_start.rotate_admin_password(tmp_path)


def test_start_stack_uses_the_generated_environment_and_waits() -> None:
    """The up command reads stack.env, waits for health checks, and pins the project name."""
    commands: list[list[str]] = []
    openmetadata_start.start_stack(lambda command, stage, **_: commands.append(command) or "")
    up = commands[-1]
    assert "--env-file" in up and "--wait" in up and "up" in up
    assert up[up.index("--project-name") + 1] == "inventory-openmetadata"


# ---- Polaris reader -----------------------------------------------------------------------------------------------


class _StartupError(RuntimeError):
    pass


class _ReaderClient:
    """Records calls; the reader token can list namespaces and, if told to, also (wrongly) create one."""

    def __init__(self, allow_write: bool = False, existing: bool = False, delete_status: int = 204) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        self.token = ""
        self.allow_write = allow_write
        self.existing = existing
        self.delete_status = delete_status

    def request(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        """Answer like Polaris: the reader may list but not create."""
        self.calls.append((method, path, body))
        if method == "DELETE":
            return self.delete_status, None
        if method == "GET" and path.endswith("/namespaces"):
            return 200, {"namespaces": [["bronze"], ["gold"], ["silver"]]}
        if method == "POST" and path.endswith("/namespaces"):
            return (200, {}) if self.allow_write else (403, None)
        if method == "GET" and path.endswith("/principals/openmetadata_reader"):
            return 200, {"clientId": "0123456789abcdef"}
        if method == "GET":
            return (200, {}) if self.existing else (404, None)
        return (200 if path.endswith("/reset") else 201), {}

    def expect(self, method: str, path: str, statuses: set[int], body: Any = None) -> Any:
        """Fail like the start script's client on an unexpected status."""
        status, data = self.request(method, path, body)
        if status not in statuses:
            raise _StartupError(f"{method} {path} returned HTTP {status}.")
        return data


def _helpers() -> dict[str, Any]:
    """The subset of the start script's globals that the reader uses."""

    def authenticate(client: _ReaderClient, client_id: str, _secret: str, role: str) -> None:
        client.token = f"{client_id}:{role}"
        client.calls.append(("AUTH", role, None))

    return {"CATALOG": "inventory_v2", "_authenticate": authenticate, "StartupError": _StartupError}


def test_reader_gets_exactly_the_read_privileges_on_one_catalog() -> None:
    """Five read privileges, a caller-chosen secret and no content or management right."""
    client = _ReaderClient()
    client_id = polaris_reader.create_reader(client, _helpers(), SECRET)
    assert client_id == "0123456789abcdef"
    sent = {(method, path): body for method, path, body in client.calls if method != "GET"}
    assert sent[("POST", "/api/management/v1/principals/openmetadata_reader/reset")] == {
        "clientId": "0123456789abcdef",
        "clientSecret": SECRET,
    }
    grants = [b["grant"]["privilege"] for m, p, b in client.calls if p.endswith("/openmetadata_reader/grants")]
    assert grants == list(polaris_reader.PRIVILEGES)
    assert all("MANAGE" not in privilege and "WRITE" not in privilege for privilege in grants)
    assert sent[("PUT", "/api/management/v1/principal-roles/openmetadata_reader_role/catalog-roles/inventory_v2")] == {
        "catalogRole": {"name": "openmetadata_reader"}
    }


def test_existing_reader_is_not_recreated() -> None:
    """A rerun reuses the principal and roles instead of posting duplicates."""
    client = _ReaderClient(existing=True)
    polaris_reader.create_reader(client, _helpers(), SECRET)
    assert not [call for call in client.calls if call[0] == "POST" and not call[1].endswith("/reset")]


def test_reader_secret_format_is_enforced() -> None:
    """A short or empty secret is refused before any Polaris call."""
    client = _ReaderClient()
    with pytest.raises(polaris_reader.ReaderError):
        polaris_reader.create_reader(client, _helpers(), "short")
    assert not client.calls


def test_verification_proves_read_only_and_fails_when_writes_succeed() -> None:
    """The check authenticates as the reader, lists namespaces and treats a successful write as a defect."""
    ok = polaris_reader.verify_reader(_ReaderClient(), _helpers(), "0123456789abcdef", SECRET)
    assert ok == {"list_status": 200, "namespaces": ["bronze", "gold", "silver"], "write_probe_status": 403}
    with pytest.raises(polaris_reader.ReaderError, match="too broad"):
        polaris_reader.verify_reader(_ReaderClient(allow_write=True), _helpers(), "0123456789abcdef", SECRET)


def test_delete_removes_principal_and_both_roles_and_tolerates_absence() -> None:
    """Teardown is idempotent."""
    client = _ReaderClient()
    polaris_reader.delete_reader(client, _helpers())
    assert [path.rsplit("/", 2)[-2:] for method, path, _ in client.calls if method == "DELETE"] == [
        ["principals", "openmetadata_reader"],
        ["principal-roles", "openmetadata_reader_role"],
        ["catalog-roles", "openmetadata_reader"],
    ]
    polaris_reader.delete_reader(_ReaderClient(delete_status=404), _helpers())


# ---- Lab driver ---------------------------------------------------------------------------------------------------


_PUBLIC_PEM = "-----BEGIN PUBLIC KEY-----\nMIIBojANBgkqhkiG9w0BAQEFAAOCAY8A\n-----END PUBLIC KEY-----\n"
_PUBLIC_B64 = base64.b64encode(_PUBLIC_PEM.encode("ascii")).decode("ascii")
_SEALED_B64 = base64.b64encode(bytes(range(256)) + bytes(128)).decode("ascii")


class _Az:
    """Fake Azure CLI: records every call and answers the few read-only ones the driver makes."""

    def __init__(
        self,
        what_if: dict | None = None,
        tags: dict | None = None,
        nics: list | None = None,
        resources: dict | None = None,
    ) -> None:
        self.calls: list[list[str]] = []
        self.nics = nics or []
        self.resources = resources or {}
        self.what_if = what_if or {"changes": []}
        self.tags = tags or {"managedBy": "fabric-private-s3-medallion-demo", "labId": "abc"}
        self.runs: dict[str, dict] = {  # Run Command instance views by name; the Polaris steps share a default
            "om-s3-reader-key": {"exitCode": 0, "output": f"public-key:{_PUBLIC_B64}\n"},
            "om-s3-reader-seal": {"exitCode": 0, "output": f"sealed:{_SEALED_B64}\n"},
            "om-s3-reader-credential": {"exitCode": 0, "output": "s3-credential-installed\n"},
            "om-s3-reader-cleanup": {"exitCode": 0, "output": "s3-credential-removed\n"},
        }

    def __call__(self, args: list[str]) -> str:
        self.calls.append(args)
        if args[:2] == ["group", "show"]:
            return json.dumps(self.tags)
        if "what-if" in args:
            return json.dumps(self.what_if)
        if args[:3] == ["network", "nic", "list"]:
            return json.dumps(self.nics)
        if args[:2] == ["resource", "list"]:
            return json.dumps(self.resources.get(args[args.index("--name") + 1], []))
        if args[:3] == ["vm", "run-command", "show"]:
            name = args[args.index("--run-command-name") + 1]
            return json.dumps(
                self.runs.get(name) or
                {"exitCode": 0, "output": "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"
                 + json.dumps({"principal": "openmetadata_reader", "client_id": "cid", "list_status": 200,
                               "namespaces": ["bronze"], "write_probe_status": 403}) + "\n"}
            )  # fmt: skip
        return ""

    def mutating(self) -> list[list[str]]:
        """Calls that are not one of the known read-only commands."""
        reads = (
            ["group", "show"],
            ["vm", "list"],
            ["network", "nsg", "rule", "list"],
            ["network", "nic", "list"],
            ["resource", "list"],
            ["vm", "run-command", "show"],
            ["deployment", "group", "what-if"],
        )
        return [c for c in self.calls if not any(c[: len(read)] == read for read in reads)]

    def run_commands(self) -> dict[str, list[str]]:
        """Every Run Command created, by name (each name is used once per driver call)."""
        return {c[c.index("--run-command-name") + 1]: c for c in self.calls if c[:3] == ["vm", "run-command", "create"]}


def _changes(*items: tuple[str, str]) -> dict:
    return {
        "changes": [{"resourceId": f"/subscriptions/x/providers/p/{name}", "changeType": kind} for name, kind in items]
    }


def test_every_command_is_a_plan_without_confirm(config_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Without --confirm nothing mutates: no deployment, VM start, NSG change, Run Command or delete."""
    created = _changes(("inventory-om", "Create"), ("inventory-om-nic", "Create"), ("inventory-om-nsg", "Create"))
    for argv in (
        ["deploy"],
        ["storage-vm", "start"],
        ["storage-vm", "stop"],
        ["nsg-rule", "add"],
        ["nsg-rule", "remove"],
        ["reader", "create"],
        ["reader", "delete"],
    ):
        fake = _Az(what_if=created)
        assert openmetadata_lab.main([*argv, "--config", str(config_file)], fake) == 0
        assert not fake.mutating(), argv
    assert "Plan only" in capsys.readouterr().out


def test_deploy_refuses_anything_but_creating_the_three_new_resources(config_file: Path) -> None:
    """A what-if that would modify an existing lab resource stops the command before the deployment."""
    risky = _Az(what_if=_changes(("inventory-om", "Create"), ("inventory-minio-nsg", "Modify")))
    assert openmetadata_lab.main(["deploy", "--config", str(config_file), "--confirm"], risky) == 1
    assert not [c for c in risky.calls if c[:3] == ["deployment", "group", "create"]]
    safe = _Az(
        what_if=_changes(("inventory-om", "Create"), ("inventory-om-nic", "Create"), ("inventory-om-nsg", "Create"))
    )
    assert openmetadata_lab.main(["deploy", "--config", str(config_file), "--confirm"], safe) == 0
    assert [c for c in safe.calls if c[:3] == ["deployment", "group", "create"]]


def test_deploy_tolerates_untouched_neighbours_but_not_an_ignored_new_resource(config_file: Path) -> None:
    """Incremental what-if lists unrelated lab resources as Ignore; that is fine, a pre-existing OM name is not."""
    neighbours = [("inventory-gateway-os", "Ignore"), ("inventory-minio", "Ignore")]
    creates = [("inventory-om", "Create"), ("inventory-om-nic", "Create"), ("inventory-om-nsg", "Create")]
    ok = _Az(what_if=_changes(*creates, *neighbours))
    assert openmetadata_lab.main(["deploy", "--config", str(config_file), "--confirm"], ok) == 0
    clash = _Az(what_if=_changes(("inventory-om", "Ignore")))
    assert openmetadata_lab.main(["deploy", "--config", str(config_file), "--confirm"], clash) == 1
    assert not [c for c in clash.calls if c[:3] == ["deployment", "group", "create"]]


def test_foreign_resource_group_is_refused(config_file: Path) -> None:
    """The ownership tags must match before anything else happens."""
    other = _Az(tags={"managedBy": "someone-else", "labId": "abc"})
    assert openmetadata_lab.main(["storage-vm", "start", "--config", str(config_file), "--confirm"], other) == 1
    assert not other.mutating()


def test_confirmed_storage_and_nsg_commands_target_only_the_expected_resources(config_file: Path) -> None:
    """Stop means deallocate (billing stops) and the NSG rule is scoped to one source and two ports."""
    fake = _Az()
    openmetadata_lab.main(["storage-vm", "stop", "--config", str(config_file), "--confirm"], fake)
    assert fake.calls[-1][:2] == ["vm", "deallocate"] and "inventory-minio" in fake.calls[-1]
    openmetadata_lab.main(["nsg-rule", "add", "--config", str(config_file), "--confirm"], fake)
    rule = fake.calls[-1]
    assert rule[rule.index("--source-address-prefixes") + 1] == "10.76.1.7"
    assert rule[rule.index("--destination-port-ranges") + 1 : rule.index("--destination-port-ranges") + 3] == [
        "8181",
        "9000",
    ]
    assert rule[rule.index("--nsg-name") + 1] == "inventory-minio-nsg" and rule[rule.index("--priority") + 1] == "120"


def test_reader_secret_travels_only_as_a_protected_parameter(
    config_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The secret is never a plain parameter, script text or printed output; Run Command resources are removed."""
    fake = _Az()
    assert openmetadata_lab.main(["reader", "create", "--config", str(config_file), "--confirm"], fake) == 0
    creates = [c for c in fake.calls if c[:3] == ["vm", "run-command", "create"] and "--protected-parameters" in c]
    assert [c[c.index("--run-command-name") + 1] for c in creates] == ["om-reader-create", "om-reader-credential"]
    for command in creates:
        secret = command[command.index("--protected-parameters") + 1].split("=", 1)[1]
        assert len(secret) >= 32
        assert not any(
            secret in part for part in command if part is not command[command.index("--protected-parameters") + 1]
        )
        assert secret not in capsys.readouterr().out
    assert len([c for c in fake.calls if c[:3] == ["vm", "run-command", "delete"]]) == 5
    credential_script = creates[1][creates[1].index("--script") + 1]
    assert "chmod 0600 /etc/inventory-openmetadata/polaris-reader.json" in credential_script


def _param(command: list[str], key: str) -> str:
    """The value of one plain Run Command parameter."""
    values = [part.split("=", 1)[1] for part in command if part.startswith(f"{key}=")]
    assert len(values) == 1, (key, command)
    return values[0]


def test_s3_reader_secret_is_sealed_on_the_storage_vm_and_unsealed_only_on_vm3(
    config_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """VM 3 makes a one-time key, the storage VM seals the Key Vault secret to it, VM 3 unseals it into a 0600 file."""
    fake = _Az()
    assert openmetadata_lab.main(["reader", "create", "--config", str(config_file), "--confirm"], fake) == 0
    runs = fake.run_commands()
    assert list(runs)[2:] == ["om-s3-reader-key", "om-s3-reader-seal", "om-s3-reader-credential"]
    key, seal, place = runs["om-s3-reader-key"], runs["om-s3-reader-seal"], runs["om-s3-reader-credential"]
    assert [c[c.index("--vm-name") + 1] for c in (key, seal, place)] == [
        "inventory-om",
        "inventory-minio",
        "inventory-om",
    ]
    for command in (key, seal, place):
        assert "--protected-parameters" not in command  # only a public key and ciphertext ever travel
    assert _param(seal, "OM_PUBLIC_KEY_B64") == _PUBLIC_B64
    assert _param(place, "SEALED_B64") == _SEALED_B64
    assert _param(place, "S3_ACCESS_KEY") == "inventory-reader"
    assert _param(place, "S3_ENDPOINT") == "https://s3.example.com:9000"
    seal_script = seal[seal.index("--script") + 1]
    assert "/secrets/inventory-s3-reader-secret-key?api-version=7.4" in seal_script
    assert '"rsa_padding_mode:oaep"' in seal_script and '"-encrypt", "-pubin"' in seal_script
    place_script = place[place.index("--script") + 1]
    assert "trap 'rm -rf /run/inventory-openmetadata-s3-exchange' EXIT" in place_script
    assert "pkeyutl -decrypt" in place_script and "0o600" in place_script
    assert 'os.replace(temporary, "/etc/inventory-openmetadata/s3-reader.json")' in place_script
    assert "-----BEGIN PUBLIC KEY-----" in base64.b64decode(_param(seal, "OM_PUBLIC_KEY_B64")).decode()
    out = capsys.readouterr().out
    assert "s3-credential-installed: /etc/inventory-openmetadata/s3-reader.json" in out
    assert _SEALED_B64 not in out
    assert "om-s3-reader-cleanup" not in runs
    assert len([c for c in fake.calls if c[:3] == ["vm", "run-command", "delete"]]) == len(runs)


@pytest.mark.parametrize(
    ("step", "view", "message"),
    [
        ("om-s3-reader-key", {"exitCode": 1, "error": "openssl: not found"}, "one-time key"),
        ("om-s3-reader-key", {"exitCode": 0, "output": "public-key:not base64!\n"}, "malformed public key"),
        (
            "om-s3-reader-key",
            {"exitCode": 0, "output": "public-key:" + base64.b64encode(b"-----BEGIN PRIVATE KEY-----\n").decode()},
            "other than a public key",
        ),
        ("om-s3-reader-seal", {"exitCode": 1, "error": "Reading the S3 reader secret failed: HTTP 403."}, "HTTP 403"),
        ("om-s3-reader-seal", {"exitCode": 0, "output": "sealed:" + base64.b64encode(bytes(256)).decode()}, "256"),
        ("om-s3-reader-seal", {"exitCode": 0, "output": "nothing\n"}, "no sealed line"),
        ("om-s3-reader-credential", {"exitCode": 1, "error": "Could not unseal"}, "Could not unseal"),
        ("om-s3-reader-credential", {"exitCode": 0, "output": "\n"}, "Installing the S3 reader credential"),
    ],
)
def test_failed_s3_staging_stops_and_drops_the_one_time_key(
    config_file: Path, capsys: pytest.CaptureFixture[str], step: str, view: dict, message: str
) -> None:
    """Any failed or implausible step ends reader create with exit 1, skips later steps and removes the one-time key."""
    fake = _Az()
    fake.runs[step] = view
    assert openmetadata_lab.main(["reader", "create", "--config", str(config_file), "--confirm"], fake) == 1
    assert message in capsys.readouterr().err
    runs = fake.run_commands()
    order = ["om-s3-reader-key", "om-s3-reader-seal", "om-s3-reader-credential"]
    assert [name for name in order if name in runs] == order[: order.index(step) + 1]
    cleanup = runs["om-s3-reader-cleanup"]
    assert cleanup[cleanup.index("--vm-name") + 1] == "inventory-om"
    script = cleanup[cleanup.index("--script") + 1]
    assert "rm -rf /run/inventory-openmetadata-s3-exchange" in script
    assert "s3-reader.json" not in script  # a failed refresh leaves a previously staged credential alone
    assert "polaris-reader.json" not in script


def test_reader_delete_also_removes_the_s3_reader_credential(config_file: Path) -> None:
    """Teardown of the reader removes both credentials; a failed removal is an error, not a silent success."""
    fake = _Az()
    assert openmetadata_lab.main(["reader", "delete", "--config", str(config_file), "--confirm"], fake) == 0
    runs = fake.run_commands()
    assert list(runs) == ["om-reader-delete", "om-s3-reader-cleanup"]
    script = runs["om-s3-reader-cleanup"][runs["om-s3-reader-cleanup"].index("--script") + 1]
    assert "rm -f /etc/inventory-openmetadata/s3-reader.json" in script
    assert script.splitlines()[-2].endswith(" /etc/inventory-openmetadata/polaris-reader.json")  # on the same rm -f
    failing = _Az()
    failing.runs["om-s3-reader-cleanup"] = {"exitCode": 1, "error": "rm: cannot remove"}
    assert openmetadata_lab.main(["reader", "delete", "--config", str(config_file), "--confirm"], failing) == 1


def test_reader_plan_names_the_s3_credential(config_file: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """The plan says what create stages and where its secret comes from, and what delete removes."""
    openmetadata_lab.main(["reader", "create", "--config", str(config_file)], _Az())
    plan = capsys.readouterr().out
    assert "inventory-reader" in plan and "inventory-s3-reader-secret-key" in plan and "s3-reader.json" in plan
    openmetadata_lab.main(["reader", "delete", "--config", str(config_file)], _Az())
    assert (
        "remove the S3 reader credential /etc/inventory-openmetadata/s3-reader.json "
        "and /etc/inventory-openmetadata/polaris-reader.json" in capsys.readouterr().out
    )


class _Response(io.BytesIO):
    """A urllib response body."""


def _run_seal_program(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    monkeypatch: pytest.MonkeyPatch,
    vault: Any,
    openssl: Any,
    *,
    vault_url: str = "https://kv-abc.vault.azure.net/",
    handlers: list[Any] | None = None,
    public_key: str = "/work/om.pub",
) -> list[tuple[str, dict]]:
    """Execute the storage VM's seal program with fake IMDS, Key Vault, systemctl and openssl."""
    requests: list[tuple[str, dict]] = []

    class Opener:  # pylint: disable=too-few-public-methods
        """Answers IMDS with a token and Key Vault with `vault`."""

        def open(self, request: urllib.request.Request, timeout: int) -> _Response:
            """Record the request and answer it."""
            assert timeout == 30
            requests.append((request.full_url, dict(request.header_items())))
            if urlsplit(request.full_url).hostname == "169.254.169.254":
                return _Response(json.dumps({"access_token": "imds-token"}).encode())
            return vault(request)

    def fake_run(command: list[str], **kwargs: Any) -> types.SimpleNamespace:
        if command[0] == "systemctl":
            return types.SimpleNamespace(stdout=f"A=1 RUSTFS_VAULT_URL={vault_url} B=2\n")
        return openssl(command, **kwargs)

    def build_opener(*built: Any) -> Opener:
        if handlers is not None:
            handlers.extend(built)
        return Opener()

    monkeypatch.setattr(urllib.request, "build_opener", build_opener)
    monkeypatch.setattr(subprocess, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["seal.py", public_key])
    program = compile(openmetadata_lab._SEAL_PROGRAM, "seal.py", "exec")  # pylint: disable=protected-access
    exec(program, {"__name__": "__main__"})  # pylint: disable=exec-used
    return requests


def test_seal_program_hands_the_secret_to_openssl_only_on_stdin(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The secret is read with the VM identity, given to openssl on stdin and only its ciphertext is printed."""
    seen: list[tuple[list[str], dict]] = []

    def openssl(command: list[str], **kwargs: Any) -> types.SimpleNamespace:
        seen.append((command, kwargs))
        return types.SimpleNamespace(stdout=b"\x07" * 384)

    def vault(_request: urllib.request.Request) -> _Response:
        return _Response(json.dumps({"value": SECRET}).encode())

    requests = _run_seal_program(monkeypatch, vault, openssl)
    assert requests[1][0] == "https://kv-abc.vault.azure.net/secrets/inventory-s3-reader-secret-key?api-version=7.4"
    assert requests[1][1]["Authorization"] == "Bearer imds-token"
    assert len(seen) == 1
    command, kwargs = seen[0]
    assert command[:5] == ["openssl", "pkeyutl", "-encrypt", "-pubin", "-inkey"]
    assert not any(SECRET in part for part in command), "the secret is never an argument"
    assert kwargs["input"] == SECRET.encode()
    out = capsys.readouterr()
    assert out.out == "sealed:" + base64.b64encode(b"\x07" * 384).decode() + "\n"
    assert SECRET not in out.out + out.err


@pytest.mark.parametrize("failure", ["vault-403", "openssl", "too-long"])
def test_seal_program_errors_name_no_value(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], failure: str
) -> None:
    """Whatever fails, the exit message carries neither the secret nor the identity token."""

    def openssl(command: list[str], **_kwargs: Any) -> types.SimpleNamespace:
        if failure == "openssl":
            raise subprocess.CalledProcessError(1, command, output=SECRET.encode(), stderr=SECRET.encode())
        return types.SimpleNamespace(stdout=b"\x07" * 384)

    def vault(request: urllib.request.Request) -> _Response:
        if failure == "vault-403":
            raise urllib.error.HTTPError(request.full_url, 403, "Forbidden " + SECRET, {}, None)  # type: ignore[arg-type]
        return _Response(json.dumps({"value": SECRET * (10 if failure == "too-long" else 1)}).encode())

    with pytest.raises(SystemExit) as raised:
        _run_seal_program(monkeypatch, vault, openssl)
    message = str(raised.value.code)
    assert {"vault-403": "HTTP 403", "openssl": "CalledProcessError", "too-long": "too long"}[failure] in message
    out = capsys.readouterr()
    for text in (message, out.out, out.err):
        assert SECRET not in text and "imds-token" not in text


def _fake_vault(_request: urllib.request.Request) -> _Response:
    return _Response(json.dumps({"value": SECRET}).encode())


def _no_openssl(_command: list[str], **_kwargs: Any) -> types.SimpleNamespace:
    return types.SimpleNamespace(stdout=b"\x07" * 384)


def test_seal_program_uses_no_proxy_and_follows_no_redirect(monkeypatch: pytest.MonkeyPatch) -> None:
    """The bearer token and the secret must not leave through an environment proxy or a redirect."""
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.invalid:3128")
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:3128")
    handlers: list[Any] = []
    _run_seal_program(monkeypatch, _fake_vault, _no_openssl, handlers=handlers)
    proxies = [h for h in handlers if isinstance(h, urllib.request.ProxyHandler)]
    redirects = [h for h in handlers if isinstance(h, urllib.request.HTTPRedirectHandler)]
    assert len(proxies) == len(redirects) == 2, "one of each for the token request and for the secret request"
    assert all(h.proxies == {} for h in proxies)
    request = urllib.request.Request("https://kv-abc.vault.azure.net/")
    for redirect in redirects:
        assert redirect.redirect_request(request, None, 302, "Found", {}, "https://evil.example/") is None


@pytest.mark.parametrize(
    "vault_url",
    [
        "https://evil.example.com",
        "https://kv-abc.vault.azure.net.evil.example.com",
        "https://evilvault.azure.net",
        "http://kv-abc.vault.azure.net",
    ],
)
def test_seal_program_refuses_a_vault_that_is_not_an_azure_https_vault(
    monkeypatch: pytest.MonkeyPatch, vault_url: str
) -> None:
    """RUSTFS_VAULT_URL is only trusted when it is an https URL on .vault.azure.net; no secret request is made."""
    requests = []

    def vault(request: urllib.request.Request) -> _Response:
        requests.append(request.full_url)
        return _fake_vault(request)

    with pytest.raises(SystemExit, match="names no Azure Key Vault"):
        _run_seal_program(monkeypatch, vault, _no_openssl, vault_url=vault_url)
    assert not requests


@pytest.mark.parametrize(
    ("pem", "message"),
    [
        ("not a key", "other than a public key"),
        ("-----BEGIN PUBLIC KEY-----\nAAAA\n-----BEGIN PRIVATE KEY-----\nBBBB\n", "other than a public key"),
    ],
)
def test_only_a_public_key_is_sent_to_the_storage_vm(pem: str, message: str) -> None:
    """The key the storage VM seals against must start like a public key and must not also hold a private one."""
    encoded = base64.b64encode(pem.encode()).decode()
    with pytest.raises(openmetadata_lab.LabError, match=message):
        openmetadata_lab._public_key(encoded)  # pylint: disable=protected-access
    good = base64.b64encode(b"-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n").decode()
    assert openmetadata_lab._public_key(good) == good  # pylint: disable=protected-access


def _git_bash() -> str | None:
    """A POSIX shell with openssl and base64 for the round trip; on Windows only Git's bash, never the WSL launcher."""
    found = shutil.which("bash")
    if not found or "system32" in found.lower():
        return None
    probe = subprocess.run([found, "-c", "command -v openssl base64"], capture_output=True, text=True, check=False)
    return found if probe.returncode == 0 else None


@pytest.mark.skipif(_git_bash() is None, reason="the round trip needs a bash with openssl and base64")
# pylint: disable-next=too-many-locals
def test_sealed_secret_round_trips_through_the_generated_programs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Run the real scripts: key pair on VM 3, seal on the storage VM, unseal on VM 3 (catches an OAEP mismatch)."""
    bash = _git_bash() or ""
    exchange = (tmp_path / "exchange").as_posix()
    reader_file = (tmp_path / "s3-reader.json").as_posix()
    etc = (tmp_path / "etc").as_posix()

    def localized(script: str) -> str:
        return (
            script.replace(openmetadata_lab.S3_EXCHANGE_DIR, exchange)
            .replace(openmetadata_lab.S3_READER_FILE, reader_file)
            .replace("/etc/inventory-openmetadata", etc)
            .replace("python3 ", f'"{Path(sys.executable).as_posix()}" ')
        )

    def bash_run(script: str, **env: str) -> str:
        done = subprocess.run(
            [bash, "-c", script], capture_output=True, text=True, check=True, env={**os.environ, **env}
        )
        return done.stdout

    (tmp_path / "exchange").mkdir()
    (tmp_path / "exchange" / "stale.txt").write_text("left over", encoding="ascii")
    out = bash_run(localized(openmetadata_lab.om_s3_keypair_script()))
    assert not (tmp_path / "exchange" / "stale.txt").exists(), "the key pair script starts from an empty folder"
    public_b64 = out.strip().split("public-key:", 1)[1]
    public_key = tmp_path / "om.pub"
    public_key.write_bytes(base64.b64decode(public_b64))
    assert (tmp_path / "exchange" / "key.pem").is_file()

    real_run = subprocess.run

    def real_openssl(command: list[str], **kwargs: Any) -> Any:
        return real_run(command, **kwargs)  # pylint: disable=subprocess-run-check

    _run_seal_program(monkeypatch, _fake_vault, real_openssl, public_key=str(public_key))
    sealed = capsys.readouterr().out.strip().split("sealed:", 1)[1]
    assert len(base64.b64decode(sealed)) == openmetadata_lab.SEALED_BYTES
    unsealed = localized(openmetadata_lab.om_s3_credential_script())
    bash_run(
        unsealed,
        SEALED_B64=sealed,
        S3_ACCESS_KEY="inventory-reader",
        S3_ENDPOINT="https://s3.example.com:9000",
        S3_BUCKET="fabric-inventory-demo",
        S3_REGION="us-east-1",
    )
    assert json.loads(Path(reader_file).read_text(encoding="utf-8"))["secret_access_key"] == SECRET
    assert not (tmp_path / "exchange").exists(), "the one-time key is removed after unsealing"


def test_write_program_stores_the_credential_atomically(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """VM 3's writer turns the unsealed secret on stdin into a 0600 JSON file, silently; empty input is refused."""
    target = tmp_path / "s3-reader.json"
    program = openmetadata_lab._WRITE_PROGRAM.replace(  # pylint: disable=protected-access
        openmetadata_lab.S3_READER_FILE, target.as_posix()
    )
    environment = {"S3_ACCESS_KEY": "inventory-reader", "S3_ENDPOINT": "https://s3.example.com:9000"}
    for key, value in {**environment, "S3_BUCKET": "fabric-inventory-demo", "S3_REGION": "us-east-1"}.items():
        monkeypatch.setenv(key, value)
    modes: list[int] = []
    real_open, real_chmod = os.open, os.chmod

    def recording_open(path: Any, flags: int, mode: int = 0o777, **kwargs: Any) -> int:
        modes.append(mode)
        return real_open(path, flags, mode, **kwargs)

    def recording_chmod(path: Any, mode: int, **kwargs: Any) -> None:
        modes.append(mode)
        real_chmod(path, mode, **kwargs)

    monkeypatch.setattr(os, "open", recording_open)
    monkeypatch.setattr(os, "chmod", recording_chmod)
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(buffer=io.BytesIO(SECRET.encode())))
    exec(compile(program, "write.py", "exec"), {"__name__": "__main__"})  # pylint: disable=exec-used
    assert modes == [0o600, 0o600], "created and kept owner-only, also where the OS ignores mode bits"
    out = capsys.readouterr()
    assert SECRET not in out.out + out.err
    assert json.loads(target.read_text(encoding="utf-8")) == {
        "access_key_id": "inventory-reader",
        "secret_access_key": SECRET,
        "endpoint": "https://s3.example.com:9000",
        "bucket": "fabric-inventory-demo",
        "region": "us-east-1",
    }
    assert not (tmp_path / "s3-reader.json.tmp").exists()
    if os.name != "nt":
        assert stat.S_IMODE(target.stat().st_mode) == 0o600
    monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(buffer=io.BytesIO(b"")))
    with pytest.raises(SystemExit, match="Could not unseal"):
        exec(compile(program, "write.py", "exec"), {"__name__": "__main__"})  # pylint: disable=exec-used


def test_reader_output_parser_rejects_truncated_or_key_bearing_output() -> None:
    """Run Command keeps only 4 KB; a cut-off result or anything resembling a private key is refused."""
    good = '-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n{"client_id": "cid"}\n'
    result, pem = openmetadata_lab.parse_reader_output(good)
    assert result == {"client_id": "cid"} and pem.startswith("-----BEGIN CERTIFICATE-----")
    with pytest.raises(openmetadata_lab.LabError, match="truncated"):
        openmetadata_lab.parse_reader_output('-----BEGIN CERTIFICATE-----\n{"client_id": ')
    with pytest.raises(openmetadata_lab.LabError, match="public CA"):
        openmetadata_lab.parse_reader_output("-----BEGIN PRIVATE KEY-----\n{}\n")


def test_deployment_parameters_accept_only_a_public_key(tmp_path: Path, config_file: Path) -> None:
    """A private key pasted into the public-key slot is refused before it reaches an ARM parameters file."""
    config = openmetadata_lab.load_config(config_file)
    path = openmetadata_lab.deployment_parameters(config, tmp_path / "out")
    assert json.loads(path.read_text(encoding="utf-8"))["parameters"]["omIp"]["value"] == "10.76.1.7"
    Path(config["ssh_public_key_file"]).write_text("-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n", encoding="ascii")
    with pytest.raises(openmetadata_lab.LabError):
        openmetadata_lab.deployment_parameters(config, tmp_path / "out2")


def test_azure_cli_starts_the_bundled_python_on_windows(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """az.cmd would run through cmd.exe, which mangles multi-line scripts; the bundled Python takes them intact."""
    (tmp_path / "wbin").mkdir()
    (tmp_path / "wbin" / "az.cmd").write_text("", encoding="ascii")
    (tmp_path / "python.exe").write_text("", encoding="ascii")
    monkeypatch.setattr(openmetadata_lab.shutil, "which", lambda name: str(tmp_path / "wbin" / f"{name}.cmd"))
    monkeypatch.setattr(openmetadata_lab, "os", types.SimpleNamespace(name="nt"))
    assert openmetadata_lab._azure_cli() == [  # pylint: disable=protected-access
        str((tmp_path / "python.exe").resolve()),
        "-IBm",
        "azure.cli",
    ]
    (tmp_path / "python.exe").unlink()
    with pytest.raises(openmetadata_lab.LabError):
        openmetadata_lab._azure_cli()  # pylint: disable=protected-access


def test_deploy_refuses_an_address_another_nic_already_holds(config_file: Path) -> None:
    """Measured: what-if passed while 10.76.1.7's neighbour .6 belonged to a Key Vault private endpoint."""
    taken = [
        {"name": "inventory-vault-private-endpoint.nic.x", "ipConfigurations": [{"privateIPAddress": "10.76.1.7"}]}
    ]
    fake = _Az(what_if=_changes(("inventory-om", "Create")), nics=taken)
    assert openmetadata_lab.main(["deploy", "--config", str(config_file), "--confirm"], fake) == 1
    assert not fake.mutating()
    own = [{"name": "inventory-om-nic", "ipConfigurations": [{"privateIPAddress": "10.76.1.7"}]}]
    assert openmetadata_lab.main(["deploy", "--config", str(config_file)], _Az(what_if=_changes(), nics=own)) == 0


def test_teardown_skips_absent_resources_and_refuses_untagged_ones(config_file: Path) -> None:
    """A failed deployment may leave only the NSG; it is removed, and nothing without the purpose tag ever is."""
    tagged = {"tags": {"purpose": "v2.4-openmetadata"}}
    partial = _Az(resources={"inventory-om-nsg": [tagged]})
    assert openmetadata_lab.main(["teardown", "--config", str(config_file)], partial) == 0
    assert not partial.mutating()
    assert openmetadata_lab.main(["teardown", "--config", str(config_file), "--confirm"], partial) == 0
    deletes = [c for c in partial.calls if c[:2] == ["resource", "delete"]]
    assert [c[c.index("--name") + 1] for c in deletes] == ["inventory-om-nsg"]
    foreign = _Az(resources={"inventory-om": [{"tags": {"purpose": "other"}}]})
    assert openmetadata_lab.main(["teardown", "--config", str(config_file), "--confirm"], foreign) == 1
    assert not foreign.mutating()


def test_probe_wrapper_pipes_probe_and_credential_without_writing_either_to_disk() -> None:
    """The probe runs from stdin inside the container; the reader JSON travels as an environment variable only."""
    script = openmetadata_lab.probe_script()
    assert script.count("__PROBE__") == 2 and script.count("__INSPECT__") == 2
    assert "docker exec -i -e POLARIS_READER_JSON -e POLARIS_FQDN" in script
    assert "cat >" not in script and "tee " not in script
    compile(openmetadata_lab.PROBE_SCRIPT.read_text(encoding="utf-8"), "polaris_probe.py", "exec")
    assert "client_secret" not in script.split("__PROBE__")[0]


def test_every_command_including_probe_is_a_plan_without_confirm(config_file: Path) -> None:
    """The probe creates a Run Command resource on the OpenMetadata VM, so it also needs --confirm."""
    fake = _Az()
    assert openmetadata_lab.main(["probe", "--config", str(config_file)], fake) == 0
    assert not fake.mutating()

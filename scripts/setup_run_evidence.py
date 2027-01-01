"""
purpose: Apply, remove or inspect the v2.5 run-evidence identity on the dedicated lab: an Entra app whose app role lets
         Fabric notebooks exchange an Entra token for put-only RustFS STS credentials on run-evidence/, its two Key
         Vault secrets, and the RustFS OpenID provider and policies on the storage VM.
usage:   python -m scripts.setup_run_evidence status   --config <lab.json> --tenant-id <tenant> [<tunnel>]
         python -m scripts.setup_run_evidence apply    --config <lab.json> --tenant-id <tenant> <tunnel>
                [--rotate-secret] [--confirm]
         python -m scripts.setup_run_evidence teardown --config <lab.json> --tenant-id <tenant> <tunnel> [--confirm]
         <tunnel> is either --vault-tunnel-port <port> (an SSH forward to the vault that is already open, as in
         docs/setup.md), or --bastion-port <port> --ssh-key <private key> --known-hosts <file> [--local-port <port>]:
         the script then refreshes the VM's host key through Run Command and opens that forward itself with strict
         host-key checking. --ssh-key and --known-hosts default to $INVENTORY_LAB_SSH_KEY and
         $INVENTORY_LAB_KNOWN_HOSTS. Without --confirm, apply and teardown only print their plan.

The lab configuration is a lab.json file such as .cache/v24-om/lab.json (subscription_id, lab_id, location, s3_fqdn,
polaris_fqdn; resource_group, storage_vm and storage_ip are cross-checked when present). The Key Vault and the storage
VM are resolved and validated from Azure itself (rg-inventory-s3-<lab_id>, its single Key Vault, VM inventory-minio);
the deployment ownership record under .cache/ is not needed.

Prerequisites: az login to the lab tenant, an open Bastion tunnel to inventory-minio's SSH port (docs/setup.md,
"Terminal 1"), permission to create app registrations, Key Vault Secrets Officer on the lab vault.

Ordering: run this AFTER setup_rustfs (including its --polaris step) on a fresh lab. provision_rustfs.check_vault, used
by provision_rustfs and setup_rustfs, requires the vault to hold exactly their own secret names and no soft-deleted
secrets, so it refuses while run-evidence-writer or run-evidence-oidc exist or are soft-deleted. teardown therefore
deletes AND purges both secrets; run it before re-provisioning that vault.

The writer client secret lives 30 days. apply renews it when it is missing, foreign, unknown to the app or within 7
days of expiry (or with --rotate-secret), then removes the app's older writer secrets; rotate only while no notebook
is running. STS credentials already issued stay valid for up to their requested duration (900 s to 12 h) after a
secret, the role or the app is removed. Restarting RustFS briefly interrupts S3 and Polaris.

Every tenant or lab mutation is appended to .cache/v25-run-evidence/changes.log with its rollback.
"""

# pylint: disable=too-many-lines

from __future__ import annotations

import argparse
import base64
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, quote, urlencode, urlsplit
from urllib.request import ProxyHandler, Request, build_opener
import uuid

from infra import rustfs_start
from scripts.bind_notebook import ROOT, canonical_id
from scripts.deploy_lab import OWNER, _hostname
from scripts.openmetadata_lab import LabError, Runner
from scripts.openmetadata_lab import az as run_az
from scripts.provision_rustfs import POLARIS_PRINCIPAL_SECRET, _NoRedirect, _TunnelHandler
from scripts.setup_rustfs import MARKER, SETUP_NAMES, SafeArgumentParser, vm_output

GUID = rustfs_start.GUID
ROLE = "inventory-lab-run-evidence"
READER_POLICY = "inventory-lab-reader"
WRITER_SECRET = "run-evidence-writer"
OIDC_SECRET = rustfs_start.OIDC_SECRET
OUR_SECRETS = (OIDC_SECRET, WRITER_SECRET)
REQUIRED_SECRETS = {*SETUP_NAMES, POLARIS_PRINCIPAL_SECRET}
STORAGE_VM = "inventory-minio"
GRAPH = "https://graph.microsoft.com/v1.0/"
PASSWORD_PREFIX = "run-evidence-writer-"
SECRET_LIFETIME = timedelta(days=30)
RENEW_BEFORE = timedelta(days=7)
WORK_DIR = ROOT / ".cache" / "v25-run-evidence"
POLICY_DIR = ROOT / "infra" / "rustfs"
VAULT_SCOPE = "https://vault.azure.net"
PATH_PATTERN = r"[A-Za-z0-9_:\\/.-]+"
READER_V25_RESOURCES = (
    "arn:aws:s3:::fabric-inventory-demo/run-evidence",
    "arn:aws:s3:::fabric-inventory-demo/run-evidence/*",
)

Transport = Callable[[Request], tuple[int, bytes]]


@dataclass(frozen=True)
class Lab:
    """Validated, non-secret lab inputs from lab.json and --tenant-id."""

    subscription_id: str
    tenant_id: str
    lab_id: str
    location: str
    s3_fqdn: str
    storage_ip: str | None = None

    @property
    def resource_group(self) -> str:
        """The group derived from the lab id."""
        return f"rg-inventory-s3-{self.lab_id}"

    @property
    def app_name(self) -> str:
        """The Entra app registration's display name."""
        return f"inventory-run-evidence-writer-{self.lab_id[:8]}"

    @property
    def app_tags(self) -> list[str]:
        """Tags that mark an app registration as this lab's."""
        return [OWNER, f"labId-{self.lab_id}"]

    @property
    def issuer(self) -> str:
        """The Entra v2.0 issuer RustFS discovers."""
        return f"https://login.microsoftonline.com/{self.tenant_id}/v2.0"


@dataclass(frozen=True)
class Targets:
    """The lab vault and storage VM, as validated in Azure."""

    vault: str
    vault_url: str
    vm_id: str
    private_ip: str
    admin: str


@dataclass(frozen=True)
class Tunnel:
    """How the private vault is reached: an existing forward, or one this script opens over Bastion."""

    vault_port: int | None = None
    bastion_port: int | None = None
    ssh_key: Path | None = None
    known_hosts: Path | None = None
    local_port: int = 18443

    @property
    def configured(self) -> bool:
        """Whether any way to reach the vault was given."""
        return self.vault_port is not None or self.bastion_port is not None


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class Context:  # pylint: disable=too-many-instance-attributes
    """The lab plus every external dependency, injectable for offline tests."""

    lab: Lab
    tunnel: Tunnel = field(default_factory=Tunnel)
    run: Runner = run_az
    popen: Callable[..., Any] = subprocess.Popen
    sleep: Callable[[float], None] = time.sleep
    now: Callable[[], datetime] = _now
    transport: Callable[[int], Transport] | None = None
    work_dir: Path = WORK_DIR

    def az(self, *args: str) -> Any:
        """Run one subscription-pinned Azure CLI call and parse its JSON output."""
        output = self.run([*args, "--subscription", self.lab.subscription_id, "--output", "json"])
        try:
            return json.loads(output) if output.strip() else None
        except ValueError:
            raise LabError(f"az {' '.join(args[:2])} returned invalid JSON.") from None

    def record(self, action: str, rollback: str) -> None:
        """Append one mutation and its rollback to the change log."""
        self.work_dir.mkdir(parents=True, exist_ok=True)
        stamp = self.now().astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with (self.work_dir / "changes.log").open("a", encoding="utf-8") as stream:
            stream.write(f"{stamp} {action} | rollback: {rollback}\n")


def _guid(value: Any, label: str) -> str:
    if not isinstance(value, str) or re.fullmatch(GUID, value) is None:
        raise LabError(f"{label} is not a canonical lowercase GUID.")
    return value


def load_lab(path: Path, tenant_id: str) -> Lab:
    """Read the non-secret lab fields; the vault and VM come from Azure, not from local records."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise LabError("Cannot read the lab configuration.") from None
    if not isinstance(data, dict):
        raise LabError("The lab configuration must be a JSON object.")
    try:
        subscription = canonical_id(data.get("subscription_id"))
        s3_fqdn = _hostname(data, "s3_fqdn")
        _hostname(data, "polaris_fqdn")
    except (ValueError, TypeError):
        raise LabError("The lab configuration has an invalid subscription_id, s3_fqdn or polaris_fqdn.") from None
    lab_id = data.get("lab_id")
    location = data.get("location")
    if (
        not isinstance(lab_id, str)
        or re.fullmatch(r"[0-9a-f]{32}", lab_id) is None
        or lab_id == "0" * 32
        or not isinstance(location, str)
        or re.fullmatch(r"[a-z0-9]{2,30}", location) is None
    ):
        raise LabError("The lab configuration has an invalid lab_id or location.")
    storage_ip = data.get("storage_ip")
    if storage_ip is not None:
        try:
            storage_ip = str(ipaddress.IPv4Address(storage_ip))
        except ValueError:
            raise LabError("The lab configuration has an invalid storage_ip.") from None
    lab = Lab(subscription, _guid(tenant_id, "--tenant-id"), lab_id, location, s3_fqdn, storage_ip)
    if data.get("resource_group", lab.resource_group) != lab.resource_group or data.get("storage_vm", STORAGE_VM) != (
        STORAGE_VM
    ):
        raise LabError("The lab configuration names a different resource group or storage VM.")
    return lab


def _owned(item: Any, lab: Lab, expected_id: str) -> bool:
    tags = item.get("tags") if isinstance(item, dict) else None
    return (
        isinstance(item, dict)
        and str(item.get("id", "")).lower() == expected_id.lower()
        and isinstance(tags, dict)
        and tags.get("managedBy") == OWNER
        and tags.get("labId") == lab.lab_id
    )


def _check_vault(context: Context, group_id: str) -> tuple[str, str]:
    lab = context.lab
    vaults = context.az("keyvault", "list", "--resource-group", lab.resource_group)
    names = [item.get("name") for item in vaults if isinstance(item, dict)] if isinstance(vaults, list) else []
    if len(names) != 1 or not isinstance(names[0], str) or re.fullmatch(r"kv-[a-z0-9]{13}", names[0]) is None:
        raise LabError("The lab resource group must contain exactly one lab Key Vault.")
    name = names[0]
    vault = context.az("keyvault", "show", "--resource-group", lab.resource_group, "--name", name)
    properties = vault.get("properties") if isinstance(vault, dict) else None
    network = properties.get("networkAcls") if isinstance(properties, dict) else None
    if (  # pylint: disable=too-many-boolean-expressions
        not _owned(vault, lab, f"{group_id}/providers/Microsoft.KeyVault/vaults/{name}")
        or not isinstance(properties, dict)
        or properties.get("tenantId") != lab.tenant_id
        or properties.get("vaultUri") != f"https://{name}.vault.azure.net/"
        or properties.get("publicNetworkAccess") != "Disabled"
        or not isinstance(network, dict)
        or network.get("bypass") != "None"
        or network.get("defaultAction") != "Deny"
    ):
        raise LabError("The Key Vault is not this lab's private, owned vault in the expected tenant.")
    return name, f"https://{name}.vault.azure.net"


def _check_vm(context: Context, group_id: str) -> tuple[str, str, str]:
    lab = context.lab
    vm = context.az("vm", "show", "--resource-group", lab.resource_group, "--name", STORAGE_VM, "--show-details")
    expected = f"{group_id}/providers/Microsoft.Compute/virtualMachines/{STORAGE_VM}"
    profile = vm.get("osProfile") if isinstance(vm, dict) else None
    admin = profile.get("adminUsername") if isinstance(profile, dict) else None
    addresses = str(vm.get("privateIps", "")).split(",") if isinstance(vm, dict) else []
    if (  # pylint: disable=too-many-boolean-expressions
        not _owned(vm, lab, expected)
        or vm.get("powerState") != "VM running"
        or len(addresses) != 1
        or (lab.storage_ip is not None and addresses[0] != lab.storage_ip)
        or not isinstance(admin, str)
        or re.fullmatch(r"[a-z_][a-z0-9_-]{0,31}", admin) is None
    ):
        raise LabError("inventory-minio is not this lab's running, owned storage VM with one private address.")
    try:
        address = str(ipaddress.IPv4Address(addresses[0]))
    except ValueError:
        raise LabError("inventory-minio has an invalid private address.") from None
    return str(vm["id"]), address, admin


def resolve_targets(context: Context) -> Targets:
    """Read-only checks: the signed-in tenant and subscription, the owned group, its vault and storage VM."""
    lab = context.lab
    # az rest takes its Graph token from the ACTIVE account, so check that one rather than a pinned subscription.
    try:
        account = json.loads(context.run(["account", "show", "--output", "json"]))
    except ValueError:
        account = None
    if (
        not isinstance(account, dict)
        or account.get("id") != lab.subscription_id
        or account.get("tenantId") != lab.tenant_id
    ):
        raise LabError("The active Azure CLI subscription or tenant does not match the lab config and --tenant-id.")
    group = context.az("group", "show", "--name", lab.resource_group)
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    if not _owned(group, lab, group_id) or group.get("location") != lab.location:
        raise LabError("The lab resource group is missing, in another location or not owned by this lab.")
    vault, vault_url = _check_vault(context, group_id)
    vm_id, address, admin = _check_vm(context, group_id)
    return Targets(vault, vault_url, vm_id, address, admin)


class Graph:
    """Microsoft Graph through az rest, pinned to the lab subscription's tenant."""

    def __init__(self, context: Context) -> None:
        self.context = context

    def call(self, method: str, path: str, body: Any = None) -> Any:
        """Send one request; bodies never contain secrets, responses may and are never printed."""
        args = ["rest", "--method", method, "--url", GRAPH + path]
        if body is not None:
            args += ["--headers", "Content-Type=application/json", "--body", json.dumps(body, separators=(",", ":"))]
        return self.context.az(*args)

    def items(self, path: str) -> list[dict[str, Any]]:
        """A single-page collection; more results than one page is unexpected here."""
        page = self.call("GET", path)
        values = page.get("value") if isinstance(page, dict) else None
        if not isinstance(values, list) or "@odata.nextLink" in page:
            raise LabError("Microsoft Graph returned an unexpected collection.")
        if any(not isinstance(item, dict) for item in values):
            raise LabError("Microsoft Graph returned an unexpected collection.")
        return values

    def retry(self, method: str, path: str, body: Any, attempts: int = 12) -> Any:
        """New objects take time to replicate; retry dependent writes a bounded number of times."""
        for attempt in range(attempts):
            try:
                return self.call(method, path, body)
            except LabError:
                if attempt + 1 == attempts:
                    raise
                self.context.sleep(5)
        raise LabError("Microsoft Graph retry failed.")


def _filter(expression: str) -> str:
    return "$filter=" + quote(expression, safe="'")


APP_FIELDS = "id,appId,displayName,signInAudience,tags,api,appRoles,passwordCredentials"


def _manifest(lab: Lab) -> dict[str, Any]:
    return {
        "displayName": lab.app_name,
        "signInAudience": "AzureADMyOrg",
        "tags": lab.app_tags,
        "api": {"requestedAccessTokenVersion": 2},
        "appRoles": [
            {
                "allowedMemberTypes": ["Application"],
                "description": "Obtain put-only RustFS STS credentials for run-evidence/ in this inventory lab.",
                "displayName": "Inventory lab run-evidence writer",
                "id": str(uuid.uuid4()),
                "isEnabled": True,
                "value": ROLE,
            }
        ],
    }


def check_app(app: Any, lab: Lab) -> dict[str, Any]:
    """Accept only this lab's app with the exact single-tenant, v2-token, single-role shape."""
    tags = app.get("tags") if isinstance(app, dict) else None
    if not isinstance(tags, list) or not set(lab.app_tags) <= set(tags):
        raise LabError(
            f"An app named {lab.app_name} (object id {app.get('id') if isinstance(app, dict) else '?'}) exists "
            "without this lab's tags, so it is not this lab's and was left untouched. Delete or rename it manually "
            "in Entra ID (App registrations), then re-run."
        )
    api = app.get("api")
    roles = app.get("appRoles")
    passwords = app.get("passwordCredentials")
    if (  # pylint: disable=too-many-boolean-expressions
        app.get("displayName") != lab.app_name
        or app.get("signInAudience") != "AzureADMyOrg"
        or not isinstance(api, dict)
        or api.get("requestedAccessTokenVersion") != 2
        or not isinstance(roles, list)
        or len(roles) != 1
        or not isinstance(roles[0], dict)
        or roles[0].get("value") != ROLE
        or roles[0].get("allowedMemberTypes") != ["Application"]
        or roles[0].get("isEnabled") is not True
        or not isinstance(passwords, list)
        or any(not isinstance(item, dict) for item in passwords)
    ):
        raise LabError(f"The app {lab.app_name} does not have the expected shape; inspect it before proceeding.")
    credentials = {}
    for item in passwords:
        try:
            credentials[_guid(item.get("keyId"), "keyId")] = (
                str(item.get("displayName") or ""),
                datetime.fromisoformat(str(item["endDateTime"]).replace("Z", "+00:00")),
            )
        except (KeyError, ValueError):
            raise LabError(f"The app {lab.app_name} has an unreadable password credential.") from None
    return {
        "id": _guid(app.get("id"), "Application object id"),
        "appId": _guid(app.get("appId"), "Application client id"),
        "role": _guid(roles[0].get("id"), "App role id"),
        "passwords": credentials,
    }


def find_apps(graph: Graph, lab: Lab) -> list[dict[str, Any]]:
    """Every active app registration with this lab's display name, validated."""
    name = _filter(f"displayName eq '{lab.app_name}'")
    return [check_app(app, lab) for app in graph.items(f"applications?{name}&$select={APP_FIELDS}")]


def ensure_identity(context: Context, graph: Graph) -> tuple[dict[str, Any], str]:
    """Create or reuse the app, its service principal and the role's assignment to that principal."""
    lab = context.lab
    apps = find_apps(graph, lab)
    if len(apps) > 1:
        raise LabError(f"More than one app is named {lab.app_name}; inspect them before proceeding.")
    if apps:
        app = apps[0]
    else:
        app = check_app(graph.call("POST", "applications", _manifest(lab)), lab)
        context.record(
            f"created Entra app {lab.app_name} appId={app['appId']} objectId={app['id']}",
            "setup_run_evidence teardown (deletes and permanently purges the app)",
        )
    by_app = _filter(f"appId eq '{app['appId']}'")
    principals = graph.items(f"servicePrincipals?{by_app}&$select=id,appId")
    if len(principals) > 1:
        raise LabError("More than one service principal exists for the app.")
    if principals:
        principal = _guid(principals[0].get("id"), "Service principal id")
    else:
        created = graph.retry("POST", "servicePrincipals", {"appId": app["appId"], "tags": lab.app_tags})
        principal = _guid(created.get("id") if isinstance(created, dict) else None, "Service principal id")
        context.record(
            f"created service principal {principal} for appId={app['appId']}",
            "deleted together with the app by setup_run_evidence teardown",
        )
    assignments = graph.items(f"servicePrincipals/{principal}/appRoleAssignedTo")
    if not any(item.get("principalId") == principal and item.get("appRoleId") == app["role"] for item in assignments):
        graph.retry(
            "POST",
            f"servicePrincipals/{principal}/appRoleAssignedTo",
            {"principalId": principal, "resourceId": principal, "appRoleId": app["role"]},
            attempts=6,
        )
        context.record(
            f"assigned app role {ROLE} to service principal {principal}",
            "deleted together with the app by setup_run_evidence teardown",
        )
    return app, principal


def _transport(port: int) -> Transport:
    opener = build_opener(ProxyHandler({}), _NoRedirect(), _TunnelHandler(port))

    def send(request: Request) -> tuple[int, bytes]:
        try:
            with opener.open(request, timeout=30) as response:
                return response.status, response.read()
        except HTTPError as error:
            error.close()
            return error.code, b""
        except (URLError, OSError):
            raise LabError(f"Key Vault {request.get_method()} could not be reached through the tunnel.") from None

    return send


class Vault:
    """Key Vault data-plane calls through the loopback tunnel; TLS is verified against the vault's own name."""

    def __init__(self, context: Context, name: str, token: str, send: Transport) -> None:
        self.context = context
        self.name = name
        self.host = f"{name}.vault.azure.net"
        self.token = token
        self.send = send

    def request(self, method: str, path: str, body: Any = None, *, parse: bool = True) -> tuple[int, Any]:
        """Send one request; DELETE and deleted-secret replies may echo values and are never parsed."""
        separator = "&" if "?" in path else "?"
        data = None if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
        request = Request(
            f"https://{self.host}/{path}{separator}api-version=7.4",
            data=data,
            method=method,
            headers={"Authorization": f"Bearer {self.token}"},
        )
        if data is not None:
            request.add_header("Content-Type", "application/json")
        code, content = self.send(request)
        if not parse or not content:
            return code, None
        try:
            return code, json.loads(content)
        except ValueError:
            raise LabError(f"Key Vault {method} returned invalid JSON.") from None

    def _next(self, link: Any, collection: str) -> str:
        parts = urlsplit(link) if isinstance(link, str) else None
        if (
            parts is None
            or parts.scheme != "https"
            or parts.netloc not in {self.host, f"{self.host}:443"}
            or parts.path != f"/{collection}"
            or parts.fragment
        ):
            raise LabError("Invalid Key Vault continuation link.")
        query = parse_qs(parts.query, strict_parsing=True, keep_blank_values=True)
        cursor = query.pop("$skiptoken", [])
        limit = query.pop("maxresults", ["25"])
        if query != {"api-version": ["7.4"]} or len(cursor) != 1 or not cursor[0] or not limit[0].isdigit():
            raise LabError("Invalid Key Vault continuation cursor.")
        return f"{collection}?" + urlencode({"$skiptoken": cursor[0], "maxresults": limit[0]}, safe="$")

    def items(self, collection: str) -> dict[str, dict[str, Any]]:
        """Names and tags of live (secrets) or soft-deleted (deletedsecrets) secrets; values are never listed."""
        found: dict[str, dict[str, Any]] = {}
        path = collection
        prefix = f"https://{self.host}/secrets/"
        for _ in range(20):
            code, page = self.request("GET", path)
            rows = page.get("value") if isinstance(page, dict) else None
            if code != 200 or not isinstance(rows, list):
                raise LabError("Key Vault returned an invalid secret inventory.")
            for row in rows:
                identifier = row.get("id") if isinstance(row, dict) else None
                if not isinstance(identifier, str) or not identifier.startswith(prefix):
                    raise LabError("Key Vault returned an invalid secret inventory.")
                tags = row.get("tags")
                found[identifier[len(prefix) :]] = tags if isinstance(tags, dict) else {}
            if page.get("nextLink") is None:
                return found
            path = self._next(page["nextLink"], collection)
        raise LabError("Incomplete Key Vault secret inventory.")

    def value(self, name: str) -> str | None:
        """Read a NON-secret value (only run-evidence-oidc is read); None when the secret does not exist."""
        code, bundle = self.request("GET", f"secrets/{name}")
        if code == 404:
            return None
        if code != 200 or not isinstance(bundle, dict) or not isinstance(bundle.get("value"), str):
            raise LabError(f"Key Vault GET {name} failed.")
        return bundle["value"]

    def put(self, name: str, value: str, tags: dict[str, str]) -> None:
        """Create a new version of a secret."""
        body = {"value": value, "contentType": "application/json", "tags": tags}
        code, _ = self.request("PUT", f"secrets/{name}", body, parse=False)
        if code != 200:
            raise LabError(f"Key Vault PUT {name} failed (HTTP {code}).")

    def _wait(self, name: str, present: bool) -> None:
        for _ in range(60):
            code, _ = self.request("GET", f"deletedsecrets/{name}", parse=False)
            if code not in (200, 404):
                raise LabError(f"Key Vault GET deleted {name} failed (HTTP {code}).")
            if (code == 200) == present:
                return
            self.context.sleep(2)
        raise LabError(f"Key Vault did not finish deleting or purging {name}; inspect the vault.")

    def remove(self, name: str) -> bool:
        """Delete and purge a secret so provision_rustfs.check_vault sees neither a live nor a deleted copy."""
        changed = False
        code, _ = self.request("GET", f"secrets/{name}", parse=False)
        if code == 200:
            code, _ = self.request("DELETE", f"secrets/{name}", parse=False)
            if code not in (200, 404):
                raise LabError(f"Key Vault DELETE {name} failed (HTTP {code}).")
            self.context.record(f"deleted Key Vault secret {name}", "cannot be recovered after the purge that follows")
            self._wait(name, present=True)
            changed = True
        elif code != 404:
            raise LabError(f"Key Vault GET {name} failed (HTTP {code}).")
        code, _ = self.request("GET", f"deletedsecrets/{name}", parse=False)
        if code == 404:
            return changed
        for _ in range(30):
            code, _ = self.request("DELETE", f"deletedsecrets/{name}", parse=False)
            if code in (200, 204, 404):
                break
            if code != 409:
                raise LabError(f"Key Vault purge of {name} failed (HTTP {code}).")
            self.context.sleep(2)
        else:
            raise LabError(f"Key Vault purge of {name} kept conflicting; inspect the vault.")
        self.context.record(f"purged deleted Key Vault secret {name}", "none; re-run setup_run_evidence apply")
        self._wait(name, present=False)
        return True


def _validate_path(path: Path | None, label: str) -> Path:
    if path is None:
        raise LabError(f"{label} is required for a script-managed tunnel.")
    resolved = path.expanduser().resolve()
    if re.fullmatch(PATH_PATTERN, str(resolved)) is None:
        raise LabError(f"{label} must be a path of letters, digits and _ : \\ / . - only (no spaces).")
    return resolved


def host_key_script() -> str:
    """Print the VM's Ed25519 host key as hex, which the Run Command output parser accepts."""
    return f"""#!/bin/sh
set -eu
key="$(cut -d' ' -f2 /etc/ssh/ssh_host_ed25519_key.pub | base64 -d | od -An -tx1 -v | tr -d ' \\n')"
printf 'HOST_KEY=%s\\n' "$key"
printf '%s\\n' '{MARKER}'
"""


def known_host_line(alias: str, hex_key: str) -> str:
    """Validate the SSH wire format of an Ed25519 public key and render one known_hosts line."""
    try:
        blob = bytes.fromhex(hex_key)
    except ValueError:
        raise LabError("The VM returned an invalid SSH host key.") from None
    kind = b"ssh-ed25519"
    if len(blob) != 51 or blob[:15] != len(kind).to_bytes(4, "big") + kind or blob[15:19] != (32).to_bytes(4, "big"):
        raise LabError("The VM returned an invalid SSH host key.")
    return f"{alias} ssh-ed25519 {base64.b64encode(blob).decode('ascii')}\n"


def write_known_host(path: Path, alias: str, line: str) -> None:
    """Replace only this alias's line, atomically."""
    existing = path.read_text(encoding="utf-8").splitlines(keepends=True) if path.exists() else []
    kept = [item for item in existing if item.split(" ", 1)[0] != alias]
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False, newline="\n") as stream:
        stream.writelines(kept + [line])
    os.replace(stream.name, path)


def run_vm(context: Context, script: str, value_prefix: str) -> str:
    """Run a shell script on inventory-minio through Run Command and return its one validated value."""
    lab = context.lab
    context.work_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", suffix=".sh", prefix="inventory-run-", dir=context.work_dir, delete=False, newline="\n"
    ) as stream:
        stream.write(script)
    try:
        result = context.az(
            "vm",
            "run-command",
            "invoke",
            "--name",
            STORAGE_VM,
            "--resource-group",
            lab.resource_group,
            "--command-id",
            "RunShellScript",
            "--scripts",
            f"@{stream.name}",
        )
    finally:
        Path(stream.name).unlink(missing_ok=True)
    try:
        value = vm_output(result, value_prefix)
    except RuntimeError as error:
        raise LabError(str(error)) from None
    assert value is not None
    return value


def _port_free(port: int) -> bool:
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=2):
            return True
    except OSError:
        return False


def ssh_command(context: Context, targets: Targets, key: Path, known_hosts: Path) -> list[str]:
    """The documented forward, with strict host-key checking against the freshly fetched key."""
    tunnel = context.tunnel
    return [
        "ssh",
        "-N",
        "-F",
        "none",
        "-o",
        "ExitOnForwardFailure=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "GlobalKnownHostsFile=none",
        "-o",
        f"UserKnownHostsFile={known_hosts}",
        "-o",
        f"HostKeyAlias=inventory-minio-{context.lab.lab_id}",
        "-o",
        "IdentitiesOnly=yes",
        "-o",
        "ConnectTimeout=30",
        "-i",
        str(key),
        "-p",
        str(tunnel.bastion_port),
        "-L",
        f"127.0.0.1:{tunnel.local_port}:{targets.vault}.vault.azure.net:443",
        f"{targets.admin}@127.0.0.1",
    ]


@contextmanager
def vault_port(context: Context, targets: Targets) -> Iterator[int]:
    """Yield a loopback port that forwards to the private vault."""
    tunnel = context.tunnel
    if tunnel.vault_port is not None:
        yield tunnel.vault_port
        return
    if tunnel.bastion_port is None:
        raise LabError("A vault tunnel is required: --vault-tunnel-port, or --bastion-port with --ssh-key.")
    key = _validate_path(tunnel.ssh_key, "--ssh-key")
    known_hosts = _validate_path(tunnel.known_hosts, "--known-hosts")
    if not key.is_file():
        raise LabError("The SSH private key file does not exist.")
    alias = f"inventory-minio-{context.lab.lab_id}"
    write_known_host(known_hosts, alias, known_host_line(alias, run_vm(context, host_key_script(), "HOST_KEY=")))
    if not _port_free(tunnel.local_port):
        raise LabError(f"Local port {tunnel.local_port} is in use; stop the old forward or pass --local-port.")
    process = context.popen(ssh_command(context, targets, key, known_hosts), stdout=subprocess.DEVNULL)
    try:
        for _ in range(150):
            if process.poll() is not None:
                raise LabError("The SSH forward exited; check the Bastion tunnel, key and host key.")
            if _port_open(tunnel.local_port):
                break
            context.sleep(2)
        else:
            raise LabError("The SSH forward did not become ready.")
        yield tunnel.local_port
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()


@contextmanager
def open_vault(context: Context, targets: Targets) -> Iterator[Vault]:
    """A Key Vault client over the tunnel, with a token for the lab subscription's tenant."""
    credential = context.az("account", "get-access-token", "--resource", VAULT_SCOPE)
    token = credential.get("accessToken") if isinstance(credential, dict) else None
    if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9._-]+", token):
        raise LabError("The Azure CLI did not return a Key Vault access token.")
    with vault_port(context, targets) as port:
        factory = context.transport or _transport
        yield Vault(context, targets.vault, token, factory(port))


def _policy(name: str) -> dict[str, Any]:
    return json.loads((POLICY_DIR / f"{name}-policy.json").read_text(encoding="utf-8"))


def reader_v24() -> dict[str, Any]:
    """The v2.4 reader policy: v2.5 minus exactly the two run-evidence resources."""
    document = _policy("reader")
    for statement in document["Statement"]:
        resources = statement["Resource"]
        if set(READER_V25_RESOURCES) <= set(resources):
            statement["Resource"] = [item for item in resources if item not in READER_V25_RESOURCES]
            return document
    raise LabError("The bundled reader policy lacks the run-evidence resources.")


def vm_script(config: dict[str, Any]) -> str:
    """Embed the reviewed VM helper and its configuration; neither contains a credential."""
    source = (POLICY_DIR / "run_evidence_vm.py").read_text(encoding="utf-8")
    encoded = base64.b64encode(json.dumps(config, separators=(",", ":")).encode("utf-8")).decode("ascii")
    return f"""#!/bin/sh
umask 077
python3 -I - 2>/dev/null <<'PY' || printf 'STATUS=failed-python\\n{MARKER}\\n'
{source}
main(json.loads(base64.b64decode("{encoded}")))
PY
"""


def openid_environment(lab: Lab, client_id: str) -> dict[str, str]:
    """The container settings rustfs_start.py derives from run-evidence-oidc."""
    return {
        "RUSTFS_IDENTITY_OPENID_CONFIG_URL": lab.issuer,
        "RUSTFS_IDENTITY_OPENID_CLIENT_ID": client_id,
        "RUSTFS_IDENTITY_OPENID_ROLES_CLAIM": "roles",
        "RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI": "on",
    }


def _vm_config(context: Context, targets: Targets, mode: str) -> dict[str, Any]:
    # Universal newlines: a Windows checkout (core.autocrlf) must install the same LF bytes as any other.
    start = (ROOT / "infra" / "rustfs_start.py").read_text(encoding="utf-8").encode("utf-8")
    return {
        "mode": mode,
        "environment": {
            "RUSTFS_VAULT_URL": targets.vault_url,
            "STORAGE_HOST_IP": targets.private_ip,
            "S3_FQDN": context.lab.s3_fqdn,
        },
        "tenant_id": context.lab.tenant_id,
        "start_sha256": hashlib.sha256(start).hexdigest(),
        "start_script": base64.b64encode(start).decode("ascii"),
        "require": [READER_POLICY],
        "policies": {},
        "remove": [],
        "restart": False,
        "expect": "oidc-live",
        "openid": {},
        "references": {
            "evidence": _policy("run-evidence"),
            "reader-v25": _policy("reader"),
            "reader-v24": reader_v24(),
        },
    }


def _vm_result(token: str, expect: str) -> dict[str, str]:
    match = re.fullmatch(r"ok_policies-(\d)_script-([01])_restart-([01])_(oidc-[a-z]+)", token)
    if match is None:
        raise LabError(f"The storage VM step failed ({token}); inspect inventory-rustfs.service before retrying.")
    if match.group(4) != expect:
        raise LabError(f"RustFS reports {match.group(4)}, not {expect}; inspect the container's OpenID settings.")
    return {"policies": match.group(1), "script": match.group(2), "restart": match.group(3)}


def _writer_needed(context: Context, app: dict[str, Any], tags: dict[str, Any] | None, rotate: bool) -> bool:
    if rotate or tags is None or tags.get("client_id") != app["appId"]:
        return True
    credential = app["passwords"].get(tags.get("key_id"))
    return credential is None or credential[1] - context.now() < RENEW_BEFORE


def _mint_writer(context: Context, graph: Graph, vault: Vault, app: dict[str, Any]) -> None:
    lab = context.lab
    end = (context.now() + SECRET_LIFETIME).strftime("%Y-%m-%dT%H:%M:%SZ")
    label = PASSWORD_PREFIX + context.now().strftime("%Y%m%dT%H%M%SZ")
    created = graph.call(
        "POST",
        f"applications/{app['id']}/addPassword",
        {"passwordCredential": {"displayName": label, "endDateTime": end}},
    )
    key_id = _guid(created.get("keyId") if isinstance(created, dict) else None, "Password key id")
    context.record(
        f"added password {key_id} ({label}, expires {end}) to app {app['appId']}",
        f"POST applications/{app['id']}/removePassword keyId={key_id}",
    )
    secret_text = created.get("secretText")
    try:
        if not isinstance(secret_text, str) or not secret_text:
            raise LabError("Microsoft Graph did not return the new client secret.")
        value = json.dumps(
            {"tenant_id": lab.tenant_id, "client_id": app["appId"], "client_secret": secret_text},
            separators=(",", ":"),
        )
        vault.put(WRITER_SECRET, value, {"client_id": app["appId"], "key_id": key_id, "expires": end})
    except LabError:
        graph.call("POST", f"applications/{app['id']}/removePassword", {"keyId": key_id})
        context.record(f"removed unstored password {key_id} from app {app['appId']}", "none")
        raise
    finally:
        del secret_text
        created.clear()
    context.record(
        f"wrote Key Vault secret {WRITER_SECRET} for key {key_id}",
        "setup_run_evidence teardown (deletes and purges it)",
    )
    for old, (name, _) in app["passwords"].items():
        if old != key_id and name.startswith(PASSWORD_PREFIX):
            graph.call("POST", f"applications/{app['id']}/removePassword", {"keyId": old})
            context.record(f"removed superseded password {old} from app {app['appId']}", "none; it was replaced")


def _check_order(vault: Vault) -> dict[str, dict[str, Any]]:
    """Refuse before any change unless setup_rustfs has finished and no deleted copy would block re-provisioning."""
    live = vault.items("secrets")
    if REQUIRED_SECRETS - set(live):
        raise LabError("The vault lacks the secrets setup_rustfs writes; run setup_rustfs (and --polaris) first.")
    if set(OUR_SECRETS) & set(vault.items("deletedsecrets")):
        raise LabError("Soft-deleted run-evidence secrets exist; run setup_run_evidence teardown to purge them first.")
    return live


def _apply_vault(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    context: Context, graph: Graph, vault: Vault, app: dict[str, Any], live: dict[str, dict[str, Any]], rotate: bool
) -> bool:
    oidc = {"config_url": context.lab.issuer, "client_id": app["appId"]}
    current = vault.value(OIDC_SECRET) if OIDC_SECRET in live else None
    changed = current is None or _loads(current) != oidc
    if changed:
        vault.put(OIDC_SECRET, json.dumps(oidc, separators=(",", ":")), {"client_id": app["appId"]})
        context.record(
            f"wrote Key Vault secret {OIDC_SECRET} (client {app['appId']})",
            "setup_run_evidence teardown (deletes and purges it, then restarts RustFS without OpenID)",
        )
    if _writer_needed(context, app, live.get(WRITER_SECRET), rotate):
        _mint_writer(context, graph, vault, app)
    return changed


def _loads(value: str) -> Any:
    try:
        return json.loads(value)
    except ValueError:
        return None


def apply(context: Context, rotate: bool = False) -> None:
    """Create or reconcile everything; safe to repeat."""
    targets = resolve_targets(context)
    graph = Graph(context)
    with open_vault(context, targets) as vault:
        live = _check_order(vault)
        app, _ = ensure_identity(context, graph)
        oidc_changed = _apply_vault(context, graph, vault, app, live, rotate)
    config = _vm_config(context, targets, "apply")
    config.update(
        policies={ROLE: _policy("run-evidence"), READER_POLICY: _policy("reader")},
        restart=oidc_changed,
        expect="oidc-live",
        openid=openid_environment(context.lab, app["appId"]),
    )
    context.record(
        f"storage VM apply: start script sha256={config['start_sha256']}, policies {ROLE} and {READER_POLICY}, "
        f"restart={oidc_changed or 'if-needed'}",
        "setup_run_evidence teardown; previous start script kept at "
        "/var/lib/inventory-run-evidence/inventory-rustfs-start.py.before-v25",
    )
    result = _vm_result(run_vm(context, vm_script(config), "STATUS="), "oidc-live")
    print(
        f"Applied: app {app['appId']}; RustFS policies changed: {result['policies']}, start script replaced: "
        f"{result['script']}, restarted: {result['restart']}; RustFS loaded the Entra provider (fake-token probe)."
    )


def teardown(context: Context) -> None:
    """Remove everything apply created, in an order that leaves RustFS consistent at each step."""
    targets = resolve_targets(context)
    graph = Graph(context)
    apps = find_apps(graph, context.lab)
    with open_vault(context, targets) as vault:
        for name in OUR_SECRETS:
            vault.remove(name)
    config = _vm_config(context, targets, "teardown")
    del config["start_script"]
    config.update(policies={READER_POLICY: reader_v24()}, remove=[ROLE], expect="oidc-off")
    context.record(
        f"storage VM teardown: remove {ROLE}, restore v2.4 {READER_POLICY}, restart without OpenID if needed",
        "setup_run_evidence apply",
    )
    _vm_result(run_vm(context, vm_script(config), "STATUS="), "oidc-off")
    removed = []
    for app in apps:
        graph.call("DELETE", f"applications/{app['id']}")
        removed.append(app["id"])
        context.record(f"deleted Entra app {app['appId']} (soft-deleted for 30 days)", "restore it from deleted items")
    unpurged = _purge_apps(context, graph, removed)
    note = f" ({unpurged} soft-deleted app object(s) left to expire; see the warning above)" if unpurged else ""
    print(f"Teardown complete: secrets purged, RustFS runs without OpenID, reader policy restored, app removed{note}.")


def _purge_command(identifier: str) -> str:
    return f"az rest --method DELETE --url {GRAPH}directory/deletedItems/{identifier}"


def _warn(context: Context, message: str) -> None:
    print(f"Warning: {message}", file=sys.stderr)
    context.record(f"WARNING {message}", "none")


def _purge_apps(context: Context, graph: Graph, removed: list[str]) -> int:
    """Permanently delete the soft-deleted app copies; never fail, because the app itself is already gone.

    A soft-deleted app is purged by Entra after 30 days and does not block re-provisioning. Returns how many
    known app objects could not be purged now; re-running teardown retries.
    """
    lab = context.lab
    name = _filter(f"displayName eq '{lab.app_name}'")
    path = f"directory/deletedItems/microsoft.graph.application?{name}&$select=id,appId,displayName,tags"
    candidates = set(removed)
    try:
        for item in graph.items(path):
            tags = item.get("tags")
            if isinstance(tags, list) and set(lab.app_tags) <= set(tags):
                candidates.add(_guid(item.get("id"), "Deleted application id"))
    except LabError as error:
        known = ", ".join(sorted(removed)) or "none in this run"
        _warn(
            context,
            f"listing deleted apps failed ({error}); only app object id(s) deleted in this run ({known}) are purged "
            "now. Other soft-deleted copies expire after 30 days and do not block apply; re-run teardown to retry.",
        )
    unpurged = 0
    for identifier in sorted(candidates):
        try:
            graph.retry("DELETE", f"directory/deletedItems/{identifier}", None, attempts=6)
        except LabError as error:
            unpurged += 1
            _warn(
                context,
                f"app object {identifier} stays soft-deleted ({error}); Entra purges it after 30 days and it does "
                f"not block apply. To purge now, run {_purge_command(identifier)}",
            )
            continue
        context.record(f"permanently deleted Entra app object {identifier}", "none; re-run setup_run_evidence apply")
    return unpurged


def oidc_verdict(secret_present: bool | None, probe: str) -> tuple[str, bool]:
    """Compare the fake-token probe with run-evidence-oidc; the bool is False when the state needs attention.

    RustFS starts healthy even when it cannot reach the issuer's discovery URL at boot, so only the probe can tell.
    """
    if probe not in ("oidc-live", "oidc-off"):
        return (
            "OpenID provider UNKNOWN: the STS probe gave no recognizable reply; inspect inventory-rustfs.service.",
            False,
        )
    live = probe == "oidc-live"
    if secret_present is None:
        state = "LIVE" if live else "not live"
        return f"OpenID provider {state} (Key Vault not checked, so not compared with {OIDC_SECRET}).", True
    if secret_present and live:
        return "OpenID provider LIVE: RustFS trusts the Entra issuer; run-evidence writes can obtain credentials.", True
    if secret_present:
        return (
            f"OpenID provider NOT LIVE: {OIDC_SECRET} exists but RustFS rejects the Entra issuer (untrusted issuer), "
            "so run-evidence writes fail. RustFS probably could not reach the issuer at boot; re-run apply --confirm "
            "or restart inventory-rustfs.service once Entra is reachable.",
            False,
        )
    if live:
        return f"OpenID provider LIVE although {OIDC_SECRET} is absent; run teardown --confirm to restore v2.4.", False
    return f"OpenID provider off, as intended ({OIDC_SECRET} is absent).", True


def status(context: Context) -> int:
    """Read-only summary of the app, the vault secrets and the storage VM; non-zero when OpenID needs attention."""
    targets = resolve_targets(context)
    apps = find_apps(Graph(context), context.lab)
    if not apps:
        print(f"Entra app {context.lab.app_name}: absent")
    for app in apps:
        expiry = ", ".join(f"{key} expires {end:%Y-%m-%d}" for key, (_, end) in sorted(app["passwords"].items()))
        print(f"Entra app {context.lab.app_name}: appId {app['appId']}; passwords: {expiry or 'none'}")
    secret_present = None
    if context.tunnel.configured:
        with open_vault(context, targets) as vault:
            live, deleted = vault.items("secrets"), vault.items("deletedsecrets")
        for name in OUR_SECRETS:
            state = "present" if name in live else "soft-deleted" if name in deleted else "absent"
            print(f"Key Vault {name}: {state}; tags {json.dumps(live.get(name, {}), sort_keys=True)}")
        secret_present = OIDC_SECRET in live
    else:
        print("Key Vault: not checked (no tunnel options)")
    token = run_vm(context, vm_script(_vm_config(context, targets, "status")), "STATUS=")
    print(f"Storage VM: {token}")
    match = re.fullmatch(r"start-(?:current|other)_evidence-[a-z]+_reader-[a-z0-9]+_(oidc-[a-z]+)", token)
    if match is None:
        print(f"setup_run_evidence: the storage VM status step failed ({token}).", file=sys.stderr)
        return 1
    message, healthy = oidc_verdict(secret_present, match.group(1))
    print(message, file=sys.stdout if healthy else sys.stderr)
    return 0 if healthy else 1


def plan(context: Context, command: str) -> list[str]:
    """The steps a confirmed run performs; printing them contacts nothing."""
    lab = context.lab
    checks = (
        f"Verify az signs in to tenant {lab.tenant_id} and subscription {lab.subscription_id}, and that "
        f"{lab.resource_group} is owned by lab {lab.lab_id} with one private Key Vault and running {STORAGE_VM}."
    )
    if command == "apply":
        return [
            checks,
            f"Through the vault tunnel: require setup_rustfs's secrets and no soft-deleted {OIDC_SECRET} or "
            f"{WRITER_SECRET} (refuse before any change otherwise).",
            f"Create or reuse Entra app {lab.app_name} (single tenant, v2 tokens, application role {ROLE}), its "
            "service principal and the role's assignment to that principal.",
            f"Write {OIDC_SECRET} ({lab.issuer} and the client id) and, when needed, a new "
            f"{SECRET_LIFETIME.days}-day client secret in {WRITER_SECRET}; remove the app's superseded writer secrets.",
            f"On {STORAGE_VM}: install the v2.5 start script, create {ROLE}, update {READER_POLICY} to read "
            "run-evidence/, restart inventory-rustfs.service if OpenID must (re)load, and probe STS for Entra.",
        ]
    return [
        checks,
        f"Through the vault tunnel: delete and purge {OIDC_SECRET} and {WRITER_SECRET}.",
        f"On {STORAGE_VM}: remove {ROLE}, restore the v2.4 {READER_POLICY}, restart inventory-rustfs.service "
        "without OpenID if needed and probe STS.",
        f"Delete Entra app {lab.app_name} and its service principal, then purge it from deleted items.",
    ]


def _port(value: str) -> int:
    if not value.isdigit() or not 1 <= int(value) <= 65535:
        raise argparse.ArgumentTypeError("invalid port")
    return int(value)


def _parser() -> argparse.ArgumentParser:
    parser = SafeArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("status", "apply", "teardown"):
        command = commands.add_parser(name)
        command.add_argument("--config", type=Path, required=True)
        command.add_argument("--tenant-id", required=True)
        command.add_argument("--vault-tunnel-port", type=_port)
        command.add_argument("--bastion-port", type=_port)
        command.add_argument("--local-port", type=_port, default=18443)
        command.add_argument("--ssh-key", type=Path, default=os.environ.get("INVENTORY_LAB_SSH_KEY") or None)
        command.add_argument("--known-hosts", type=Path, default=os.environ.get("INVENTORY_LAB_KNOWN_HOSTS") or None)
        if name != "status":
            command.add_argument("--confirm", action="store_true")
        if name == "apply":
            command.add_argument("--rotate-secret", action="store_true")
    return parser


def main(argv: list[str] | None = None, *, build: Callable[[Lab, Tunnel], Context] = Context) -> int:
    """Plan by default; act only with --confirm."""
    try:
        args = _parser().parse_args(argv)
        if args.vault_tunnel_port is not None and args.bastion_port is not None:
            raise LabError("Use either --vault-tunnel-port or --bastion-port, not both.")
        tunnel = Tunnel(args.vault_tunnel_port, args.bastion_port, args.ssh_key, args.known_hosts, args.local_port)
        context = build(load_lab(args.config, args.tenant_id), tunnel)
        if args.command == "status":
            return status(context)
        if not args.confirm:
            print(f"Plan ({args.command}); nothing was contacted or changed. Re-run with --confirm to apply:")
            for index, step in enumerate(plan(context, args.command), 1):
                print(f"  {index}. {step}")
            return 0
        if not tunnel.configured:
            raise LabError("A vault tunnel is required: --vault-tunnel-port, or --bastion-port with --ssh-key.")
        if args.command == "apply":
            apply(context, rotate=args.rotate_secret)
        else:
            teardown(context)
        return 0
    except (LabError, ValueError) as error:
        print(f"setup_run_evidence: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

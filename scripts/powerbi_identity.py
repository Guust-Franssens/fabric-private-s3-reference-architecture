"""
purpose: Create the dedicated scanner identity for the OpenMetadata Power BI connector (an Entra app with no API
         permissions, a security group holding only that app's service principal) and add the group to the three
         read-only Fabric admin-API tenant settings. Every command is a plan unless --confirm is given. Rollback
         removes only what is recorded here: by ID, after the live object proves it carries our ownership marker.
usage:   python -m scripts.powerbi_identity plan|status
         python -m scripts.powerbi_identity apply --confirm
         python -m scripts.powerbi_identity rollback --confirm [--accept-drift]
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable, Protocol
import urllib.parse

from scripts import deploy_powerbi, fabric_api
from scripts.bind_notebook import ROOT

GRAPH = "https://graph.microsoft.com/v1.0"
NAME = "inventory-om-powerbi-scanner"
OWNER_MARKER = (
    "fabric-private-s3-medallion-demo v2.6 OpenMetadata Power BI scanner, managed by scripts.powerbi_identity"
)
# The only tenant settings the scanner needs; the write-capable admin API setting is deliberately absent.
SETTINGS = (
    "AllowServicePrincipalsUseReadAdminAPIs",
    "AdminApisIncludeDetailedMetadata",
    "AdminApisIncludeExpressions",
)
UPDATE_KEYS = (
    "enabled",
    "delegateToCapacity",
    "delegateToDomain",
    "delegateToWorkspace",
    "enabledSecurityGroups",
    "excludedSecurityGroups",
    "properties",
)
DEFAULT_STATE = deploy_powerbi.CACHE / "identity-state.json"
MAX_SECRET_DAYS = 30
Runner = Callable[[list[str]], str]


class IdentityError(RuntimeError):
    """A fixed, secret-free diagnostic; nothing further is changed."""


class Collision(IdentityError):
    """An object with our name exists and is not provably ours."""


class Pending(IdentityError):
    """A create was started and its outcome is unknown."""


class Drift(IdentityError):
    """A tenant setting changed since we applied it."""


class Directory(Protocol):
    """Microsoft Graph calls the identity needs; tests substitute a fake."""

    def find(self, collection: str, name: str) -> list[dict[str, Any]]:
        """Objects of a collection (applications, groups) with this display name."""

    def get(self, path: str) -> dict[str, Any] | None:
        """One object, or None for a 404."""

    def post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        """Create something and return the response."""

    def delete(self, path: str) -> None:
        """Delete one object by its path."""


class Tenant(Protocol):
    """The Fabric tenant-setting calls the identity needs."""

    def settings(self) -> dict[str, dict[str, Any]]:
        """Every tenant setting by name."""

    def update(self, name: str, body: dict[str, Any]) -> None:
        """Replace one setting, including its whole security-group list."""


def _azure_cli() -> list[str]:
    """Start az without cmd.exe, which would mangle the URLs and bodies."""
    executable = shutil.which("az")
    if os.name == "nt" and executable and executable.lower().endswith((".cmd", ".bat")):
        python = Path(executable).resolve().parent.parent / "python.exe"
        if not python.is_file():
            raise IdentityError("Cannot find the Azure CLI's bundled Python; install the MSI-based Azure CLI.")
        return [str(python), "-IBm", "azure.cli"]
    return [executable or "az"]


def run_az(args: list[str]) -> str:
    """Run the Azure CLI; a failure reports one diagnostic line, never the body, which can echo a secret."""
    try:
        result = subprocess.run([*_azure_cli(), *args], capture_output=True, text=True, check=False, timeout=300)
    except (OSError, subprocess.TimeoutExpired):
        raise IdentityError("The Azure CLI could not run.") from None
    if result.returncode:
        lines = [line for line in (result.stderr or "").strip().splitlines() if not line.startswith("WARNING")]
        raise IdentityError(f"az {args[0]} failed (exit {result.returncode}): {lines[-1] if lines else ''}"[:300])
    return result.stdout


class Graph:
    """Microsoft Graph through ``az rest``, which uses the signed-in user's token."""

    def __init__(self, run: Runner = run_az) -> None:
        self.run = run

    def _request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any] | None:
        args = ["rest", "--method", method, "--url", f"{GRAPH}/{path}", "--output", "json"]
        temporary: Path | None = None
        try:
            if body is not None:
                with tempfile.NamedTemporaryFile(
                    "w", encoding="utf-8", suffix=".json", prefix="graph-request-", dir=ROOT / ".cache", delete=False
                ) as stream:
                    temporary = Path(stream.name)
                    json.dump(body, stream)
                args += ["--headers", "Content-Type=application/json", "--body", f"@{temporary}"]
            output = self.run(args)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        return json.loads(output) if output.strip() else None

    def find(self, collection: str, name: str) -> list[dict[str, Any]]:
        """Objects with this display name; a second page is refused so a collision cannot hide on it."""
        query = urllib.parse.quote(f"displayName eq '{name}'", safe="")
        page = self._request("get", f"{collection}?$filter={query}&$select=id,displayName,description,appId")
        if not isinstance(page, dict) or not isinstance(page.get("value"), list) or page.get("@odata.nextLink"):
            raise IdentityError(f"Listing {collection} returned an unusable or paged result.")
        return page["value"]

    def get(self, path: str) -> dict[str, Any] | None:
        """One object, or None when Graph says it does not exist."""
        try:
            return self._request("get", path)
        except IdentityError as error:
            # Only Graph's own error code counts; "404" also occurs in GUIDs and 403/5xx text.
            if "Request_ResourceNotFound" in str(error):
                return None
            raise

    def post(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        """Create something; the response may hold a secret and is only returned, never printed."""
        return self._request("post", path, body) or {}

    def delete(self, path: str) -> None:
        """Delete one object by its path."""
        self._request("delete", path)


class FabricTenant:
    """Fabric tenant settings through the same ``fab api`` wrapper the deploy script uses."""

    def __init__(self, api: deploy_powerbi.FabricCli | None = None) -> None:
        self.api = api or deploy_powerbi.FabricCli()

    def settings(self) -> dict[str, dict[str, Any]]:
        """Every tenant setting by name."""
        body = self.api.get("admin/tenantsettings")
        return {item["settingName"]: item for item in body["tenantSettings"]}

    def update(self, name: str, body: dict[str, Any]) -> None:
        """POST once; the endpoint replaces the setting's security-group lists."""
        endpoint = f"admin/tenantsettings/{name}/update"
        fabric_api.require(self.api.call("post", endpoint, body), {200}, f"POST {endpoint}")


def read_state(path: Path = DEFAULT_STATE) -> dict[str, Any]:
    """What this script created; empty when nothing was applied yet."""
    path = deploy_powerbi.cache_path(path)
    if not path.exists():
        return {"settings": {}}
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state.get("settings"), dict):
        raise IdentityError("The identity state is malformed.")
    return state


def write_state(state: dict[str, Any], path: Path = DEFAULT_STATE) -> None:
    """Persist the record before the next write can fail."""
    deploy_powerbi.write_state(path, state)


def _groups(setting: dict[str, Any]) -> list[dict[str, str]]:
    return [
        {"graphId": group["graphId"], "name": group.get("name", "")}
        for group in setting.get("enabledSecurityGroups") or []
    ]


def _snapshot(setting: dict[str, Any]) -> dict[str, Any]:
    return {key: setting[key] for key in UPDATE_KEYS if key in setting}


def _check_setting(name: str, setting: dict[str, Any] | None) -> str:
    """'add' when the group list must grow, 'org' when the whole organisation already has it; otherwise stop."""
    if setting is None:
        raise IdentityError(f"Tenant setting {name} was not returned by the Fabric admin API.")
    if not setting.get("enabled"):
        raise IdentityError(f"Tenant setting {name} is disabled; enabling it is a separate decision, nothing changed.")
    return "add" if setting.get("canSpecifySecurityGroups") else "org"


def _owned(found: dict[str, Any], record: dict[str, Any] | None) -> bool:
    return bool(record) and found.get("id") == record["id"] and found.get("description") == OWNER_MARKER


def plan(directory: Directory, tenant: Tenant, state: dict[str, Any]) -> list[str]:
    """Read-only: what apply would do, or the exception that apply would stop on."""
    if state.get("pending"):
        raise Pending(f"A previous create of the {state['pending']} has an unknown outcome; inspect Entra by hand.")
    lines = []
    for label, collection in (("group", "groups"), ("application", "applications")):
        record = state.get(label)
        found = directory.find(collection, NAME)
        if not record and found:
            raise Collision(f"A {label} named {NAME} already exists and was not created by this script.")
        if record and not any(_owned(item, record) for item in found):
            raise Collision(f"The recorded {label} is missing or no longer carries our marker; nothing changed.")
        lines.append(f"{'keep' if record else 'create'} {label} {NAME}")
    current = tenant.settings()
    for name in SETTINGS:
        mode = _check_setting(name, current.get(name))
        group_id = (state.get("group") or {}).get("id")
        already = any(group["graphId"] == group_id for group in _groups(current[name]))
        lines.append(
            f"{name}: "
            + ("whole organisation, left untouched" if mode == "org" else "keep group" if already else "add group")
        )
    return lines


def _create(directory: Directory, state: dict[str, Any], path: Path, label: str, request: tuple[str, dict]) -> None:
    """Create one object after recording the intent, so an uncertain outcome blocks a blind retry."""
    collection, body = request
    state["pending"] = label
    write_state(state, path)
    created = directory.post(collection, {**body, "description": OWNER_MARKER})
    state[label] = {"id": created["id"], **({"app_id": created["appId"]} if "appId" in created else {})}
    del state["pending"]
    write_state(state, path)


def _add_member(directory: Directory, state: dict[str, Any], sleep: Callable[[float], None]) -> None:
    """Add the service principal to the group; a freshly created principal can take a few seconds to replicate."""
    body = {"@odata.id": f"{GRAPH}/directoryObjects/{state['service_principal']['id']}"}
    for attempt in range(6):
        try:
            directory.post(f"groups/{state['group']['id']}/members/$ref", body)
            return
        except IdentityError as error:
            if "already exist" in str(error):
                return
            if attempt == 5:
                raise
            sleep(5)


def apply(
    directory: Directory,
    tenant: Tenant,
    state: dict[str, Any],
    path: Path = DEFAULT_STATE,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Create the group, app and service principal, then add the group to the settings, recording each step."""
    plan(directory, tenant, state)
    if "group" not in state:
        group_body = {
            "displayName": NAME,
            "mailNickname": NAME,
            "mailEnabled": False,
            "securityEnabled": True,
            "groupTypes": [],
        }
        _create(directory, state, path, "group", ("groups", group_body))
    if "application" not in state:
        _create(
            directory,
            state,
            path,
            "application",
            ("applications", {"displayName": NAME, "signInAudience": "AzureADMyOrg"}),
        )
    if "service_principal" not in state:
        state["pending"] = "service_principal"
        write_state(state, path)
        created = directory.post("servicePrincipals", {"appId": state["application"]["app_id"]})
        state["service_principal"] = {"id": created["id"], "app_id": state["application"]["app_id"]}
        del state["pending"]
        write_state(state, path)
    _add_member(directory, state, sleep)
    _add_to_settings(tenant, state, path)


def _add_to_settings(tenant: Tenant, state: dict[str, Any], path: Path) -> None:
    """Append our group to each setting's CURRENT list; the snapshot is persisted before the write it protects."""
    group = {"graphId": state["group"]["id"], "name": NAME}
    for name in SETTINGS:
        setting = tenant.settings().get(name)
        if _check_setting(name, setting) == "org" or any(g["graphId"] == group["graphId"] for g in _groups(setting)):
            continue
        record = state["settings"].setdefault(name, {"before": _snapshot(setting)})
        write_state(state, path)
        tenant.update(name, {**_snapshot(setting), "enabledSecurityGroups": [*_groups(setting), group]})
        after = _groups(tenant.settings()[name])
        if not all(item in after for item in [*_groups(setting), group]):
            raise IdentityError(f"Tenant setting {name} does not show the expected groups after the update.")
        record["after_groups"] = after
        write_state(state, path)


def create_secret(directory: Directory, state: dict[str, Any], days: int = 7, path: Path = DEFAULT_STATE) -> str:
    """A short-lived client secret, returned to the caller only; the state keeps its ID and expiry, never the value."""
    if not 1 <= days <= MAX_SECRET_DAYS:
        raise IdentityError(f"The secret lifetime must be 1 to {MAX_SECRET_DAYS} days.")
    if "application" not in state:
        raise IdentityError("Apply the identity first.")
    expiry = datetime.now(timezone.utc) + timedelta(days=days)
    credential = directory.post(
        f"applications/{state['application']['id']}/addPassword",
        {"passwordCredential": {"displayName": "om-ingestion", "endDateTime": expiry.strftime("%Y-%m-%dT%H:%M:%SZ")}},
    )
    state.setdefault("secrets", []).append({"key_id": credential["keyId"], "expires": credential["endDateTime"]})
    write_state(state, path)
    return credential["secretText"]


def _rollback_settings(tenant: Tenant, state: dict[str, Any], path: Path, accept_drift: bool) -> list[str]:
    """Remove our group from the CURRENT list of each recorded setting, keeping every other group as it is now."""
    group_id = (state.get("group") or {}).get("id")
    current = tenant.settings()
    drifted = []
    for name, record in state["settings"].items():
        if name not in current:
            raise IdentityError(f"Tenant setting {name} was not returned by the Fabric admin API; nothing changed.")
        before = {group["graphId"] for group in record["before"].get("enabledSecurityGroups") or []}
        if {group["graphId"] for group in _groups(current[name])} - {group_id} != before:
            drifted.append(name)
    if drifted and not accept_drift:
        raise Drift(f"Tenant settings changed since apply: {', '.join(drifted)}. Review, then use --accept-drift.")
    done = []
    for name in list(state["settings"]):
        setting = current[name]
        remaining = [group for group in _groups(setting) if group["graphId"] != group_id]
        if len(remaining) != len(_groups(setting)):
            tenant.update(name, {**_snapshot(setting), "enabledSecurityGroups": remaining})
            done.append(f"removed our group from {name}")
        del state["settings"][name]
        write_state(state, path)
    return done


def _rollback_objects(directory: Directory, state: dict[str, Any], path: Path) -> list[str]:
    """Delete the service principal, application and group by recorded ID once the live object proves it is ours."""
    done = []
    for label, collection in (
        ("service_principal", "servicePrincipals"),
        ("application", "applications"),
        ("group", "groups"),
    ):
        record = state.get(label)
        if not record:
            continue
        found = directory.get(f"{collection}/{record['id']}")
        if label == "service_principal":
            ours = found is not None and found.get("appId") == record["app_id"]
        else:
            ours = found is not None and found.get("description") == OWNER_MARKER
        if found is not None and not ours:
            raise Collision(f"The {label} {record['id']} no longer carries our marker; it is left in place.")
        if found is not None:
            directory.delete(f"{collection}/{record['id']}")
            done.append(f"deleted {label}")
        del state[label]
        write_state(state, path)
    return done


def rollback(
    directory: Directory, tenant: Tenant, state: dict[str, Any], path: Path = DEFAULT_STATE, accept_drift: bool = False
) -> list[str]:
    """Undo only our own changes: first the tenant settings, then the Entra objects."""
    return _rollback_settings(tenant, state, path, accept_drift) + _rollback_objects(directory, state, path)


def status(directory: Directory, tenant: Tenant, state: dict[str, Any]) -> list[str]:
    """Read-only view of what exists now."""
    lines = []
    for label, collection in (
        ("group", "groups"),
        ("application", "applications"),
        ("service_principal", "servicePrincipals"),
    ):
        record = state.get(label)
        found = directory.get(f"{collection}/{record['id']}") if record else None
        lines.append(f"{label}: {'present' if found else 'recorded but missing' if record else 'not created'}")
    current = tenant.settings()
    group_id = (state.get("group") or {}).get("id")
    for name in SETTINGS:
        has = any(group["graphId"] == group_id for group in _groups(current.get(name, {})))
        lines.append(f"{name}: our group {'listed' if has else 'not listed'}")
    return lines


def main(argv: list[str] | None = None, directory: Directory | None = None, tenant: Tenant | None = None) -> int:
    """Entry point; exit code 2 on any stop."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("plan", "status", "apply", "rollback"))
    parser.add_argument("--state", type=Path, default=DEFAULT_STATE)
    parser.add_argument(
        "--confirm", action="store_true", help="make the changes; without it apply and rollback only plan"
    )
    parser.add_argument("--accept-drift", action="store_true", help="roll back even if settings changed since apply")
    args = parser.parse_args(argv)
    directory = directory or Graph()
    tenant = tenant or FabricTenant()
    try:
        state = read_state(args.state)
        if args.command == "status":
            lines = status(directory, tenant, state)
        elif args.command == "rollback":
            if not args.confirm:
                lines = ["rollback would remove our group from the recorded settings and delete our recorded objects"]
            else:
                lines = rollback(directory, tenant, state, args.state, args.accept_drift) or ["nothing to roll back"]
        else:
            lines = plan(directory, tenant, state)
            if args.command == "apply" and args.confirm:
                apply(directory, tenant, state, args.state)
                lines = ["applied", *lines]
            elif args.command == "apply":
                lines = ["plan only; add --confirm to apply", *lines]
    except (IdentityError, deploy_powerbi.NotFound, RuntimeError, OSError, ValueError) as error:
        print(f"STOP: {error}", file=sys.stderr)
        return 2
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())

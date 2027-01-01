"""
purpose: Deploy the Direct Lake semantic model and report to a Fabric workspace, refresh the model and roll back only
         what this script created. Every command is a plan unless --confirm is given; a name collision stops the run.
usage:   python -m scripts.deploy_powerbi plan|deploy|refresh|query|status|rollback --config .cache\\v26\\powerbi.json
         python -m scripts.deploy_powerbi deploy --config .cache\\v26\\powerbi.json --confirm
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any, Protocol

from scripts import fabric_api, powerbi_defs
from scripts.bind_notebook import ROOT

SKILL_HEADER = "x-ms-fabric-skill=semantic-model-authoring"
OWNER_MARKER = "fabric-private-s3-medallion-demo v2.6 Power BI lineage demo, managed by scripts.deploy_powerbi"
CACHE = ROOT / ".cache" / "v26"
DEFAULT_CONFIG = CACHE / "powerbi.json"
DEFAULT_STATE = CACHE / "powerbi-state.json"
# (state key, display name, Fabric collection): the model goes first because the report binds to its ID.
ITEMS = (
    ("semantic_model", powerbi_defs.MODEL_NAME, "semanticModels"),
    ("report", powerbi_defs.REPORT_NAME, "reports"),
)
SMOKE_DAX = (
    'EVALUATE ROW("Suggested Units", [Suggested Units], "Proposed Units", [Proposed Units], '
    '"Replenishment Proposals", [Replenishment Proposals])'
)
REFRESH_TERMINAL = {"Completed", "Failed", "Disabled", "Cancelled"}
STATE_REPLACE_ATTEMPTS = 8
STATE_REPLACE_PAUSE_SECONDS = 0.05
FAB_AUTH_ATTEMPTS = 5
FAB_AUTH_PAUSE_SECONDS = 3
FAB_LOCAL_AUTH_MESSAGE = "Azure CLI is not installed or not logged in"


class Collision(RuntimeError):
    """An item with our name exists and is not provably ours; nothing is changed or deleted."""


class PendingOperation(RuntimeError):
    """A create was started and its outcome is unknown; a blind retry could duplicate the item."""


class NotFound(RuntimeError):
    """The item does not exist (any more)."""


@dataclass(frozen=True)
class Config:
    """Where the Gold shortcuts live (source) and where the model and report are published (target)."""

    source_workspace_id: str
    source_lakehouse_id: str
    target_workspace_id: str


@dataclass(frozen=True)
class Step:
    """One planned create or update."""

    kind: str
    name: str
    endpoint: str
    action: str
    item_id: str | None = None


class Api(Protocol):
    """The Fabric and Power BI calls the deployment needs; tests substitute a fake."""

    def get(self, endpoint: str) -> Any:
        """Read one Fabric object; raise NotFound for a 404."""

    def list_items(self, endpoint: str) -> list[dict[str, Any]]:
        """Every item of a collection (one page)."""

    def create(self, endpoint: str, body: dict[str, Any]) -> dict[str, Any]:
        """Create an item, waiting for the long-running operation, and return it."""

    def update_definition(self, endpoint: str, definition: dict[str, Any]) -> None:
        """Replace an item's definition."""

    def delete(self, endpoint: str) -> None:
        """Delete an item."""

    def powerbi(self, method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        """One Power BI REST call."""


def cache_path(path: Path) -> Path:
    """Resolve a config or state path, refusing anything outside the gitignored .cache folder."""
    resolved = path.resolve()
    if not resolved.is_relative_to((ROOT / ".cache").resolve()):
        raise ValueError("Config and state files must live under the gitignored .cache folder.")
    return resolved


def load_config(path: Path) -> Config:
    """Read the source and target IDs from a JSON file under .cache; the target defaults to the source."""
    data = json.loads(cache_path(path).read_text(encoding="utf-8"))
    source_workspace = powerbi_defs.guid(data["source_workspace_id"], "source_workspace_id")
    return Config(
        source_workspace,
        powerbi_defs.guid(data["source_lakehouse_id"], "source_lakehouse_id"),
        powerbi_defs.guid(data.get("target_workspace_id") or source_workspace, "target_workspace_id"),
    )


def config_from_lab_state(lab_state: Path) -> Config:
    """Source from the lab's deploy record; the target defaults to the same workspace so no live object moves."""
    fabric = json.loads(cache_path(lab_state).read_text(encoding="utf-8"))["fabric"]
    workspace = powerbi_defs.guid(fabric["workspace_id"], "workspace_id")
    lakehouse = powerbi_defs.guid(fabric["items"]["lakehouse"]["id"], "lakehouse id")
    return Config(workspace, lakehouse, workspace)


def read_state(path: Path) -> dict[str, Any]:
    """The record of what this script created; empty when nothing was deployed yet."""
    path = cache_path(path)
    if not path.exists():
        return {"items": {}}
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state.get("items"), dict):
        raise ValueError("The deploy state is malformed.")
    return state


def write_state(path: Path, state: dict[str, Any]) -> None:
    """Persist the record atomically before the next write can fail."""
    path = cache_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
    # On Windows a scanner or indexer can briefly hold the fresh file; losing this record would orphan a tenant object.
    for attempt in range(STATE_REPLACE_ATTEMPTS):
        try:
            temporary.replace(path)
            return
        except PermissionError:
            if attempt == STATE_REPLACE_ATTEMPTS - 1:
                raise
            time.sleep(STATE_REPLACE_PAUSE_SECONDS * (attempt + 1))


def _as_json(body: Any) -> Any:
    return json.loads(body) if isinstance(body, str) else body


class FabricCli:
    """Fabric and Power BI REST through ``fab api``, with this skill's telemetry header on every call."""

    def __init__(self, timeout: float = 900) -> None:
        self.timeout = timeout

    @staticmethod
    def command(endpoint: str, method: str, audience: str, input_path: Path | None) -> list[str]:
        """The fab command line for one request; refuses anything but a relative Fabric or Power BI path."""
        if method not in {"get", "post", "delete"} or not endpoint or endpoint.startswith(("/", "http")):
            raise ValueError("Use a supported method and a relative API endpoint.")
        if "://" in endpoint or ".." in endpoint.partition("?")[0].split("/"):
            raise ValueError("Requests must stay on the Fabric and Power BI APIs.")
        command = ["fab", "api", endpoint, "--method", method, "--show_headers", "--output_format", "json"]
        command += ["--audience", audience, "--headers", f"{SKILL_HEADER},content-type=application/json"]
        if input_path is not None:
            command += ["--input", str(input_path)]
        return command

    def call(
        self, method: str, endpoint: str, payload: dict[str, Any] | None = None, *, audience: str = "fabric"
    ) -> fabric_api.Response:
        """Issue one request and return its status, headers and body."""
        temporary: Path | None = None
        try:
            if payload is not None:
                with tempfile.NamedTemporaryFile(
                    "w", encoding="utf-8", suffix=".json", prefix="powerbi-request-", dir=ROOT / ".cache", delete=False
                ) as stream:
                    temporary = Path(stream.name)
                    json.dump(payload, stream, ensure_ascii=False)
            result = self._run_fab(self.command(endpoint, method, audience, temporary))
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        if result.returncode:
            detail = result.stderr.strip() or result.stdout.strip() or f"exit code {result.returncode}"
            raise RuntimeError(f"fab api {method.upper()} {endpoint} failed: {detail}")
        return fabric_api._parse_response(result.stdout)  # pylint: disable=protected-access

    @staticmethod
    def _run_fab(command: list[str]) -> subprocess.CompletedProcess[str]:
        """Run fab, retrying only its own intermittent local token failure.

        fab intermittently reports ``AuthenticationFailed`` when its Azure CLI token step fails, for example on 2 of 12
        identical probes. That error is produced before any request is sent; a service-side rejection arrives as an HTTP
        status instead, so a retry cannot duplicate a create.
        """
        for attempt in range(FAB_AUTH_ATTEMPTS):
            result = subprocess.run(
                command,
                check=False,
                capture_output=True,
                text=True,
                encoding="utf-8",
                env={**os.environ, "PYTHONUTF8": "1"},
            )
            output = f"{result.stdout}\n{result.stderr}"
            local_auth_failure = "AuthenticationFailed" in output and FAB_LOCAL_AUTH_MESSAGE in output
            if not result.returncode or not local_auth_failure or attempt == FAB_AUTH_ATTEMPTS - 1:
                return result
            time.sleep(FAB_AUTH_PAUSE_SECONDS * (attempt + 1))
        raise AssertionError("unreachable")

    def get(self, endpoint: str) -> Any:
        """GET with a bounded retry on throttling; a 404 raises NotFound."""
        for attempt in range(4):
            response = self.call("get", endpoint)
            if response.status == 404:
                raise NotFound(endpoint)
            if response.status != 429 or attempt == 3:
                return _as_json(fabric_api.require(response, {200}, f"GET {endpoint}"))
            time.sleep(fabric_api.retry_after(response))
        raise AssertionError("unreachable")

    def list_items(self, endpoint: str) -> list[dict[str, Any]]:
        """One page of a collection; a second page is refused so a collision cannot hide on it."""
        body = self.get(endpoint)
        if not isinstance(body, dict) or not isinstance(body.get("value"), list):
            raise RuntimeError(f"List {endpoint} returned an invalid page.")
        if body.get("continuationToken"):
            raise RuntimeError(f"List {endpoint} has more than one page; refusing to guess about collisions.")
        return body["value"]

    def _wait(self, operation: str) -> None:
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            response = self.call("get", f"operations/{operation}")
            body = _as_json(fabric_api.require(response, {200}, "Fabric operation status"))
            if fabric_api.operation_status(body) == "Succeeded":
                return
            time.sleep(fabric_api.retry_after(response))
        raise TimeoutError(f"Fabric operation {operation} did not finish within {self.timeout:g} seconds.")

    def create(self, endpoint: str, body: dict[str, Any]) -> dict[str, Any]:
        """POST once, never retried: after a 202 a second POST could create a duplicate."""
        response = self.call("post", endpoint, body)
        if response.status == 201:
            return _as_json(response.body)
        if response.status != 202:
            fabric_api.require(response, {201, 202}, f"POST {endpoint}")
        operation = fabric_api.operation_id(response)
        self._wait(operation)
        return _as_json(fabric_api.require(self.call("get", f"operations/{operation}/result"), {200}, "result"))

    def update_definition(self, endpoint: str, definition: dict[str, Any]) -> None:
        """Replace the whole definition of an item we own."""
        response = self.call("post", f"{endpoint}/updateDefinition", {"definition": definition})
        if response.status == 202:
            self._wait(fabric_api.operation_id(response))
        else:
            fabric_api.require(response, {200}, f"POST {endpoint}/updateDefinition")

    def delete(self, endpoint: str) -> None:
        """Delete one item by ID."""
        fabric_api.require(self.call("delete", endpoint), {200, 204}, f"DELETE {endpoint}")

    def powerbi(self, method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        """A Power BI REST call (refresh, executeQueries) with the same telemetry header."""
        return self.call(method, endpoint, payload, audience="powerbi")


def _owned(item: dict[str, Any], entry: dict[str, Any] | None) -> bool:
    return bool(entry) and item.get("id") == entry["id"] and item.get("description") == OWNER_MARKER


def check_environment(api: Api, config: Config) -> None:
    """Read-only: the target needs a capacity for Direct Lake, the source lakehouse must be the one we were told."""
    target = api.get(f"workspaces/{config.target_workspace_id}")
    if not target.get("capacityId"):
        raise RuntimeError("The target workspace has no capacity; Direct Lake needs a Fabric capacity.")
    lakehouse = api.get(f"workspaces/{config.source_workspace_id}/lakehouses/{config.source_lakehouse_id}")
    if lakehouse.get("id") != config.source_lakehouse_id:
        raise RuntimeError("The source lakehouse does not match the configured ID.")


def plan_steps(api: Api, config: Config, state: dict[str, Any]) -> list[Step]:
    """Create what is missing, update what we own, stop on any other item that carries our name."""
    steps = []
    for kind, name, endpoint in ITEMS:
        existing = [
            item
            for item in api.list_items(f"workspaces/{config.target_workspace_id}/{endpoint}")
            if item.get("displayName") == name
        ]
        entry = state["items"].get(kind)
        if not existing:
            if entry:
                raise Collision(f"The recorded {kind} {entry['id']} no longer exists; remove it from the state first.")
            steps.append(Step(kind, name, endpoint, "create"))
        elif len(existing) == 1 and _owned(existing[0], entry):
            steps.append(Step(kind, name, endpoint, "update", existing[0]["id"]))
        else:
            raise Collision(
                f"A {kind} named {name} already exists in the target workspace and is not recorded as created by "
                "this script. Nothing was changed. Rename the existing item yourself or point the config at another "
                "workspace."
            )
    return steps


def run_deploy(api: Api, config: Config, state_path: Path, *, confirm: bool) -> int:
    """Plan, and with ``confirm`` apply, the create or update of the model and the report."""
    state = read_state(state_path)
    if state.get("pending"):
        raise PendingOperation(
            f"A create of {state['pending']['name']} did not finish cleanly. Look in the target workspace, then "
            "either delete the item yourself or add it to the state file before running again."
        )
    if state["items"] and state.get("target_workspace_id") not in (None, config.target_workspace_id):
        raise Collision("The state belongs to another target workspace; roll that back first.")
    check_environment(api, config)
    steps = plan_steps(api, config, state)
    for step in steps:
        print(f"{step.action:6} {step.kind} {step.name}")
    if not confirm:
        print("Plan only; add --confirm to apply.")
        return 0
    state["target_workspace_id"] = config.target_workspace_id
    for step in steps:
        if step.kind == "semantic_model":
            definition = powerbi_defs.model_definition(config.source_workspace_id, config.source_lakehouse_id)
        else:
            definition = powerbi_defs.report_definition(state["items"]["semantic_model"]["id"])
        base = f"workspaces/{config.target_workspace_id}/{step.endpoint}"
        if step.action == "update":
            api.update_definition(f"{base}/{step.item_id}", definition)
            continue
        state["pending"] = {"kind": step.kind, "name": step.name}
        write_state(state_path, state)
        item = api.create(base, {"displayName": step.name, "description": OWNER_MARKER, "definition": definition})
        if item.get("displayName") != step.name:
            raise RuntimeError(f"Fabric created an unexpected item for {step.name}; check the target workspace.")
        state["items"][step.kind] = {"id": powerbi_defs.guid(item["id"], "created item id"), "name": step.name}
        state.pop("pending")
        write_state(state_path, state)
        print(f"created {step.kind} {step.name}")
    write_state(state_path, state)
    return 0


def _model(state: dict[str, Any]) -> tuple[str, str]:
    entry = state["items"].get("semantic_model")
    if not entry or not state.get("target_workspace_id"):
        raise RuntimeError("No semantic model recorded by this script; run deploy first.")
    return state["target_workspace_id"], entry["id"]


def run_query(api: Api, state: dict[str, Any], dax: str) -> list[dict[str, Any]]:
    """Run a read-only DAX query against the deployed model and return its rows."""
    workspace, model = _model(state)
    response = api.powerbi(
        "post",
        f"groups/{workspace}/datasets/{model}/executeQueries",
        {"queries": [{"query": dax}], "serializerSettings": {"includeNulls": True}},
    )
    body = _as_json(fabric_api.require(response, {200}, "executeQueries"))
    return body["results"][0]["tables"][0]["rows"]


def run_refresh(api: Api, state: dict[str, Any], *, confirm: bool, timeout: float = 900) -> int:
    """Refresh a Direct Lake model (a reframe) and report the exact service error when it fails."""
    workspace, model = _model(state)
    if not confirm:
        print(f"Plan: refresh semantic model {model} (Direct Lake reframe), then run the smoke query.")
        return 0
    response = api.powerbi("post", f"groups/{workspace}/datasets/{model}/refreshes", {"type": "full"})
    fabric_api.require(response, {200, 202}, "Refresh semantic model")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        history = _as_json(
            fabric_api.require(
                api.powerbi("get", f"groups/{workspace}/datasets/{model}/refreshes?$top=1"), {200}, "Refresh history"
            )
        )
        latest = (history.get("value") or [{}])[0]
        status = latest.get("status")
        if status in REFRESH_TERMINAL:
            print(f"refresh {status}")
            if status != "Completed":
                print(latest.get("serviceExceptionJson") or latest)
                return 1
            print(json.dumps(run_query(api, state, SMOKE_DAX)))
            return 0
        time.sleep(10)
    raise TimeoutError("The refresh did not finish within the timeout.")


def run_status(api: Api, state: dict[str, Any]) -> int:
    """Read-only: whether each recorded item still exists and still carries our marker."""
    for kind, name, endpoint in ITEMS:
        entry = state["items"].get(kind)
        if not entry:
            print(f"{kind}: not deployed by this script")
            continue
        try:
            item = api.get(f"workspaces/{state['target_workspace_id']}/{endpoint}/{entry['id']}")
            print(f"{kind}: {name} present, owned={_owned(item, entry)}")
        except NotFound:
            print(f"{kind}: {name} is gone")
    return 0


def run_rollback(api: Api, state_path: Path, *, confirm: bool) -> int:
    """Delete only the items this script recorded, after a live read proves they are still ours."""
    state = read_state(state_path)
    for kind, name, endpoint in reversed(ITEMS):
        entry = state["items"].get(kind)
        if not entry:
            continue
        path = f"workspaces/{state['target_workspace_id']}/{endpoint}/{entry['id']}"
        try:
            item = api.get(path)
        except NotFound:
            print(f"{kind} {name} is already gone")
            state["items"].pop(kind)
            if confirm:
                write_state(state_path, state)
            continue
        if item.get("displayName") != name or not _owned(item, entry):
            raise Collision(f"{kind} {entry['id']} no longer carries our marker; it is left alone.")
        print(f"delete {kind} {name}")
        if confirm:
            api.delete(path)
            state["items"].pop(kind)
            write_state(state_path, state)
    if not confirm:
        print("Plan only; add --confirm to apply.")
    return 0


def main(argv: list[str] | None = None, api: Api | None = None) -> int:
    """Command line entry point; every stop prints its reason and exits 2."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["plan", "deploy", "refresh", "query", "status", "rollback"])
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG, help="JSON with the source and target IDs")
    parser.add_argument("--from-lab-state", type=Path, help="derive the IDs from a lab deploy record under .cache")
    parser.add_argument("--state", type=Path, default=DEFAULT_STATE)
    parser.add_argument("--dax", default=SMOKE_DAX, help="query command: the DAX to run")
    parser.add_argument("--confirm", action="store_true", help="apply the change; without it every command is a plan")
    args = parser.parse_args(argv)
    api = api or FabricCli()
    try:
        if args.command in {"plan", "deploy"}:
            config = config_from_lab_state(args.from_lab_state) if args.from_lab_state else load_config(args.config)
            return run_deploy(api, config, args.state, confirm=args.confirm and args.command == "deploy")
        state = read_state(args.state)
        if args.command == "refresh":
            return run_refresh(api, state, confirm=args.confirm)
        if args.command == "query":
            print(json.dumps(run_query(api, state, args.dax), indent=2))
            return 0
        if args.command == "status":
            return run_status(api, state)
        return run_rollback(api, args.state, confirm=args.confirm)
    except (Collision, PendingOperation, RuntimeError, ValueError, KeyError, OSError) as error:
        print(f"Stopped: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

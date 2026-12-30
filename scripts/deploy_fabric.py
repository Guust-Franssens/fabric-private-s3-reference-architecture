"""
purpose: Create Fabric demo items or reconcile workspace deletion without issuing a new DELETE.
usage:   python -m scripts.deploy_fabric deploy|teardown --help
"""

# pylint: disable=too-many-lines

from __future__ import annotations

import argparse
import ast
import base64
from dataclasses import dataclass
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable, NoReturn
from urllib.parse import urlsplit

from scripts import fabric_api, sync_dbt_payload
from scripts.bind_notebook import (
    POLARS,
    POLARS_TEMPLATE,
    ROOT,
    SPARK,
    TEMPLATE,
    _safe_output,
    bind,
    canonical_id,
    public_ca,
)
from scripts.deploy_lab import EXCLUSIVITY_WARNING, Lab, OWNER, _read_state, _state_lock, _write_state, load_lab
from scripts.reset_demo import validate_bucket

LAKEHOUSE = "inventory_lh_operations"
ENVIRONMENT = "inventory_env_medallion"
NOTEBOOK = "inventory_nb_000_medallion"
POLARS_NOTEBOOK = "inventory_nb_000_medallion_polars"
# State item kinds: "notebook" keeps its v2.2 key so an existing deploy record upgrades in place.
NOTEBOOK_KINDS = ("notebook", "notebook_polars")
CREATION_KINDS = frozenset({"lakehouse", "environment", *NOTEBOOK_KINDS, "private_endpoint"})
UPDATE_KINDS = frozenset({"notebook-update", "environment-update"})
# The Spark notebook runs dbt from the Environment; it has no %pip fallback (spec I6).
SPARK_REQUIRED_PINS = ("dbt-core==1.12.8", "dbt-spark==1.11.1", "openlineage-dbt==1.56.0")
PUBLISH_KEYS = (
    "environment_published",
    "publish_target",
    "publish_target_source",
    "publish_operation_id",
    "publish_observed_operation_id",
)
PRIVATE_ENDPOINT = "inventory_private_s3"
POLARIS_CATALOG = "inventory_v2"
POLARIS_SECRET_NAME = "polaris-fabric-principal"
POLARIS_PORT = 8181
S3_PORT = 9000
S3_REGION = "us-east-1"
ENVIRONMENT_ROOT = ROOT / "fabric" / "environments" / ENVIRONMENT
# The dbt/ and lineage/ sources the embedded notebook payload must match.
PAYLOAD_ROOT = ROOT


class PublishContradiction(RuntimeError):
    """An observed Environment response contradicts the recorded publication."""


class _PublishWaitTimeout(TimeoutError):
    def __init__(self, target: str | None) -> None:
        super().__init__("Environment publish operation did not finish before the timeout.")
        self.target = target


def _publish_response_object(response: fabric_api.Response) -> tuple[dict[str, Any], bool]:
    """Parse publish metadata, allowing opaque text on a correlated async response."""
    body = response.body
    unstructured = False
    if isinstance(body, str):
        try:
            body = json.loads(body)
        except json.JSONDecodeError:
            if response.status != 202:
                raise PublishContradiction("The Environment publish response body is invalid.") from None
            body = {}
            unstructured = True
    if body is None:
        return {}, False
    if not isinstance(body, dict):
        raise PublishContradiction("The Environment publish response body is invalid.")
    return body, unstructured


def _validate_component_publish_details(details: dict[str, Any]) -> None:
    if "componentPublishInfo" not in details:
        return
    components = details["componentPublishInfo"]
    if not isinstance(components, dict):
        raise PublishContradiction("The Environment component publish information is invalid.")
    for name in ("sparkLibraries", "sparkSettings"):
        if name not in components:
            continue
        component = components[name]
        if not isinstance(component, dict):
            raise PublishContradiction("The Environment component publish information is invalid.")
        if "state" in component:
            if component["state"] in ("Failed", "Cancelled"):
                raise fabric_api.OperationFailed("An Environment component publish reports failure.")
            if component["state"] not in ("Success", "Running", "Waiting", "Cancelling"):
                raise PublishContradiction("Unexpected Environment component publish state.")
            if details.get("state") == "Success" and component["state"] != "Success":
                raise PublishContradiction("The Environment component publish is not complete.")


def _validate_publish_response(
    response: fabric_api.Response, operation: str | None, target: str | None
) -> tuple[str | None, str | None]:
    """Compare only explicitly supplied publish metadata; never infer provenance from it."""
    # pylint: disable=too-many-branches,too-many-statements
    body, unstructured = _publish_response_object(response)
    containers = [body]
    if isinstance(body.get("properties"), dict):
        containers.append(body["properties"])
    ids = []
    try:
        ids.extend(fabric_api.operation_header_values(response))
    except RuntimeError as exc:
        raise PublishContradiction(str(exc)) from exc
    location = response.headers.get("location")
    if location is not None:
        if not isinstance(location, str):
            raise PublishContradiction("The Environment operation Location is invalid.")
        parts = urlsplit(location).path.rstrip("/").split("/")
        if "operations" in parts:
            index = parts.index("operations")
            if len(parts) not in (index + 2, index + 3) or (len(parts) == index + 3 and parts[-1] != "result"):
                raise PublishContradiction("The Environment operation Location is invalid.")
            ids.append(parts[index + 1])
    for container in containers:
        if "operationId" in container:
            ids.append(container["operationId"])
        if container.get("status") in ("Failed", "Cancelled"):
            raise fabric_api.OperationFailed("The Environment publish response reports failure.")
        if "publishDetails" not in container:
            continue
        details = container["publishDetails"]
        if not isinstance(details, dict):
            raise PublishContradiction("The Environment publish details are invalid.")
        if details.get("state") in ("Failed", "Cancelled"):
            raise fabric_api.OperationFailed("The Environment publish response reports failure.")
        if "state" in details and details["state"] not in ("Success", "Running", "Waiting", "Cancelling"):
            raise PublishContradiction("Unexpected Environment publish state; invalid state.")
        _validate_component_publish_details(details)
        if "targetVersion" in details:
            try:
                observed = canonical_id(details["targetVersion"])
            except (TypeError, ValueError):
                raise PublishContradiction("invalid target: a valid Environment publish target is required.") from None
            if target and target != observed:
                raise PublishContradiction("The Environment publish target changed or contradicts recorded evidence.")
            target = observed
    for value in ids:
        try:
            observed = canonical_id(value)
        except (TypeError, ValueError):
            raise PublishContradiction("The Environment operation ID is invalid.") from None
        if operation and operation != observed:
            raise PublishContradiction("The Environment operation ID is not correlated with recorded evidence.")
        operation = observed
    if unstructured and not (operation or ids):
        raise PublishContradiction("The Environment publish response has no correlated operation.")
    return target, operation


@dataclass(frozen=True)
class FabricTarget:
    """Validated inputs for the dedicated Fabric workspace."""

    workspace_name: str
    capacity_id: str
    ca_pem: str
    bucket: str
    s3_region: str = S3_REGION
    polaris_route_verified: bool = False


def _save(lab: Lab, state: dict[str, Any]) -> None:
    _write_state(_safe_output(lab.state_path), state)


def _remember_delay(lab: Lab, state: dict[str, Any], delay: int) -> None:
    state["fabric"]["retry_not_before"] = time.time() + delay
    _save(lab, state)


def _honor_delay(lab: Lab, state: dict[str, Any], *, timeout: float = 1800) -> None:
    fabric = state["fabric"]
    if "retry_not_before" not in fabric:
        return
    until = fabric["retry_not_before"]
    if not isinstance(until, (int, float)) or isinstance(until, bool):
        raise ValueError("The recorded Fabric retry deadline is invalid.")
    delay = max(0, math.ceil(until - time.time()))
    fabric_api.wait_delay(delay, time.monotonic() + timeout)
    del fabric["retry_not_before"]
    _save(lab, state)


def _record_initial_delay(lab: Lab, state: dict[str, Any], response: fabric_api.Response) -> None:
    try:
        if "retry-after" in response.headers:
            state["fabric"]["retry_not_before"] = time.time() + fabric_api.retry_after(response)
    except ValueError:
        state["fabric"]["pending"]["status"] = "invalid"
        _save(lab, state)
        raise
    _save(lab, state)


def _record_retry(lab: Lab, state: dict[str, Any], error: TimeoutError) -> None:
    if isinstance(error, fabric_api.RetryLater):
        _remember_delay(lab, state, error.delay)


def _validate_environment_identity(body: Any, fabric: dict[str, Any]) -> None:
    """Compare resource identifiers only for an Environment object, when present."""
    if not isinstance(body, dict):
        return
    expected = {
        "id": fabric["items"]["environment"]["id"],
        "workspaceId": fabric["workspace_id"],
        "type": "Environment",
    }
    for key, value in expected.items():
        if key in body and body[key] != value:
            raise PublishContradiction(f"The Environment {key} contradicts the recorded resource.")


def _workspace_name(name: str) -> str:
    if len(name) > 80 or not re.fullmatch(r"[A-Z][A-Za-z0-9 ]*-[A-Z][A-Za-z0-9 -]*", name):
        raise ValueError("Use a workspace name such as 'Operations-Private Inventory Dev'.")
    if name != name.strip() or "  " in name:
        raise ValueError("The workspace name must not contain leading, trailing or repeated spaces.")
    return name


def _target(state: dict[str, Any], lab: Lab) -> tuple[str, str]:
    if state.get("phase") != "azure-ready":
        raise ValueError("Deploy the dedicated Azure lab successfully before creating Fabric items.")
    outputs = state.get("outputs")
    if not isinstance(outputs, dict):
        raise ValueError("The Azure deployment outputs are missing.")
    vault_output = outputs.get("keyVaultName")
    link_output = outputs.get("privateLinkServiceId")
    vault = vault_output.get("value") if isinstance(vault_output, dict) else None
    link = link_output.get("value") if isinstance(link_output, dict) else None
    expected_link = (
        f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
        "/providers/Microsoft.Network/privateLinkServices/inventory-private-link"
    )
    if not isinstance(vault, str) or not re.fullmatch(r"kv-[a-z0-9]{13}", vault):
        raise ValueError("The local record does not contain a valid lab Key Vault.")
    if not isinstance(link, str) or link.lower() != expected_link.lower():
        raise ValueError("The recorded Private Link Service is not in this dedicated lab.")
    return vault, link


def _polaris_catalog_uri(lab: Lab) -> str:
    hostname = getattr(lab, "polaris_fqdn", None)
    if not isinstance(hostname, str) or not hostname:
        raise ValueError("The v2 Fabric deployment requires polaris_fqdn in the lab configuration.")
    return f"https://{hostname}:{POLARIS_PORT}/api/catalog"


def _s3_endpoint(lab: Lab) -> str:
    # The notebook uses Polaris-vended credentials against this endpoint; no S3 key is bound.
    return f"https://{lab.s3_fqdn}:{S3_PORT}"


def _target_fqdns(lab: Lab, *, require_polaris: bool = True) -> list[str]:
    hostname = getattr(lab, "polaris_fqdn", None)
    if not isinstance(hostname, str) or not hostname:
        if require_polaris:
            _polaris_catalog_uri(lab)
        return [lab.s3_fqdn]
    return [lab.s3_fqdn, hostname]


def _part(path: str, content: bytes) -> dict[str, str]:
    return {"path": path, "payload": base64.b64encode(content).decode("ascii"), "payloadType": "InlineBase64"}


def _environment_definition() -> dict[str, Any]:
    files = (
        (
            "Libraries/PublicLibraries/environment.yml",
            ENVIRONMENT_ROOT / "Libraries" / "PublicLibraries" / "environment.yml",
        ),
        ("Setting/Sparkcompute.yml", ENVIRONMENT_ROOT / "Setting" / "Sparkcompute.yml"),
    )
    return {"parts": [_part(path, local.read_bytes()) for path, local in files]}


_REQUIREMENT = re.compile(r"([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[A-Za-z0-9._,-]+\])?\s*(.*)")
_EXACT_PIN = re.compile(r"==\s*([A-Za-z0-9][A-Za-z0-9.+_-]*)")


def _library_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def environment_requirements(text: str) -> dict[str, str | None]:
    """Map each environment.yml package to its exact pinned version, or None when it is a range."""
    requirements: dict[str, str | None] = {}
    for line in text.splitlines():
        match = re.fullmatch(r"\s*-\s+(\S.*?)\s*", line)
        if not match or match.group(1) == "pip:":
            continue
        spec = _REQUIREMENT.fullmatch(match.group(1))
        if not spec:
            raise ValueError(f"Unsupported environment.yml requirement: {match.group(1)!r}.")
        name = _library_name(spec.group(1))
        if name in requirements:
            raise ValueError(f"The environment.yml lists {spec.group(1)} more than once.")
        pinned = _EXACT_PIN.fullmatch(spec.group(2))
        requirements[name] = pinned.group(1) if pinned else None
    return requirements


def _published_requirement(library: dict[str, Any]) -> tuple[str, str | None] | None:
    """Recover (package, exact pin or None) from one entry of Fabric's published library list.

    Fabric splits each environment.yml requirement at its first run of "=": it lists ``pyarrow>=19,<26``
    as name ``pyarrow>`` with version ``19,<26``, and ``pyiceberg[pyarrow]==0.12.0`` as name
    ``pyiceberg[pyarrow]`` with version ``0.12.0``. Rejoined, the entry parses like the local requirement,
    so a published range never counts as an exact pin.
    """
    name, version = library.get("name"), library.get("version")
    if not isinstance(name, str):
        return None
    text = name
    if isinstance(version, str) and version:
        text += ("=" if name.endswith(("<", ">", "!", "~")) else "==") + version
    spec = _REQUIREMENT.fullmatch(text)
    if not spec:
        return None
    pinned = _EXACT_PIN.fullmatch(spec.group(2))
    return _library_name(spec.group(1)), pinned.group(1) if pinned else None


def _local_environment_requirements() -> dict[str, str | None]:
    path = ENVIRONMENT_ROOT / "Libraries" / "PublicLibraries" / "environment.yml"
    requirements = environment_requirements(path.read_text(encoding="utf-8"))
    for pin in SPARK_REQUIRED_PINS:
        name, _, version = pin.partition("==")
        if requirements.get(_library_name(name)) != version:
            raise ValueError(f"The Spark Environment must pin {pin}; the Spark notebook has no %pip fallback.")
    return requirements


def check_dbt_payload(notebook: dict[str, Any], label: str) -> None:
    """Refuse a notebook whose embedded dbt project is a placeholder or does not match its digest (I2)."""
    cells = [cell for cell in notebook.get("cells", []) if isinstance(cell, dict) and cell.get("id") == "dbt-project"]
    if len(cells) != 1 or cells[0].get("cell_type") != "code":
        raise ValueError(f"The {label} notebook must contain exactly one dbt-project code cell.")
    source = cells[0].get("source")
    text = "".join(source) if isinstance(source, list) else source
    if not isinstance(text, str):
        raise ValueError(f"The {label} notebook dbt-project cell is invalid.")
    values: dict[str, str] = {}
    try:
        statements = ast.parse(text).body
    except SyntaxError:
        statements = []
    for statement in statements:
        if (
            isinstance(statement, ast.Assign)
            and len(statement.targets) == 1
            and isinstance(statement.targets[0], ast.Name)
            and isinstance(statement.value, ast.Constant)
            and isinstance(statement.value.value, str)
        ):
            values[statement.targets[0].id] = statement.value.value
        else:
            values = {}
            break
    if set(values) != {"DBT_PROJECT_ZIP_B64", "DBT_PROJECT_SHA256"}:
        raise ValueError(f"The {label} notebook dbt-project cell must only assign the payload and its SHA-256.")
    if not values["DBT_PROJECT_ZIP_B64"] or not values["DBT_PROJECT_SHA256"]:
        raise ValueError(
            f"The {label} notebook still has the placeholder dbt payload; run scripts/sync_dbt_payload.py first."
        )
    try:
        archive = base64.b64decode(values["DBT_PROJECT_ZIP_B64"], validate=True)
    except ValueError:
        raise ValueError(f"The {label} notebook dbt payload is not valid base64.") from None
    if not re.fullmatch(r"[0-9a-f]{64}", values["DBT_PROJECT_SHA256"]):
        raise ValueError(f"The {label} notebook dbt payload SHA-256 is not 64 lowercase hex characters.")
    if sha256(archive).hexdigest() != values["DBT_PROJECT_SHA256"]:
        raise ValueError(
            f"The {label} notebook dbt payload does not match its SHA-256; run scripts/sync_dbt_payload.py."
        )


def _template(kind: str) -> tuple[str, Path, dict[str, Any]]:
    engine, path = (SPARK, TEMPLATE) if kind == "notebook" else (POLARS, POLARS_TEMPLATE)
    return engine, path, json.loads(path.read_text(encoding="utf-8"))


def check_local_sources() -> None:
    """Validate everything deploy would upload before any Fabric call."""
    files = sync_dbt_payload.payload_files(PAYLOAD_ROOT)
    for kind in NOTEBOOK_KINDS:
        engine, path, notebook = _template(kind)
        check_dbt_payload(notebook, engine)
        if sync_dbt_payload.notebook_problem(path, files):
            raise ValueError(
                f"The {engine} notebook dbt payload is stale: it differs from dbt/ and lineage/; "
                "run python -m scripts.sync_dbt_payload."
            )
    _local_environment_requirements()


def _notebook_definition(
    fabric: dict[str, Any],
    vault: str,
    target: FabricTarget,
    polaris_uri: str,
    s3_endpoint: str,
    kind: str = "notebook",
) -> dict[str, Any]:
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    engine, _, template = _template(kind)
    check_dbt_payload(template, engine)
    values = {
        "workspace_id": fabric["workspace_id"],
        "lakehouse_id": fabric["items"]["lakehouse"]["id"],
        "lakehouse_name": LAKEHOUSE,
        "vault_url": f"https://{vault}.vault.azure.net/",
        "bucket": target.bucket,
        "s3_endpoint": s3_endpoint,
        "s3_region": target.s3_region,
        "polaris_uri": polaris_uri,
        "polaris_catalog": POLARIS_CATALOG,
        "polaris_secret_name": POLARIS_SECRET_NAME,
        "ca_pem": target.ca_pem,
    }
    if engine == SPARK:
        values["environment_id"] = fabric["items"]["environment"]["id"]
    notebook = bind(template, values, engine)
    for cell in notebook["cells"]:
        if cell.get("cell_type") == "code" and (
            cell.get("outputs") != [] or "execution_count" not in cell or cell["execution_count"] is not None
        ):
            raise ValueError("Every notebook code cell must have empty outputs and a null execution count.")
    content = json.dumps(notebook, ensure_ascii=False).encode("utf-8")
    return {"format": "ipynb", "parts": [_part("notebook-content.ipynb", content)]}


def _description(lab: Lab) -> str:
    return f"Dedicated {OWNER} lab {lab.lab_id}."


def _check_workspace(lab: Lab, fabric: dict[str, Any]) -> None:
    workspace_id = canonical_id(fabric["workspace_id"])
    body = fabric_api.require(fabric_api.get_with_retries(f"workspaces/{workspace_id}"), {200}, "Get workspace")
    if (
        not isinstance(body, dict)
        or body.get("id") != workspace_id
        or body.get("displayName") != fabric["workspace_name"]
        or body.get("description") != _description(lab)
        or body.get("capacityId") != fabric["capacity_id"]
    ):
        raise ValueError("The Fabric workspace no longer matches the recorded dedicated lab.")


def _definitely_rejected(response: fabric_api.Response) -> bool:
    return 400 <= response.status < 500 and response.status != 408


def _wait_pending(lab: Lab, state: dict[str, Any]) -> None:
    pending = state["fabric"]["pending"]
    if pending.get("status") == "failed":
        raise fabric_api.OperationFailed("The recorded Fabric operation has already failed.")
    if pending.get("status") is not None:
        raise ValueError("The recorded Fabric operation status is invalid.")
    is_publish = pending.get("kind") == "publish"
    _honor_delay(lab, state)
    pending["status"] = "invalid"
    _save(lab, state)

    def before_read() -> None:
        pending["status"] = "invalid"
        _save(lab, state)

    def read_failed() -> None:
        pending.pop("status", None)
        _save(lab, state)

    def on_delay(delay: int, observed: str | None = None) -> None:
        if observed and not pending.get("target_version"):
            pending["observed_target_version"] = observed
        _remember_delay(lab, state, delay)
        pending.pop("status", None)
        _save(lab, state)

    try:
        if is_publish:
            observed = _wait_publish_operation(
                canonical_id(pending["operation_id"]),
                pending.get("target_version") or pending.get("observed_target_version"),
                on_delay=on_delay,
                before_read=before_read,
                read_failed=read_failed,
            )
            if observed and not pending.get("target_version"):
                pending["observed_target_version"] = observed
        else:
            fabric_api.wait_operation(
                canonical_id(pending["operation_id"]),
                on_delay=on_delay,
                before_read=before_read,
                read_failed=read_failed,
            )
    except fabric_api.OperationFailed:
        pending["status"] = "failed"
        _save(lab, state)
        raise
    except TimeoutError as exc:
        if is_publish:
            observed = getattr(exc, "target", None)
            if observed and not pending.get("target_version"):
                pending["observed_target_version"] = observed
        _record_retry(lab, state, exc)
        pending.pop("status", None)
        _save(lab, state)
        raise
    state["fabric"].pop("retry_not_before", None)
    del pending["status"]
    _save(lab, state)


def _wait_publish_operation(
    operation: str,
    target: str | None,
    *,
    timeout: float = 1800,
    on_delay: Callable[[int, str | None], None] | None = None,
    before_read: Callable[[], None] | None = None,
    read_failed: Callable[[], None] | None = None,
) -> str | None:
    # pylint: disable=too-many-arguments,too-many-branches
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if before_read:
            before_read()

        def validate_response(response: fabric_api.Response) -> None:
            nonlocal target
            target, _ = _validate_publish_response(response, operation, target)

        def record_delay(delay: int) -> None:
            if on_delay:
                try:
                    on_delay(delay, target)
                except TimeoutError:
                    raise _PublishWaitTimeout(target) from None

        try:
            response = fabric_api.get_with_retries(
                f"operations/{operation}",
                timeout=max(0, deadline - time.monotonic()),
                on_delay=record_delay,
                before_retry=before_read,
                validate_response=validate_response,
            )
        except fabric_api.RetryLater as exc:
            exc.target = target
            raise
        except (TimeoutError, OSError, fabric_api.ReadTransportError, KeyboardInterrupt):
            if read_failed:
                read_failed()
            raise
        try:
            body = fabric_api.require(response, {200}, "Fabric operation status")
        except fabric_api.RetryLater as exc:
            exc.target = target
            raise
        if not isinstance(body, dict):
            raise PublishContradiction("The Environment publish operation status is invalid or contradictory.")
        try:
            status = fabric_api.operation_status(body)
        except fabric_api.OperationFailed:
            raise
        except RuntimeError as exc:
            raise PublishContradiction(str(exc)) from exc
        if status == "Succeeded":
            return target
        try:
            delay = fabric_api.retry_after(response)
        except ValueError:
            raise PublishContradiction("The Environment publish retry-after value is invalid.") from None
        record_delay(delay)
        try:
            fabric_api.wait_delay(delay, deadline)
        except TimeoutError:
            raise _PublishWaitTimeout(target) from None
    raise _PublishWaitTimeout(target)


def _record_workspace(lab: Lab, state: dict[str, Any], fabric: dict[str, Any], body: Any) -> None:
    if not isinstance(body, dict) or body.get("displayName") != fabric["workspace_name"]:
        raise RuntimeError("Fabric returned an unexpected workspace after creation; inspect before retrying.")
    workspace_id = canonical_id(body.get("id"))
    fabric["workspace_id"] = workspace_id
    state["fabric_workspace_id"] = workspace_id
    del fabric["pending"]
    _save(lab, state)


def _finish_workspace_creation(lab: Lab, state: dict[str, Any], fabric: dict[str, Any]) -> None:
    pending = fabric.get("pending")
    if not isinstance(pending, dict) or pending.get("kind") != "workspace" or not pending.get("operation_id"):
        raise ValueError("Workspace creation has an unknown outcome; inspect Fabric before proceeding.")
    operation = canonical_id(pending["operation_id"])
    if pending.get("status") == "failed":
        raise ValueError(
            "Workspace creation failed, but a partial workspace may exist. Inspect Fabric before any recovery."
        )
    _wait_pending(lab, state)
    body = _operation_result(lab, state, operation, "Get workspace operation result")
    _record_workspace(lab, state, fabric, body)


def _operation_result(lab: Lab, state: dict[str, Any], operation: str, description: str) -> Any:
    pending = state["fabric"]["pending"]
    pending["status"] = "invalid"
    _save(lab, state)
    try:
        response = fabric_api.get_with_retries(
            f"operations/{operation}/result",
            on_delay=lambda delay: (_remember_delay(lab, state, delay), _save(lab, state)),
            validate_response=lambda response: fabric_api.validate_operation(response, operation),
        )
    except fabric_api.RetryLater as exc:
        _record_retry(lab, state, exc)
        del pending["status"]
        _save(lab, state)
        raise
    except (TimeoutError, OSError, fabric_api.ReadTransportError, KeyboardInterrupt):
        del pending["status"]
        _save(lab, state)
        raise
    fabric_api.validate_operation(response, operation)
    try:
        body = fabric_api.require(response, {200, 201}, description)
    except fabric_api.RetryLater as exc:
        _record_retry(lab, state, exc)
        del pending["status"]
        _save(lab, state)
        raise
    state["fabric"].pop("retry_not_before", None)
    return body


def _start_workspace(lab: Lab, state: dict[str, Any], workspace_name: str, capacity_id: str) -> dict[str, Any]:
    capacities = fabric_api.list_all("capacities")
    matches = [item for item in capacities if item.get("id") == capacity_id and item.get("state") == "Active"]
    if len(matches) != 1:
        raise ValueError("The selected Fabric capacity was not found or is not active.")
    workspaces = fabric_api.list_all("workspaces")
    if any(str(item.get("displayName", "")).casefold() == workspace_name.casefold() for item in workspaces):
        raise ValueError("A workspace with this name already exists; it will not be reused.")
    fabric = {
        "workspace_name": workspace_name,
        "capacity_id": capacity_id,
        "items": {},
        "pending": {"kind": "workspace"},
    }
    state["fabric"] = fabric
    _save(lab, state)
    response = fabric_api.request(
        "post",
        "workspaces",
        {"displayName": workspace_name, "capacityId": capacity_id, "description": _description(lab)},
    )
    if response.status == 201:
        _record_workspace(lab, state, fabric, response.body)
    elif response.status == 202:
        fabric["pending"]["operation_id"] = fabric_api.operation_id(response)
        _record_initial_delay(lab, state, response)
        _finish_workspace_creation(lab, state, fabric)
    else:
        if _definitely_rejected(response):
            if response.status == 429:
                state["fabric_retry_not_before"] = time.time() + fabric_api.retry_after(response)
            del state["fabric"]
            _save(lab, state)
        fabric_api.require(response, {201, 202}, "Create workspace")
    _check_workspace(lab, fabric)
    return fabric


def _existing_fabric(lab: Lab, state: dict[str, Any], workspace_name: str, capacity_id: str) -> dict[str, Any] | None:
    fabric = state.get("fabric")
    if fabric is None:
        if "fabric" in state or "fabric_workspace_id" in state:
            raise ValueError("The Fabric workspace ownership record is inconsistent.")
        return None
    if (
        not isinstance(fabric, dict)
        or fabric.get("workspace_name") != workspace_name
        or fabric.get("capacity_id") != capacity_id
        or not isinstance(fabric.get("items"), dict)
        or fabric.get("deleted")
    ):
        raise ValueError("The recorded Fabric deployment does not match these inputs.")
    if not fabric.get("workspace_id"):
        if "fabric_workspace_id" in state:
            raise ValueError("The Fabric workspace ownership record is inconsistent.")
        _finish_workspace_creation(lab, state, fabric)
    if state.get("fabric_workspace_id") != fabric["workspace_id"]:
        raise ValueError("The Fabric workspace ownership record is inconsistent.")
    _check_workspace(lab, fabric)
    return fabric


def _item_details(kind: str) -> tuple[str, str]:
    return {
        "lakehouse": (LAKEHOUSE, "Lakehouse"),
        "environment": (ENVIRONMENT, "Environment"),
        "notebook": (NOTEBOOK, "Notebook"),
        "notebook_polars": (POLARS_NOTEBOOK, "Notebook"),
    }[kind]


def _check_item(fabric: dict[str, Any], kind: str) -> None:
    item = fabric["items"][kind]
    identifier = canonical_id(item["id"])
    name, item_type = _item_details(kind)
    endpoint = f"workspaces/{fabric['workspace_id']}/items/{identifier}"
    body = fabric_api.require(fabric_api.get_with_retries(endpoint), {200}, f"Get {item_type}")
    if (
        not isinstance(body, dict)
        or body.get("id") != identifier
        or body.get("workspaceId") != fabric["workspace_id"]
        or body.get("displayName") != name
        or body.get("type") != item_type
    ):
        raise ValueError(f"The recorded {item_type} no longer matches the lab.")


def _created_response(lab: Lab, state: dict[str, Any], kind: str, endpoint: str, body: dict[str, Any]) -> Any:
    fabric = state["fabric"]
    pending = fabric.get("pending")
    if isinstance(pending, dict) and pending.get("kind") == kind and pending.get("status") == "failed":
        _clear_failed_pending(lab, state)
        pending = None
    if "pending" in fabric:
        if not isinstance(pending, dict) or pending.get("kind") != kind or not pending.get("operation_id"):
            raise ValueError("A Fabric operation has an unknown outcome; inspect it before proceeding.")
        operation = canonical_id(pending["operation_id"])
    else:
        fabric["pending"] = {"kind": kind}
        if kind in ("environment", *NOTEBOOK_KINDS) and isinstance(body.get("definition"), dict):
            fabric["pending"]["definition_hash"] = _definition_hash(body["definition"])
        _save(lab, state)
        response = fabric_api.request("post", endpoint, body)
        if response.status == 201:
            return response.body
        if response.status != 202:
            if _definitely_rejected(response):
                if response.status == 429:
                    fabric["retry_not_before"] = time.time() + fabric_api.retry_after(response)
                del fabric["pending"]
                _save(lab, state)
            fabric_api.require(response, {201, 202}, f"Create {kind}")
        operation = fabric_api.operation_id(response)
        fabric["pending"]["operation_id"] = operation
        _record_initial_delay(lab, state, response)
    _wait_pending(lab, state)
    return _operation_result(lab, state, operation, f"Get {kind} operation result")


def _definition_hash(definition: dict[str, Any]) -> str:
    content = json.dumps(definition, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return sha256(content).hexdigest()


def _update_item_kind(pending: dict[str, Any]) -> str:
    """Return the state item an update record targets; v2.2 notebook updates have no "notebook" key."""
    if pending.get("kind") == "environment-update":
        return "environment"
    return pending.get("notebook", "notebook")


def _complete_update(lab: Lab, state: dict[str, Any], *, wait: bool) -> None:
    fabric = state["fabric"]
    pending = fabric["pending"]
    item = fabric["items"][_update_item_kind(pending)]
    if wait:
        try:
            _wait_pending(lab, state)
        except fabric_api.OperationFailed:
            item.pop("definition_hash", None)
            del fabric["pending"]
            _save(lab, state)
            raise
    item["definition_hash"] = pending["definition_hash"]
    del fabric["pending"]
    _save(lab, state)


def _complete_notebook_update(lab: Lab, state: dict[str, Any], *, wait: bool) -> None:
    _complete_update(lab, state, wait=wait)


def _valid_update(pending: Any, item_id: str, kind: str) -> bool:
    if not isinstance(pending, dict):
        return False
    digest = pending.get("definition_hash")
    if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
        return False
    return (
        pending.get("kind") == ("environment-update" if kind == "environment" else "notebook-update")
        and _update_item_kind(pending) == kind
        and pending.get("item_id") == item_id
        and bool(pending.get("operation_id"))
    )


def _valid_notebook_update(pending: Any, item_id: str, kind: str = "notebook") -> bool:
    return _valid_update(pending, item_id, kind)


def _recorded_update(fabric: dict[str, Any], pending: Any) -> bool:
    """Whether an update record matches the item it names."""
    if not isinstance(pending, dict) or pending.get("kind") not in UPDATE_KINDS:
        return False
    kind = _update_item_kind(pending)
    item = fabric["items"].get(kind) if kind in ("environment", *NOTEBOOK_KINDS) else None
    return isinstance(item, dict) and _valid_update(pending, item.get("id"), kind)


def _submit_update(lab: Lab, state: dict[str, Any], kind: str, definition: dict[str, Any]) -> None:
    fabric = state["fabric"]
    item = fabric["items"][kind]
    pending: dict[str, Any] = {
        "kind": "environment-update" if kind == "environment" else "notebook-update",
        "item_id": item["id"],
        "definition_hash": _definition_hash(definition),
    }
    if kind != "environment":
        pending["notebook"] = kind
    fabric["pending"] = pending
    if kind == "environment":
        # The published state describes the old definition: forget it in the same write that
        # records the update, so no interruption can leave a stale "published" claim behind.
        superseded = {key: fabric.pop(key) for key in PUBLISH_KEYS if key in fabric}
        if superseded:
            fabric.setdefault("superseded_publishes", []).append(superseded)
        fabric.pop("environment_verified_hash", None)
    _save(lab, state)
    collection = "environments" if kind == "environment" else "items"
    endpoint = f"workspaces/{fabric['workspace_id']}/{collection}/{item['id']}/updateDefinition"
    response = fabric_api.request("post", endpoint, {"definition": definition})
    if response.status in {200, 204}:
        _complete_update(lab, state, wait=False)
    elif response.status == 202:
        fabric["pending"]["operation_id"] = fabric_api.operation_id(response)
        _record_initial_delay(lab, state, response)
        _complete_update(lab, state, wait=True)
    else:
        if _definitely_rejected(response):
            if response.status == 429:
                fabric["retry_not_before"] = time.time() + fabric_api.retry_after(response)
            del fabric["pending"]
            _save(lab, state)
        fabric_api.require(response, {200, 202, 204}, f"Update {_item_details(kind)[1]}")


def _ensure_notebook_definition(
    lab: Lab, state: dict[str, Any], definition: dict[str, Any], *, reconcile: bool, kind: str = "notebook"
) -> None:
    fabric = state["fabric"]
    item = fabric["items"][kind]
    desired = _definition_hash(definition)
    pending = fabric.get("pending")
    resuming = "pending" in fabric
    if resuming:
        if not _valid_notebook_update(pending, item["id"], kind):
            raise ValueError("A Notebook update has an unknown outcome; inspect it before proceeding.")
        _complete_notebook_update(lab, state, wait=True)
    # A recorded hash does not prove that the service still has that definition.
    if item.get("definition_hash") == desired and (not reconcile or resuming):
        return
    _submit_update(lab, state, kind, definition)


def _ensure_environment_definition(
    lab: Lab, state: dict[str, Any], definition: dict[str, Any], link: str, *, adopt_published: bool
) -> set[str]:
    """Stage the local Environment definition when it differs from the recorded one.

    A v2.2 record has no definition hash, so an upgrade always stages the v2.3 libraries and
    clears the published claim; the caller then republishes and verifies before any notebook changes.
    """
    fabric = state["fabric"]
    item = fabric["items"]["environment"]
    desired = _definition_hash(definition)
    pending = fabric.get("pending")
    if isinstance(pending, dict) and pending.get("kind") == "environment-update":
        if not _valid_update(pending, item["id"], "environment"):
            raise ValueError("An Environment update has an unknown outcome; inspect it before proceeding.")
        _complete_update(lab, state, wait=True)
    if item.get("definition_hash") == desired:
        return set()
    if isinstance(fabric.get("pending"), dict) and fabric["pending"].get("kind") == "publish":
        # Settle an interrupted publish of the old definition before replacing it.
        _publish_environment(lab, state, adopt_published=adopt_published)
    settled = _settle_late_pending(lab, state, link)
    if "pending" in fabric:
        raise ValueError("A Fabric operation has an unknown outcome; inspect it before updating the Environment.")
    if fabric.get("publish_observation_pending"):
        raise ValueError("An Environment publish observation was interrupted; inspect it before proceeding.")
    _submit_update(lab, state, "environment", definition)
    return settled


def _published_libraries(fabric: dict[str, Any]) -> list[dict[str, Any]]:
    endpoint = f"workspaces/{fabric['workspace_id']}/environments/{fabric['items']['environment']['id']}/libraries"
    endpoint += "?beta=false"
    libraries: list[dict[str, Any]] = []
    params = None
    seen: set[str] = set()
    while True:
        body = fabric_api.require(
            fabric_api.get_with_retries(endpoint, params=params), {200}, "List published Environment libraries"
        )
        if not isinstance(body, dict) or not isinstance(body.get("libraries"), list):
            raise RuntimeError("Fabric returned an invalid published library list.")
        libraries.extend(library for library in body["libraries"] if isinstance(library, dict))
        token = body.get("continuationToken")
        # The documented sample returns the string "null" on the last page.
        if token in (None, "", "null"):
            return libraries
        if not isinstance(token, str) or token in seen or len(seen) >= 1000:
            raise RuntimeError("Fabric returned an invalid published library continuation token.")
        seen.add(token)
        params = {"continuationToken": token}


def _verify_environment_libraries(lab: Lab, state: dict[str, Any]) -> None:
    """Prove the published Environment holds every local pin before a notebook can depend on it."""
    fabric = state["fabric"]
    if not fabric.get("environment_published"):
        raise ValueError("The Environment is not published; the Spark notebook will not be updated.")
    expected = _local_environment_requirements()
    published: dict[str, set[str | None]] = {}
    for library in _published_libraries(fabric):
        requirement = _published_requirement(library) if library.get("libraryType") == "External" else None
        if requirement:
            published.setdefault(requirement[0], set()).add(requirement[1])
    missing = sorted(
        f"{name}=={version}" if version else name
        for name, version in expected.items()
        if name not in published or (version is not None and version not in published[name])
    )
    if missing:
        raise ValueError(
            "The published Environment does not contain " + ", ".join(missing) + "; the Spark notebook was not "
            "updated. Inspect the Environment publish in Fabric before retrying."
        )
    digest = fabric["items"]["environment"].get("definition_hash")
    if fabric.get("environment_verified_hash") != digest:
        fabric["environment_verified_hash"] = digest
        _save(lab, state)


def _create_item(
    lab: Lab,
    state: dict[str, Any],
    kind: str,
    definition: dict[str, Any] | None = None,
    *,
    reconcile: bool | None = None,
) -> None:
    fabric = state["fabric"]
    already_present = kind in fabric["items"]
    if reconcile is None:
        reconcile = already_present
    if already_present:
        _check_item(fabric, kind)
    else:
        name, item_type = _item_details(kind)
        body: dict[str, Any] = {"displayName": name, "description": _description(lab)}
        if kind == "lakehouse":
            body["creationPayload"] = {"enableSchemas": True}
        if definition is not None:
            body["definition"] = definition
        endpoint = f"workspaces/{fabric['workspace_id']}/{item_type.lower()}s"
        result = _created_response(lab, state, kind, endpoint, body)
        if (
            not isinstance(result, dict)
            or result.get("displayName") != name
            or result.get("type") != item_type
            or result.get("workspaceId") != fabric["workspace_id"]
        ):
            raise RuntimeError(f"Fabric returned an unexpected {item_type}; inspect before retrying.")
        item = {"id": canonical_id(result.get("id"))}
        if fabric["pending"].get("definition_hash"):
            item["definition_hash"] = fabric["pending"]["definition_hash"]
        if any(other.get("id") == item["id"] for other in fabric["items"].values() if isinstance(other, dict)):
            raise RuntimeError(f"Fabric returned an already recorded item ID for the {name}; inspect it.")
        fabric["items"][kind] = item
        del fabric["pending"]
        _save(lab, state)
    if kind in NOTEBOOK_KINDS and definition is not None:
        _ensure_notebook_definition(lab, state, definition, reconcile=reconcile, kind=kind)


def _publish_target_after_wait(lab: Lab, state: dict[str, Any]) -> str | None:
    pending = state["fabric"]["pending"]
    if not pending.get("operation_id"):
        return pending.get("target_version")
    operation = canonical_id(pending["operation_id"])
    target = pending.get("target_version")
    if target and pending.get("target_operation_id") != operation:
        raise RuntimeError("The Environment publish target is not correlated with the recorded operation.")
    # Persist a poison pill before observing mutable remote evidence. A crash or failed
    # state write after the read must never let a later response erase a contradiction.
    pending["status"] = "invalid"
    _save(lab, state)

    def validate_response(response: fabric_api.Response) -> None:
        if response.status != 429:
            return
        observed, _ = _validate_publish_response(response, operation, target or pending.get("observed_target_version"))
        if observed and not target:
            pending["observed_target_version"] = observed
            _save(lab, state)

    try:
        response = fabric_api.get_with_retries(
            f"operations/{operation}/result",
            on_delay=lambda delay: (_remember_delay(lab, state, delay), _save(lab, state)),
            validate_response=validate_response,
        )
    except fabric_api.RetryLater as exc:
        _record_retry(lab, state, exc)
        del pending["status"]
        _save(lab, state)
        raise
    except (TimeoutError, OSError, fabric_api.ReadTransportError, KeyboardInterrupt):
        del pending["status"]
        _save(lab, state)
        raise
    if response.status not in {200, 202, 204, 404}:
        fabric_api.require(response, {200}, "Get Environment publish operation result")
    try:
        properties = response.body.get("properties") if isinstance(response.body, dict) else None
        body = response.body
        is_resource = isinstance(body, dict) and (
            (isinstance(properties, dict) and "publishDetails" in properties)
            or "workspaceId" in body
            or ("type" in body and "id" in body)
        )
        if is_resource:
            _validate_environment_identity(response.body, state["fabric"])
        result_target, _ = _validate_publish_response(
            response, operation, target or pending.get("observed_target_version")
        )
    except fabric_api.OperationFailed:
        pending["status"] = "failed"
        _save(lab, state)
        raise
    result_only_target, _ = _validate_publish_response(response, operation, None)
    if not target and response.status == 200 and result_only_target:
        target = result_only_target
        pending.update(target_version=target, target_source="operation-result", target_operation_id=operation)
    if not target and result_target:
        pending["observed_target_version"] = result_target
    state["fabric"].pop("retry_not_before", None)
    del pending["status"]
    _save(lab, state)
    if not target:
        raise RuntimeError(
            "Environment publish target is not correlated: the recorded operation result is absent or invalid; "
            "inspect it before proceeding."
        )
    return target


def _check_publish_provenance(fabric: dict[str, Any], target_version: str | None) -> str:
    pending = fabric.get("pending")
    source = (
        pending.get("target_source")
        if isinstance(pending, dict) and pending.get("kind") == "publish"
        else (fabric.get("publish_target_source"))
    )
    if not target_version or source not in {"response", "operation-result", "environment"}:
        raise RuntimeError(
            "Environment publish target is not correlated with the submission response or operation result; "
            "inspect the operation and reconcile manually before proceeding."
        )
    if source == "operation-result" or (
        source == "response"
        and isinstance(pending, dict)
        and pending.get("kind") == "publish"
        and pending.get("operation_id")
    ):
        if isinstance(pending, dict) and pending.get("kind") == "publish":
            operation = pending.get("operation_id")
            if not operation or pending.get("target_operation_id") != operation:
                raise RuntimeError("The Environment publish target is not correlated with the recorded operation.")
        else:
            operation = fabric.get("publish_operation_id")
        try:
            canonical_id(operation)
        except (TypeError, ValueError):
            raise RuntimeError("The Environment publish operation ID is missing or invalid.") from None
    return canonical_id(target_version)


def _publish_status(lab: Lab, state: dict[str, Any], target_version: str | None, *, timeout: float = 1800) -> str:
    # pylint: disable=too-many-locals,too-many-branches,too-many-statements
    fabric = state["fabric"]
    target_version = _check_publish_provenance(fabric, target_version)
    environment_id = fabric["items"]["environment"]["id"]
    endpoint = f"workspaces/{fabric['workspace_id']}/environments/{environment_id}"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pending = fabric.get("pending")
        guarded = isinstance(pending, dict) and pending.get("kind") == "publish"
        if guarded:
            pending["status"] = "invalid"
        elif fabric.get("environment_published"):
            fabric["publish_observation_pending"] = True
        _save(lab, state)
        try:
            pending = fabric.get("pending")
            if not isinstance(pending, dict) or pending.get("kind") != "publish":
                pending = None
            if isinstance(pending, dict):
                operation = pending.get("operation_id") or pending.get("observed_operation_id")
            else:
                operation = fabric.get("publish_operation_id") or fabric.get("publish_observed_operation_id")

            def validate_response(response: fabric_api.Response) -> None:
                _validate_environment_identity(response.body, fabric)
                observed_operation = _validate_publish_response(response, operation, target_version)[1]
                if observed_operation and not operation:
                    if isinstance(pending, dict):
                        pending["observed_operation_id"] = observed_operation
                    else:
                        fabric["publish_observed_operation_id"] = observed_operation
                    _save(lab, state)

            response = fabric_api.get_with_retries(
                endpoint,
                timeout=max(0, deadline - time.monotonic()),
                on_delay=lambda delay: (_remember_delay(lab, state, delay), _save(lab, state)),
                validate_response=validate_response,
            )
        except (TimeoutError, OSError, fabric_api.ReadTransportError, KeyboardInterrupt):
            if guarded:
                pending.pop("status", None)
            else:
                fabric.pop("publish_observation_pending", None)
            _save(lab, state)
            raise
        _validate_environment_identity(response.body, fabric)
        pending = fabric.get("pending")
        if not isinstance(pending, dict) or pending.get("kind") != "publish":
            pending = None
        if isinstance(pending, dict):
            operation = pending.get("operation_id") or pending.get("observed_operation_id")
        else:
            operation = fabric.get("publish_operation_id") or fabric.get("publish_observed_operation_id")
        _, observed_operation = _validate_publish_response(response, operation, target_version)
        if observed_operation and not operation:
            if isinstance(pending, dict):
                pending["observed_operation_id"] = observed_operation
            else:
                fabric["publish_observed_operation_id"] = observed_operation
            _save(lab, state)
        body = fabric_api.require(response, {200}, "Get Environment publish status")
        properties = body.get("properties") if isinstance(body, dict) else None
        details = properties.get("publishDetails") if isinstance(properties, dict) else None
        if not isinstance(details, dict):
            raise PublishContradiction("Fabric did not return Environment publish details.")
        try:
            observed = canonical_id(details.get("targetVersion"))
        except (TypeError, ValueError):
            raise PublishContradiction(
                "Fabric did not return a valid Environment publish target; inspect before proceeding."
            ) from None
        if observed != target_version:
            raise PublishContradiction(
                f"The Environment publish target changed from {target_version} to {observed}; "
                "inspect it before proceeding."
            )
        status = details.get("state")
        if status == "Success":
            fabric.pop("retry_not_before", None)
            return target_version
        if status in ("Failed", "Cancelled"):
            raise fabric_api.OperationFailed(f"Environment publish ended in {status}.")
        if status not in ("Running", "Waiting", "Cancelling"):
            raise PublishContradiction(f"Unexpected Environment publish state: {status!r}.")
        if guarded:
            pending.pop("status", None)
        else:
            fabric.pop("publish_observation_pending", None)
        _save(lab, state)
        time.sleep(min(10, max(0, deadline - time.monotonic())))
    raise TimeoutError("Environment publishing did not complete before the timeout.")


def _record_failure(fabric: dict[str, Any], failure: dict[str, Any]) -> None:
    if "last_failed_operation" not in fabric:
        fabric["last_failed_operation"] = failure
    else:
        history = fabric.setdefault("failed_operations", [])
        if not isinstance(history, list):
            raise ValueError("The Fabric failure history is invalid; inspect it before proceeding.")
        history.append(failure)


def _check_published_environment(lab: Lab, state: dict[str, Any]) -> None:
    fabric = state["fabric"]
    if fabric.get("publish_observation_pending"):
        raise ValueError("An Environment publish observation was interrupted; inspect it before proceeding.")
    fabric["publish_observation_pending"] = True
    _save(lab, state)
    try:
        _publish_status(lab, state, fabric.get("publish_target"))
    except TimeoutError as exc:
        _record_retry(lab, state, exc)
        fabric.pop("publish_observation_pending", None)
        _save(lab, state)
        raise
    except (fabric_api.OperationFailed, PublishContradiction) as exc:
        failure = {
            "kind": "publish",
            "status": "failed" if isinstance(exc, fabric_api.OperationFailed) else "invalid",
            "target_version": fabric.get("publish_target"),
            "target_source": fabric.get("publish_target_source"),
            "detail": str(exc),
        }
        if fabric.get("publish_operation_id"):
            failure["operation_id"] = fabric["publish_operation_id"]
        _record_failure(fabric, failure)
        fabric.pop("environment_published", None)
        _save(lab, state)
        raise
    del fabric["publish_observation_pending"]
    _save(lab, state)


def _record_published(lab: Lab, state: dict[str, Any], target: str) -> None:
    fabric = state["fabric"]
    pending = fabric["pending"]
    fabric["environment_published"] = True
    fabric["publish_target"] = target
    fabric["publish_target_source"] = pending["target_source"]
    if pending.get("operation_id"):
        fabric["publish_operation_id"] = pending["target_operation_id"]
    if pending.get("observed_operation_id"):
        fabric["publish_observed_operation_id"] = pending["observed_operation_id"]
    del fabric["pending"]
    _save(lab, state)


def _record_publish_submission(lab: Lab, state: dict[str, Any], response: fabric_api.Response) -> None:
    pending = state["fabric"]["pending"]
    operation = None
    observed_operation = None
    try:
        operation = fabric_api.operation_id(response) if response.status == 202 else None
        observed, observed_operation = _validate_publish_response(response, operation, None)
    except (RuntimeError, ValueError, TypeError) as exc:
        if operation:
            pending["operation_id"] = operation
        elif observed_operation:
            pending["observed_operation_id"] = observed_operation
        pending["status"] = "failed" if isinstance(exc, fabric_api.OperationFailed) else "invalid"
        _save(lab, state)
        raise
    body, _ = _publish_response_object(response)
    details = body.get("publishDetails")
    target = details.get("targetVersion") if isinstance(details, dict) else None
    if operation:
        pending["operation_id"] = operation
    elif observed_operation:
        pending["observed_operation_id"] = observed_operation
    if target is not None:
        pending.update(target_version=canonical_id(target), target_source="response")
        if operation:
            pending["target_operation_id"] = operation
    elif observed:
        pending["observed_target_version"] = observed
    if response.status == 200 and target is None:
        pending["status"] = "invalid"
        _save(lab, state)
        raise PublishContradiction("The Environment publish submission has no target; inspect it.")
    if response.status == 200 and "state" not in details:
        pending["status"] = "invalid"
        _save(lab, state)
        raise PublishContradiction("The Environment publish submission has no state; inspect it.")
    if operation:
        _record_initial_delay(lab, state, response)
    else:
        _save(lab, state)


def _check_publish_failures(fabric: dict[str, Any]) -> None:
    history = fabric.get("failed_operations", [])
    if not isinstance(history, list):
        raise ValueError("The Fabric failure history is invalid; inspect it before proceeding.")
    failures = [fabric.get("last_failed_operation"), *history]
    if any(isinstance(failure, dict) and failure.get("kind") == "publish" for failure in failures):
        raise ValueError("A previous Environment publish failed; inspect and reconcile it manually before proceeding.")


def _adopt_published_environment(lab: Lab, state: dict[str, Any]) -> bool:
    """Recover when the publish operation record is unusable or expired.

    Fabric's own Environment publishDetails is authoritative: adopt it only when the overall
    publish and every reported component state is Success.
    """
    fabric = state["fabric"]
    environment_id = fabric["items"]["environment"]["id"]
    endpoint = f"workspaces/{fabric['workspace_id']}/environments/{environment_id}"
    body = fabric_api.require(fabric_api.get_with_retries(endpoint), {200}, "Get Environment")
    _validate_environment_identity(body, fabric)
    properties = body.get("properties") if isinstance(body, dict) else None
    details = properties.get("publishDetails") if isinstance(properties, dict) else None
    if not isinstance(details, dict) or details.get("state") != "Success":
        return False
    _validate_component_publish_details(details)
    fabric["environment_published"] = True
    fabric["publish_target"] = canonical_id(details.get("targetVersion"))
    fabric["publish_target_source"] = "environment"
    fabric.pop("pending", None)
    _save(lab, state)
    print("Adopted the Environment's published state reported by Fabric.")
    return True


def _publish_environment(lab: Lab, state: dict[str, Any], *, adopt_published: bool = False) -> None:
    # pylint: disable=too-many-branches,too-many-statements
    fabric = state["fabric"]
    _check_publish_failures(fabric)
    if fabric.get("environment_published"):
        _check_published_environment(lab, state)
        return
    pending = fabric.get("pending")
    if isinstance(pending, dict) and pending.get("kind") == "publish" and pending.get("status") is not None:
        if adopt_published and _adopt_published_environment(lab, state):
            return
        if pending.get("status") == "failed":
            raise ValueError("The Environment publish may have partially failed; inspect it before proceeding.")
        raise ValueError("The recorded Environment publish status is invalid; inspect it before proceeding.")
    if "pending" in fabric:
        if (
            not isinstance(pending, dict)
            or pending.get("kind") != "publish"
            or not (pending.get("operation_id") or pending.get("target_version"))
        ):
            raise ValueError("An Environment publish has an unknown outcome; inspect before proceeding.")
    else:
        fabric["pending"] = {"kind": "publish"}
        _save(lab, state)
        endpoint = (
            f"workspaces/{fabric['workspace_id']}/environments/"
            f"{fabric['items']['environment']['id']}/staging/publish?beta=false"
        )
        response = fabric_api.request("post", endpoint)
        if response.status in {200, 202}:
            _record_publish_submission(lab, state, response)
        else:
            if _definitely_rejected(response):
                if response.status == 429:
                    fabric["retry_not_before"] = time.time() + fabric_api.retry_after(response)
                del fabric["pending"]
                _save(lab, state)
            fabric_api.require(response, {200, 202}, "Publish Environment")
        _save(lab, state)
    pending = fabric["pending"]
    if pending.get("operation_id"):
        _wait_pending(lab, state)
    try:
        target_version = _publish_target_after_wait(lab, state)
    except fabric_api.OperationFailed:
        raise
    except (PublishContradiction, RuntimeError):
        if adopt_published and _adopt_published_environment(lab, state):
            return
        raise
    pending["status"] = "invalid"
    _save(lab, state)
    try:
        target_version = _publish_status(lab, state, target_version)
    except TimeoutError as exc:
        _record_retry(lab, state, exc)
        pending.pop("status", None)
        _save(lab, state)
        raise
    except fabric_api.OperationFailed:
        pending["status"] = "failed"
        _save(lab, state)
        raise
    except PublishContradiction as exc:
        pending["status"] = "invalid"
        pending["detail"] = str(exc)
        _save(lab, state)
        raise
    _record_published(lab, state, target_version)


def _create_private_endpoint(lab: Lab, state: dict[str, Any], link: str) -> None:
    fabric = state["fabric"]
    target_fqdns = _target_fqdns(lab)
    if "private_endpoint" in fabric["items"]:
        recorded = fabric["items"]["private_endpoint"]
        if not isinstance(recorded, dict) or recorded.get("target_fqdns") != target_fqdns:
            raise ValueError("The recorded managed private endpoint FQDN does not match the lab.")
        endpoint_id = canonical_id(recorded["id"])
        endpoint = f"workspaces/{fabric['workspace_id']}/managedPrivateEndpoints/{endpoint_id}"
        body = fabric_api.require(fabric_api.get_with_retries(endpoint), {200}, "Get managed private endpoint")
    else:
        endpoint = f"workspaces/{fabric['workspace_id']}/managedPrivateEndpoints"
        body = _created_response(
            lab,
            state,
            "private_endpoint",
            endpoint,
            {
                "name": PRIVATE_ENDPOINT,
                "targetPrivateLinkResourceId": link,
                "targetFQDNs": target_fqdns,
                "requestMessage": f"Dedicated {OWNER} lab {lab.lab_id}.",
            },
        )
    if (
        not isinstance(body, dict)
        or body.get("name") != PRIVATE_ENDPOINT
        or body.get("targetPrivateLinkResourceId") != link
        or ("targetFQDNs" in body and body["targetFQDNs"] != target_fqdns)
    ):
        raise RuntimeError("The managed private endpoint or its target FQDN does not match the recorded lab.")
    if "targetFQDNs" not in body:
        print("Fabric did not return the endpoint FQDN; verify it in the portal before running the notebook.")
    endpoint_id = canonical_id(body.get("id"))
    if "private_endpoint" in fabric["items"] and endpoint_id != fabric["items"]["private_endpoint"]["id"]:
        raise RuntimeError("The managed private endpoint ID does not match the recorded lab.")
    if "private_endpoint" not in fabric["items"]:
        fabric["items"]["private_endpoint"] = {"id": endpoint_id, "target_fqdns": target_fqdns}
        del fabric["pending"]
        _save(lab, state)


def deploy(lab: Lab, target: FabricTarget, *, adopt_published: bool = False) -> None:
    """Create the dedicated workspace and its items, resuming recorded LROs where possible."""
    if not target.polaris_route_verified:
        raise ValueError(
            "The isolated throwaway Fabric test must verify both target FQDNs before deploying the Polaris notebook."
        )
    check_local_sources()
    with _state_lock(lab):
        try:
            _deploy(lab, target, adopt_published=adopt_published)
        except fabric_api.RetryLater as exc:
            state = _read_state(lab)
            if isinstance(state.get("fabric"), dict):
                _record_retry(lab, state, exc)
            else:
                state["fabric_retry_not_before"] = time.time() + exc.delay
                _save(lab, state)
            raise


def _deploy(lab: Lab, target: FabricTarget, *, adopt_published: bool = False) -> None:
    polaris_uri = _polaris_catalog_uri(lab)
    target_fqdns = _target_fqdns(lab)
    state = _read_state(lab)
    if state.get("exclusive_deployment") is not True:
        raise ValueError("This record does not establish a newly deployed exclusive lab; inspect before proceeding.")
    if "fabric_retry_not_before" in state:
        until = state["fabric_retry_not_before"]
        if not isinstance(until, (int, float)) or isinstance(until, bool) or not math.isfinite(until):
            raise ValueError("The recorded Fabric retry deadline is invalid.")
        fabric_api.wait_delay(max(0, math.ceil(until - time.time())), time.monotonic() + 1800)
        del state["fabric_retry_not_before"]
        _save(lab, state)
    if isinstance(state.get("fabric"), dict):
        _honor_delay(lab, state)
    vault, link = _target(state, lab)
    fabric = _existing_fabric(lab, state, target.workspace_name, target.capacity_id)
    if fabric is not None:
        recorded_endpoint = fabric["items"].get("private_endpoint")
        if recorded_endpoint is not None and (
            not isinstance(recorded_endpoint, dict) or recorded_endpoint.get("target_fqdns") != target_fqdns
        ):
            raise ValueError(
                "The existing managed private endpoint cannot be updated in place; "
                "inspect the recorded endpoint before proceeding."
            )
    if fabric is None:
        fabric = _start_workspace(lab, state, target.workspace_name, target.capacity_id)
    _create_item(lab, state, "lakehouse")
    environment = _environment_definition()
    _create_item(lab, state, "environment", environment)
    settled = _ensure_environment_definition(lab, state, environment, link, adopt_published=adopt_published)
    _publish_environment(lab, state, adopt_published=adopt_published)
    _verify_environment_libraries(lab, state)
    _create_private_endpoint(lab, state, link)
    pending = fabric.get("pending")
    if isinstance(pending, dict) and pending.get("kind") == "notebook-update":
        # Finish an interrupted update of either notebook before the other one may use the pending slot.
        settled |= _settle_late_pending(lab, state, link)
    for kind in NOTEBOOK_KINDS:
        if kind == "notebook" and fabric.get("environment_verified_hash") != _definition_hash(environment):
            raise RuntimeError("The Spark notebook requires the verified v2.3 Environment; it was not updated.")
        _create_item(
            lab,
            state,
            kind,
            _notebook_definition(fabric, vault, target, polaris_uri, _s3_endpoint(lab), kind),
            reconcile=None if kind not in settled else False,
        )
    print(f"Fabric workspace and items are created: {target.workspace_name}")
    print("Approve the private endpoint, register the gateway, create S3 identities and shortcuts before running.")


def _settle_late_pending(lab: Lab, state: dict[str, Any], link: str) -> set[str]:
    """Record an interrupted later-stage operation before an Environment update may use the pending slot.

    A v2.2 record can hold a pending endpoint or notebook operation while its Environment is already
    published; the v2.3 Environment upgrade must not overwrite that record. Returns the notebook kinds
    whose definition was just settled, so the caller does not submit the same definition twice.
    """
    fabric = state["fabric"]
    pending = fabric.get("pending")
    if not isinstance(pending, dict):
        return set()
    if pending.get("kind") == "notebook-update":
        if not _recorded_update(fabric, pending):
            raise ValueError("A Notebook update has an unknown outcome; inspect it before proceeding.")
        kind = _update_item_kind(pending)
        _complete_notebook_update(lab, state, wait=True)
        return {kind}
    if pending.get("kind") in NOTEBOOK_KINDS:
        # Resumes the recorded creation only; a creation pending record never issues a new POST.
        kind = pending["kind"]
        _create_item(lab, state, kind)
        return {kind} if "definition_hash" in fabric["items"][kind] else set()
    if pending.get("kind") == "private_endpoint":
        _create_private_endpoint(lab, state, link)
    return set()


def _check_private_endpoint(fabric: dict[str, Any], link: str, target_fqdns: list[str]) -> None:
    workspace_id = fabric["workspace_id"]
    private_endpoints = fabric_api.list_all(f"workspaces/{workspace_id}/managedPrivateEndpoints")
    recorded = fabric["items"].get("private_endpoint")
    expected_endpoints = {canonical_id(recorded["id"])} if recorded else set()
    if recorded:
        endpoint = f"workspaces/{workspace_id}/managedPrivateEndpoints/{recorded['id']}"
        body = fabric_api.require(fabric_api.get_with_retries(endpoint), {200}, "Get managed private endpoint")
        if not isinstance(body, dict) or not all(
            (
                body.get("id") == recorded["id"],
                body.get("name") == PRIVATE_ENDPOINT,
                body.get("targetPrivateLinkResourceId") == link,
                "targetFQDNs" not in body or body["targetFQDNs"] == target_fqdns,
            )
        ):
            raise ValueError("The managed private endpoint no longer matches the recorded lab.")
    if any(item.get("id") not in expected_endpoints for item in private_endpoints):
        raise ValueError("The workspace contains an unexpected managed private endpoint; it will not be deleted.")


def _check_workspace_contents(fabric: dict[str, Any], link: str, target_fqdns: list[str]) -> None:
    workspace_id = fabric["workspace_id"]
    if not isinstance(fabric.get("items"), dict) or set(fabric["items"]) - CREATION_KINDS:
        raise ValueError("The recorded Fabric item inventory is invalid.")
    for kind in ("lakehouse", "environment", *NOTEBOOK_KINDS):
        if kind in fabric["items"]:
            _check_item(fabric, kind)
    items = fabric_api.list_all(f"workspaces/{workspace_id}/items")
    expected = {canonical_id(value["id"]) for kind, value in fabric["items"].items() if kind != "private_endpoint"}
    lakehouse = fabric["items"].get("lakehouse")
    if lakehouse:
        body = fabric_api.require(
            fabric_api.get_with_retries(f"workspaces/{workspace_id}/lakehouses/{lakehouse['id']}"),
            {200},
            "Get Lakehouse",
        )
        properties = body.get("properties") if isinstance(body, dict) else None
        sql_endpoint = properties.get("sqlEndpointProperties") if isinstance(properties, dict) else None
        if isinstance(sql_endpoint, dict) and sql_endpoint.get("id"):
            expected.add(canonical_id(sql_endpoint["id"]))
    if any(item.get("id") not in expected for item in items):
        raise ValueError("The workspace contains an unexpected item; it will not be deleted.")
    _check_private_endpoint(fabric, link, target_fqdns)


def _clear_failed_pending(lab: Lab, state: dict[str, Any]) -> None:
    fabric = state["fabric"]
    pending = fabric.get("pending")
    kinds = CREATION_KINDS | UPDATE_KINDS | {"publish"}
    if not isinstance(pending, dict) or pending.get("kind") not in kinds or pending.get("status") != "failed":
        raise ValueError("The failed Fabric operation record is invalid.")
    if pending["kind"] in CREATION_KINDS:
        raise ValueError(
            "The failed Fabric creation may have left a partial item, even if inventory is empty. "
            "Inspect and reconcile it manually before retrying or cleanup; the pending record was retained."
        )
    if pending["kind"] == "publish":
        raise ValueError("The failed Environment publish may have partial effects; inspect it before proceeding.")
    if pending.get("operation_id"):
        canonical_id(pending["operation_id"])
    elif pending["kind"] != "publish" or not pending.get("target_version"):
        raise ValueError("The failed Fabric operation has no verifiable operation ID.")
    if pending["kind"] in UPDATE_KINDS:
        if not _recorded_update(fabric, pending):
            raise ValueError("The failed Notebook or Environment update does not match the recorded item.")
        fabric["items"][_update_item_kind(pending)].pop("definition_hash", None)
    _, link = _target(state, lab)
    _check_workspace(lab, fabric)
    _check_workspace_contents(fabric, link, _target_fqdns(lab, require_polaris=False))
    _record_failure(fabric, dict(pending))
    del fabric["pending"]
    _save(lab, state)


def _finish_pending_for_teardown(lab: Lab, state: dict[str, Any], pending: dict[str, Any]) -> None:
    fabric = state["fabric"]
    kind = pending.get("kind")
    if pending.get("operation_id"):
        _wait_pending(lab, state)
    if kind == "publish":
        target = _publish_target_after_wait(lab, state)
        pending["status"] = "invalid"
        _save(lab, state)
        try:
            target = _publish_status(lab, state, target)
        except TimeoutError as exc:
            _record_retry(lab, state, exc)
            pending.pop("status", None)
            _save(lab, state)
            raise
        except PublishContradiction as exc:
            pending["status"] = "invalid"
            pending["detail"] = str(exc)
            _save(lab, state)
            raise
        _record_published(lab, state, target)
    elif kind in UPDATE_KINDS:
        if not _recorded_update(fabric, pending):
            raise ValueError("The Notebook or Environment update does not match the recorded item.")
        _complete_update(lab, state, wait=False)
    else:
        raise ValueError("The Fabric creation succeeded; resume deployment to record its exact item ID before cleanup.")


def _settle_pending_for_teardown(lab: Lab, state: dict[str, Any]) -> None:
    pending = state["fabric"].get("pending")
    if not isinstance(pending, dict):
        raise ValueError("A Fabric operation has an unknown outcome; inspect it before deleting the workspace.")
    kind = pending.get("kind")
    if kind not in CREATION_KINDS | UPDATE_KINDS | {"publish"}:
        raise ValueError("A Fabric operation has an unknown outcome; inspect it before deleting the workspace.")
    if pending.get("status") is None:
        if not pending.get("operation_id") and not (kind == "publish" and pending.get("target_version")):
            raise ValueError("A Fabric operation has an unknown outcome; inspect it before deleting the workspace.")
        try:
            _finish_pending_for_teardown(lab, state, pending)
        except fabric_api.OperationFailed:
            pending["status"] = "failed"
            _save(lab, state)
        else:
            return
    if pending.get("status") != "failed":
        raise ValueError("The recorded Fabric operation status is invalid.")
    _clear_failed_pending(lab, state)


def _finish_workspace_deletion(lab: Lab, state: dict[str, Any], *, wait: bool) -> None:
    fabric = state["fabric"]
    if wait:
        _wait_pending(lab, state)
    pending = fabric["pending"]
    if pending.get("status") != "succeeded":
        pending["status"] = "succeeded"
        _save(lab, state)
    response = fabric_api.get_with_retries(f"workspaces/{fabric['workspace_id']}")
    if response.status == 200:
        raise RuntimeError("The workspace is still visible after deletion; its ownership record was retained.")
    fabric_api.require(response, {404}, "Verify workspace deletion")
    fabric["deleted"] = True
    del fabric["pending"]
    del state["fabric_workspace_id"]
    _save(lab, state)
    print("The dedicated Fabric workspace was deleted; the shared capacity was not changed.")


def teardown(lab: Lab) -> None:
    """Reconcile previous operations without issuing an unsafe workspace DELETE."""
    with _state_lock(lab):
        try:
            _teardown(lab)
        except fabric_api.RetryLater as exc:
            state = _read_state(lab)
            if isinstance(state.get("fabric"), dict):
                _record_retry(lab, state, exc)
            raise


def _refuse_workspace_deletion() -> NoReturn:
    raise RuntimeError(
        "Automatic workspace deletion is disabled: Fabric cannot atomically guard its inventory against concurrent "
        "unrecorded items. The workspace ownership record was retained. Ask a Fabric administrator to inspect "
        "the exact workspace and OneLake contents, preserve unrelated data and backups, and arrange separately "
        "approved cleanup under exclusive control."
    )


def _resume_workspace_deletion(
    lab: Lab, state: dict[str, Any], workspace_id: str, link: str, target_fqdns: list[str]
) -> None:
    fabric = state["fabric"]
    pending = fabric["pending"]
    if pending.get("workspace_id") != workspace_id:
        raise ValueError("The pending workspace deletion does not match the recorded workspace.")
    if pending.get("status") == "succeeded":
        _finish_workspace_deletion(lab, state, wait=False)
        return
    if pending.get("status") == "failed":
        _check_workspace(lab, fabric)
        _check_workspace_contents(fabric, link, target_fqdns)
        _refuse_workspace_deletion()
    if pending.get("status") is None and pending.get("operation_id"):
        _finish_workspace_deletion(lab, state, wait=True)
        return
    raise ValueError("Workspace deletion has an unknown outcome; inspect it before retrying.")


def _teardown(lab: Lab) -> None:
    state = _read_state(lab)
    fabric = state.get("fabric")
    if not isinstance(fabric, dict) or not fabric.get("workspace_id") or fabric.get("deleted"):
        raise ValueError("No active, recorded Fabric workspace is available for deletion.")
    _honor_delay(lab, state)
    workspace_id = canonical_id(fabric["workspace_id"])
    if state.get("fabric_workspace_id") != workspace_id:
        raise ValueError("The Fabric workspace ownership record is inconsistent.")
    _, link = _target(state, lab)
    if "pending" in fabric:
        pending = fabric["pending"]
        if isinstance(pending, dict) and pending.get("kind") == "workspace-delete":
            _resume_workspace_deletion(lab, state, workspace_id, link, _target_fqdns(lab, require_polaris=False))
            return
        _settle_pending_for_teardown(lab, state)
    _check_workspace(lab, fabric)
    _check_workspace_contents(fabric, link, _target_fqdns(lab, require_polaris=False))
    _refuse_workspace_deletion()


def main(argv: list[str] | None = None) -> int:
    """Show a local plan unless the requested Fabric change is explicitly confirmed."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    create = commands.add_parser("deploy", allow_abbrev=False)
    create.add_argument("--config", type=Path, required=True)
    create.add_argument("--workspace-name", required=True)
    create.add_argument("--capacity-id", required=True)
    create.add_argument("--ca-bundle", type=Path, required=True)
    create.add_argument("--bucket", default="fabric-inventory-demo")
    create.add_argument("--s3-region", default=S3_REGION)
    create.add_argument("--confirm", action="store_true")
    create.add_argument("--exclusive-lab", action="store_true")
    create.add_argument(
        "--polaris-route-verified",
        action="store_true",
        help="Attest that the disposable Fabric MPE test verified both Polaris and S3 FQDNs.",
    )
    create.add_argument(
        "--adopt-published-environment",
        action="store_true",
        help="Recovery: if the publish operation record is unusable, accept Fabric's own Success publish state.",
    )
    remove = commands.add_parser("teardown", allow_abbrev=False)
    remove.add_argument("--config", type=Path, required=True)
    remove.add_argument("--confirm", action="store_true")
    args = parser.parse_args(argv)
    try:
        lab = load_lab(_safe_output(args.config))
        if args.action == "deploy":
            name = _workspace_name(args.workspace_name)
            capacity = canonical_id(args.capacity_id)
            ca_pem = public_ca(args.ca_bundle.read_text(encoding="ascii"))
            validate_bucket(args.bucket)
            if not re.fullmatch(r"[a-z0-9-]{1,40}", args.s3_region):
                raise ValueError("Use an explicit lowercase S3 region.")
            print(f"Fabric target: new workspace {name} on capacity {capacity}.")
            print(
                f"Creates a Lakehouse, Environment and private endpoint; creates or updates the bound {NOTEBOOK} "
                f"(Spark) and {POLARS_NOTEBOOK} (polars) notebooks."
            )
            print(
                "Redeploying replaces the remote notebook definition, including any saved outputs, from local source."
            )
            print(
                "A changed Environment definition is staged, republished and verified before the Spark notebook "
                "is updated."
            )
            print("Publishing uses capacity.")
            print(EXCLUSIVITY_WARNING)
            print(
                "Polaris deployment requires a successful disposable MPE test for both target FQDNs; "
                "use --polaris-route-verified only after it passes."
            )
            if args.confirm:
                if not args.exclusive_lab:
                    raise ValueError("Confirmed deployment requires explicit --exclusive-lab acceptance.")
                deploy(
                    lab,
                    FabricTarget(name, capacity, ca_pem, args.bucket, args.s3_region, args.polaris_route_verified),
                    adopt_published=args.adopt_published_environment,
                )
            else:
                print(
                    "Plan only. No Fabric calls were made; deployment requires --confirm --exclusive-lab "
                    "--polaris-route-verified."
                )
        else:
            print(f"Fabric recovery target: recorded dedicated workspace for {lab.resource_group}.")
            print("Automatic workspace deletion is disabled because its inventory can change concurrently.")
            if args.confirm:
                teardown(lab)
            else:
                print("Plan only. No Fabric calls were made; --confirm checks recorded operations and inventory.")
        return 0
    except (ValueError, KeyError, TypeError, OSError, RuntimeError) as error:
        print(f"Fabric {args.action} failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

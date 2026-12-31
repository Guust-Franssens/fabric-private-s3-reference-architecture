"""Verify Fabric deployment gates, LRO recovery and dedicated-workspace cleanup."""

# pylint: disable=too-many-lines

from __future__ import annotations

import ast
import base64
from dataclasses import replace
import json
from pathlib import Path
import re
from threading import Event, Thread
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from scripts import deploy_fabric, deploy_lab, fabric_api, provision_rustfs, sync_dbt_payload
from tests.support import public_certificate, write_lab_record
from tests.test_bind_notebook import polars_notebook, spark_notebook

_real_publish_wait = deploy_fabric._wait_publish_operation  # pylint: disable=protected-access
_real_operation_wait = fabric_api.wait_operation
V22_REQUIREMENTS = ["pyiceberg[pyarrow]==0.12.0", "pyarrow>=19,<26", "cryptography>=42"]
V23_REQUIREMENTS = [*V22_REQUIREMENTS, *deploy_fabric.SPARK_REQUIRED_PINS]
PAYLOAD_SOURCES = {
    "dbt/dbt_project.yml": "name: inventory\n",
    "lineage/inventory_lineage.py": "EMITTER = True\n",
    "lineage/run_evidence.py": "PUBLISHER = True\n",
}


def _environment_yml(requirements: list[str]) -> str:
    return "dependencies:\n  - pip:\n" + "".join(f"      - {line}\n" for line in requirements)


def _fabric_libraries(requirements: list[str]) -> list[dict[str, Any]]:
    """Fabric's published library list: each requirement split at its first run of "=" (seen on a live publish)."""
    libraries = []
    for requirement in requirements:
        name, separator, version = re.fullmatch(r"([^=]*)(=*)(.*)", requirement).groups()
        libraries.append({"name": name, "libraryType": "External", "version": version if separator else None})
    return libraries


def _write_payload_sources(root: Path) -> bytes:
    """A synthetic dbt/ and lineage/ tree; returns the payload zip the sync script would embed from it."""
    for name, text in PAYLOAD_SOURCES.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text, encoding="utf-8")
    return sync_dbt_payload.build_zip(sync_dbt_payload.payload_files(root))


def _write_sources(root: Path, monkeypatch: pytest.MonkeyPatch, requirements: list[str] | None = None) -> None:
    """Point deploy at synthetic v2.3 notebooks, their dbt payload sources and Environment sources under `root`."""
    archive = _write_payload_sources(root / "payload")
    templates = root / "templates"
    templates.mkdir(parents=True, exist_ok=True)
    for name, notebook in (("spark.ipynb", spark_notebook(archive)), ("polars.ipynb", polars_notebook(archive))):
        (templates / name).write_text(json.dumps(notebook), encoding="utf-8")
    environment = root / "environment"
    (environment / "Libraries" / "PublicLibraries").mkdir(parents=True, exist_ok=True)
    (environment / "Setting").mkdir(parents=True, exist_ok=True)
    (environment / "Libraries" / "PublicLibraries" / "environment.yml").write_text(
        _environment_yml(requirements or V23_REQUIREMENTS), encoding="utf-8"
    )
    (environment / "Setting" / "Sparkcompute.yml").write_text(
        (
            deploy_fabric.ROOT / "fabric" / "environments" / deploy_fabric.ENVIRONMENT / "Setting" / "Sparkcompute.yml"
        ).read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    monkeypatch.setattr(deploy_fabric, "TEMPLATE", templates / "spark.ipynb")
    monkeypatch.setattr(deploy_fabric, "POLARS_TEMPLATE", templates / "polars.ipynb")
    monkeypatch.setattr(deploy_fabric, "PAYLOAD_ROOT", root / "payload")
    monkeypatch.setattr(deploy_fabric, "ENVIRONMENT_ROOT", environment)


@pytest.mark.parametrize("conflict", ["nested-state", "nested-target", "status", "location"])
def test_submission_conflicts_remain_blocked_on_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    """Every explicit conflicting submission observation survives a retry."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    other = str(uuid4())
    version = fabric_service.ids["version"]
    body = {"publishDetails": {"state": "Success", "targetVersion": version}}
    headers = {"x-ms-operation-id": operation}
    if conflict == "nested-state":
        body["properties"] = {"publishDetails": {"state": "Failed", "targetVersion": version}}
    elif conflict == "nested-target":
        body["properties"] = {"publishDetails": {"targetVersion": other}}
    elif conflict == "status":
        body["status"] = "Failed"
    else:
        headers["location"] = f"https://api.fabric.microsoft.com/v1/operations/{other}"
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, headers, body)
        if method == "get" and endpoint == f"operations/{operation}":
            return fabric_api.Response(200, {}, {"status": "Succeeded", "operationId": operation})
        if method == "get" and endpoint == f"operations/{operation}/result":
            return fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": version}})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(RuntimeError):
        deploy_fabric.deploy(lab, target)
    with pytest.raises((RuntimeError, ValueError)):
        deploy_fabric.deploy(lab, target)
    calls = [endpoint for _, endpoint, _ in fabric_service.calls]
    assert sum(endpoint.endswith("/staging/publish?beta=false") for endpoint in calls) == 1
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for endpoint in calls)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["status"] in {
        "invalid",
        "failed",
    }


@pytest.mark.parametrize("conflict", ["operation", "nested-state", "nested-target"])
def test_revalidation_conflicts_remain_blocked_on_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    """Additional Environment metadata cannot invalidate the checked publish unnoticed."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    version = fabric["publish_target"]
    body = {"properties": {"publishDetails": {"state": "Success", "targetVersion": version}}}
    if conflict == "operation":
        fabric["publish_operation_id"] = str(uuid4())
        state = json.loads(lab.state_path.read_text(encoding="utf-8"))
        state["fabric"] = fabric
        lab.state_path.write_text(json.dumps(state), encoding="utf-8")
        body["operationId"] = str(uuid4())
    else:
        body["publishDetails"] = {
            "state": "Failed" if conflict == "nested-state" else "Success",
            "targetVersion": str(uuid4()) if conflict == "nested-target" else version,
        }
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(200, {}, body)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    for _ in range(2):
        with pytest.raises((RuntimeError, ValueError)):
            deploy_fabric.deploy(lab, target)
    assert not any(endpoint.endswith("/updateDefinition") for _, endpoint, _ in fabric_service.calls)
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


@pytest.mark.parametrize("interrupted", [False, True])
def test_poll_target_requires_matching_result_after_observation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    interrupted: bool,
) -> None:
    """Poll metadata may corroborate a result but cannot disappear after a timeout."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    version = fabric_service.ids["version"]
    request = fabric_service.request
    poll_count = 0

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal poll_count
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
        if method == "get" and endpoint == f"operations/{operation}":
            poll_count += 1
            if interrupted and poll_count == 2:
                raise TimeoutError("interrupted after an observation")
            return fabric_api.Response(
                200,
                {},
                {
                    "status": "Running" if interrupted and poll_count == 1 else "Succeeded",
                    "publishDetails": {"targetVersion": version},
                },
            )
        if method == "get" and endpoint == f"operations/{operation}/result":
            result_version = str(uuid4()) if interrupted else version
            return fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": result_version}})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    monkeypatch.setattr(deploy_fabric.time, "sleep", lambda _: None)
    if not interrupted:
        try:
            deploy_fabric.deploy(lab, target)
        except RuntimeError as exc:
            pytest.fail(f"Matching poll and result must publish successfully: {exc}")
        assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["environment_published"]
    else:
        with pytest.raises(TimeoutError):
            deploy_fabric.deploy(lab, target)
        pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
        assert pending.get("observed_target_version") == version
        for _ in range(2):
            with pytest.raises((RuntimeError, ValueError)):
                deploy_fabric.deploy(lab, target)
        assert not any(
            endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls
        )
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


@pytest.mark.parametrize("operation_in_submission", [False, True])
def test_synchronous_observed_operation_id_survives_timeout(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    operation_in_submission: bool,
) -> None:
    """Uncorrelated IDs are observations, not authority, and cannot be forgotten."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    other = str(uuid4())
    version = fabric_service.ids["version"]
    request = fabric_service.request
    reads = 0

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal reads
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            body: dict[str, Any] = {"publishDetails": {"state": "Running", "targetVersion": version}}
            if operation_in_submission:
                body["operationId"] = operation
            return fabric_api.Response(200, {}, body)
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            reads += 1
            if reads == 2:
                raise TimeoutError("interrupted after an observation")
            return fabric_api.Response(
                200,
                {},
                {
                    "operationId": operation if reads == 1 else other,
                    "properties": {"publishDetails": {"state": "Running", "targetVersion": version}},
                },
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric.time, "sleep", lambda _: None)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending.get("observed_operation_id") == operation
    for _ in range(2):
        with pytest.raises((RuntimeError, ValueError)):
            deploy_fabric.deploy(lab, target)
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls)
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


def test_published_revalidation_ignores_unrelated_pending_operation_id(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Notebook operation identifiers are not publish operation identifiers."""
    lab, _ = fabric_inputs
    version, publish_operation, notebook_operation = (str(uuid4()) for _ in range(3))
    state = {
        "fabric": {
            "workspace_id": str(uuid4()),
            "items": {"environment": {"id": str(uuid4())}},
            "publish_target_source": "response",
            "publish_operation_id": publish_operation,
            "pending": {"kind": "notebook-update", "operation_id": notebook_operation},
        }
    }
    body = {
        "operationId": publish_operation,
        "properties": {"publishDetails": {"state": "Success", "targetVersion": version}},
    }
    monkeypatch.setattr(fabric_api, "request", lambda *_args: fabric_api.Response(200, {}, body))
    assert deploy_fabric._publish_status(lab, state, version) == version  # pylint: disable=protected-access


@pytest.fixture(name="fabric_inputs")
def _fabric_inputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[deploy_lab.Lab, deploy_fabric.FabricTarget]:
    cache = tmp_path / ".cache"
    cache.mkdir()
    monkeypatch.setattr(deploy_lab, "ROOT", tmp_path)
    monkeypatch.setattr(deploy_lab, "_safe_output", lambda path: path)
    monkeypatch.setattr(deploy_fabric, "_safe_output", lambda path: path)
    _write_sources(tmp_path / "sources", monkeypatch)
    subscription = str(uuid4())
    lab = deploy_lab.Lab(
        lab_id=uuid4().hex,
        subscription_id=subscription,
        location="swedencentral",
        gateway_admin_username="labgateway",
        minio_admin_username="labminio",
        minio_ssh_public_key_file=tmp_path / "id_ed25519.pub",
        operator_object_id=str(uuid4()),
        s3_fqdn="s3.example.com",
        polaris_fqdn="polaris.example.com",
        gateway_vm_size="Standard_D4s_v5",
        minio_vm_size="Standard_D2s_v5",
    )
    target = deploy_fabric.FabricTarget(
        "Operations-Private Inventory Dev",
        str(uuid4()),
        public_certificate(),
        "fabric-inventory-demo",
        "us-east-1",
        polaris_route_verified=True,
    )
    group_id = f"/subscriptions/{subscription}/resourceGroups/{lab.resource_group}"
    write_lab_record(
        lab,
        phase="azure-ready",
        outputs={
            "keyVaultName": {"value": "kv-abcdefghijklm"},
            "privateLinkServiceId": {
                "value": f"{group_id}/providers/Microsoft.Network/privateLinkServices/inventory-private-link"
            },
        },
    )
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["exclusive_deployment"] = True
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    return lab, target


class _FabricService:  # pylint: disable=too-many-instance-attributes
    def __init__(self, lab: deploy_lab.Lab, target: deploy_fabric.FabricTarget) -> None:
        self.lab = lab
        self.target = target
        self.ids = {
            name: str(uuid4())
            for name in (
                "workspace",
                "lakehouse",
                "environment",
                "notebook",
                "notebook_polars",
                "mpe",
                "sql",
                "op",
                "version",
                "notebook_op",
                "notebook_polars_op",
                "update_op",
                "notebook_polars_update_op",
                "environment_update_op",
            )
        }
        self.items: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, str, Any]] = []
        self.notebook_definition: dict[str, Any] | None = None
        self.polars_definition: dict[str, Any] | None = None
        self.staged_environment: dict[str, Any] | None = None
        self.published_environment: dict[str, Any] | None = None
        self.libraries: list[dict[str, Any]] | None = None
        self.async_environment_update = False
        self.workspace_created = False
        self.timeout_next = False
        self.unknown_workspace = False
        self.extra_item = False
        self.async_notebook_create = False
        self.async_notebook_update = False

    def list_all(self, endpoint: str) -> list[dict[str, Any]]:
        """Return the fake service's complete inventory."""
        if endpoint == "capacities":
            return [{"id": self.target.capacity_id, "state": "Active"}]
        if endpoint == "workspaces":
            return [self._workspace()] if self.workspace_created else []
        if endpoint.endswith("/items"):
            result = [item for name, item in self.items.items() if name != "mpe"]
            if "lakehouse" in self.items:
                result.append({"id": self.ids["sql"], "type": "SQLEndpoint"})
            if self.extra_item:
                result.append({"id": str(uuid4()), "type": "Notebook"})
            return result
        if endpoint.endswith("/managedPrivateEndpoints"):
            return [self.items["mpe"]] if "mpe" in self.items else []
        raise AssertionError(f"Unexpected list endpoint: {endpoint}")

    def _workspace(self) -> dict[str, Any]:
        return {
            "id": self.ids["workspace"],
            "displayName": self.target.workspace_name,
            "capacityId": self.target.capacity_id,
            "description": f"Dedicated {deploy_lab.OWNER} lab {self.lab.lab_id}.",
        }

    def _item(self, name: str, display: str, item_type: str) -> dict[str, Any]:
        item = {
            "id": self.ids[name],
            "workspaceId": self.ids["workspace"],
            "displayName": display,
            "type": item_type,
        }
        self.items[name] = item
        return item

    # pylint: disable-next=too-many-return-statements
    def _post(self, endpoint: str, payload: dict[str, Any] | None) -> fabric_api.Response:
        if endpoint == "workspaces":
            self.workspace_created = True
            if self.unknown_workspace:
                raise RuntimeError("Simulated lost workspace response")
            return fabric_api.Response(201, {}, self._workspace())
        if endpoint.endswith("/lakehouses"):
            assert payload and payload["creationPayload"] == {"enableSchemas": True}
            self._item("lakehouse", deploy_fabric.LAKEHOUSE, "Lakehouse")
            return fabric_api.Response(202, {"x-ms-operation-id": self.ids["op"]}, None)
        if endpoint.endswith("/environments"):
            assert payload and "definition" in payload
            self.staged_environment = payload["definition"]
            return fabric_api.Response(201, {}, self._item("environment", deploy_fabric.ENVIRONMENT, "Environment"))
        if endpoint.endswith("/staging/publish?beta=false"):
            self.published_environment = self.staged_environment
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Running", "targetVersion": self.ids["version"]}}
            )
        if endpoint.endswith("/managedPrivateEndpoints"):
            assert payload and payload["targetFQDNs"] == [self.lab.s3_fqdn, self.lab.polaris_fqdn]
            body = {
                "id": self.ids["mpe"],
                "name": deploy_fabric.PRIVATE_ENDPOINT,
                "targetPrivateLinkResourceId": payload["targetPrivateLinkResourceId"],
            }
            self.items["mpe"] = body
            return fabric_api.Response(201, {}, body)
        if endpoint.endswith("/notebooks"):
            assert payload and "definition" in payload
            name = "notebook" if payload["displayName"] == deploy_fabric.NOTEBOOK else "notebook_polars"
            self._set_notebook(name, payload["definition"])
            item = self._item(name, payload["displayName"], "Notebook")
            if self.async_notebook_create:
                return fabric_api.Response(202, {"x-ms-operation-id": self.ids[f"{name}_op"]}, None)
            return fabric_api.Response(201, {}, item)
        if endpoint.endswith("/updateDefinition"):
            assert payload and "definition" in payload
            if "/environments/" in endpoint:
                self.staged_environment = payload["definition"]
                if self.async_environment_update:
                    return fabric_api.Response(202, {"x-ms-operation-id": self.ids["environment_update_op"]}, None)
                return fabric_api.Response(200, {}, None)
            name = "notebook" if f"/items/{self.ids['notebook']}/" in endpoint else "notebook_polars"
            self._set_notebook(name, payload["definition"])
            if self.async_notebook_update:
                operation = self.ids["update_op" if name == "notebook" else "notebook_polars_update_op"]
                return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
            return fabric_api.Response(200, {}, None)
        raise AssertionError(f"Unexpected POST endpoint: {endpoint}")

    def _set_notebook(self, name: str, definition: dict[str, Any]) -> None:
        if name == "notebook":
            self.notebook_definition = definition
        else:
            self.polars_definition = definition

    def published_libraries(self) -> list[dict[str, Any]]:
        """Libraries Fabric reports for the last published Environment definition."""
        if self.libraries is not None:
            return self.libraries
        # Tests that script the publish themselves never reach the fake publish POST.
        published = self.published_environment or self.staged_environment
        if published is None:
            return []
        parts = {part["path"]: part["payload"] for part in published["parts"]}
        text = base64.b64decode(parts["Libraries/PublicLibraries/environment.yml"]).decode("utf-8")
        lines = [re.fullmatch(r"\s*-\s+(\S.*?)\s*", line) for line in text.splitlines()]
        return _fabric_libraries([line.group(1) for line in lines if line and line.group(1) != "pip:"])

    def _get(self, endpoint: str) -> fabric_api.Response:  # pylint: disable=too-many-return-statements
        workspace = f"workspaces/{self.ids['workspace']}"
        if endpoint == f"{workspace}/environments/{self.ids['environment']}/libraries?beta=false":
            return fabric_api.Response(200, {}, {"libraries": self.published_libraries(), "continuationToken": "null"})
        if endpoint == workspace:
            if self.workspace_created:
                return fabric_api.Response(200, {}, self._workspace())
            return fabric_api.Response(404, {}, {"errorCode": "WorkspaceNotFound"})
        if endpoint == f"operations/{self.ids['op']}/result":
            return fabric_api.Response(200, {}, self.items["lakehouse"])
        if endpoint == f"operations/{self.ids['notebook_op']}/result":
            return fabric_api.Response(200, {}, self.items["notebook"])
        if endpoint == f"operations/{self.ids['notebook_polars_op']}/result":
            return fabric_api.Response(200, {}, self.items["notebook_polars"])
        if endpoint.startswith(f"{workspace}/items/"):
            identifier = endpoint.rsplit("/", 1)[1]
            return fabric_api.Response(200, {}, next(item for item in self.items.values() if item["id"] == identifier))
        if endpoint == f"{workspace}/environments/{self.ids['environment']}":
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": "Success", "targetVersion": self.ids["version"]}}}
            )
        if endpoint == f"{workspace}/lakehouses/{self.ids['lakehouse']}":
            return fabric_api.Response(200, {}, {"properties": {"sqlEndpointProperties": {"id": self.ids["sql"]}}})
        if endpoint == f"{workspace}/managedPrivateEndpoints/{self.ids['mpe']}":
            return fabric_api.Response(200, {}, self.items["mpe"])
        raise AssertionError(f"Unexpected GET endpoint: {endpoint}")

    def request(self, method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        """Route one request to the fake Fabric service."""
        self.calls.append((method, endpoint, payload))
        if method == "post":
            return self._post(endpoint, payload)
        if method == "get":
            return self._get(endpoint)
        if method == "delete" and endpoint == f"workspaces/{self.ids['workspace']}":
            self.workspace_created = False
            return fabric_api.Response(200, {}, None)
        raise AssertionError(f"Unexpected request: {method} {endpoint}")

    def wait(self, _identifier: str, **_kwargs: Any) -> None:
        """Optionally interrupt the first simulated long-running operation."""
        if self.timeout_next:
            self.timeout_next = False
            raise TimeoutError("Simulated interrupted LRO")


@pytest.fixture(name="fabric_service")
def _fabric_service(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], monkeypatch: pytest.MonkeyPatch
) -> _FabricService:
    service = _FabricService(*fabric_inputs)
    monkeypatch.setattr(fabric_api, "request", service.request)
    monkeypatch.setattr(fabric_api, "list_all", service.list_all)
    monkeypatch.setattr(fabric_api, "wait_operation", service.wait)

    def wait_publish(operation: str, _target: str | None, **_kwargs: Any) -> None:
        fabric_api.wait_operation(operation)

    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", wait_publish)
    return service


def test_plan_never_calls_fabric(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A default plan does not create a workspace or start capacity work."""
    lab, target = fabric_inputs
    ca_path = tmp_path / "ca.crt"
    ca_path.write_text(target.ca_pem, encoding="ascii")
    monkeypatch.setattr(deploy_fabric, "load_lab", lambda _path: lab)

    def forbidden(*_args: object) -> None:
        raise AssertionError("The plan must not contact Fabric.")

    monkeypatch.setattr(fabric_api, "request", forbidden)
    monkeypatch.setattr(fabric_api, "list_all", forbidden)
    args = [
        "deploy",
        "--config",
        "ignored.json",
        "--workspace-name",
        target.workspace_name,
        "--capacity-id",
        target.capacity_id,
        "--ca-bundle",
        str(ca_path),
    ]
    assert deploy_fabric.main(args) == 0
    plan = capsys.readouterr().out
    assert "Plan only" in plan
    assert "replaces the remote notebook definition, including any saved outputs" in plan
    with pytest.raises(SystemExit) as error:
        deploy_fabric.main([*args, "--confir"])
    assert error.value.code == 2
    assert deploy_fabric.main([*args, "--confirm"]) == 1
    assert "--exclusive-lab" in capsys.readouterr().err
    assert "fabric" not in json.loads(lab.state_path.read_text(encoding="utf-8"))


def test_confirmed_fabric_deployment_requires_both_flags(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Explicit exclusivity without cost confirmation remains a plan."""
    lab, target = fabric_inputs
    ca_path = tmp_path / "ca.crt"
    ca_path.write_text(target.ca_pem, encoding="ascii")
    monkeypatch.setattr(deploy_fabric, "load_lab", lambda _path: lab)
    calls = []

    def record_deploy(*args: object, **_kwargs: object) -> None:
        assert "replaces the remote notebook definition, including any saved outputs" in capsys.readouterr().out
        calls.append(args)

    monkeypatch.setattr(deploy_fabric, "deploy", record_deploy)
    args = [
        "deploy",
        "--config",
        "ignored.json",
        "--workspace-name",
        target.workspace_name,
        "--capacity-id",
        target.capacity_id,
        "--ca-bundle",
        str(ca_path),
        "--exclusive-lab",
    ]
    assert deploy_fabric.main(args) == 0
    assert not calls
    assert deploy_fabric.main([*args, "--confirm", "--polaris-route-verified"]) == 0
    assert len(calls) == 1


def test_fabric_deployment_requires_route_test_before_any_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Cost confirmation alone cannot deploy a notebook through an unverified Polaris route."""
    lab, target = fabric_inputs
    ca_path = tmp_path / "ca.crt"
    ca_path.write_text(target.ca_pem, encoding="ascii")
    monkeypatch.setattr(deploy_fabric, "load_lab", lambda _path: lab)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("The route gate must run before Fabric calls.")

    monkeypatch.setattr(fabric_api, "request", forbidden)
    monkeypatch.setattr(fabric_api, "list_all", forbidden)
    args = [
        "deploy",
        "--config",
        "ignored.json",
        "--workspace-name",
        target.workspace_name,
        "--capacity-id",
        target.capacity_id,
        "--ca-bundle",
        str(ca_path),
        "--confirm",
        "--exclusive-lab",
    ]
    assert deploy_fabric.main(args) == 1
    assert "isolated throwaway Fabric test" in capsys.readouterr().err
    assert "fabric" not in json.loads(lab.state_path.read_text(encoding="utf-8"))


def test_fabric_refuses_legacy_azure_ownership_record(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tags or legacy state alone do not prove a first-time exclusive Azure deployment."""
    lab, target = fabric_inputs
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    del state["exclusive_deployment"]
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(fabric_api, "list_all", lambda *_args: pytest.fail("Fabric called"))
    with pytest.raises(ValueError, match="does not establish"):
        deploy_fabric.deploy(lab, target)


def test_teardown_plan_never_calls_fabric(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The destructive action is also a local plan without explicit confirmation."""
    lab, _ = fabric_inputs
    monkeypatch.setattr(deploy_fabric, "load_lab", lambda _path: lab)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("The plan must not contact Fabric.")

    monkeypatch.setattr(fabric_api, "request", forbidden)
    monkeypatch.setattr(fabric_api, "list_all", forbidden)
    assert deploy_fabric.main(["teardown", "--config", "ignored.json"]) == 0
    assert "Plan only" in capsys.readouterr().out
    with pytest.raises(SystemExit) as error:
        deploy_fabric.main(["teardown", "--config", "ignored.json", "--confir"])
    assert error.value.code == 2


def test_creates_bound_local_first_items(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """Create one schema-enabled Lakehouse and a bound notebook from local definitions."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert state["fabric"]["environment_published"] is True
    assert set(state["fabric"]["items"]) == {
        "lakehouse",
        "environment",
        "notebook",
        "notebook_polars",
        "private_endpoint",
    }
    environment_hash = state["fabric"]["items"]["environment"]["definition_hash"]
    assert state["fabric"]["environment_verified_hash"] == environment_hash
    assert "pending" not in state["fabric"]
    env_body = next(payload for method, endpoint, payload in fabric_service.calls if endpoint.endswith("/environments"))
    env_parts = {
        part["path"]: base64.b64decode(part["payload"]).decode("utf-8") for part in env_body["definition"]["parts"]
    }
    assert "pyiceberg[pyarrow]==0.12.0" in env_parts["Libraries/PublicLibraries/environment.yml"]
    assert 'runtime_version: "2.0"' in env_parts["Setting/Sparkcompute.yml"]
    notebook_body = next(
        payload for method, endpoint, payload in fabric_service.calls if endpoint.endswith("/notebooks")
    )
    notebook = json.loads(base64.b64decode(notebook_body["definition"]["parts"][0]["payload"]))
    dependencies = notebook["metadata"]["dependencies"]
    assert dependencies["lakehouse"]["default_lakehouse"] == fabric_service.ids["lakehouse"]
    assert dependencies["environment"]["environmentId"] == fabric_service.ids["environment"]
    parameters = "".join(next(cell for cell in notebook["cells"] if cell["id"] == "parameters")["source"])
    assert target.bucket in parameters and "S3_SECRET_NAME" not in parameters
    assert f'S3_ENDPOINT = "https://{lab.s3_fqdn}:9000"' in parameters
    assert f'S3_REGION = "{target.s3_region}"' in parameters
    assert f"https://{lab.polaris_fqdn}:8181/api/catalog" in parameters
    assert "inventory_v2" in parameters and "polaris-fabric-principal" in parameters
    assert "kv-abcdefghijklm.vault.azure.net" in parameters


def test_v2_deploy_requires_polaris_before_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A lab without its Polaris hostname is not partially provisioned as a v2 workspace."""
    lab, target = fabric_inputs
    with pytest.raises(ValueError, match="polaris_fqdn"):
        deploy_fabric.deploy(replace(lab, polaris_fqdn=None), target)
    assert not fabric_service.calls


def test_existing_workspace_is_never_adopted(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A name collision cannot be reused or modified as the dedicated lab workspace."""
    lab, target = fabric_inputs
    fabric_service.workspace_created = True
    with pytest.raises(ValueError, match="already exists"):
        deploy_fabric.deploy(lab, target)
    assert not [call for call in fabric_service.calls if call[0] == "post"]
    assert "fabric" not in json.loads(lab.state_path.read_text(encoding="utf-8"))


def test_interrupted_lro_resumes_without_duplicate_creation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """The operation ID is saved before polling and reused after interruption."""
    lab, target = fabric_inputs
    fabric_service.timeout_next = True
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"] == {"kind": "lakehouse", "operation_id": fabric_service.ids["op"]}
    deploy_fabric.deploy(lab, target)
    creates = [call for call in fabric_service.calls if call[0] == "post" and call[1].endswith("/lakehouses")]
    assert len(creates) == 1


def test_lost_item_create_response_keeps_write_ahead_guard(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost response after a real create must not cause another POST on retry."""
    lab, target = fabric_inputs
    request = fabric_service.request
    lost = False

    def lose_response(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal lost
        response = request(method, endpoint, payload)
        if method == "post" and endpoint.endswith("/lakehouses") and not lost:
            lost = True
            raise RuntimeError("Lost lakehouse response")
        return response

    monkeypatch.setattr(fabric_api, "request", lose_response)
    with pytest.raises(RuntimeError, match="Lost lakehouse response"):
        deploy_fabric.deploy(lab, target)
    assert "lakehouse" in fabric_service.items
    persisted = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.deploy(lab, target)
    assert persisted["pending"] == {"kind": "lakehouse"}
    assert len([call for call in fabric_service.calls if call[0] == "post" and call[1].endswith("/lakehouses")]) == 1


def test_unknown_workspace_outcome_blocks_retry_and_azure_deletion(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost create response must not trigger duplicate creation or orphaning by Azure cleanup."""
    lab, target = fabric_inputs
    fabric_service.unknown_workspace = True
    with pytest.raises(RuntimeError, match="lost workspace"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.deploy(lab, target)
    monkeypatch.setattr(deploy_lab, "_az", lambda *_args: (_ for _ in ()).throw(AssertionError("Azure called")))
    with pytest.raises(ValueError, match="Fabric workspace"):
        deploy_lab.teardown(lab)
    assert len([call for call in fabric_service.calls if call[:2] == ("post", "workspaces")]) == 1


def test_workspace_cleanup_refuses_unknown_items_and_preserves_owned_workspace(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """Unexpected items block recovery, and a clean inventory cannot make deletion atomic."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.extra_item = True
    with pytest.raises(ValueError, match="unexpected item"):
        deploy_fabric.teardown(lab)
    assert not [call for call in fabric_service.calls if call[0] == "delete"]
    fabric_service.extra_item = False
    with pytest.raises(RuntimeError, match="deletion is disabled"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert not state["fabric"].get("deleted")


@pytest.mark.parametrize("status", [400, 403, 429])
def test_rejected_workspace_creation_can_be_retried(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    """A definite rejection removes the creation marker and permits a fresh attempt."""
    lab, target = fabric_inputs
    request = fabric_service.request
    attempted = False

    def reject_once(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal attempted
        if method == "post" and endpoint == "workspaces" and not attempted:
            attempted = True
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(status, {}, {"message": "rejected"})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", reject_once)
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert "fabric" not in state and "fabric_workspace_id" not in state
    deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[:2] == ("post", "workspaces")]) == 2


def test_rejected_workspace_creation_allows_azure_cleanup(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A workspace known not to exist cannot strand the separately owned Azure lab."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def reject_workspace(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if (method, endpoint) == ("post", "workspaces"):
            return fabric_api.Response(403, {}, {"message": "rejected"})
        return request(method, endpoint, payload)

    calls = []

    def fake_azure(_lab: deploy_lab.Lab, *args: str) -> Any:
        calls.append(args[:2])
        if args[:2] == ("group", "exists"):
            return False
        raise AssertionError(f"Unexpected Azure call: {args}")

    monkeypatch.setattr(fabric_api, "request", reject_workspace)
    monkeypatch.setattr(deploy_lab, "_az", fake_azure)
    with pytest.raises(RuntimeError, match="HTTP 403"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="No active"):
        deploy_fabric.teardown(lab)
    deploy_lab.teardown(lab)
    assert calls == [("group", "exists")]
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["phase"] == "azure-deleted"


@pytest.mark.parametrize("status", [408, 500, 504])
def test_ambiguous_workspace_response_stays_blocked(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    """Timeouts and server errors cannot prove that workspace creation did not happen."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def ambiguous(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if (method, endpoint) == ("post", "workspaces"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(status, {}, {"message": "unknown outcome"})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", ambiguous)
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="Fabric workspace"):
        deploy_lab.teardown(lab)
    assert len([call for call in fabric_service.calls if call[:2] == ("post", "workspaces")]) == 1


def test_async_workspace_creation_resumes_without_a_second_post(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saved workspace operation is polled on retry rather than created twice."""
    lab, target = fabric_inputs
    request = fabric_service.request
    operation = str(uuid4())
    interrupted = False

    def async_workspace(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if (method, endpoint) == ("post", "workspaces"):
            fabric_service.calls.append((method, endpoint, payload))
            fabric_service.workspace_created = True
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
        if (method, endpoint) == ("get", f"operations/{operation}/result"):
            return fabric_api.Response(200, {}, fabric_service._workspace())  # pylint: disable=protected-access
        return request(method, endpoint, payload)

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == operation and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted workspace operation")

    monkeypatch.setattr(fabric_api, "request", async_workspace)
    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["operation_id"] == operation
    deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[:2] == ("post", "workspaces")]) == 1


def _updates(service: _FabricService, name: str = "notebook") -> int:
    """Definition updates sent to one notebook item."""
    suffix = f"/items/{service.ids[name]}/updateDefinition"
    return sum(endpoint.endswith(suffix) for _, endpoint, _ in service.calls)


def _creates(service: _FabricService, name: str = deploy_fabric.NOTEBOOK) -> int:
    """Creation requests for one notebook display name."""
    return sum(
        method == "post" and endpoint.endswith("/notebooks") and payload["displayName"] == name
        for method, endpoint, payload in service.calls
    )


def _bound_parameters(definition: dict[str, Any]) -> dict[str, str]:
    notebook = json.loads(base64.b64decode(definition["parts"][0]["payload"]))
    source = "".join(next(cell for cell in notebook["cells"] if cell["id"] == "parameters")["source"])
    return {
        node.targets[0].id: node.value.value
        for node in ast.parse(source).body
        if isinstance(node, ast.Assign)
        and isinstance(node.targets[0], ast.Name)
        and isinstance(node.value, ast.Constant)
    }


def test_redeploy_updates_changed_bucket_and_region_without_creating_another_notebook(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A successful redeployment must bind the requested target, not report stale values."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    changed = replace(target, bucket="different-demo-bucket", s3_region="eu-west-1")
    deploy_fabric.deploy(lab, changed)
    assert fabric_service.notebook_definition is not None
    parameters = _bound_parameters(fabric_service.notebook_definition)
    assert parameters["S3_BUCKET"] == changed.bucket
    assert parameters["S3_REGION"] == changed.s3_region
    assert _creates(fabric_service) == 1
    assert _updates(fabric_service) == 1
    deploy_fabric.deploy(lab, changed)
    assert _updates(fabric_service) == 2
    assert _creates(fabric_service) == 1


def test_redeploy_reconciles_out_of_band_notebook_target_drift(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A local fingerprint alone cannot prove that the remote notebook is still bound correctly."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    fabric_service.notebook_definition = deploy_fabric._notebook_definition(  # pylint: disable=protected-access
        state["fabric"],
        "kv-abcdefghijklm",
        replace(target, bucket="other-demo-bucket"),
        f"https://{lab.polaris_fqdn}:8181/api/catalog",
        f"https://{lab.s3_fqdn}:9000",
    )
    deploy_fabric.deploy(lab, target)
    assert fabric_service.notebook_definition is not None
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == target.bucket
    assert _updates(fabric_service) == 1


@pytest.mark.parametrize("changed_input", ["ca", "vault", "template"])
def test_other_notebook_definition_changes_trigger_redeploy(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    changed_input: str,
) -> None:
    """Changes beyond the bucket also affect the bound notebook definition."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    initial = fabric_service.notebook_definition
    if changed_input == "ca":
        target = replace(target, ca_pem=public_certificate())
    elif changed_input == "vault":
        state = json.loads(lab.state_path.read_text(encoding="utf-8"))
        state["outputs"]["keyVaultName"]["value"] = "kv-zyxwvutsrqpon"
        lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    else:
        notebook = json.loads(deploy_fabric.TEMPLATE.read_text(encoding="utf-8"))
        notebook["cells"].append({"cell_type": "markdown", "metadata": {}, "source": ["Updated local template"]})
        template = tmp_path / "notebook.ipynb"
        template.write_text(json.dumps(notebook), encoding="utf-8")
        monkeypatch.setattr(deploy_fabric, "TEMPLATE", template)
    deploy_fabric.deploy(lab, target)
    assert fabric_service.notebook_definition != initial
    assert _updates(fabric_service) == 1
    assert fabric_service.notebook_definition is not None
    parameters = _bound_parameters(fabric_service.notebook_definition)
    if changed_input == "ca":
        assert parameters["PUBLIC_CA_PEM"] == target.ca_pem
    if changed_input == "vault":
        assert parameters["KEY_VAULT_URL"] == "https://kv-zyxwvutsrqpon.vault.azure.net/"


@pytest.mark.parametrize("legacy", [False, True])
def test_interrupted_notebook_creation_with_changed_target_is_rebound(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    legacy: bool,
) -> None:
    """Finishing an earlier create must not mistake the retry's new target for that create's payload."""
    lab, target = fabric_inputs
    fabric_service.async_notebook_create = True
    interrupted = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == fabric_service.ids["notebook_op"] and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted notebook creation")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    if legacy:
        state = json.loads(lab.state_path.read_text(encoding="utf-8"))
        state["fabric"]["pending"].pop("definition_hash", None)
        lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    changed = replace(target, bucket="different-demo-bucket")
    deploy_fabric.deploy(lab, changed)
    assert fabric_service.notebook_definition is not None
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == changed.bucket
    assert _creates(fabric_service) == 1
    assert _updates(fabric_service) == 1


def test_interrupted_notebook_update_resumes_without_duplicate_update(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A saved update operation is awaited, not reposted."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    interruptions = 0

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interruptions
        if identifier == fabric_service.ids["update_op"] and interruptions < 2:
            interruptions += 1
            raise TimeoutError("Interrupted notebook update")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    changed = replace(target, bucket="different-demo-bucket")
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, changed)
    with pytest.raises(TimeoutError, match="Interrupted"):
        deploy_fabric.teardown(lab)
    deploy_fabric.deploy(lab, changed)
    assert fabric_service.notebook_definition is not None
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == changed.bucket
    assert _updates(fabric_service) == 1


def test_changed_target_during_notebook_update_is_applied_after_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An in-flight update is completed before applying a newer desired target."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    interrupted = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == fabric_service.ids["update_op"] and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted notebook update")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    previous = replace(target, bucket="second-demo-bucket")
    newest = replace(target, bucket="third-demo-bucket")
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, previous)
    deploy_fabric.deploy(lab, newest)
    assert fabric_service.notebook_definition is not None
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == newest.bucket
    assert _updates(fabric_service) == 2


def test_terminal_notebook_update_failure_forces_reapplication(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even a definite failed update can leave the remote definition needing reconciliation."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    failed = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal failed
        if identifier == fabric_service.ids["update_op"] and not failed:
            failed = True
            raise fabric_api.OperationFailed("Update failed")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, replace(target, bucket="different-demo-bucket"))
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert "pending" not in state["fabric"]
    assert "definition_hash" not in state["fabric"]["items"]["notebook"]
    deploy_fabric.deploy(lab, target)
    assert fabric_service.notebook_definition is not None
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == target.bucket
    assert _updates(fabric_service) == 2


@pytest.mark.parametrize("status", [403, 408, 500])
def test_notebook_update_distinguishes_rejection_from_ambiguous_outcome(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    """Only definite rejection may be retried without inspecting an unknown update."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    request = fabric_service.request
    first = True

    def fail_once(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal first
        if method == "post" and endpoint.endswith("/updateDefinition") and first:
            first = False
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(status, {}, {"message": "simulated failure"})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", fail_once)
    changed = replace(target, bucket="different-demo-bucket")
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        deploy_fabric.deploy(lab, changed)
    if status == 403:
        deploy_fabric.deploy(lab, changed)
        assert fabric_service.notebook_definition is not None
        assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == changed.bucket
        expected = 2
    else:
        with pytest.raises(ValueError, match="unknown outcome"):
            deploy_fabric.deploy(lab, changed)
        expected = 1
    assert _updates(fabric_service) == expected


def test_notebook_update_without_operation_id_stays_blocked(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 202 without an operation ID may have applied and must never be resubmitted blindly."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    request = fabric_service.request

    def missing_operation(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/updateDefinition"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {}, None)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", missing_operation)
    changed = replace(target, bucket="different-demo-bucket")
    with pytest.raises(RuntimeError, match="operation ID"):
        deploy_fabric.deploy(lab, changed)
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.deploy(lab, changed)
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.teardown(lab)
    assert _updates(fabric_service) == 1


def test_unfingerprinted_existing_notebook_is_not_assumed_current(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """An older state record must not cause an unverifiable notebook to be retained."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["items"]["notebook"].pop("definition_hash", None)
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    deploy_fabric.deploy(lab, target)
    assert _updates(fabric_service) == 1


@pytest.mark.parametrize("names", [["stale.example.com"], [], None, ["s3.example.com", "unexpected.example.com"]])
def test_stale_private_endpoint_hostname_blocks_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    names: list[str] | None,
) -> None:
    """The recorded endpoint must still resolve only the lab's intended S3 hostname."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.items["mpe"]["targetFQDNs"] = names
    with pytest.raises((ValueError, RuntimeError), match="private endpoint|FQDN"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/managedPrivateEndpoints")]) == 1


def test_missing_endpoint_hostname_requires_manual_verification(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The documented response omits FQDNs; record the request without claiming remote verification."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["items"]["private_endpoint"]["target_fqdns"] == [lab.s3_fqdn, lab.polaris_fqdn]
    assert "verify it in the portal" in capsys.readouterr().out
    deploy_fabric.deploy(lab, target)
    assert "verify it in the portal" in capsys.readouterr().out
    assert len([call for call in fabric_service.calls if call[1].endswith("/managedPrivateEndpoints")]) == 1


def test_changed_recorded_endpoint_hostname_blocks_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A missing response hostname does not allow an inconsistent local request record."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["items"]["private_endpoint"]["target_fqdns"] = ["stale.example.com"]
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(ValueError, match="cannot be updated in place"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/managedPrivateEndpoints")]) == 1


def test_changed_lab_hostname_fails_ownership_check_before_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """Changing the local lab FQDN is separately rejected by the persisted ownership record."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    count = len(fabric_service.calls)
    with pytest.raises(ValueError, match="ownership record"):
        deploy_fabric.deploy(replace(lab, s3_fqdn="new.example.com"), target)
    assert len(fabric_service.calls) == count


def test_private_endpoint_id_mismatch_blocks_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A response for a different endpoint cannot be accepted as the recorded endpoint."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.items["mpe"]["id"] = str(uuid4())
    with pytest.raises((ValueError, RuntimeError), match="private endpoint"):
        deploy_fabric.deploy(lab, target)


@pytest.mark.parametrize("invalid", ["null-fabric", "pending-with-existing-id"])
def test_inconsistent_workspace_ownership_blocks_before_creation_or_poll(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    invalid: str,
) -> None:
    """Neither an invalid marker nor an existing ownership ID may be overwritten."""
    lab, target = fabric_inputs
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    if invalid == "null-fabric":
        state["fabric"] = None
    else:
        state["fabric_workspace_id"] = str(uuid4())
        state["fabric"] = {
            "workspace_name": target.workspace_name,
            "capacity_id": target.capacity_id,
            "items": {},
            "pending": {"kind": "workspace", "operation_id": str(uuid4())},
        }
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")

    def forbidden(_identifier: str) -> None:
        raise AssertionError("An inconsistent ownership record must not be polled.")

    monkeypatch.setattr(fabric_api, "wait_operation", forbidden)
    with pytest.raises(ValueError, match="ownership record"):
        deploy_fabric.deploy(lab, target)
    assert not [call for call in fabric_service.calls if call[0] == "post"]


def test_confirmed_workspace_teardown_still_refuses_unsafe_delete(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Confirmation is not a substitute for an atomic inventory condition."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    monkeypatch.setattr(deploy_fabric, "load_lab", lambda _path: lab)
    assert deploy_fabric.main(["teardown", "--config", "ignored.json", "--confirm"]) == 1
    assert "deletion is disabled" in capsys.readouterr().err
    assert not [call for call in fabric_service.calls if call[0] == "delete"]
    assert (
        json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric_workspace_id"] == fabric_service.ids["workspace"]
    )


def test_inconsistent_workspace_ownership_blocks_deletion(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """Deletion cannot proceed if the two local workspace ownership IDs disagree."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric_workspace_id"] = str(uuid4())
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(ValueError, match="ownership record"):
        deploy_fabric.teardown(lab)
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_ambiguous_workspace_deletion_stays_blocked(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
) -> None:
    """A prior uncertain DELETE must not be repeated or allow Azure cleanup."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["pending"] = {"kind": "workspace-delete", "workspace_id": fabric_service.ids["workspace"]}
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.teardown(lab)
    with pytest.raises(ValueError, match="Fabric workspace"):
        deploy_lab.teardown(lab)
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_async_workspace_deletion_resumes_without_a_second_delete(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An accepted delete is resumed by its operation ID, not repeated."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    operation = str(uuid4())
    interrupted = False
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["pending"] = {
        "kind": "workspace-delete",
        "workspace_id": fabric_service.ids["workspace"],
        "operation_id": operation,
    }
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == operation and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted workspace deletion")
        if identifier == operation:
            fabric_service.workspace_created = False

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError):
        deploy_fabric.teardown(lab)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["operation_id"] == operation
    deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["deleted"] is True
    assert "fabric_workspace_id" not in state
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


@pytest.mark.parametrize("recovery", ["retry", "teardown"])
def test_failed_item_lro_with_empty_inventory_remains_blocked(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
) -> None:
    """An empty inventory cannot establish that a failed create left no partial item."""
    lab, target = fabric_inputs
    failed = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal failed
        if identifier == fabric_service.ids["op"] and not failed:
            failed = True
            fabric_service.items.pop("lakehouse")
            raise fabric_api.OperationFailed("Lakehouse creation failed")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["status"] == "failed"
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    with pytest.raises(ValueError, match="partial item"):
        if recovery == "retry":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["status"] == "failed"
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert len([call for call in fabric_service.calls if call[0] == "post" and call[1].endswith("/lakehouses")]) == 1
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_failed_creation_never_adopts_an_unrecorded_partial_item(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed LRO does not prove that a same-named item in the workspace is owned."""
    lab, target = fabric_inputs
    monkeypatch.setattr(
        fabric_api, "wait_operation", lambda _id, **_kwargs: (_ for _ in ()).throw(fabric_api.OperationFailed("Failed"))
    )
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="partial item"):
        deploy_fabric.teardown(lab)
    with pytest.raises(ValueError, match="partial item"):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["status"] == "failed"
    assert "lakehouse" not in state["fabric"]["items"]
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_failed_creation_stays_blocked_when_partial_item_is_temporarily_invisible(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale inventory cannot license a duplicate create after an LRO failure."""
    lab, target = fabric_inputs
    failed = False

    def wait(_identifier: str, **_kwargs: Any) -> None:
        nonlocal failed
        if not failed:
            failed = True
            raise fabric_api.OperationFailed("Failed")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    partial_id = fabric_service.items["lakehouse"]["id"]
    list_all = fabric_service.list_all
    request = fabric_service.request

    def stale_inventory(endpoint: str) -> list[dict[str, Any]]:
        if endpoint.endswith("/items"):
            return []
        return list_all(endpoint)

    def create_new_id(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/lakehouses"):
            fabric_service.ids["lakehouse"] = str(uuid4())
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "list_all", stale_inventory)
    monkeypatch.setattr(fabric_api, "request", create_new_id)
    with pytest.raises(ValueError, match="partial item"):
        deploy_fabric.deploy(lab, target)
    assert fabric_service.items["lakehouse"]["id"] == partial_id
    assert len([call for call in fabric_service.calls if call[0] == "post" and call[1].endswith("/lakehouses")]) == 1
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["status"] == "failed"


def test_teardown_rechecks_an_unsaved_terminal_failure(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crash before persisting Failed is resolved by polling, not by guessing."""
    lab, target = fabric_inputs
    fabric_service.timeout_next = True
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    fabric_service.items.pop("lakehouse")
    monkeypatch.setattr(
        fabric_api, "wait_operation", lambda _id, **_kwargs: (_ for _ in ()).throw(fabric_api.OperationFailed("Failed"))
    )
    with pytest.raises(ValueError, match="partial item"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["status"] == "failed"
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]


def test_teardown_does_not_drop_a_successful_but_unrecorded_creation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """An interrupted operation that later succeeds must retain its pending ID for reconciliation."""
    lab, target = fabric_inputs
    fabric_service.timeout_next = True
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="creation succeeded"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["operation_id"] == fabric_service.ids["op"]
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_failed_environment_publish_blocks_cleanup_and_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed publish can have partial effects and must remain pending."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def failed_publish(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200,
                {},
                {"properties": {"publishDetails": {"state": "Failed", "targetVersion": fabric_service.ids["version"]}}},
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", failed_publish)
    with pytest.raises(fabric_api.OperationFailed, match="publish"):
        deploy_fabric.deploy(lab, target)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["status"] == "failed"
    with pytest.raises(ValueError, match="partial effects"):
        deploy_fabric.teardown(lab)
    with pytest.raises(ValueError, match="partially failed"):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["pending"]["status"] == "failed"
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("remote_state", ["Success", "Running"])
def test_adopt_published_environment_recovers_only_a_successful_publish(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    remote_state: str,
) -> None:
    """The explicit recovery flag trusts Fabric's own Success state, never a partial publish."""
    lab, target = fabric_inputs
    request = fabric_service.request
    operation = str(uuid4())

    def publish(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
        if endpoint == f"operations/{operation}/result":
            return fabric_api.Response(200, {}, ["unexpected"])
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            details = {"state": remote_state, "targetVersion": fabric_service.ids["version"]}
            return fabric_api.Response(200, {}, {"properties": {"publishDetails": details}})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", publish)
    with pytest.raises(RuntimeError, match="body is invalid"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    if remote_state == "Running":
        with pytest.raises(ValueError, match="status is invalid"):
            deploy_fabric.deploy(lab, target, adopt_published=True)
        assert not json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"].get("environment_published")
        return
    deploy_fabric.deploy(lab, target, adopt_published=True)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["environment_published"] is True
    assert fabric["publish_target"] == fabric_service.ids["version"]
    assert fabric["publish_target_source"] == "environment"
    assert "notebook" in fabric["items"]
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


def test_async_publish_without_correlated_target_stays_pending(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even a successful LRO cannot correlate a later environment status to that request."""
    lab, target = fabric_inputs
    request = fabric_service.request
    publish_operation = str(uuid4())

    def async_publish(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": publish_operation}, None)
        if endpoint == f"operations/{publish_operation}/result":
            return fabric_api.Response(204, {}, None)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", async_publish)
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    assert fabric["pending"] == {"kind": "publish", "operation_id": publish_operation}
    fabric_service.ids["version"] = str(uuid4())
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric.teardown(lab)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    assert fabric["pending"]["operation_id"] == publish_operation
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def _mock_async_publish_result(
    monkeypatch: pytest.MonkeyPatch, service: _FabricService, result: list[fabric_api.Response]
) -> str:
    operation = str(uuid4())
    request = service.request

    def async_publish(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
        if method == "get" and endpoint == f"operations/{operation}/result":
            service.calls.append((method, endpoint, payload))
            return result[0]
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", async_publish)
    return operation


@pytest.mark.parametrize("recovery", ["deploy", "teardown"])
@pytest.mark.parametrize("conflict", ["operation", "failed", "target", "header", "nested", "result-status"])
def test_publish_result_202_contradiction_blocks_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
    conflict: str,
) -> None:
    """A 202 body is negative evidence even when a later result changes."""
    # pylint: disable=too-many-locals
    lab, target = fabric_inputs
    version = fabric_service.ids["version"]
    operation = str(uuid4())
    other = str(uuid4())
    request = fabric_service.request
    details = {
        "state": "Failed" if conflict == "failed" else "Success",
        "targetVersion": other if conflict in {"target", "nested"} else version,
    }
    body = {"operationId": other if conflict == "operation" else operation}
    body["properties" if conflict == "nested" else "publishDetails"] = (
        {"publishDetails": details} if conflict == "nested" else details
    )
    if conflict == "result-status":
        body["status"] = "Failed"
    results = [fabric_api.Response(202, {"x-ms-operation-id": other} if conflict == "header" else {}, body)]

    def request_with_result(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                202, {"x-ms-operation-id": operation}, {"publishDetails": {"targetVersion": version}}
            )
        if endpoint == f"operations/{operation}/result":
            return results[0]
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", request_with_result)
    with pytest.raises(RuntimeError):
        deploy_fabric.deploy(lab, target)
    results[0] = fabric_api.Response(404, {}, None)
    with pytest.raises((ValueError, RuntimeError)):
        if recovery == "deploy":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["status"] in {"invalid", "failed"}
    assert not fabric.get("environment_published")
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls)
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


def test_publish_result_rejects_case_variant_conflicting_operation_header(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A matching result-body ID cannot override a conflicting operation-ID header."""
    lab, target = fabric_inputs
    version = fabric_service.ids["version"]
    results = [fabric_api.Response(200, {}, {})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    results[0] = fabric_api.Response(
        200,
        {"X-MS-Operation-ID": str(uuid4())},
        {"operationId": operation, "publishDetails": {"targetVersion": version}},
    )

    with pytest.raises(RuntimeError, match="operation ID"):
        deploy_fabric.deploy(lab, target)

    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["operation_id"] == operation
    assert pending["status"] == "invalid"
    assert sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in fabric_service.calls) == 1


@pytest.mark.parametrize("submit_target", [False, True])
def test_publish_result_unsaved_observation_blocks_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    submit_target: bool,
) -> None:
    """An observation whose failure record cannot be saved leaves the pre-read guard durable."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request
    save = deploy_fabric._save  # pylint: disable=protected-access
    observed = False
    fail_save = True

    def request_with_failure(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal observed
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            body = {"publishDetails": {"targetVersion": fabric_service.ids["version"]}} if submit_target else None
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, body)
        if endpoint == f"operations/{operation}/result":
            observed = True
            if fail_save:
                return fabric_api.Response(200, {}, {"publishDetails": {"state": "Failed"}})
            if submit_target:
                return fabric_api.Response(404, {}, None)
            return fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
        return request(method, endpoint, payload)

    def interrupted_save(save_lab: deploy_lab.Lab, state: dict[str, Any]) -> None:
        if observed and fail_save:
            raise OSError("interrupted failure save")
        save(save_lab, state)

    monkeypatch.setattr(fabric_api, "request", request_with_failure)
    monkeypatch.setattr(deploy_fabric, "_save", interrupted_save)
    with pytest.raises(OSError, match="interrupted failure save"):
        deploy_fabric.deploy(lab, target)
    assert observed
    fail_save = False
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["status"] == "invalid"
    assert not fabric.get("environment_published")
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls)


@pytest.mark.parametrize("conflict", ["operation", "target"])
def test_unconfirmed_202_evidence_cannot_be_overwritten(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    """Unconfirmed 202 evidence cannot authorize success or disappear on retry."""
    lab, target = fabric_inputs
    other = str(uuid4())
    body = {"operationId": other} if conflict == "operation" else {"publishDetails": {"targetVersion": other}}
    results = [fabric_api.Response(202, {}, body)]
    _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(RuntimeError):
        deploy_fabric.deploy(lab, target)
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
    with pytest.raises((RuntimeError, ValueError)):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    assert fabric["pending"]["status"] == "invalid"
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls)


@pytest.mark.parametrize("phase", ["poll", "result", "environment"])
def test_interrupted_publish_observation_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """Interrupted reads resume; an interruption at an unknown boundary remains guarded."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request
    interrupted = False

    def interrupting_request(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal interrupted
        if endpoint.endswith("/staging/publish?beta=false"):
            return fabric_api.Response(
                202,
                {"x-ms-operation-id": operation},
                {"publishDetails": {"targetVersion": fabric_service.ids["version"]}},
            )
        if phase == "result" and not interrupted and endpoint == f"operations/{operation}/result":
            interrupted = True
            raise KeyboardInterrupt("interrupted result read")
        if endpoint == f"operations/{operation}/result":
            return fabric_api.Response(404, {}, None)
        if (
            phase == "environment"
            and not interrupted
            and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}")
        ):
            interrupted = True
            raise KeyboardInterrupt("interrupted status read")
        return request(method, endpoint, payload)

    def interrupting_wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if phase == "poll" and not interrupted and identifier == operation:
            interrupted = True
            raise KeyboardInterrupt("interrupted poll")

    monkeypatch.setattr(fabric_api, "request", interrupting_request)
    monkeypatch.setattr(fabric_api, "wait_operation", interrupting_wait)
    with pytest.raises(KeyboardInterrupt):
        deploy_fabric.deploy(lab, target)
    if phase == "poll":
        with pytest.raises(ValueError, match="status is invalid"):
            deploy_fabric.deploy(lab, target)
    else:
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    if phase == "poll":
        assert fabric["pending"]["status"] == "invalid"
        assert not fabric.get("environment_published")
    else:
        assert fabric["environment_published"] is True
        assert "pending" not in fabric


@pytest.mark.parametrize("conflict", ["id", "header", "status", "malformed", "target"])
def test_publish_operation_poll_contradictions_are_durable(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    """Validate actual poll responses rather than trusting a succeeded status alone."""
    lab, target = fabric_inputs
    operation, other = str(uuid4()), str(uuid4())
    request = fabric_service.request
    body: dict[str, Any] = {"status": "Succeeded"}
    if conflict == "id":
        body["operationId"] = other
    elif conflict == "status":
        body["status"] = "Unexpected"
    elif conflict == "malformed":
        body["status"] = {"unknown": True}
    elif conflict == "target":
        body["publishDetails"] = {"targetVersion": other}

    def request_with_poll(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                202,
                {"x-ms-operation-id": operation},
                {"publishDetails": {"targetVersion": fabric_service.ids["version"]}},
            )
        if endpoint == f"operations/{operation}":
            return fabric_api.Response(200, {"x-ms-operation-id": other} if conflict == "header" else {}, body)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", request_with_poll)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(RuntimeError):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["status"] == "invalid"
    assert not fabric.get("environment_published")
    assert not any(endpoint.endswith(("/notebooks", "/updateDefinition")) for _, endpoint, _ in fabric_service.calls)


def test_publish_real_poll_happy_path(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A matching operation and unavailable optional result still complete."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request

    def matching_request(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if endpoint.endswith("/staging/publish?beta=false"):
            return fabric_api.Response(
                202,
                {"x-ms-operation-id": operation},
                {"publishDetails": {"targetVersion": fabric_service.ids["version"]}},
            )
        if endpoint == f"operations/{operation}":
            return fabric_api.Response(200, {}, {"status": "Succeeded", "operationId": operation})
        if endpoint == f"operations/{operation}/result":
            return fabric_api.Response(404, {}, None)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", matching_request)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["environment_published"]
    assert fabric["publish_operation_id"] == operation
    assert "notebook" in fabric["items"]


def test_unsaved_published_environment_contradiction_blocks_notebook_update(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed failure-history write cannot erase a contradictory revalidation."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    request = fabric_service.request
    save = deploy_fabric._save  # pylint: disable=protected-access
    observed = False

    def conflicting_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal observed
        if endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            observed = True
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": "Success", "targetVersion": str(uuid4())}}}
            )
        return request(method, endpoint, payload)

    def failed_save(save_lab: deploy_lab.Lab, state: dict[str, Any]) -> None:
        if observed:
            raise OSError("failure history not saved")
        save(save_lab, state)

    monkeypatch.setattr(fabric_api, "request", conflicting_status)
    monkeypatch.setattr(deploy_fabric, "_save", failed_save)
    with pytest.raises(OSError, match="failure history not saved"):
        deploy_fabric.deploy(lab, target)
    assert observed
    monkeypatch.setattr(fabric_api, "request", request)
    monkeypatch.setattr(deploy_fabric, "_save", save)
    with pytest.raises(ValueError, match="observation was interrupted"):
        deploy_fabric.deploy(lab, target)
    assert not any(endpoint.endswith("/updateDefinition") for _, endpoint, _ in fabric_service.calls)


@pytest.mark.parametrize("finish_in_teardown", [False, True])
@pytest.mark.parametrize("retry_result", ["matching", "missing", "no-content", "pending"])
def test_async_publish_uses_exact_operation_result_after_interruption(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    finish_in_teardown: bool,
    retry_result: str,
) -> None:
    """Persist the operation's target through a transient Environment status timeout."""
    # pylint: disable=too-many-locals
    lab, target = fabric_inputs
    version = fabric_service.ids["version"]
    result = [fabric_api.Response(200, {}, {"publishDetails": {"state": "Running", "targetVersion": version}})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, result)
    waits = []

    def wait(identifier: str, **_kwargs: Any) -> None:
        waits.append(identifier)
        if identifier == operation and waits.count(operation) == 1:
            raise TimeoutError("Interrupted")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError, match="Interrupted"):
        deploy_fabric.deploy(lab, target)
    assert not [call for call in fabric_service.calls if call[1] == f"operations/{operation}/result"]
    request = fabric_api.request

    def timeout_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            raise TimeoutError("Status interrupted")
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", timeout_status)
    with pytest.raises(TimeoutError, match="Status interrupted"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending == {
        "kind": "publish",
        "operation_id": operation,
        "target_version": version,
        "target_source": "operation-result",
        "target_operation_id": operation,
    }
    monkeypatch.setattr(fabric_api, "request", request)
    if retry_result != "matching":
        status = {"missing": 404, "no-content": 204, "pending": 202}[retry_result]
        result[0] = fabric_api.Response(status, {}, None)
    if finish_in_teardown:
        with pytest.raises(RuntimeError, match="deletion is disabled"):
            deploy_fabric.teardown(lab)
    else:
        deploy_fabric.deploy(lab, target)
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["environment_published"] is True
    assert fabric["publish_target"] == version
    assert fabric["publish_target_source"] == "operation-result"
    assert fabric["publish_operation_id"] == operation
    assert "pending" not in fabric
    assert len([call for call in fabric_service.calls if call[1] == f"operations/{operation}/result"]) == 2
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize(
    "result",
    [
        fabric_api.Response(404, {}, None),
        fabric_api.Response(202, {}, {"publishDetails": {"targetVersion": str(uuid4())}}),
        fabric_api.Response(200, {}, None),
        fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": "not-a-uuid"}}),
        fabric_api.Response(200, {}, {"operationId": str(uuid4()), "publishDetails": {"targetVersion": str(uuid4())}}),
    ],
)
def test_async_publish_invalid_result_stays_pending_and_can_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    result: fabric_api.Response,
) -> None:
    """Unavailable results can be retried; contradictory ones remain invalid."""
    lab, target = fabric_inputs
    if isinstance(result.body, dict) and isinstance(result.body.get("publishDetails"), dict):
        if result.status == 202 or "operationId" in result.body:
            result.body["publishDetails"]["targetVersion"] = fabric_service.ids["version"]
    results = [result]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(RuntimeError, match="not correlated|failed or invalid|invalid target"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    contradictory = (
        result.status == 200
        and isinstance(result.body, dict)
        and ("operationId" in result.body or "publishDetails" in result.body)
    )
    nested = result.body.get("properties", {}) if isinstance(result.body, dict) else {}
    observed = (
        result.body["publishDetails"]["targetVersion"]
        if result.status == 202
        else nested.get("publishDetails", {}).get("targetVersion")
    )
    assert fabric["pending"] == {
        "kind": "publish",
        "operation_id": operation,
        **({"status": "invalid"} if contradictory else {}),
        **({"observed_target_version": observed} if observed else {}),
    }
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
    if contradictory or (observed and observed != fabric_service.ids["version"]):
        with pytest.raises((ValueError, RuntimeError), match="status is invalid|contradicts"):
            deploy_fabric.deploy(lab, target)
    else:
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("recovery", ["deploy", "teardown"])
def test_interrupted_failed_publish_never_reposts(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
) -> None:
    """A failed LRO can have partial effects even if its result cannot be inspected."""
    lab, target = fabric_inputs
    operation = _mock_async_publish_result(monkeypatch, fabric_service, [fabric_api.Response(404, {}, None)])
    wait = fabric_service.wait
    count = 0

    def interrupted_then_failed(identifier: str, **_kwargs: Any) -> None:
        nonlocal count
        if identifier == operation:
            count += 1
            if count == 1:
                raise TimeoutError("Interrupted")
            raise fabric_api.OperationFailed("Failed after possible partial effect")
        wait(identifier)

    monkeypatch.setattr(fabric_api, "wait_operation", interrupted_then_failed)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    if recovery == "deploy":
        with pytest.raises(fabric_api.OperationFailed):
            deploy_fabric.deploy(lab, target)
    else:
        with pytest.raises(ValueError, match="partial effects"):
            deploy_fabric.teardown(lab)
    with pytest.raises(ValueError, match="partially failed"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="partial effects"):
        deploy_fabric.teardown(lab)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["operation_id"] == operation
    assert fabric["pending"]["status"] == "failed"
    assert not fabric.get("environment_published")
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("status", [200, 202])
@pytest.mark.parametrize("publish_state", ["Failed", "Cancelled", "Unexpected", {"unexpected": True}])
def test_submission_failure_or_unknown_state_cannot_be_overridden(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    publish_state: Any,
) -> None:
    """Contradictory subsequent success cannot erase a failed or unknown submission."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                status,
                {"x-ms-operation-id": fabric_service.ids["op"]},
                {"publishDetails": {"state": publish_state, "targetVersion": fabric_service.ids["version"]}},
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", submission)
    with pytest.raises((fabric_api.OperationFailed, RuntimeError)):
        deploy_fabric.deploy(lab, target)
    for action in (lambda: deploy_fabric.deploy(lab, target), lambda: deploy_fabric.teardown(lab)):
        with pytest.raises((ValueError, RuntimeError)):
            action()
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["status"] == ("failed" if publish_state in ("Failed", "Cancelled") else "invalid")
    assert not fabric.get("environment_published")
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1
    assert not [
        call for call in fabric_service.calls if call[1].endswith(f"/environments/{fabric_service.ids['environment']}")
    ]


@pytest.mark.parametrize("finish_in_teardown", [False, True])
def test_async_submission_target_survives_interruption(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    finish_in_teardown: bool,
) -> None:
    """A target returned with 202 is retained with its operation, even without a result."""
    # pylint: disable=too-many-locals
    lab, target = fabric_inputs
    operation = str(uuid4())
    version = fabric_service.ids["version"]
    request = fabric_service.request
    wait = fabric_service.wait
    count = 0

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                202, {"x-ms-operation-id": operation}, {"publishDetails": {"targetVersion": version}}
            )
        if endpoint == f"operations/{operation}/result":
            return fabric_api.Response(404, {}, None)
        return request(method, endpoint, payload)

    def interrupted(identifier: str, **_kwargs: Any) -> None:
        nonlocal count
        if identifier == operation:
            count += 1
            if count == 1:
                raise TimeoutError("Interrupted")
            return
        wait(identifier)

    monkeypatch.setattr(fabric_api, "request", submission)
    monkeypatch.setattr(fabric_api, "wait_operation", interrupted)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending == {
        "kind": "publish",
        "operation_id": operation,
        "target_operation_id": operation,
        "target_source": "response",
        "target_version": version,
    }

    def timeout_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            raise TimeoutError("Status interrupted")
        return submission(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", timeout_status)
    with pytest.raises(TimeoutError, match="Status interrupted"):
        deploy_fabric.deploy(lab, target)
    monkeypatch.setattr(fabric_api, "request", submission)
    if finish_in_teardown:
        with pytest.raises(RuntimeError, match="deletion is disabled"):
            deploy_fabric.teardown(lab)
    else:
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["environment_published"] is True
    assert fabric["publish_target"] == version
    assert fabric["publish_operation_id"] == operation
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("result_kind", ["matching", "absent", "failed", "target-conflict", "id-conflict", "invalid"])
def test_submission_target_checks_optional_operation_result(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    result_kind: str,
) -> None:
    """A missing optional result is harmless, but contradictory evidence stays blocked."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    version = fabric_service.ids["version"]
    request = fabric_service.request
    wait = fabric_service.wait
    interrupted = False

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                202, {"x-ms-operation-id": operation}, {"publishDetails": {"targetVersion": version}}
            )
        if endpoint == f"operations/{operation}/result":
            if result_kind == "absent":
                return fabric_api.Response(404, {}, None)
            details = {
                "targetVersion": str(uuid4()) if result_kind == "target-conflict" else version,
                "state": "Failed"
                if result_kind == "failed"
                else "Unexpected"
                if result_kind == "invalid"
                else "Success",
            }
            return fabric_api.Response(
                200,
                {},
                {"operationId": str(uuid4()) if result_kind == "id-conflict" else operation, "publishDetails": details},
            )
        return request(method, endpoint, payload)

    def interrupt_once(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == operation:
            if not interrupted:
                interrupted = True
                raise TimeoutError("Interrupted")
            return
        wait(identifier)

    monkeypatch.setattr(fabric_api, "request", submission)
    monkeypatch.setattr(fabric_api, "wait_operation", interrupt_once)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["target_version"] == version
    if result_kind in {"matching", "absent"}:
        deploy_fabric.deploy(lab, target)
        assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["environment_published"]
    else:
        with pytest.raises((fabric_api.OperationFailed, RuntimeError)):
            deploy_fabric.deploy(lab, target)
        pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
        assert pending["status"] == ("failed" if result_kind == "failed" else "invalid")
        with pytest.raises(ValueError, match="partially failed|status is invalid"):
            deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_teardown_waits_before_reading_publish_result(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A status and result cannot authorize success while the LRO is still running."""
    lab, _ = fabric_inputs
    operation = str(uuid4())
    pending = {"kind": "publish", "operation_id": operation}
    state = {"fabric": {"workspace_id": fabric_service.ids["workspace"], "items": {}, "pending": pending}}
    monkeypatch.setattr(
        fabric_api, "wait_operation", lambda *_args, **_kwargs: (_ for _ in ()).throw(TimeoutError("Running"))
    )
    monkeypatch.setattr(
        fabric_api, "request", lambda *_args: (_ for _ in ()).throw(AssertionError("LRO still running"))
    )
    with pytest.raises(TimeoutError, match="Running"):
        deploy_fabric._finish_pending_for_teardown(lab, state, pending)  # pylint: disable=protected-access
    assert state["fabric"]["pending"] == pending
    assert not state["fabric"].get("environment_published")


def test_failed_operation_result_remains_failed(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later successful result cannot override a previously reported failure."""
    lab, target = fabric_inputs
    results = [fabric_api.Response(200, {}, {"publishDetails": {"state": "Failed"}})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
    with pytest.raises(ValueError, match="partially failed"):
        deploy_fabric.deploy(lab, target)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"] == {
        "kind": "publish",
        "operation_id": operation,
        "status": "failed",
    }


@pytest.mark.parametrize("reported_state", ["Unexpected", {"unexpected": True}])
def test_invalid_operation_result_survives_restart(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    reported_state: Any,
) -> None:
    """An invalid result state is not superseded by a later successful result."""
    lab, target = fabric_inputs
    results = [fabric_api.Response(200, {}, {"publishDetails": {"state": reported_state}})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(RuntimeError, match="invalid state"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending == {"kind": "publish", "operation_id": operation, "status": "invalid"}
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.teardown(lab)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("status", [200, 202])
@pytest.mark.parametrize("conflict", [False, True])
def test_submission_operation_identifiers_are_consistent(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    conflict: bool,
) -> None:
    """Matching IDs permit recovery; conflicting IDs remain blocked across invocations."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                status,
                {"x-ms-operation-id": operation},
                {
                    "operationId": str(uuid4()) if conflict else operation,
                    "publishDetails": {"state": "Running", "targetVersion": fabric_service.ids["version"]},
                },
            )
        if endpoint == f"operations/{operation}/result":
            return fabric_api.Response(204, {}, None)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", submission)
    if conflict:
        with pytest.raises(RuntimeError, match="not correlated"):
            deploy_fabric.deploy(lab, target)
        assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["status"] == "invalid"
        with pytest.raises(ValueError, match="status is invalid"):
            deploy_fabric.deploy(lab, target)
    else:
        deploy_fabric.deploy(lab, target)
        deploy_fabric.deploy(lab, target)
        assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["environment_published"]
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_async_publish_accepts_correlated_text_response_body(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A plain-text 202 body does not invalidate a publish with a correlated operation ID."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request

    def async_publish(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, "Publish accepted")
        if method == "get" and endpoint == f"operations/{operation}/result":
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                200,
                {},
                {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}},
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", async_publish)

    deploy_fabric.deploy(lab, target)

    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["environment_published"]
    assert fabric["publish_target_source"] == "operation-result"
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_rejected_publish_is_removed_from_disk_before_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A definite rejection allows the next invocation to submit exactly one new publish."""
    lab, target = fabric_inputs
    request = fabric_service.request
    rejected = False

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal rejected
        if method == "post" and endpoint.endswith("/staging/publish?beta=false") and not rejected:
            rejected = True
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(429, {"retry-after": "1"}, {"errorCode": "TooManyRequests"})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", submission)
    with pytest.raises(RuntimeError, match="HTTP 429"):
        deploy_fabric.deploy(lab, target)
    assert "pending" not in json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    deploy_fabric.deploy(lab, target)
    deploy_fabric.deploy(lab, target)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["environment_published"]
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 2


@pytest.mark.parametrize("status", [408, 500])
def test_ambiguous_publish_submission_remains_blocked(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
) -> None:
    """Uncertain outcomes retain their placeholder and cannot be resubmitted."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(status, {}, None)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", submission)
    with pytest.raises(RuntimeError, match=f"HTTP {status}"):
        deploy_fabric.deploy(lab, target)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"].get("pending") == {"kind": "publish"}
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("publish_in_history", [False, True])
def test_failed_notebook_settlement_preserves_publish_history(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    publish_in_history: bool,
) -> None:
    """Settling a failed update retains all failures and never resubmits a failed publish."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    wait = fabric_service.wait
    update_waits = 0

    def interrupted_then_failed(identifier: str, **_kwargs: Any) -> None:
        nonlocal update_waits
        if identifier == fabric_service.ids["update_op"]:
            update_waits += 1
            if update_waits == 1:
                raise TimeoutError("Notebook update interrupted")
            raise fabric_api.OperationFailed("Notebook update failed")
        wait(identifier)

    monkeypatch.setattr(fabric_api, "wait_operation", interrupted_then_failed)
    with pytest.raises(TimeoutError, match="Notebook update interrupted"):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    failure = {"kind": "publish", "status": "failed", "target_version": fabric_service.ids["version"]}
    prior = {"kind": "notebook-update", "status": "failed", "operation_id": str(uuid4())}
    fabric = state["fabric"]
    fabric.pop("environment_published")
    fabric["last_failed_operation"] = prior if publish_in_history else failure
    fabric["failed_operations"] = [failure] if publish_in_history else [prior]
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(RuntimeError, match="deletion is disabled"):
        deploy_fabric.teardown(lab)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["last_failed_operation"] == (prior if publish_in_history else failure)
    assert fabric["failed_operations"][:1] == ([failure] if publish_in_history else [prior])
    assert fabric["failed_operations"][-1]["kind"] == "notebook-update"
    assert fabric["failed_operations"][-1]["operation_id"] == fabric_service.ids["update_op"]
    assert "pending" not in fabric
    with pytest.raises(ValueError, match="previous Environment publish failed"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("problem", ["mismatched-operation", "invalid-target"])
def test_invalid_async_submission_preserves_operation_and_blocks_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    problem: str,
) -> None:
    """Malformed 202 evidence cannot be replaced by an apparently successful status."""
    lab, target = fabric_inputs
    operation = str(uuid4())
    request = fabric_service.request

    def submission(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            body = {"publishDetails": {"targetVersion": fabric_service.ids["version"]}}
            if problem == "invalid-target":
                body["publishDetails"]["targetVersion"] = "invalid"
            else:
                body["operationId"] = str(uuid4())
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, body)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", submission)
    with pytest.raises(RuntimeError, match="invalid target|not correlated"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.teardown(lab)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["operation_id"] == operation
    assert pending["status"] == "invalid"
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_async_submission_target_requires_matching_saved_operation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A submission target saved for another operation cannot authorize success."""
    lab, _ = fabric_inputs
    pending = {
        "kind": "publish",
        "operation_id": str(uuid4()),
        "target_operation_id": str(uuid4()),
        "target_source": "response",
        "target_version": fabric_service.ids["version"],
    }
    state = {
        "fabric": {
            "workspace_id": fabric_service.ids["workspace"],
            "items": {"environment": {"id": fabric_service.ids["environment"]}},
            "pending": pending,
        }
    }
    monkeypatch.setattr(fabric_api, "wait_operation", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(deploy_fabric, "_save", lambda *_args: None)
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric._publish_environment(lab, state)  # pylint: disable=protected-access
    assert state["fabric"]["pending"] == pending


@pytest.mark.parametrize("published", [False, True])
def test_legacy_failed_publish_history_blocks_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    published: bool,
) -> None:
    """Old records that discarded a failure cannot justify retry or success."""
    lab, _ = fabric_inputs
    fabric = {
        "last_failed_operation": {"kind": "publish", "operation_id": str(uuid4())},
        "environment_published": published,
    }
    monkeypatch.setattr(fabric_api, "request", lambda *_args: (_ for _ in ()).throw(AssertionError("unexpected call")))
    with pytest.raises(ValueError, match="previous Environment publish failed"):
        deploy_fabric._publish_environment(lab, {"fabric": fabric})  # pylint: disable=protected-access
    assert not fabric_service.calls


def test_published_environment_later_reports_failure(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later contradictory failure stays recorded even if a future status says success."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    request = fabric_service.request

    def failed_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200,
                {},
                {"properties": {"publishDetails": {"state": "Failed", "targetVersion": fabric_service.ids["version"]}}},
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", failed_status)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(ValueError, match="previous Environment publish failed"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    assert fabric["last_failed_operation"]["target_version"] == fabric_service.ids["version"]
    assert fabric["last_failed_operation"]["status"] == "failed"
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_published_failure_is_added_to_existing_failure_history(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A newly discovered publish failure cannot erase an older notebook failure."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    prior = {"kind": "notebook-update", "status": "failed", "operation_id": str(uuid4())}
    state["fabric"]["last_failed_operation"] = prior
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    request = fabric_service.request

    def failed_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200,
                {},
                {"properties": {"publishDetails": {"state": "Failed", "targetVersion": fabric_service.ids["version"]}}},
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", failed_status)
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["last_failed_operation"] == prior
    assert fabric["failed_operations"][0]["kind"] == "publish"
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(ValueError, match="previous Environment publish failed"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_async_publish_rejects_mismatched_saved_operation_id(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A target saved for another operation cannot be reused after interruption."""
    lab, _ = fabric_inputs
    pending = {
        "kind": "publish",
        "operation_id": str(uuid4()),
        "target_operation_id": str(uuid4()),
        "target_source": "operation-result",
        "target_version": fabric_service.ids["version"],
    }
    state = {
        "fabric": {
            "workspace_id": fabric_service.ids["workspace"],
            "items": {"environment": {"id": fabric_service.ids["environment"]}},
            "pending": pending,
        }
    }
    monkeypatch.setattr(deploy_fabric, "_save", lambda *_args: None)
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric._publish_environment(lab, state)  # pylint: disable=protected-access
    assert state["fabric"]["pending"] == pending
    assert not state["fabric"].get("environment_published")


@pytest.mark.parametrize("source", ["observed", "operation-result", None])
@pytest.mark.parametrize("published", [False, True])
def test_legacy_uncorrelated_publish_record_is_not_trusted(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    source: str | None,
    published: bool,
) -> None:
    """Previously observed or unknown provenance cannot authorize deployment or cleanup."""
    lab, _ = fabric_inputs
    fabric: dict[str, Any] = {
        "workspace_id": fabric_service.ids["workspace"],
        "items": {"environment": {"id": fabric_service.ids["environment"]}},
    }
    if published:
        fabric.update(environment_published=True, publish_target=fabric_service.ids["version"])
        if source is not None:
            fabric["publish_target_source"] = source
    else:
        fabric["pending"] = {"kind": "publish", "target_version": fabric_service.ids["version"]}
        if source is not None:
            fabric["pending"]["target_source"] = source
    state = {"fabric": fabric}
    monkeypatch.setattr(deploy_fabric, "_save", lambda *_args: None)
    with pytest.raises(RuntimeError, match="not correlated|operation ID is missing"):
        deploy_fabric._publish_environment(lab, state)  # pylint: disable=protected-access
    if not published:
        with pytest.raises(RuntimeError, match="not correlated"):
            deploy_fabric._finish_pending_for_teardown(lab, state, fabric["pending"])  # pylint: disable=protected-access
        assert not fabric.get("environment_published")
        assert fabric["pending"]["target_version"] == fabric_service.ids["version"]


def test_response_correlated_publish_rejects_mismatched_status(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A status for another target never completes the pending publish."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def stale_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": "Success", "targetVersion": str(uuid4())}}}
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", stale_status)
    with pytest.raises(RuntimeError, match="publish target changed"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["kind"] == "publish"
    assert pending["target_version"] == fabric_service.ids["version"]
    assert pending["target_source"] == "response"
    assert pending["status"] == "invalid"
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("version", [None, "not-a-uuid"])
def test_response_correlated_publish_rejects_invalid_status_target(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    version: str | None,
) -> None:
    """Malformed status must not complete or cause a second publish."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def invalid_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": "Success", "targetVersion": version}}}
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", invalid_status)
    with pytest.raises(RuntimeError, match="valid Environment publish target"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert not fabric.get("environment_published")
    assert fabric["pending"]["target_source"] == "response"
    assert fabric["pending"]["status"] == "invalid"
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("recovery", ["deploy", "teardown"])
def test_result_operation_mismatch_is_durable(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
) -> None:
    """A corrected exact-operation result cannot erase an observed conflicting ID."""
    lab, target = fabric_inputs
    version = fabric_service.ids["version"]
    results = [
        fabric_api.Response(200, {}, {"operationId": str(uuid4()), "publishDetails": {"targetVersion": version}})
    ]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(RuntimeError, match="not correlated"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["operation_id"] == operation
    assert pending["status"] == "invalid"
    results[0] = fabric_api.Response(200, {}, {"operationId": operation, "publishDetails": {"targetVersion": version}})
    with pytest.raises(ValueError, match="status is invalid"):
        if recovery == "deploy":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    assert json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]["status"] == "invalid"
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("problem", ["state", "state-object", "target"])
def test_published_contradiction_survives_notebook_settlement(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    problem: str,
) -> None:
    """An interrupted update cannot erase contradictory published Environment status."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    request = fabric_service.request
    interrupted = False

    def interrupt_once(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == fabric_service.ids["update_op"] and not interrupted:
            interrupted = True
            raise TimeoutError("Notebook update interrupted")
        fabric_service.wait(identifier)

    monkeypatch.setattr(fabric_api, "wait_operation", interrupt_once)
    with pytest.raises(TimeoutError, match="Notebook update interrupted"):
        deploy_fabric.deploy(lab, target)

    def contradictory_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            status = (
                {"unexpected": True} if problem == "state-object" else "Unexpected" if problem == "state" else "Success"
            )
            version = str(uuid4()) if problem == "target" else fabric_service.ids["version"]
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": status, "targetVersion": version}}}
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", contradictory_status)
    with pytest.raises(RuntimeError, match="Unexpected Environment publish state|publish target changed"):
        deploy_fabric.deploy(lab, target)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert fabric["pending"]["kind"] == "notebook-update"
    assert fabric["last_failed_operation"]["status"] == "invalid"
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(RuntimeError, match="deletion is disabled"):
        deploy_fabric.teardown(lab)
    fabric = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]
    assert "pending" not in fabric
    assert fabric["last_failed_operation"]["status"] == "invalid"
    with pytest.raises(ValueError, match="previous Environment publish"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("recovery", ["deploy", "teardown"])
@pytest.mark.parametrize("observation", ["deploy", "teardown"])
def test_pending_publish_status_contradiction_is_durable(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
    observation: str,
) -> None:
    """A conflicting Environment target remains invalid even if the service later changes."""
    lab, target = fabric_inputs
    original = fabric_service.ids["version"]
    request = fabric_service.request

    def contradictory_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200, {}, {"properties": {"publishDetails": {"state": "Success", "targetVersion": str(uuid4())}}}
            )
        return request(method, endpoint, payload)

    if observation == "teardown":

        def timeout_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
            if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
                raise TimeoutError("Status interrupted")
            return request(method, endpoint, payload)

        monkeypatch.setattr(fabric_api, "request", timeout_status)
        with pytest.raises(TimeoutError, match="Status interrupted"):
            deploy_fabric.deploy(lab, target)
    monkeypatch.setattr(fabric_api, "request", contradictory_status)
    with pytest.raises(RuntimeError, match="publish target changed"):
        if observation == "deploy":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["target_version"] == original
    assert pending["status"] == "invalid"
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises(ValueError, match="status is invalid"):
        if recovery == "deploy":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_operation_result_http_failure_requires_inspection(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unclassified result response retains the observation guard."""
    lab, target = fabric_inputs
    results = [fabric_api.Response(503, {}, {"message": "result service unavailable"})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    with pytest.raises(RuntimeError, match="HTTP 503: result service unavailable"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending == {"kind": "publish", "operation_id": operation, "status": "invalid"}
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": fabric_service.ids["version"]}})
    with pytest.raises(ValueError, match="status is invalid"):
        deploy_fabric.deploy(lab, target)
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


@pytest.mark.parametrize("recovery", ["deploy", "teardown"])
@pytest.mark.parametrize("conflict", ["failed", "target", "operation"])
def test_cached_operation_result_conflicts_require_reconciliation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    recovery: str,
    conflict: str,
) -> None:
    """Recheck available exact results after a transient interruption before completing publish."""
    lab, target = fabric_inputs
    version = fabric_service.ids["version"]
    results = [fabric_api.Response(200, {}, {"publishDetails": {"state": "Running", "targetVersion": version}})]
    operation = _mock_async_publish_result(monkeypatch, fabric_service, results)
    request = fabric_api.request

    def timeout_status(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            raise TimeoutError("Status interrupted")
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", timeout_status)
    with pytest.raises(TimeoutError, match="Status interrupted"):
        deploy_fabric.deploy(lab, target)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["target_source"] == "operation-result"
    assert pending["target_operation_id"] == operation
    results[0] = fabric_api.Response(
        200,
        {},
        {
            "operationId": str(uuid4()) if conflict == "operation" else operation,
            "publishDetails": {
                "state": "Failed" if conflict == "failed" else "Success",
                "targetVersion": str(uuid4()) if conflict == "target" else version,
            },
        },
    )
    monkeypatch.setattr(fabric_api, "request", request)
    with pytest.raises((fabric_api.OperationFailed, RuntimeError, ValueError)):
        if recovery == "deploy":
            deploy_fabric.deploy(lab, target)
        else:
            deploy_fabric.teardown(lab)
    pending = json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]["pending"]
    assert pending["status"] == ("failed" if conflict == "failed" else "invalid")
    results[0] = fabric_api.Response(200, {}, {"publishDetails": {"state": "Success", "targetVersion": version}})
    for action in (lambda: deploy_fabric.deploy(lab, target), lambda: deploy_fabric.teardown(lab)):
        with pytest.raises(ValueError):
            action()
    assert len([call for call in fabric_service.calls if call[1].endswith("/staging/publish?beta=false")]) == 1


def test_workspace_ownership_is_retained_until_deletion_is_observed(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
) -> None:
    """A previously successful DELETE cannot erase the ID while GET still finds the workspace."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["pending"] = {
        "kind": "workspace-delete",
        "workspace_id": fabric_service.ids["workspace"],
        "status": "succeeded",
    }
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    with pytest.raises(RuntimeError, match="still visible"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert state["fabric"]["pending"]["status"] == "succeeded"
    fabric_service.workspace_created = False
    deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric"]["deleted"] is True and "fabric_workspace_id" not in state
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_ambiguous_delete_followed_by_404_does_not_forget_ownership(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
) -> None:
    """A 404 after a lost DELETE response can also mean access was lost."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["pending"] = {"kind": "workspace-delete", "workspace_id": fabric_service.ids["workspace"]}
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    fabric_service.workspace_created = False
    with pytest.raises(ValueError, match="unknown outcome"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert not state["fabric"].get("deleted")
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_failed_workspace_delete_is_not_retried_without_an_atomic_guard(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A previously accepted but failed delete keeps the workspace ID and failure evidence."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    operation = str(uuid4())
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    state["fabric"]["pending"] = {
        "kind": "workspace-delete",
        "workspace_id": fabric_service.ids["workspace"],
        "operation_id": operation,
    }
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    monkeypatch.setattr(
        fabric_api,
        "wait_operation",
        lambda _id, **_kwargs: (_ for _ in ()).throw(fabric_api.OperationFailed("Delete failed")),
    )
    with pytest.raises(fabric_api.OperationFailed):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert state["fabric"]["pending"]["status"] == "failed"
    with pytest.raises(RuntimeError, match="deletion is disabled"):
        deploy_fabric.teardown(lab)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert state["fabric"]["pending"]["status"] == "failed"
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_workspace_cleanup_refuses_an_item_inserted_after_the_final_inventory(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unconditional workspace DELETE cannot protect a concurrent unrecorded item."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    list_all = fabric_service.list_all

    def raced_inventory(endpoint: str) -> list[dict[str, Any]]:
        result = list_all(endpoint)
        if endpoint.endswith("/managedPrivateEndpoints"):
            fabric_service.items["external"] = {"id": str(uuid4()), "type": "Notebook"}
        return result

    monkeypatch.setattr(fabric_api, "list_all", raced_inventory)
    with pytest.raises(RuntimeError, match="deletion is disabled"):
        deploy_fabric.teardown(lab)
    assert "external" in fabric_service.items
    assert fabric_service.workspace_created
    assert not [call for call in fabric_service.calls if call[0] == "delete"]


def test_reentrant_provisioning_fails_fast_without_clobbering_workspace_state(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The reviewer's same-thread interleave cannot enter a nested state transaction."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def interleaved(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if (method, endpoint) == ("post", "workspaces"):
            with pytest.raises(RuntimeError, match="in use"):
                provision_rustfs.provision(lab, "cert", "key", tunnel_port=19443)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", interleaved)
    deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert "rustfs_secrets_attempted" not in state


@pytest.mark.parametrize("first", ["fabric", "rustfs"])
def test_concurrent_operations_cannot_clobber_state_in_either_order(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    first: str,
) -> None:
    """The complete read/modify/write transaction is locked in both orderings."""
    lab, target = fabric_inputs
    entered, release = Event(), Event()
    errors: list[Exception] = []

    def pause() -> None:
        entered.set()
        if not release.wait(20):
            raise RuntimeError("interleave timed out")

    def paused_request(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if first == "fabric" and (method, endpoint) == ("post", "workspaces"):
            pause()
        return fabric_service.request(method, endpoint, payload)

    def paused_vault(_lab: deploy_lab.Lab, _state: dict[str, Any]) -> str:
        pause()
        return "kv-abcdefghijklm"

    def run_first() -> None:
        try:
            if first == "fabric":
                deploy_fabric.deploy(lab, target)
            else:
                provision_rustfs.provision(lab, "cert", "key", tunnel_port=19443)
        except Exception as error:  # pylint: disable=broad-exception-caught
            errors.append(error)

    monkeypatch.setattr(fabric_api, "request", paused_request)
    monkeypatch.setattr(provision_rustfs, "_lab_vault", paused_vault)
    monkeypatch.setattr(provision_rustfs, "_safe_output", lambda path: path)
    monkeypatch.setattr(provision_rustfs, "_az", lambda *_args: {"accessToken": "token"})
    monkeypatch.setattr(
        provision_rustfs,
        "_vault_request",
        lambda _vault, _token, method, _path, _value=None, *, tunnel_port: {"value": []} if method == "GET" else None,
    )
    thread = Thread(target=run_first)
    thread.start()
    try:
        assert entered.wait(20)
        with pytest.raises(RuntimeError, match="in use"):
            if first == "fabric":
                provision_rustfs.provision(lab, "cert", "key", tunnel_port=19443)
            else:
                deploy_fabric.deploy(lab, target)
    finally:
        release.set()
        thread.join(20)
    assert not thread.is_alive()
    assert not errors
    if first == "rustfs":
        deploy_fabric.deploy(lab, target)
    else:
        provision_rustfs.provision(lab, "cert", "key", tunnel_port=19443)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    assert state["fabric_workspace_id"] == fabric_service.ids["workspace"]
    assert state["rustfs_secrets_provisioned"] is True
    with pytest.raises(ValueError, match="already recorded"):
        provision_rustfs.provision(lab, "cert", "key", tunnel_port=19443)
    assert json.loads(lab.state_path.read_text(encoding="utf-8")) == state
    monkeypatch.setattr(deploy_lab, "_az", lambda *_args: (_ for _ in ()).throw(AssertionError("Azure called")))
    with pytest.raises(ValueError, match="Fabric workspace"):
        deploy_lab.teardown(lab)


OPERATION = "abcdef01-2345-4678-9abc-def012345678"
OTHER_OPERATION = "abcdef02-2345-4678-9abc-def012345678"
VERSION = "abcdef03-2345-4678-9abc-def012345678"
OTHER_VERSION = "abcdef04-2345-4678-9abc-def012345678"


def _state(lab: deploy_lab.Lab) -> dict[str, Any]:
    return json.loads(lab.state_path.read_text(encoding="utf-8"))["fabric"]


def _counts(service: _FabricService) -> tuple[int, int, int]:
    return (
        sum(endpoint.endswith("/staging/publish?beta=false") for _, endpoint, _ in service.calls),
        _creates(service),
        _updates(service),
    )


def _try_deploy(lab: deploy_lab.Lab, target: deploy_fabric.FabricTarget) -> str:
    try:
        deploy_fabric.deploy(lab, target)
    except (RuntimeError, ValueError, TimeoutError, OSError, TypeError) as exc:
        return f"{type(exc).__name__}: {exc}"
    return "returned success"


def _try_teardown(lab: deploy_lab.Lab) -> str:
    try:
        deploy_fabric.teardown(lab)
    except (RuntimeError, ValueError, TimeoutError, OSError, TypeError) as exc:
        return f"{type(exc).__name__}: {exc}"
    return "returned success"


@pytest.mark.parametrize("source", ["body", "nested", "header", "location"])
@pytest.mark.parametrize("interrupted", [False, True])
@pytest.mark.parametrize("ids_match", [False, True])
def test_synchronous_submission_id_must_survive_first_environment_read(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    interrupted: bool,
    ids_match: bool,
) -> None:
    """A later Environment ID must not replace the ID observed on the submission."""
    # pylint: disable=too-many-locals,too-many-arguments,too-many-positional-arguments
    lab, target = fabric_inputs
    fabric_service.ids["version"] = VERSION
    request = fabric_service.request
    submission: dict[str, Any] = {"publishDetails": {"state": "Success", "targetVersion": VERSION}}
    headers: dict[str, str] = {}
    if source == "body":
        submission["operationId"] = OPERATION
    elif source == "nested":
        submission["properties"] = {"operationId": OPERATION}
    elif source == "header":
        headers["x-ms-operation-id"] = OPERATION
    else:
        headers["location"] = f"https://api.fabric.microsoft.com/v1/operations/{OPERATION}"
    reads = 0

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal reads
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(200, headers, submission)
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            fabric_service.calls.append((method, endpoint, payload))
            reads += 1
            if interrupted and reads == 1:
                raise TimeoutError("simulated interruption before first Environment observation")
            return fabric_api.Response(
                200,
                {},
                {
                    "operationId": OPERATION if ids_match else OTHER_OPERATION,
                    "properties": {"publishDetails": {"state": "Success", "targetVersion": VERSION}},
                },
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    first = _try_deploy(lab, target)
    if interrupted:
        pending_before = dict(_state(lab)["pending"])
        second = _try_deploy(lab, target)
    else:
        pending_before = None
        second = "not attempted"
    fabric = _state(lab)
    print(
        f"OBSERVED source={source}, interrupted={interrupted}, match={ids_match}, first={first}, "
        f"pending_before_retry={pending_before}, second={second}, published={fabric.get('environment_published')}, "
        f"recorded_observation={fabric.get('publish_observed_operation_id')}, counts={_counts(fabric_service)}"
    )
    if ids_match:
        assert (second if interrupted else first) == "returned success"
        assert fabric["environment_published"] is True
        assert fabric.get("publish_observed_operation_id") == OPERATION
    else:
        assert not fabric.get("environment_published"), "submission operation ID was forgotten"
        assert _counts(fabric_service)[1:] == (0, 0)


def test_synchronous_submission_id_remains_checked_during_teardown_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovery must not accept another operation after an interrupted synchronous submission."""
    lab, target = fabric_inputs
    fabric_service.ids["version"] = VERSION
    request = fabric_service.request
    reads = 0

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal reads
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(
                200, {}, {"operationId": OPERATION, "publishDetails": {"state": "Success", "targetVersion": VERSION}}
            )
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            fabric_service.calls.append((method, endpoint, payload))
            reads += 1
            if reads == 1:
                raise TimeoutError("simulated interruption before first Environment observation")
            return fabric_api.Response(
                200,
                {},
                {
                    "operationId": OTHER_OPERATION,
                    "properties": {"publishDetails": {"state": "Success", "targetVersion": VERSION}},
                },
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    first = _try_deploy(lab, target)
    assert first.startswith("TimeoutError:")
    pending_before = dict(_state(lab)["pending"])
    teardown = _try_teardown(lab)
    after_teardown = _state(lab)
    published_after_teardown = after_teardown.get("environment_published")
    resumed = _try_deploy(lab, target)
    fabric = _state(lab)
    print(
        f"OBSERVED first={first}, pending_before={pending_before}, teardown={teardown}, "
        f"published_after_teardown={published_after_teardown}, resumed={resumed}, "
        f"published={fabric.get('environment_published')}, counts={_counts(fabric_service)}"
    )
    assert not published_after_teardown, "teardown accepted another operation's Environment"
    assert not fabric.get("environment_published")
    assert _counts(fabric_service)[1:] == (0, 0)


@pytest.mark.parametrize("matches", [False, True])
def test_successful_poll_target_must_match_exact_operation_result(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    matches: bool,
) -> None:
    """The result cannot silently replace a target observed on a successful poll."""
    lab, target = fabric_inputs
    fabric_service.ids["version"] = VERSION if matches else OTHER_VERSION
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if method == "get" and endpoint == f"operations/{OPERATION}":
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(200, {}, {"status": "Succeeded", "publishDetails": {"targetVersion": VERSION}})
        if method == "get" and endpoint == f"operations/{OPERATION}/result":
            fabric_service.calls.append((method, endpoint, payload))
            version = VERSION if matches else OTHER_VERSION
            return fabric_api.Response(200, {}, {"publishDetails": {"targetVersion": version}})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    outcome = _try_deploy(lab, target)
    fabric = _state(lab)
    print(
        f"OBSERVED poll_and_result_match={matches}, outcome={outcome}, "
        f"published={fabric.get('environment_published')}, pending={fabric.get('pending')}, "
        f"counts={_counts(fabric_service)}"
    )
    if matches:
        assert outcome == "returned success"
        assert fabric["environment_published"] is True
    else:
        assert not fabric.get("environment_published"), "result target replaced an observed poll target"
        assert fabric["pending"]["status"] == "invalid"
        assert _counts(fabric_service)[1:] == (0, 0)


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("extra_status", [False, True])
def test_exact_operation_result_target_allows_recovery(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    nested: bool,
    extra_status: bool,
) -> None:
    """A completed operation result with a matching target can support recovery."""
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    lab, target = fabric_inputs
    fabric_service.ids["version"] = VERSION
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if method == "get" and endpoint == f"operations/{OPERATION}":
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(200, {}, {"status": "Succeeded", "operationId": OPERATION})
        if method == "get" and endpoint == f"operations/{OPERATION}/result":
            fabric_service.calls.append((method, endpoint, payload))
            details = {"publishDetails": {"state": "Success", "targetVersion": VERSION}}
            body = {"properties": details} if nested else details
            if extra_status:
                body["status"] = {"metadata": "unrelated"}
            return fabric_api.Response(200, {}, body)
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    first = _try_deploy(lab, target)
    second = _try_deploy(lab, target) if first != "returned success" else "not attempted"
    fabric = _state(lab)
    print(
        f"OBSERVED result_target_nested={nested}, first={first}, second={second}, "
        f"published={fabric.get('environment_published')}, pending={fabric.get('pending')}, "
        f"counts={_counts(fabric_service)}"
    )
    assert first == "returned success", "the completed exact-operation result could not be recovered"
    assert fabric["environment_published"] is True
    assert _counts(fabric_service) == (1, 1, 0)


@pytest.mark.parametrize("retry_matches", [False, True])
def test_missing_result_does_not_promote_a_poll_observation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    retry_matches: bool,
) -> None:
    """A poll target is not a substitute for a target in the completed operation result."""
    lab, target = fabric_inputs
    fabric_service.ids["version"] = VERSION
    request = fabric_service.request
    results = [fabric_api.Response(200, {}, {})]

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if method == "get" and endpoint == f"operations/{OPERATION}":
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(200, {}, {"status": "Succeeded", "publishDetails": {"targetVersion": VERSION}})
        if method == "get" and endpoint == f"operations/{OPERATION}/result":
            fabric_service.calls.append((method, endpoint, payload))
            return results[0]
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    first = _try_deploy(lab, target)
    before = _state(lab)
    print(
        f"OBSERVED missing_result_first={first}, published={before.get('environment_published')}, "
        f"counts={_counts(fabric_service)}"
    )
    assert first.startswith("RuntimeError:"), "a poll observation was promoted despite an empty result"
    pending_before = dict(before["pending"])
    assert pending_before.get("observed_target_version") == VERSION
    assert not before.get("environment_published")
    results[0] = fabric_api.Response(
        200, {}, {"publishDetails": {"targetVersion": VERSION if retry_matches else OTHER_VERSION}}
    )
    second = _try_deploy(lab, target)
    fabric = _state(lab)
    print(
        f"OBSERVED missing_result_retry_matches={retry_matches}, first={first}, pending_before={pending_before}, "
        f"second={second}, published={fabric.get('environment_published')}, pending={fabric.get('pending')}, "
        f"counts={_counts(fabric_service)}"
    )
    if retry_matches:
        assert second == "returned success"
        assert fabric["environment_published"] is True
    else:
        assert not fabric.get("environment_published")
        assert fabric["pending"]["status"] == "invalid"
        assert _counts(fabric_service)[1:] == (0, 0)
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("component", ["sparkLibraries", "sparkSettings"])
@pytest.mark.parametrize("bad_state", ["Failed", "Running", "FutureState", {"unexpected": True}])
def test_documented_component_state_cannot_contradict_success(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    component: str,
    bad_state: Any,
) -> None:
    """Documented component status is part of the publish observation."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "get" and endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(
                200,
                {},
                {
                    "properties": {
                        "publishDetails": {
                            "state": "Success",
                            "targetVersion": fabric_service.ids["version"],
                            "componentPublishInfo": {component: {"state": bad_state}},
                        }
                    }
                },
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    for _ in range(2):
        with pytest.raises((RuntimeError, ValueError)):
            deploy_fabric.deploy(lab, target)
    assert _counts(fabric_service) == (1, 0, 0)
    assert not _state(lab).get("environment_published")


def test_unrelated_unknown_status_is_not_assumed_to_be_publish_status() -> None:
    """Only documented publish and LRO status fields have known status semantics."""
    response = fabric_api.Response(
        200,
        {},
        {"status": {"metadata": "unrelated"}, "publishDetails": {"state": "Success", "targetVersion": VERSION}},
    )
    assert deploy_fabric._validate_publish_response(response, None, None) == (VERSION, None)  # pylint: disable=protected-access


@pytest.mark.parametrize("missing", ["state", "target"])
def test_synchronous_submission_missing_state_preserves_attempt(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
) -> None:
    """A missing documented submission state cannot authorize or repeat the attempt."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            details = {"targetVersion": VERSION} if missing == "state" else {"state": "Running"}
            return fabric_api.Response(200, {}, {"operationId": OPERATION, "publishDetails": details})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    with pytest.raises(RuntimeError, match=f"no {missing}"):
        deploy_fabric.deploy(lab, target)
    pending = _state(lab)["pending"]
    assert pending["status"] == "invalid"
    assert pending.get("target_version") == (VERSION if missing == "state" else None)
    assert pending["observed_operation_id"] == OPERATION
    with pytest.raises(ValueError):
        deploy_fabric.deploy(lab, target)
    assert _counts(fabric_service) == (1, 0, 0)


@pytest.mark.parametrize("status", ["Running", "Succeeded"])
def test_operation_error_remains_blocked_after_retry(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    status: str,
) -> None:
    """A later successful poll cannot erase an operation error."""
    lab, target = fabric_inputs
    request = fabric_service.request
    polls = 0

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal polls
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if method == "get" and endpoint == f"operations/{OPERATION}":
            polls += 1
            return fabric_api.Response(200, {}, {"status": status, "error": {"errorCode": "Failure"}})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(RuntimeError, match="error"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError):
        deploy_fabric.deploy(lab, target)
    assert polls == 1
    assert _state(lab)["pending"]["status"] == "invalid"
    assert _counts(fabric_service) == (1, 0, 0)


@pytest.mark.parametrize("source", ["status", "result"])
@pytest.mark.parametrize("field", ["id", "workspaceId", "type"])
def test_environment_identity_contradiction_is_durable(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    source: str,
    field: str,
) -> None:
    """Environment-shaped results and item GETs must identify the recorded item."""
    lab, target = fabric_inputs
    request = fabric_service.request
    bad = {
        "id": fabric_service.ids["environment"],
        "workspaceId": fabric_service.ids["workspace"],
        "type": "Environment",
    }
    bad[field] = "Notebook" if field == "type" else str(uuid4())
    details = {"properties": {"publishDetails": {"state": "Success", "targetVersion": VERSION}}}

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if endpoint == f"operations/{OPERATION}":
            return fabric_api.Response(200, {}, {"status": "Succeeded", "error": None})
        if endpoint == f"operations/{OPERATION}/result":
            return fabric_api.Response(200, {}, {**(bad if source == "result" else {}), **details})
        if endpoint.endswith(f"/environments/{fabric_service.ids['environment']}"):
            return fabric_api.Response(200, {}, {**(bad if source == "status" else {}), **details})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(RuntimeError, match="contradicts"):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError):
        deploy_fabric.deploy(lab, target)
    assert _state(lab)["pending"]["status"] == "invalid"
    assert _counts(fabric_service) == (1, 0, 0)


@pytest.mark.parametrize("phase", ["poll", "result", "environment", "revalidation"])
def test_throttled_publish_read_can_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """A throttled GET leaves a recoverable record and does not repeat the publish."""
    lab, target = fabric_inputs
    request = fabric_service.request
    if phase == "revalidation":
        deploy_fabric.deploy(lab, target)
    throttled = False

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal throttled
        poll = endpoint == f"operations/{OPERATION}"
        result = endpoint == f"operations/{OPERATION}/result"
        environment = endpoint.endswith(f"/environments/{fabric_service.ids['environment']}")
        if (
            method == "get"
            and not throttled
            and {"poll": poll, "result": result, "environment": environment, "revalidation": environment}[phase]
        ):
            throttled = True
            return fabric_api.Response(429, {"retry-after": "0"}, {})
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if poll:
            return fabric_api.Response(200, {}, {"status": "Succeeded", "error": None})
        if result:
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    deploy_fabric.deploy(lab, target)
    assert throttled and _state(lab)["environment_published"]
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("phase", ["initial", "running"])
def test_publish_honors_full_retry_after(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """Initial and subsequent service delays are not capped below Retry-After."""
    lab, target = fabric_inputs
    request = fabric_service.request
    sleeps: list[float] = []
    polls: list[float] = []

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            headers = {"x-ms-operation-id": OPERATION}
            if phase == "initial":
                headers["retry-after"] = "120"
            return fabric_api.Response(202, headers, None)
        if endpoint == f"operations/{OPERATION}":
            polls.append(sum(sleeps))
            if phase == "running" and len(polls) == 1:
                return fabric_api.Response(200, {"retry-after": "120"}, {"status": "Running"})
            return fabric_api.Response(200, {}, {"status": "Succeeded", "error": None})
        if endpoint == f"operations/{OPERATION}/result":
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    monkeypatch.setattr(deploy_fabric.time, "sleep", sleeps.append)
    deploy_fabric.deploy(lab, target)
    assert polls[-1] >= 120
    assert _counts(fabric_service)[0] == 1


def test_retry_delay_exceeding_timeout_is_recorded_without_polling(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A too-long initial delay persists across attempts without another submission."""
    lab, target = fabric_inputs
    request = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION, "retry-after": "3600"}, None)
        if endpoint == f"operations/{OPERATION}":
            pytest.fail("Poll before retry deadline")
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    for _ in range(2):
        with pytest.raises(TimeoutError):
            deploy_fabric.deploy(lab, target)
    fabric = _state(lab)
    assert fabric["retry_not_before"] > deploy_fabric.time.time()
    assert fabric["pending"]["operation_id"] == OPERATION
    assert _counts(fabric_service) == (1, 0, 0)


def test_throttle_deadline_survives_interruption(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A throttled poll remains resumable without issuing early requests."""
    lab, target = fabric_inputs
    request = fabric_service.request
    polls = []

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if method == "post" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if endpoint == f"operations/{OPERATION}":
            polls.append(endpoint)
            return fabric_api.Response(429, {"retry-after": "3600"}, {})
        return request(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(fabric_api.RetryLater):
        deploy_fabric.deploy(lab, target)
    fabric = _state(lab)
    assert fabric.get("retry_not_before", 0) > deploy_fabric.time.time()
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    assert len(polls) == 1
    assert fabric["pending"].get("status") is None
    assert _counts(fabric_service) == (1, 0, 0)


@pytest.mark.parametrize("endpoint", ["capacities", "workspaces"])
def test_pre_workspace_throttle_survives_restart(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    endpoint: str,
) -> None:
    """A read throttle is honored even before a workspace ownership record exists."""
    lab, target = fabric_inputs
    clock = [1000.0]
    calls: list[float] = []
    original = fabric_service.list_all
    throttled = False

    def listing(path: str) -> list[dict[str, Any]]:
        nonlocal throttled
        calls.append(clock[0])
        if path == endpoint and not throttled:
            throttled = True
            raise fabric_api.RetryLater(120)
        return original(path)

    monkeypatch.setattr(fabric_api, "list_all", listing)
    monkeypatch.setattr(deploy_fabric.time, "time", lambda: clock[0])
    monkeypatch.setattr(deploy_fabric.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(deploy_fabric.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    with pytest.raises(fabric_api.RetryLater):
        deploy_fabric.deploy(lab, target)
    boundary = len(calls)
    deploy_fabric.deploy(lab, target)
    assert calls[boundary] >= 1120


@pytest.mark.parametrize("phase", ["workspace", "publish"])
def test_rejected_write_deadline_is_saved_with_cleared_pending(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """Interruption immediately after a rejected write cannot bypass Retry-After."""
    # pylint: disable=too-many-locals
    lab, target = fabric_inputs
    original = fabric_service.request
    save = deploy_fabric._save  # pylint: disable=protected-access
    clock = [1000.0]
    request_times: list[float] = []
    throttled = False
    interrupted = False

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal throttled
        request_times.append(clock[0])
        selected = (
            endpoint == "workspaces" if phase == "workspace" else endpoint.endswith("/staging/publish?beta=false")
        )
        if method == "post" and selected and not throttled:
            throttled = True
            return fabric_api.Response(429, {"retry-after": "120"}, None)
        return original(method, endpoint, payload)

    def interrupt_save(saved_lab: deploy_lab.Lab, state: dict[str, Any]) -> None:
        nonlocal interrupted
        save(saved_lab, state)
        fabric = state.get("fabric")
        if throttled and not interrupted and not (fabric or {}).get("pending"):
            interrupted = True
            raise KeyboardInterrupt

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_save", interrupt_save)
    monkeypatch.setattr(deploy_fabric.time, "time", lambda: clock[0])
    monkeypatch.setattr(deploy_fabric.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(deploy_fabric.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))
    with pytest.raises(KeyboardInterrupt):
        deploy_fabric.deploy(lab, target)
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    deadline = state.get("fabric_retry_not_before") if phase == "workspace" else state["fabric"].get("retry_not_before")
    assert deadline == 1120
    boundary = len(request_times)
    deploy_fabric.deploy(lab, target)
    assert interrupted and request_times[boundary] >= 1120


@pytest.mark.parametrize("different", [False, True])
def test_poll_target_survives_failed_delay_checkpoint(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    different: bool,
) -> None:
    """A failed delay save cannot erase the previously observed target."""
    lab, target = fabric_inputs
    observed, later = str(uuid4()), str(uuid4()) if different else None
    later = later or observed
    fabric_service.ids["version"] = later
    original = fabric_service.request
    save = deploy_fabric._save  # pylint: disable=protected-access
    polls = 0
    failed = False

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal polls
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if endpoint == f"operations/{OPERATION}":
            polls += 1
            return fabric_api.Response(
                200,
                {"retry-after": "0"},
                {
                    "status": "Running" if polls == 1 else "Succeeded",
                    "publishDetails": {"targetVersion": observed if polls == 1 else later},
                },
            )
        if endpoint == f"operations/{OPERATION}/result":
            return fabric_api.Response(200, {}, {"publishDetails": {"state": "Success", "targetVersion": later}})
        return original(method, endpoint, payload)

    def failing_save(saved_lab: deploy_lab.Lab, state: dict[str, Any]) -> None:
        nonlocal failed
        fabric = state.get("fabric", {})
        if not failed and fabric.get("pending", {}).get("status") == "invalid" and "retry_not_before" in fabric:
            failed = True
            raise TimeoutError("checkpoint failed")
        save(saved_lab, state)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    monkeypatch.setattr(deploy_fabric, "_save", failing_save)
    with pytest.raises(TimeoutError):
        deploy_fabric.deploy(lab, target)
    assert failed and _state(lab)["pending"]["observed_target_version"] == observed
    if different:
        with pytest.raises(RuntimeError, match="target changed"):
            deploy_fabric.deploy(lab, target)
        assert _state(lab)["pending"]["status"] == "invalid"
    else:
        deploy_fabric.deploy(lab, target)
        assert _state(lab)["environment_published"]
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("failure", ["timeout", "transport", "interrupt"])
def test_publish_result_read_failure_can_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """Unreturned GET results do not invalidate the recorded publish."""
    lab, target = fabric_inputs
    original = fabric_service.request
    failed = False

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal failed
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if endpoint == f"operations/{OPERATION}":
            return fabric_api.Response(200, {}, {"status": "Succeeded"})
        if endpoint == f"operations/{OPERATION}/result":
            if not failed:
                failed = True
                error = {
                    "timeout": TimeoutError,
                    "transport": fabric_api.ReadTransportError,
                    "interrupt": KeyboardInterrupt,
                }
                raise error[failure]("read failed")
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return original(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises((TimeoutError, fabric_api.ReadTransportError, KeyboardInterrupt)):
        deploy_fabric.deploy(lab, target)
    assert _state(lab)["pending"].get("status") is None
    deploy_fabric.deploy(lab, target)
    assert _state(lab)["environment_published"]
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("phase", ["poll", "result", "environment"])
def test_throttled_publish_response_cannot_hide_conflicting_operation(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    """A throttled response is not permission to discard contradictory evidence."""
    lab, target = fabric_inputs
    original = fabric_service.request

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        suffixes = {
            "poll": f"operations/{OPERATION}",
            "result": f"operations/{OPERATION}/result",
            "environment": f"/environments/{fabric_service.ids['environment']}",
        }
        if endpoint.endswith(suffixes[phase]):
            return fabric_api.Response(429, {"x-ms-operation-id": str(uuid4()), "retry-after": "0"}, {})
        if endpoint == f"operations/{OPERATION}":
            return fabric_api.Response(200, {}, {"status": "Succeeded"})
        if endpoint == f"operations/{OPERATION}/result":
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return original(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    with pytest.raises(deploy_fabric.PublishContradiction):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError):
        deploy_fabric.deploy(lab, target)
    assert _state(lab)["pending"]["status"] == "invalid"
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("kind", ["publish", "notebook"])
@pytest.mark.parametrize("stage", ["read", "delay"])
def test_interrupted_validated_poll_delay_can_resume(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    stage: str,
) -> None:
    """Interrupted reads and validated delays retain the recorded operation."""
    lab, target = fabric_inputs
    if kind == "notebook":
        deploy_fabric.deploy(lab, target)
        fabric_service.async_notebook_update = True
    original = fabric_service.request
    operation = OPERATION if kind == "publish" else fabric_service.ids["update_op"]
    polls = 0
    clock = [1000.0]

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal polls
        if kind == "publish" and endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            return fabric_api.Response(202, {"x-ms-operation-id": operation}, None)
        if endpoint == f"operations/{fabric_service.ids['notebook_polars_update_op']}":
            return fabric_api.Response(200, {}, {"status": "Succeeded"})
        if endpoint == f"operations/{operation}":
            polls += 1
            if stage == "read" and polls == 1:
                raise KeyboardInterrupt
            return fabric_api.Response(
                200, {"retry-after": "120"}, {"status": "Running" if polls == 1 else "Succeeded"}
            )
        if kind == "publish" and endpoint == f"operations/{operation}/result":
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return original(method, endpoint, payload)

    def interrupt(_delay: float) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(fabric_api, "request", dispatch)
    if kind == "notebook":
        monkeypatch.setattr(fabric_api, "wait_operation", _real_operation_wait)
    monkeypatch.setattr(deploy_fabric, "_wait_publish_operation", _real_publish_wait)
    test_time = SimpleNamespace(time=lambda: clock[0], monotonic=lambda: clock[0], sleep=interrupt)
    monkeypatch.setattr(deploy_fabric, "time", test_time)
    monkeypatch.setattr(fabric_api, "time", test_time)
    with pytest.raises(KeyboardInterrupt):
        deploy_fabric.deploy(lab, target)
    fabric = _state(lab)
    if stage == "delay":
        assert fabric["retry_not_before"] == 1120
    assert fabric["pending"].get("status") is None
    clock[0] = 1121
    test_time.sleep = lambda _delay: None
    deploy_fabric.deploy(lab, target)
    assert "pending" not in _state(lab)
    assert _counts(fabric_service)[0] == 1


@pytest.mark.parametrize("conflict", ["operation", "resource"])
def test_creation_result_contradiction_remains_guarded(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    conflict: str,
) -> None:
    """A later corrected response cannot erase a contradictory creation result."""
    lab, target = fabric_inputs
    original = fabric_service.request
    operation = fabric_service.ids["op"]
    first = True

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        nonlocal first
        if endpoint == f"operations/{operation}/result":
            body = dict(fabric_service.items["lakehouse"])
            headers = {}
            if first and conflict == "operation":
                headers["x-ms-operation-id"] = str(uuid4())
            if first and conflict == "resource":
                body["workspaceId"] = str(uuid4())
            first = False
            return fabric_api.Response(200, headers, body)
        return original(method, endpoint, payload)

    monkeypatch.setattr(fabric_api, "request", dispatch)
    with pytest.raises(RuntimeError):
        deploy_fabric.deploy(lab, target)
    with pytest.raises(ValueError):
        deploy_fabric.deploy(lab, target)
    assert _state(lab)["pending"]["status"] == "invalid"


def _notebook(definition: dict[str, Any] | None) -> dict[str, Any]:
    assert definition is not None
    return json.loads(base64.b64decode(definition["parts"][0]["payload"]))


def test_both_notebooks_are_bound_for_their_engine(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """Spark binds the Environment and Lakehouse; polars binds only the Lakehouse and keeps its kernel."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    items = _state(lab)["items"]
    assert items["notebook"]["id"] == fabric_service.ids["notebook"]
    assert items["notebook_polars"]["id"] == fabric_service.ids["notebook_polars"]
    assert items["notebook"]["definition_hash"] != items["notebook_polars"]["definition_hash"]
    assert _creates(fabric_service) == 1 and _creates(fabric_service, deploy_fabric.POLARS_NOTEBOOK) == 1
    spark, polars = _notebook(fabric_service.notebook_definition), _notebook(fabric_service.polars_definition)
    assert spark["metadata"]["dependencies"]["environment"]["environmentId"] == fabric_service.ids["environment"]
    assert polars["metadata"]["dependencies"] == {
        "lakehouse": {
            "default_lakehouse": fabric_service.ids["lakehouse"],
            "default_lakehouse_name": deploy_fabric.LAKEHOUSE,
            "default_lakehouse_workspace_id": fabric_service.ids["workspace"],
        }
    }
    template = polars_notebook()
    for key in ("kernel_info", "kernelspec", "language_info"):
        assert polars["metadata"][key] == template["metadata"][key]
    for definition in (fabric_service.notebook_definition, fabric_service.polars_definition):
        parameters = _bound_parameters(definition)
        assert parameters["S3_BUCKET"] == target.bucket
        assert parameters["ONELAKE_TIMEOUT_SECONDS"] == "600"
        assert "OUTPUT_PREFIX" not in parameters


def test_created_item_reusing_a_recorded_id_is_never_recorded(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService
) -> None:
    """A creation result naming an item the lab already owns stays pending; it never shadows the Spark notebook."""
    lab, target = fabric_inputs
    fabric_service.ids["notebook_polars"] = fabric_service.ids["notebook"]
    with pytest.raises(RuntimeError, match="already recorded item ID for the"):
        deploy_fabric.deploy(lab, target)
    state = _state(lab)
    assert "notebook_polars" not in state["items"]
    assert state["items"]["notebook"]["id"] == fabric_service.ids["notebook"]
    assert state["pending"]["kind"] == "notebook_polars"
    assert _updates(fabric_service) == 0
    assert "returned success" not in _try_deploy(lab, target)
    assert _creates(fabric_service, deploy_fabric.POLARS_NOTEBOOK) == 1 and _updates(fabric_service) == 0


def test_interrupted_polars_update_resumes_without_duplicate_update(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The second notebook's update record is distinct from the Spark one and resumes without reposting."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    fabric_service.async_notebook_update = True
    interrupted = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == fabric_service.ids["notebook_polars_update_op"] and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted polars update")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    changed = replace(target, bucket="different-demo-bucket")
    with pytest.raises(TimeoutError, match="polars"):
        deploy_fabric.deploy(lab, changed)
    pending = _state(lab)["pending"]
    assert pending["kind"] == "notebook-update" and pending["notebook"] == "notebook_polars"
    assert pending["item_id"] == fabric_service.ids["notebook_polars"]
    assert _updates(fabric_service, "notebook_polars") == 1
    deploy_fabric.deploy(lab, changed)
    assert "pending" not in _state(lab)
    assert _updates(fabric_service, "notebook_polars") == 1
    assert _bound_parameters(fabric_service.polars_definition)["S3_BUCKET"] == changed.bucket
    assert _bound_parameters(fabric_service.notebook_definition)["S3_BUCKET"] == changed.bucket
    assert _creates(fabric_service, deploy_fabric.POLARS_NOTEBOOK) == 1


def _v22_environment() -> dict[str, Any]:
    definition = deploy_fabric._environment_definition()  # pylint: disable=protected-access
    for part in definition["parts"]:
        if part["path"] == "Libraries/PublicLibraries/environment.yml":
            part["payload"] = base64.b64encode(_environment_yml(V22_REQUIREMENTS).encode("utf-8")).decode("ascii")
    return definition


def _as_v22_deployment(lab: deploy_lab.Lab, service: _FabricService, pending: bool = False) -> int:
    """Rewrite a v2.3 deployment into the state a v2.2 deploy leaves behind; returns the call watermark."""
    state = json.loads(lab.state_path.read_text(encoding="utf-8"))
    fabric = state["fabric"]
    del fabric["items"]["notebook_polars"]
    del fabric["items"]["environment"]["definition_hash"]
    del fabric["environment_verified_hash"]
    if pending:
        fabric["pending"] = {
            "kind": "notebook-update",
            "item_id": fabric["items"]["notebook"]["id"],
            "definition_hash": "a" * 64,
            "operation_id": service.ids["update_op"],
        }
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")
    del service.items["notebook_polars"]
    service.polars_definition = None
    service.staged_environment = service.published_environment = _v22_environment()
    return len(service.calls)


def _first_call(service: _FabricService, start: int, suffix: str) -> int:
    return next(index for index, call in enumerate(service.calls) if index >= start and call[1].endswith(suffix))


@pytest.mark.parametrize("pending", [False, True])
def test_v22_deployment_upgrades_environment_before_spark_notebook(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    pending: bool,
) -> None:
    """A v2.2 record republishes and verifies the dbt pins before the Spark notebook switches."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    start = _as_v22_deployment(lab, fabric_service, pending)
    spark_updates = _updates(fabric_service)
    deploy_fabric.deploy(lab, target)
    environment = fabric_service.ids["environment"]
    staged = _first_call(fabric_service, start, f"/environments/{environment}/updateDefinition")
    published = _first_call(fabric_service, start, "/staging/publish?beta=false")
    verified = _first_call(fabric_service, start, f"/environments/{environment}/libraries?beta=false")
    switched = _first_call(fabric_service, start, f"/items/{fabric_service.ids['notebook']}/updateDefinition")
    assert staged < published < verified < switched
    assert _updates(fabric_service) == spark_updates + 1
    assert _creates(fabric_service, deploy_fabric.POLARS_NOTEBOOK) == 2
    fabric = _state(lab)
    assert "pending" not in fabric
    assert fabric["environment_verified_hash"] == fabric["items"]["environment"]["definition_hash"]
    assert fabric["items"]["notebook_polars"]["id"] == fabric_service.ids["notebook_polars"]
    assert len(fabric["superseded_publishes"]) == 1
    assert fabric["superseded_publishes"][0]["environment_published"] is True


@pytest.mark.parametrize("published", ["missing", "version"])
def test_unverified_published_libraries_keep_the_old_spark_notebook(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget], fabric_service: _FabricService, published: str
) -> None:
    """A publish that does not show the dbt pins refuses the Spark switch until the libraries are verified."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    start = _as_v22_deployment(lab, fabric_service)
    spark_updates = _updates(fabric_service)
    # "version" keeps every package but publishes an older dbt-core under a non-normalized name.
    requirements = (
        V22_REQUIREMENTS if published == "missing" else [*V22_REQUIREMENTS, "dbt_core==1.11.0", *V23_REQUIREMENTS[4:]]
    )
    fabric_service.libraries = _fabric_libraries(requirements)
    with pytest.raises(ValueError, match="dbt-core==1.12.8.*Spark notebook was not updated"):
        deploy_fabric.deploy(lab, target)
    assert _updates(fabric_service) == spark_updates
    assert _creates(fabric_service, deploy_fabric.POLARS_NOTEBOOK) == 1
    assert "environment_verified_hash" not in _state(lab)
    fabric_service.libraries = None
    deploy_fabric.deploy(lab, target)
    assert _updates(fabric_service) == spark_updates + 1
    assert (
        sum(
            call[1].endswith("/updateDefinition") and "/environments/" in call[1]
            for call in fabric_service.calls[start:]
        )
        == 1
    )


# The published list Fabric returned for this repository's environment.yml on a live v2.2 to v2.3 upgrade.
OBSERVED_PUBLISHED_LIBRARIES = [
    {"libraryType": "External", "name": "pyiceberg[pyarrow]", "version": "0.12.0"},
    {"libraryType": "External", "name": "pyarrow>", "version": "19,<26"},
    {"libraryType": "External", "name": "cryptography>", "version": "42"},
    {"libraryType": "External", "name": "dbt-core", "version": "1.12.8"},
    {"libraryType": "External", "name": "dbt-spark", "version": "1.11.1"},
    {"libraryType": "External", "name": "openlineage-dbt", "version": "1.56.0"},
]


@pytest.mark.parametrize(
    ("published", "dbt_core"),
    [("observed", {}), ("dbt-core range", {"name": "dbt-core>"}), ("custom dbt-core", {"libraryType": "Custom"})],
)
def test_published_libraries_are_read_in_the_shape_fabric_reports(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    published: str,
    dbt_core: dict[str, str],
) -> None:
    """Fabric's split names (pyarrow> with 19,<26) verify; a published range or a non-External library (an uploaded
    custom wheel) never satisfies a pin."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    _as_v22_deployment(lab, fabric_service)
    spark_updates = _updates(fabric_service)
    fabric_service.libraries = [
        {**library, **dbt_core} if library["name"] == "dbt-core" else library
        for library in OBSERVED_PUBLISHED_LIBRARIES
    ]
    if published == "observed":
        deploy_fabric.deploy(lab, target)
        assert _updates(fabric_service) == spark_updates + 1
        assert _state(lab)["environment_verified_hash"] == _state(lab)["items"]["environment"]["definition_hash"]
        return
    with pytest.raises(ValueError, match=r"does not contain dbt-core==1\.12\.8;"):
        deploy_fabric.deploy(lab, target)
    assert _updates(fabric_service) == spark_updates


@pytest.mark.parametrize("settle", ["deploy", "teardown"])
def test_interrupted_environment_update_resumes_before_spark_switch(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
    settle: str,
) -> None:
    """An interrupted Environment staging is awaited, not reposted, and no notebook switches meanwhile."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    start = _as_v22_deployment(lab, fabric_service)
    spark_updates = _updates(fabric_service)
    fabric_service.async_environment_update = True
    interrupted = False

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == fabric_service.ids["environment_update_op"] and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted Environment update")

    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError, match="Environment update"):
        deploy_fabric.deploy(lab, target)
    fabric = _state(lab)
    assert fabric["pending"]["kind"] == "environment-update"
    assert "environment_published" not in fabric and "environment_verified_hash" not in fabric
    assert _updates(fabric_service) == spark_updates
    with pytest.raises(ValueError, match="Notebook update has an unknown outcome|Environment update"):
        deploy_fabric._ensure_notebook_definition(  # pylint: disable=protected-access
            lab, json.loads(lab.state_path.read_text(encoding="utf-8")), {}, reconcile=False
        )
    if settle == "teardown":
        with pytest.raises(RuntimeError, match="deletion is disabled"):
            deploy_fabric.teardown(lab)
        fabric = _state(lab)
        assert "pending" not in fabric and "environment_published" not in fabric
        assert fabric["items"]["environment"]["definition_hash"] == deploy_fabric._definition_hash(  # pylint: disable=protected-access
            fabric_service.staged_environment
        )
    deploy_fabric.deploy(lab, target)
    environment_updates = [
        call
        for call in fabric_service.calls[start:]
        if call[1].endswith(f"/environments/{fabric_service.ids['environment']}/updateDefinition")
    ]
    assert len(environment_updates) == 1
    assert _updates(fabric_service) == spark_updates + 1
    assert _state(lab)["environment_published"] is True


def test_interrupted_republish_resumes_before_spark_switch(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An interrupted publish of the upgraded Environment is resumed and verified before the Spark switch."""
    lab, target = fabric_inputs
    deploy_fabric.deploy(lab, target)
    start = _as_v22_deployment(lab, fabric_service)
    spark_updates = _updates(fabric_service)
    original = fabric_service.request
    interrupted = False

    def dispatch(method: str, endpoint: str, payload: dict[str, Any] | None = None) -> fabric_api.Response:
        if endpoint.endswith("/staging/publish?beta=false"):
            fabric_service.calls.append((method, endpoint, payload))
            fabric_service.published_environment = fabric_service.staged_environment
            return fabric_api.Response(202, {"x-ms-operation-id": OPERATION}, None)
        if endpoint == f"operations/{OPERATION}/result":
            return fabric_api.Response(
                200, {}, {"publishDetails": {"state": "Success", "targetVersion": fabric_service.ids["version"]}}
            )
        return original(method, endpoint, payload)

    def wait(identifier: str, **_kwargs: Any) -> None:
        nonlocal interrupted
        if identifier == OPERATION and not interrupted:
            interrupted = True
            raise TimeoutError("Interrupted republish")

    monkeypatch.setattr(fabric_api, "request", dispatch)
    monkeypatch.setattr(fabric_api, "wait_operation", wait)
    with pytest.raises(TimeoutError, match="republish"):
        deploy_fabric.deploy(lab, target)
    fabric = _state(lab)
    assert fabric["pending"] == {"kind": "publish", "operation_id": OPERATION} | {
        key: value for key, value in fabric["pending"].items() if key not in ("kind", "operation_id")
    }
    assert "environment_published" not in fabric
    assert _updates(fabric_service) == spark_updates
    deploy_fabric.deploy(lab, target)
    assert sum(call[1].endswith("/staging/publish?beta=false") for call in fabric_service.calls[start:]) == 1
    assert _updates(fabric_service) == spark_updates + 1
    fabric = _state(lab)
    assert fabric["environment_verified_hash"] == fabric["items"]["environment"]["definition_hash"]


def _replace_payload(notebook: dict[str, Any], source: str) -> dict[str, Any]:
    cell = next(cell for cell in notebook["cells"] if cell["id"] == "dbt-project")
    cell["source"] = source.splitlines(keepends=True)
    return notebook


@pytest.mark.parametrize("engine", ["spark", "polars"])
@pytest.mark.parametrize("problem", ["placeholder", "stale", "base64", "extra"])
def test_deploy_refuses_unusable_dbt_payload_before_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    engine: str,
    problem: str,
) -> None:
    """A placeholder, stale or malformed embedded dbt project never reaches Fabric (I2)."""
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    lab, target = fabric_inputs
    notebook = spark_notebook() if engine == "spark" else polars_notebook()
    payload = next(cell for cell in notebook["cells"] if cell["id"] == "dbt-project")
    source = "".join(payload["source"])
    if problem == "placeholder":
        source = 'DBT_PROJECT_ZIP_B64 = ""\nDBT_PROJECT_SHA256 = ""\n'
    elif problem == "stale":
        source = re.sub(r'DBT_PROJECT_SHA256 = "[0-9a-f]{64}"', f'DBT_PROJECT_SHA256 = "{"0" * 64}"', source)
    elif problem == "base64":
        source = source.replace('DBT_PROJECT_ZIP_B64 = "', 'DBT_PROJECT_ZIP_B64 = "!', 1)
    else:
        source += 'DBT_PROJECT_ZIP_B64 = ""\n'
    path = tmp_path / f"{engine}-broken.ipynb"
    path.write_text(json.dumps(_replace_payload(notebook, source)), encoding="utf-8")
    monkeypatch.setattr(deploy_fabric, "TEMPLATE" if engine == "spark" else "POLARS_TEMPLATE", path)
    with pytest.raises(ValueError, match="dbt"):
        deploy_fabric.deploy(lab, target)
    assert not fabric_service.calls


def test_committed_sources_pass_the_local_deploy_gate() -> None:
    """The committed notebooks carry the current dbt payload and the Environment pins the Spark dbt stack."""
    deploy_fabric.check_local_sources()


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ("dbt", "spark notebook dbt payload is stale"),
        ("lineage", "spark notebook dbt payload is stale"),
        ("polars-only", "polars notebook dbt payload is stale"),
        ("stray-profile", "outside the payload allowlist: dbt/profiles.yml"),
    ],
)
def test_deploy_refuses_payload_that_differs_from_its_sources_before_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
    message: str,
) -> None:
    """A valid, self-consistent payload built from other dbt/ or lineage/ sources never reaches Fabric (I2)."""
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    lab, target = fabric_inputs
    sources = deploy_fabric.PAYLOAD_ROOT
    if change == "dbt":
        (sources / "dbt" / "dbt_project.yml").write_text("name: changed\n", encoding="utf-8")
    elif change == "lineage":
        (sources / "lineage" / "inventory_lineage.py").write_text("EMITTER = False\n", encoding="utf-8")
    elif change == "polars-only":
        older = tmp_path / "older"
        _write_payload_sources(older)
        (older / "dbt" / "dbt_project.yml").write_text("name: older\n", encoding="utf-8")
        archive = sync_dbt_payload.build_zip(sync_dbt_payload.payload_files(older))
        path = tmp_path / "polars-older.ipynb"
        path.write_text(json.dumps(polars_notebook(archive)), encoding="utf-8")
        monkeypatch.setattr(deploy_fabric, "POLARS_TEMPLATE", path)
    else:
        (sources / "dbt" / "profiles.yml").write_text("inventory: {}\n", encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        deploy_fabric.deploy(lab, target)
    assert not fabric_service.calls


def test_deploy_refuses_environment_without_dbt_pins_before_fabric_calls(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Spark notebook has no %pip fallback, so a v2.2 environment.yml is refused locally."""
    lab, target = fabric_inputs
    _write_sources(tmp_path / "old", monkeypatch, V22_REQUIREMENTS)
    with pytest.raises(ValueError, match="must pin dbt-core==1.12.8"):
        deploy_fabric.deploy(lab, target)
    assert not fabric_service.calls


def test_spark_notebook_guard_requires_verified_environment(
    fabric_inputs: tuple[deploy_lab.Lab, deploy_fabric.FabricTarget],
    fabric_service: _FabricService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Even if verification were skipped, the Spark notebook is not created against an unverified Environment."""
    lab, target = fabric_inputs
    monkeypatch.setattr(deploy_fabric, "_verify_environment_libraries", lambda *_args: None)
    with pytest.raises(RuntimeError, match="verified v2.3 Environment"):
        deploy_fabric.deploy(lab, target)
    assert _creates(fabric_service) == 0

"""The Power BI deployment only touches what it created, stops on collisions and keeps source and target apart."""

import base64
import json
import subprocess
import uuid

import pytest

from scripts import deploy_powerbi, fabric_api, powerbi_defs

SOURCE_WORKSPACE = "11111111-2222-4333-8444-555555555555"
SOURCE_LAKEHOUSE = "66666666-7777-4888-8999-aaaaaaaaaaaa"
TARGET_WORKSPACE = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
OTHER_TARGET = "cccccccc-dddd-4eee-8fff-000000000000"
CONFIG = deploy_powerbi.Config(SOURCE_WORKSPACE, SOURCE_LAKEHOUSE, TARGET_WORKSPACE)


class FakeApi:
    """An in-memory Fabric workspace that records every write."""

    def __init__(self):
        self.items = {"semanticModels": [], "reports": []}
        self.writes = []
        self.refresh_status = "Completed"
        self.queries = []

    def get(self, endpoint):
        """Workspace, lakehouse and item reads."""
        parts = endpoint.split("/")
        if endpoint in (f"workspaces/{TARGET_WORKSPACE}", f"workspaces/{OTHER_TARGET}"):
            return {"id": parts[1], "capacityId": "cap"}
        if endpoint == f"workspaces/{SOURCE_WORKSPACE}/lakehouses/{SOURCE_LAKEHOUSE}":
            return {"id": SOURCE_LAKEHOUSE}
        for item in self.items.get(parts[2], []):
            if item["id"] == parts[3]:
                return item
        raise deploy_powerbi.NotFound(endpoint)

    def list_items(self, endpoint):
        """The items of one collection."""
        return list(self.items[endpoint.split("/")[-1]])

    def create(self, endpoint, body):
        """Record and perform a create."""
        self.writes.append(("create", endpoint, body))
        item = {"id": str(uuid.uuid4()), "displayName": body["displayName"], "description": body["description"]}
        self.items[endpoint.split("/")[-1]].append(item)
        return item

    def update_definition(self, endpoint, definition):
        """Record an update."""
        self.writes.append(("update", endpoint, definition))

    def delete(self, endpoint):
        """Record and perform a delete."""
        self.writes.append(("delete", endpoint, None))
        parts = endpoint.split("/")
        self.items[parts[2]] = [item for item in self.items[parts[2]] if item["id"] != parts[3]]

    def powerbi(self, method, endpoint, payload=None):
        """Refresh, refresh history and executeQueries."""
        if endpoint.endswith("executeQueries"):
            self.queries.append(payload["queries"][0]["query"])
            body = {"results": [{"tables": [{"rows": [{"[Suggested Units]": 7}]}]}]}
            return fabric_api.Response(200, {}, body)
        if method == "post":
            return fabric_api.Response(202, {}, None)
        value = {"status": self.refresh_status, "serviceExceptionJson": '{"errorCode":"Boom"}'}
        return fabric_api.Response(200, {}, {"value": [value]})


@pytest.fixture(name="cache")
def cache_fixture(tmp_path, monkeypatch):
    """A state path under a throwaway .cache; the report definition is stubbed because the report is separate."""
    monkeypatch.setattr(deploy_powerbi, "ROOT", tmp_path)
    monkeypatch.setattr(
        powerbi_defs, "report_definition", lambda model_id: {"parts": [{"path": "definition.pbir", "id": model_id}]}
    )
    (tmp_path / ".cache").mkdir()
    return tmp_path / ".cache" / "state.json"


def test_plan_writes_nothing(cache, capsys):
    """Without --confirm nothing is created and no state is written."""
    api = FakeApi()
    assert deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=False) == 0
    assert not api.writes
    assert "create" in capsys.readouterr().out and not cache.exists()


def test_deploy_creates_model_then_report_bound_to_it_and_records_both(cache):
    """The report is created second and bound to the model ID that was just recorded."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    endpoints = [write[1] for write in api.writes]
    assert endpoints == [f"workspaces/{TARGET_WORKSPACE}/semanticModels", f"workspaces/{TARGET_WORKSPACE}/reports"]
    model_body, report_body = api.writes[0][2], api.writes[1][2]
    assert model_body["description"] == deploy_powerbi.OWNER_MARKER
    state = json.loads(cache.read_text(encoding="utf-8"))
    assert state["target_workspace_id"] == TARGET_WORKSPACE and "pending" not in state
    assert report_body["definition"]["parts"][0]["id"] == state["items"]["semantic_model"]["id"]


def test_source_and_target_workspaces_stay_independent(cache):
    """The model reads the source lakehouse; everything is created in the target workspace only."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert all(TARGET_WORKSPACE in write[1] and SOURCE_WORKSPACE not in write[1] for write in api.writes)
    model_body = api.writes[0][2]
    decoded = b"".join(base64.b64decode(part["payload"]) for part in model_body["definition"]["parts"])
    assert SOURCE_WORKSPACE.encode() in decoded and SOURCE_LAKEHOUSE.encode() in decoded
    assert TARGET_WORKSPACE.encode() not in decoded


def test_a_foreign_item_with_our_name_stops_the_run_without_any_write(cache):
    """A same-named report we did not create is never deleted, replaced or reused."""
    api = FakeApi()
    api.items["reports"].append(
        {"id": str(uuid.uuid4()), "displayName": powerbi_defs.REPORT_NAME, "description": "someone else"}
    )
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert not api.writes


def test_an_item_with_our_marker_but_no_record_is_still_a_collision(cache):
    """The marker alone is not ownership: the item ID must also be in the state we wrote."""
    api = FakeApi()
    api.items["semanticModels"].append(
        {"id": str(uuid.uuid4()), "displayName": powerbi_defs.MODEL_NAME, "description": deploy_powerbi.OWNER_MARKER}
    )
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert not api.writes


def test_a_second_deploy_updates_what_it_owns_and_creates_nothing(cache):
    """Re-running is an update of our own items, never a second create."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.writes.clear()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert [write[0] for write in api.writes] == ["update", "update"]


def test_an_unfinished_create_blocks_the_next_run(cache):
    """An uncertain create is investigated by a person, not retried."""
    deploy_powerbi.write_state(cache, {"items": {}, "pending": {"kind": "report", "name": "x"}})
    with pytest.raises(deploy_powerbi.PendingOperation):
        deploy_powerbi.run_deploy(FakeApi(), CONFIG, cache, confirm=True)


def test_rollback_deletes_only_recorded_items_and_plans_without_confirm(cache):
    """Rollback removes our two items by ID and leaves a neighbour with another name alone."""
    api = FakeApi()
    foreign = {"id": str(uuid.uuid4()), "displayName": "other", "description": ""}
    api.items["reports"].append(foreign)
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.writes.clear()
    deploy_powerbi.run_rollback(api, cache, confirm=False)
    assert not api.writes
    deploy_powerbi.run_rollback(api, cache, confirm=True)
    assert [write[0] for write in api.writes] == ["delete", "delete"]
    assert api.items["reports"] == [foreign] and not api.items["semanticModels"]
    assert not deploy_powerbi.read_state(cache)["items"]


def test_rollback_leaves_an_item_whose_marker_changed(cache):
    """If someone edited the item since we created it, it is no longer provably ours and stays."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.items["reports"][0]["description"] = "edited by someone"
    api.writes.clear()
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_rollback(api, cache, confirm=True)
    assert not api.writes and len(api.items["semanticModels"]) == 1


class ReadsStateOnCreate(FakeApi):
    """Reads the state file from disk at the moment a create request is sent."""

    def __init__(self, path):
        super().__init__()
        self.path = path
        self.seen = []

    def create(self, endpoint, body):
        """Remember what a crash at this instant would leave on disk."""
        self.seen.append(json.loads(self.path.read_text(encoding="utf-8")).get("pending"))
        return super().create(endpoint, body)


def test_the_pending_marker_is_on_disk_before_each_create_is_sent(cache):
    """A crash during the request must leave a marker that blocks a blind retry."""
    api = ReadsStateOnCreate(cache)
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert [pending["kind"] for pending in api.seen] == ["semantic_model", "report"]


def test_the_pending_marker_is_cleared_only_in_the_write_that_records_the_new_id(cache, monkeypatch):
    """Between the marker and the ID there is never a record with neither, or the item could be orphaned."""
    snapshots = []
    real = deploy_powerbi.write_state

    def spy(path, state):
        snapshots.append(json.loads(json.dumps(state)))
        real(path, state)

    monkeypatch.setattr(deploy_powerbi, "write_state", spy)
    deploy_powerbi.run_deploy(FakeApi(), CONFIG, cache, confirm=True)
    for kind in ("semantic_model", "report"):
        marked = [i for i, snap in enumerate(snapshots) if (snap.get("pending") or {}).get("kind") == kind]
        recorded = [i for i, snap in enumerate(snapshots) if kind in snap["items"]]
        assert marked and recorded and marked[-1] < recorded[0]
        assert all("pending" in snapshots[i] for i in range(marked[0], recorded[0]))
        assert "pending" not in snapshots[recorded[0]]


def test_ownership_uses_the_recorded_id_not_the_name_or_marker(cache):
    """A same-named item with our marker but another ID is not ours: the run stops and nothing is written."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.items["reports"][0]["id"] = str(uuid.uuid4())
    api.writes.clear()
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert not api.writes


def test_several_same_named_items_stop_the_run_even_when_one_is_recorded(cache):
    """Two candidates cannot be told apart by name, so nothing is updated."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.items["semanticModels"].append({**api.items["semanticModels"][0], "id": str(uuid.uuid4())})
    api.writes.clear()
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert not api.writes


def test_a_recorded_item_that_no_longer_exists_stops_the_deploy(cache):
    """A missing recorded item is never silently re-created."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.items["reports"].clear()
    api.writes.clear()
    with pytest.raises(deploy_powerbi.Collision, match="no longer exists"):
        deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    assert not api.writes


def test_after_a_full_rollback_the_old_target_no_longer_blocks_another_workspace(cache):
    """Nothing is left in the first workspace, so the recorded target must not demand a rollback of it."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    deploy_powerbi.run_rollback(api, cache, confirm=True)
    other = deploy_powerbi.Config(SOURCE_WORKSPACE, SOURCE_LAKEHOUSE, OTHER_TARGET)
    assert deploy_powerbi.run_deploy(api, other, cache, confirm=True) == 0
    assert deploy_powerbi.read_state(cache)["target_workspace_id"] == OTHER_TARGET


def test_a_stale_target_with_no_recorded_items_does_not_block_a_deploy(cache):
    """State files written before rollback cleared the target must not demand an impossible rollback."""
    deploy_powerbi.write_state(cache, {"items": {}, "target_workspace_id": TARGET_WORKSPACE})
    other = deploy_powerbi.Config(SOURCE_WORKSPACE, SOURCE_LAKEHOUSE, OTHER_TARGET)
    assert deploy_powerbi.run_deploy(FakeApi(), other, cache, confirm=True) == 0


def test_recorded_items_still_pin_the_target_workspace(cache):
    """While something recorded exists in the first workspace, another target is refused."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    other = deploy_powerbi.Config(SOURCE_WORKSPACE, SOURCE_LAKEHOUSE, OTHER_TARGET)
    with pytest.raises(deploy_powerbi.Collision, match="another target"):
        deploy_powerbi.run_deploy(api, other, cache, confirm=True)


def test_rollback_records_each_deletion_even_when_a_later_item_is_not_ours(cache):
    """The report is gone and must not stay in the state just because the model then stopped the run."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    api.items["semanticModels"][0]["description"] = "edited by someone"
    with pytest.raises(deploy_powerbi.Collision):
        deploy_powerbi.run_rollback(api, cache, confirm=True)
    assert not api.items["reports"]
    assert set(deploy_powerbi.read_state(cache)["items"]) == {"semantic_model"}


class FailingDelete(FakeApi):
    """A workspace whose delete call fails."""

    def delete(self, endpoint):
        raise fabric_api.OperationFailed("delete failed")


def test_a_failed_delete_keeps_the_record_so_the_item_is_never_orphaned(cache):
    """The record leaves the state only after the delete succeeded."""
    api = FailingDelete()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    recorded = set(deploy_powerbi.read_state(cache)["items"])
    with pytest.raises(fabric_api.OperationFailed):
        deploy_powerbi.run_rollback(api, cache, confirm=True)
    assert set(deploy_powerbi.read_state(cache)["items"]) == recorded
    assert api.items["reports"] and api.items["semanticModels"]


def test_refresh_runs_the_smoke_query_and_reports_the_service_error_on_failure(cache, capsys):
    """A failed Direct Lake refresh prints the exact service error and exits 1."""
    api = FakeApi()
    deploy_powerbi.run_deploy(api, CONFIG, cache, confirm=True)
    state = deploy_powerbi.read_state(cache)
    assert deploy_powerbi.run_refresh(api, state, confirm=True) == 0
    assert api.queries == [deploy_powerbi.SMOKE_DAX]
    api.refresh_status = "Failed"
    assert deploy_powerbi.run_refresh(api, state, confirm=True) == 1
    assert "Boom" in capsys.readouterr().out


def test_state_and_config_must_live_under_cache(tmp_path, monkeypatch):
    """Records with IDs stay in the gitignored .cache folder."""
    monkeypatch.setattr(deploy_powerbi, "ROOT", tmp_path)
    (tmp_path / ".cache").mkdir()
    with pytest.raises(ValueError, match="gitignored"):
        deploy_powerbi.read_state(tmp_path / "elsewhere.json")


def test_write_state_retries_a_transient_windows_lock_and_gives_up_loudly(tmp_path, monkeypatch):
    """A scanner holding the fresh file must not drop the record of a tenant object that was just created."""
    monkeypatch.setattr(deploy_powerbi, "ROOT", tmp_path)
    monkeypatch.setattr(deploy_powerbi.time, "sleep", lambda _seconds: None)
    path = tmp_path / ".cache" / "powerbi-state.json"
    real_replace = deploy_powerbi.Path.replace
    failures = {"left": 3}

    def flaky(self, target):
        if failures["left"]:
            failures["left"] -= 1
            raise PermissionError("locked")
        return real_replace(self, target)

    monkeypatch.setattr(deploy_powerbi.Path, "replace", flaky)
    deploy_powerbi.write_state(path, {"items": {"report": {"id": "x"}}})
    assert json.loads(path.read_text(encoding="utf-8")) == {"items": {"report": {"id": "x"}}}
    assert failures["left"] == 0

    failures["left"] = deploy_powerbi.STATE_REPLACE_ATTEMPTS
    with pytest.raises(PermissionError):
        deploy_powerbi.write_state(path, {"items": {}})


def test_config_defaults_the_target_to_the_source_workspace(tmp_path, monkeypatch):
    """No live object moves by default; a different target is a config change only."""
    monkeypatch.setattr(deploy_powerbi, "ROOT", tmp_path)
    path = tmp_path / ".cache" / "powerbi.json"
    path.parent.mkdir()
    values = {"source_workspace_id": SOURCE_WORKSPACE, "source_lakehouse_id": SOURCE_LAKEHOUSE}
    path.write_text(json.dumps(values), encoding="utf-8")
    assert deploy_powerbi.load_config(path).target_workspace_id == SOURCE_WORKSPACE
    path.write_text(json.dumps({**values, "target_workspace_id": TARGET_WORKSPACE}), encoding="utf-8")
    assert deploy_powerbi.load_config(path).target_workspace_id == TARGET_WORKSPACE


def test_fab_command_carries_the_telemetry_header_and_audience():
    """Every call names the semantic-model-authoring skill and refuses absolute URLs."""
    command = deploy_powerbi.FabricCli.command("workspaces/x", "get", "powerbi", None)
    assert deploy_powerbi.SKILL_HEADER in " ".join(command)
    assert command[command.index("--audience") + 1] == "powerbi"
    with pytest.raises(ValueError):
        deploy_powerbi.FabricCli.command("https://example.com/x", "get", "fabric", None)


class ScriptedCli(deploy_powerbi.FabricCli):
    """The real REST logic over canned responses instead of the fab process."""

    def __init__(self, *responses):
        super().__init__(timeout=5)
        self.responses = list(responses)
        self.calls = []

    def call(self, method, endpoint, payload=None, *, audience="fabric"):
        """Return the next canned response and remember the request."""
        self.calls.append((method, endpoint))
        return self.responses.pop(0)


def test_create_waits_for_the_operation_and_never_posts_twice(monkeypatch):
    """A 202 is followed by polling and the result read, with exactly one POST."""
    monkeypatch.setattr(deploy_powerbi.time, "sleep", lambda _seconds: None)
    operation = str(uuid.uuid4())
    item = {"id": str(uuid.uuid4()), "displayName": "x"}
    cli = ScriptedCli(
        fabric_api.Response(202, {"x-ms-operation-id": operation}, None),
        fabric_api.Response(200, {}, {"status": "Running"}),
        fabric_api.Response(200, {}, {"status": "Succeeded"}),
        fabric_api.Response(200, {}, item),
    )
    assert cli.create("workspaces/w/reports", {"displayName": "x"}) == item
    assert [call[0] for call in cli.calls] == ["post", "get", "get", "get"]
    assert cli.calls[-1][1] == f"operations/{operation}/result"


def test_create_does_not_retry_a_rejected_post():
    """A 4xx stops at once; the caller keeps the pending marker."""
    cli = ScriptedCli(fabric_api.Response(400, {}, {"message": "bad"}))
    with pytest.raises(RuntimeError, match="bad"):
        cli.create("workspaces/w/reports", {})
    assert len(cli.calls) == 1


def fab_result(returncode, stdout="", stderr=""):
    """What subprocess.run returns for one fab invocation."""
    return subprocess.CompletedProcess(["fab"], returncode, stdout, stderr)


LOCAL_AUTH_FAILURE = json.dumps(
    {
        "status": "Failure",
        "result": {
            "error_code": "AuthenticationFailed",
            "message": "Azure CLI is not installed or not logged in. Run 'az login' to authenticate, then retry",
        },
    }
)


def test_fab_retries_only_its_own_local_token_failure(monkeypatch):
    """fab fails intermittently before sending anything; that is retried, a service rejection is not."""
    monkeypatch.setattr(deploy_powerbi.time, "sleep", lambda _seconds: None)
    runs = []

    def scripted(results):
        def run(command, **_kwargs):
            runs.append(command)
            return results.pop(0)

        return run

    ok = json.dumps(
        {"status": "Success", "result": {"data": [{"status_code": 200, "headers": {}, "text": {"value": 1}}]}}
    )
    monkeypatch.setattr(
        deploy_powerbi.subprocess, "run", scripted([fab_result(1, LOCAL_AUTH_FAILURE), fab_result(0, ok)])
    )
    assert deploy_powerbi.FabricCli().call("get", "workspaces/w").status == 200
    assert len(runs) == 2

    runs.clear()
    rejected = json.dumps({"status": "Failure", "result": {"error_code": "Forbidden", "message": "no access"}})
    monkeypatch.setattr(deploy_powerbi.subprocess, "run", scripted([fab_result(1, rejected), fab_result(0, ok)]))
    with pytest.raises(RuntimeError, match="no access"):
        deploy_powerbi.FabricCli().call("post", "workspaces/w/reports")
    assert len(runs) == 1


def test_fab_local_token_failure_gives_up_after_a_bounded_number_of_tries(monkeypatch):
    """A persistent login problem surfaces as an error instead of looping."""
    monkeypatch.setattr(deploy_powerbi.time, "sleep", lambda _seconds: None)
    runs = []

    def run(command, **_kwargs):
        runs.append(command)
        return fab_result(1, LOCAL_AUTH_FAILURE)

    monkeypatch.setattr(deploy_powerbi.subprocess, "run", run)
    with pytest.raises(RuntimeError, match="not logged in"):
        deploy_powerbi.FabricCli().call("get", "workspaces/w")
    assert len(runs) == deploy_powerbi.FAB_AUTH_ATTEMPTS


def test_get_maps_404_and_list_refuses_a_second_page():
    """A missing item is NotFound, and a paged collection is not trusted for collision checks."""
    with pytest.raises(deploy_powerbi.NotFound):
        ScriptedCli(fabric_api.Response(404, {}, None)).get("workspaces/w/reports/x")
    paged = {"value": [], "continuationToken": "next"}
    with pytest.raises(RuntimeError, match="more than one page"):
        ScriptedCli(fabric_api.Response(200, {}, paged)).list_items("workspaces/w/reports")
    assert ScriptedCli(fabric_api.Response(200, {}, {"value": [{"id": "1"}]})).list_items("x") == [{"id": "1"}]


def test_delete_and_update_use_the_expected_calls():
    """Delete is a DELETE, and updateDefinition replaces the definition in one POST."""
    cli = ScriptedCli(fabric_api.Response(200, {}, None), fabric_api.Response(200, {}, None))
    cli.delete("workspaces/w/reports/x")
    cli.update_definition("workspaces/w/reports/x", {"parts": []})
    assert cli.calls == [("delete", "workspaces/w/reports/x"), ("post", "workspaces/w/reports/x/updateDefinition")]

"""The scanner identity changes only the three read-only settings, keeps other groups and rolls back by ID."""

import copy
import json
import uuid

import pytest

from scripts import deploy_powerbi, powerbi_identity

OTHER = {"graphId": "aaaaaaaa-0000-4000-8000-000000000001", "name": "SecGroup Existing"}
CONCURRENT = {"graphId": "aaaaaaaa-0000-4000-8000-000000000002", "name": "Added by someone else"}


class FakeDirectory:
    """An in-memory Entra directory that records creates and deletes."""

    def __init__(self):
        self.objects = {"groups": {}, "applications": {}, "servicePrincipals": {}}
        self.members = []
        self.writes = []

    def find(self, collection, name):
        """Objects with this display name."""
        return [item for item in self.objects[collection].values() if item.get("displayName") == name]

    def get(self, path):
        """One object or None."""
        collection, identifier = path.split("/")
        return self.objects[collection].get(identifier)

    def post(self, path, body):
        """Create an object, add a member or add a password."""
        self.writes.append(("post", path))
        if path.endswith("/members/$ref"):
            self.members.append(path)
            return {}
        if path.endswith("/addPassword"):
            return {"keyId": "key-1", "endDateTime": "2099-01-01T00:00:00Z", "secretText": "super-secret-value"}
        item = {"id": str(uuid.uuid4()), **body}
        if path == "applications":
            item["appId"] = str(uuid.uuid4())
        self.objects[path][item["id"]] = item
        return item

    def delete(self, path):
        """Delete an object."""
        self.writes.append(("delete", path))
        collection, identifier = path.split("/")
        del self.objects[collection][identifier]


class FakeTenant:
    """Fabric tenant settings whose update REPLACES the group list, like the real endpoint."""

    def __init__(self, **overrides):
        self.state = {
            name: {
                "settingName": name,
                "enabled": True,
                "canSpecifySecurityGroups": True,
                "enabledSecurityGroups": [copy.deepcopy(OTHER)],
                "title": "not part of an update",
            }
            for name in powerbi_identity.SETTINGS
        }
        self.state["AllowServicePrincipalsUseWriteAdminAPIs"] = {
            "settingName": "AllowServicePrincipalsUseWriteAdminAPIs",
            "enabled": True,
            "canSpecifySecurityGroups": True,
            "enabledSecurityGroups": [copy.deepcopy(OTHER)],
        }
        for name, change in overrides.items():
            self.state[name].update(change)
        self.updates = []

    def settings(self):
        """A copy, so callers cannot mutate the tenant by accident."""
        return copy.deepcopy(self.state)

    def update(self, name, body):
        """Replace the setting's fields with what was sent."""
        self.updates.append((name, body))
        assert "title" not in body
        self.state[name].update(copy.deepcopy(body))


@pytest.fixture(name="env")
def env_fixture(tmp_path, monkeypatch):
    """A directory, a tenant and a state path under a throwaway .cache."""
    monkeypatch.setattr(deploy_powerbi, "ROOT", tmp_path)
    (tmp_path / ".cache").mkdir()
    return FakeDirectory(), FakeTenant(), tmp_path / ".cache" / "identity.json"


def apply_all(directory, tenant, path):
    """Apply and return the persisted state."""
    state = powerbi_identity.read_state(path)
    powerbi_identity.apply(directory, tenant, state, path, sleep=lambda _seconds: None)
    return powerbi_identity.read_state(path)


def test_apply_adds_our_group_to_the_three_settings_and_keeps_the_others(env):
    """The update replaces the list, so the existing group must be carried over; the write-API setting is untouched."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    assert sorted(name for name, _ in tenant.updates) == sorted(powerbi_identity.SETTINGS)
    for name in powerbi_identity.SETTINGS:
        groups = tenant.state[name]["enabledSecurityGroups"]
        assert OTHER in groups
        assert {"graphId": state["group"]["id"], "name": powerbi_identity.NAME} in groups
    assert tenant.state["AllowServicePrincipalsUseWriteAdminAPIs"]["enabledSecurityGroups"] == [OTHER]
    assert len(directory.members) == 1


def test_apply_twice_changes_nothing_the_second_time(env):
    """A re-run finds its own objects and the group already listed."""
    directory, tenant, path = env
    apply_all(directory, tenant, path)
    writes, updates = len(directory.writes), len(tenant.updates)
    apply_all(directory, tenant, path)
    assert len(tenant.updates) == updates
    assert [w for w in directory.writes[writes:] if "members" not in w[1]] == []


def test_a_name_collision_stops_before_any_write(env):
    """Same-named objects that are not provably ours are never adopted, deleted or modified."""
    directory, tenant, path = env
    directory.objects["groups"]["x"] = {"id": "x", "displayName": powerbi_identity.NAME, "description": "someone else"}
    with pytest.raises(powerbi_identity.Collision):
        powerbi_identity.apply(directory, tenant, powerbi_identity.read_state(path), path)
    assert not directory.writes and not tenant.updates


def test_a_disabled_setting_stops_before_creating_anything(env):
    """Enabling a disabled setting is a separate decision."""
    directory, _, path = env
    tenant = FakeTenant(AdminApisIncludeExpressions={"enabled": False})
    with pytest.raises(powerbi_identity.IdentityError, match="disabled"):
        powerbi_identity.apply(directory, tenant, powerbi_identity.read_state(path), path)
    assert not directory.writes and not tenant.updates


def test_a_setting_for_the_whole_organisation_is_left_alone(env):
    """No group is needed there, so nothing is written to it."""
    directory, _, path = env
    tenant = FakeTenant(AdminApisIncludeExpressions={"canSpecifySecurityGroups": False})
    apply_all(directory, tenant, path)
    assert "AdminApisIncludeExpressions" not in [name for name, _ in tenant.updates]


def test_an_unknown_create_outcome_blocks_a_retry(env):
    """If a create may or may not have happened, a blind retry could duplicate it."""
    directory, tenant, path = env
    powerbi_identity.write_state({"settings": {}, "pending": "group"}, path)
    with pytest.raises(powerbi_identity.Pending):
        powerbi_identity.plan(directory, tenant, powerbi_identity.read_state(path))


def test_rollback_removes_only_our_group_and_deletes_our_objects(env):
    """The other group stays; the group, application and service principal are deleted by recorded ID."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    powerbi_identity.rollback(directory, tenant, state, path)
    for name in powerbi_identity.SETTINGS:
        assert tenant.state[name]["enabledSecurityGroups"] == [OTHER]
    assert all(not objects for objects in directory.objects.values())
    assert powerbi_identity.read_state(path) == {"settings": {}}


def test_rollback_stops_on_drift_and_keeps_a_concurrent_edit_when_accepted(env):
    """Someone else's group added after apply is never removed by rollback."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    tenant.state["AdminApisIncludeExpressions"]["enabledSecurityGroups"].append(copy.deepcopy(CONCURRENT))
    updates = len(tenant.updates)
    with pytest.raises(powerbi_identity.Drift):
        powerbi_identity.rollback(directory, tenant, state, path)
    assert len(tenant.updates) == updates and any(directory.objects.values())
    powerbi_identity.rollback(directory, tenant, state, path, accept_drift=True)
    assert tenant.state["AdminApisIncludeExpressions"]["enabledSecurityGroups"] == [OTHER, CONCURRENT]


def test_rollback_leaves_an_object_whose_marker_changed(env):
    """Ownership is checked live; an edited description means somebody else took it over."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    directory.objects["groups"][state["group"]["id"]]["description"] = "taken over"
    with pytest.raises(powerbi_identity.Collision):
        powerbi_identity.rollback(directory, tenant, state, path)
    assert state["group"]["id"] in directory.objects["groups"]


def test_the_secret_is_returned_but_never_written_to_the_state(env):
    """Only the key ID and the expiry are recorded."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    secret = powerbi_identity.create_secret(directory, state, 7, path)
    assert secret == "super-secret-value"
    assert "super-secret-value" not in path.read_text(encoding="utf-8")
    assert powerbi_identity.read_state(path)["secrets"][0]["key_id"] == "key-1"
    with pytest.raises(powerbi_identity.IdentityError):
        powerbi_identity.create_secret(directory, state, 365, path)


def test_main_plans_by_default_and_reports_a_stop_with_exit_code_two(env, capsys):
    """Without --confirm nothing is written; a collision exits 2."""
    directory, tenant, path = env
    assert powerbi_identity.main(["apply", "--state", str(path)], directory, tenant) == 0
    assert "plan only" in capsys.readouterr().out
    assert not directory.writes and not tenant.updates
    directory.objects["groups"]["x"] = {"id": "x", "displayName": powerbi_identity.NAME}
    assert powerbi_identity.main(["plan", "--state", str(path)], directory, tenant) == 2


def test_graph_quotes_the_filter_and_refuses_a_paged_list(tmp_path, monkeypatch):
    """The display name is URL-encoded, the body goes through a temp file, and a second page is not trusted."""
    monkeypatch.setattr(powerbi_identity, "ROOT", tmp_path)
    (tmp_path / ".cache").mkdir()
    calls = []

    def run(args):
        calls.append(args)
        return json.dumps({"value": [], "@odata.nextLink": "next"} if "paged" in args[4] else {"value": []})

    graph = powerbi_identity.Graph(run)
    assert graph.find("groups", "inventory-om-powerbi-scanner") == []
    assert "displayName%20eq%20%27inventory-om-powerbi-scanner%27" in calls[0][4]
    with pytest.raises(powerbi_identity.IdentityError):
        powerbi_identity.Graph(lambda args: json.dumps({"value": [], "@odata.nextLink": "x"})).find("groups", "n")
    graph.post("groups", {"displayName": "n"})
    assert calls[-1][calls[-1].index("--body") + 1].startswith("@")
    assert not list((tmp_path / ".cache").iterdir())


FORBIDDEN_WITH_404_IN_A_GUID = (
    "az rest failed (exit 1): Forbidden: Insufficient privileges to tenant a3bf65f3-481b-404c-b69d-67e5bd9911af"
)


def failing_graph(message):
    """A Graph whose az call fails with this diagnostic line."""

    def run(_args):
        raise powerbi_identity.IdentityError(message)

    return powerbi_identity.Graph(run)


def test_only_a_genuine_graph_not_found_means_absent():
    """A 403 or 5xx that happens to contain '404' (a GUID, a request id) is an error, not an absent object."""
    not_found = 'az rest failed (exit 1): ERROR: Not Found({"error":{"code":"Request_ResourceNotFound"}})'
    assert failing_graph(not_found).get("groups/abc") is None
    for message in (FORBIDDEN_WITH_404_IN_A_GUID, "az rest failed (exit 1): Service Unavailable 5404"):
        with pytest.raises(powerbi_identity.IdentityError):
            failing_graph(message).get("groups/abc")


def test_rollback_does_not_treat_a_forbidden_lookup_as_already_gone(env):
    """The record and the tenant objects must survive an error that only looks like a 404."""
    directory, tenant, path = env
    state = apply_all(directory, tenant, path)
    recorded = {label: dict(state[label]) for label in ("group", "application", "service_principal")}
    with pytest.raises(powerbi_identity.IdentityError):
        powerbi_identity.rollback(failing_graph(FORBIDDEN_WITH_404_IN_A_GUID), tenant, state, path)
    assert {label: state[label] for label in recorded} == recorded
    assert {label: powerbi_identity.read_state(path)[label] for label in recorded} == recorded


def test_rollback_with_a_setting_missing_from_the_tenant_stops_cleanly(env, capsys):
    """A missing setting is a controlled stop with exit code 2, never a KeyError or a silent skip."""
    directory, tenant, path = env
    apply_all(directory, tenant, path)
    del tenant.state["AdminApisIncludeExpressions"]
    updates = len(tenant.updates)
    code = powerbi_identity.main(["rollback", "--confirm", "--state", str(path)], directory, tenant)
    assert code == 2 and "AdminApisIncludeExpressions" in capsys.readouterr().err
    assert len(tenant.updates) == updates and any(directory.objects.values())
    assert "AdminApisIncludeExpressions" in powerbi_identity.read_state(path)["settings"]

"""Exercise VM cutover guards and rollback ordering without Docker, systemd or Key Vault."""

# pylint: disable=protected-access

from io import StringIO
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import ANY, MagicMock, Mock, call

import pytest

from scripts import switch_storage as switch

VAULT = "https://kv-abcdefghijklm.vault.azure.net"
HOST = "s3.example.invalid"
TARGETS = (
    "bronze/tables/br_inventory_stock",
    "silver/tables/audit_inventory_rejected",
    "silver/tables/sl_inventory",
    "gold/tables/gd_agg_inventory_site",
    "gold/tables/gd_fct_replenishment",
)


def test_plan_without_operator_packages() -> None:
    """The base VM must be able to load the switch script without boto3."""
    result = subprocess.run(
        [sys.executable, "-B", "-S", "-m", "scripts.switch_storage", "switch", "--vault-url", VAULT],
        text=True,
        capture_output=True,
        check=True,
    )
    assert "Plan only" in result.stdout


@pytest.mark.parametrize(("active", "other"), [("switch", "rollback"), ("rollback", "switch")])
def test_confirmed_operations_share_lock(monkeypatch: pytest.MonkeyPatch, active: str, other: str) -> None:
    """A competing command must fail immediately, then succeed after the first command exits."""
    handles = [StringIO() for _ in range(3)]
    lock = Mock()
    lock.open.side_effect = handles
    monkeypatch.setattr(switch, "LOCK_FILE", lock)
    monkeypatch.setattr(switch, "os", SimpleNamespace(name="posix", geteuid=lambda: 0))
    fcntl = Mock(LOCK_EX=2, LOCK_NB=4)
    fcntl.flock.side_effect = [None, BlockingIOError(), None]
    monkeypatch.setitem(sys.modules, "fcntl", fcntl)
    competitor = Mock()
    monkeypatch.setattr(switch, f"_{other}", competitor)

    def invoke(action: str) -> None:
        monkeypatch.setattr(
            sys, "argv", ["switch_storage", action, "--vault-url", VAULT, "--confirm", "--exclusive-lab"]
        )
        switch.main()

    def during_operation(vault: str) -> None:
        assert vault == VAULT and not handles[0].closed
        with pytest.raises(SystemExit, match="already running"):
            invoke(other)
        competitor.assert_not_called()
        assert handles[1].closed and not handles[0].closed

    monkeypatch.setattr(switch, f"_{active}", during_operation)
    invoke(active)
    assert handles[0].closed
    invoke(other)
    competitor.assert_called_once_with(VAULT)
    assert handles[2].closed
    assert fcntl.flock.call_args_list == [call(handle, fcntl.LOCK_EX | fcntl.LOCK_NB) for handle in handles]


@pytest.mark.parametrize("metadata_changed", [False, True])
def test_unregister_only_matching_clone(monkeypatch: pytest.MonkeyPatch, metadata_changed: bool) -> None:
    """Verify all five clone references before any DELETE, then check each absence before switching stores."""
    events = Mock()
    monkeypatch.setattr(switch, "BACKUP", MagicMock())
    monkeypatch.setattr(switch.shutil, "copy2", Mock())
    monkeypatch.setattr(switch, "_configuration", lambda *_: {})
    monkeypatch.setattr(switch, "_assets", lambda _: [])
    monkeypatch.setattr(switch, "_check_mount", events.mount)
    monkeypatch.setattr(switch, "_clone_database", events.clone)
    monkeypatch.setattr(switch.rustfs_start, "_secrets", Mock())
    monkeypatch.setattr(switch.polaris, "STATE_DIR", MagicMock())
    monkeypatch.setattr(switch.polaris, "fetch_secrets", Mock())
    monkeypatch.setattr(switch.polaris, "parse_secrets", lambda _: {"ca_pem": "test-ca"})
    monkeypatch.setattr(switch.polaris, "PolarisClient", lambda *_: events.client)
    monkeypatch.setattr(switch.polaris, "bootstrap_catalog", events.bootstrap)

    def run(command: str, *args: str) -> str:
        if command == "systemctl":
            events.service(*args)
        return switch.OLD_VOLUME

    monkeypatch.setattr(switch, "_run", run)
    paths = [f"/api/catalog/v1/inventory_v2/namespaces/{target}" for target in TARGETS]
    locations = [f"s3://fabric-inventory-demo/iceberg/{target.replace('/tables/', '/')}" for target in TARGETS]
    tables = [{"metadata": {"location": loc}, "metadata-location": f"{loc}/metadata/1.json"} for loc in locations]
    clone = tables.copy()
    if metadata_changed:
        clone[-1] = {**tables[-1], "metadata-location": f"{locations[-1]}/metadata/2.json"}
    events.client.expect.side_effect = tables + clone + [None] * 10
    if metadata_changed:
        with pytest.raises(RuntimeError, match="Table metadata changed"):
            switch._switch(VAULT)
    else:
        switch._switch(VAULT)

    reads = [call.client.expect("GET", path, {200}) for path in paths]
    expected = [
        call.mount(switch.OLD_PROJECT, switch.OLD_VOLUME),
        call.bootstrap(events.client, {}, {"ca_pem": "test-ca"}, existing_id=ANY),
        *reads,
        call.service("is-active", "inventory-minio"),
        call.service("disable", "--now", "inventory-polaris"),
        call.clone(ANY),
        call.service("daemon-reload"),
        call.service("start", "inventory-polaris"),
        call.mount(switch.polaris.PROJECT, switch.NEW_VOLUME),
        call.bootstrap(events.client, {}, {"ca_pem": "test-ca"}, existing_id=ANY),
        *reads,
    ]
    if not metadata_changed:
        for path in paths:
            expected.append(call.client.expect("DELETE", path + "?purgeRequested=false", {200, 204}))
            expected.append(call.client.expect("GET", path, {404}))
        expected.extend(
            [
                call.service("stop", "inventory-polaris"),
                call.service("disable", "--now", "inventory-minio"),
                call.service("enable", "--now", "inventory-rustfs"),
            ]
        )
    assert events.mock_calls == expected


@pytest.mark.parametrize("mount", ["unrelated", switch.OLD_VOLUME])
def test_switch_checks_source_and_admin_before_stopping_services(monkeypatch: pytest.MonkeyPatch, mount: str) -> None:
    """Reject a wrong source volume or missing administrator password before any mutation."""
    run = Mock(return_value=mount)
    monkeypatch.setattr(switch, "_run", run)
    monkeypatch.setattr(switch, "_configuration", lambda *_: {})
    monkeypatch.setattr(switch.rustfs_start, "_token", lambda: "dummy")
    monkeypatch.setattr(switch.rustfs_start, "_read_json", lambda url, _: {"value": "" if "password" in url else "ok"})
    with pytest.raises(
        (RuntimeError, ValueError), match="metastore" if mount != switch.OLD_VOLUME else "rustfs-root-password"
    ):
        switch._switch(VAULT)
    run.assert_called_once()
    assert run.call_args.args[:2] == ("docker", "inspect")
    assert run.call_args.args[-1] == "inventory-polaris-postgres-1"


def test_rollback_stops_failed_clone_then_waits_for_minio(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed oneshot leaves a clone running; a started MinIO need not be ready."""
    events = Mock()
    monkeypatch.setattr(switch.os, "environ", {})
    monkeypatch.setattr(switch, "_run", events.run)
    monkeypatch.setattr(switch.shutil, "copy2", events.restore)
    monkeypatch.setattr(switch.ssl, "create_default_context", events.tls)
    monkeypatch.setattr(switch.http.client, "HTTPSConnection", events.https)
    monkeypatch.setattr(switch.time, "sleep", lambda _: None)
    events.https.return_value.getresponse.side_effect = [ConnectionRefusedError(), Mock(status=503), Mock(status=200)]
    config = {"host_ip": "10.0.0.5", "s3_fqdn": HOST}
    switch._restore_services(config, "test-ca")
    stop = next(action for action in events.run.call_args_list if action.args[:2] == ("docker", "compose"))
    assert stop.args == (
        "docker",
        "compose",
        "--project-name",
        "inventory-polaris-rustfs",
        "--file",
        str(switch.INFRA / "polaris-compose.json"),
        "stop",
    )
    assert stop.kwargs["env"]["STORAGE_HOST_IP"] == config["host_ip"] and stop.kwargs["env"]["S3_FQDN"] == HOST
    assert events.mock_calls.index(call.run(*stop.args, **stop.kwargs)) < events.mock_calls.index(
        call.restore(switch.BACKUP / switch.UNIT.name, switch.UNIT)
    )
    assert events.mock_calls.index(
        call.run("systemctl", "enable", "--now", "inventory-minio")
    ) < events.mock_calls.index(call.tls(cadata="test-ca"))
    events.https.assert_called_with(HOST, 9000, context=events.tls.return_value, timeout=10)
    assert events.https.return_value.request.call_args_list == [call("GET", "/minio/health/ready")] * 3
    assert events.mock_calls[-1] == call.run("systemctl", "enable", "--now", "inventory-polaris")

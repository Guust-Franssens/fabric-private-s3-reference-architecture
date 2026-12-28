"""Offline checks for the Polaris service, its secret handling and the plan-only gates."""

import json
import os
from pathlib import Path
import re
from typing import Any

import pytest

from infra import polaris_start
from scripts import deploy_lab, provision_minio, setup_minio
from tests.support import isolated_lab, tls_pair

INFRA = Path(__file__).resolve().parents[1] / "infra"
COMPOSE = json.loads((INFRA / "polaris-compose.json").read_text(encoding="utf-8"))
CONFIG = {
    "POLARIS_VAULT_URL": "https://kv-abcdefghijklm.vault.azure.net/",
    "POLARIS_FQDN": "polaris.example.com",
    "S3_FQDN": "s3.example.com",
    "MINIO_HOST_IP": "10.76.1.5",
}
SECRET_MARK = "SECRETVALUEDONOTPRINT"


def _raw_secrets() -> dict[str, str]:
    certificate, key, ca = tls_pair("polaris.example.com")
    values = provision_minio.polaris_values(certificate, key, ca)
    values["polaris-fabric-client-secret"] = SECRET_MARK
    return values | {"minio-root-user": "rootuser", "minio-root-password": "root/pass:word@"}


# ---- Compose service contract -------------------------------------------------------------------------------------


def test_images_are_pinned_by_version_and_digest() -> None:
    """Unpinned images could change the service between restarts."""
    for service in COMPOSE["services"].values():
        assert re.fullmatch(r"[a-z/-]+:[0-9][0-9a-z.-]*@sha256:[0-9a-f]{64}", service["image"]), service["image"]


def test_postgres_is_private_durable_and_healthy() -> None:
    """PostgreSQL has no published port, only the internal network, a named volume and a health check."""
    postgres = COMPOSE["services"]["postgres"]
    assert "ports" not in postgres and "expose" not in postgres
    assert postgres["networks"] == ["polaris-backend"]
    assert COMPOSE["networks"]["polaris-backend"] == {"internal": True}
    assert postgres["volumes"] == ["polaris-postgres-data:/var/lib/postgresql"]
    assert "polaris-postgres-data" in COMPOSE["volumes"]
    assert postgres["restart"] == "unless-stopped" and "pg_isready" in postgres["healthcheck"]["test"]
    for name, service in COMPOSE["services"].items():
        if name != "polaris":
            assert "ports" not in service, name


def test_polaris_publishes_only_tls_8181_on_the_private_address() -> None:
    """The REST port is HTTPS-only; the health/management port stays inside the container."""
    polaris = COMPOSE["services"]["polaris"]
    assert polaris["ports"] == ["${MINIO_HOST_IP:?}:8181:8181"]
    env = polaris["environment"]
    assert env["QUARKUS_HTTP_SSL_PORT"] == "8181" and env["QUARKUS_HTTP_INSECURE_REQUESTS"] == "disabled"
    assert env["polaris.realm-context.require-header"] == "true"
    assert env["polaris.persistence.type"] == "relational-jdbc"
    assert polaris["restart"] == "unless-stopped"
    assert "http://127.0.0.1:8182/q/health/ready" in polaris["healthcheck"]["test"]
    assert polaris["depends_on"]["postgres"] == {"condition": "service_healthy"}


def test_compose_contains_no_secret_values() -> None:
    """Secrets reach containers only as files from the runtime tmpfs."""
    for service in COMPOSE["services"].values():
        for key, value in service.get("environment", {}).items():
            assert not re.search(r"(?i)password|secret|access.?key", key) or key.endswith("_FILE"), key
            assert "-----BEGIN" not in value
    for secret in COMPOSE["secrets"].values():
        assert secret["file"].startswith("/run/inventory-polaris/secrets/")


# ---- Storage isolation --------------------------------------------------------------------------------------------


def test_storage_policies_separate_polaris_writes_from_shortcut_reads() -> None:
    """Polaris writes only Iceberg objects; the gateway reader can read Iceberg without write access."""
    policy = json.loads((INFRA / "minio" / "polaris-policy.json").read_text(encoding="utf-8"))
    assert policy == polaris_start.STORAGE_POLICY
    text = json.dumps(policy)
    assert all(word not in text for word in ("staging", "bronze", "silver", "gold"))
    assert "fabric-inventory-demo/iceberg/*" in text and '"*"' not in text
    reader = json.loads((INFRA / "minio" / "reader-policy.json").read_text(encoding="utf-8"))
    reader_statements = reader["Statement"]
    reader_gets = [statement for statement in reader_statements if "s3:GetObject" in statement["Action"]]
    assert len(reader_gets) == 1
    reader_resources = set(reader_gets[0]["Resource"])
    assert {
        "arn:aws:s3:::fabric-inventory-demo/iceberg",
        "arn:aws:s3:::fabric-inventory-demo/iceberg/*",
    } <= reader_resources
    assert not {"s3:PutObject", "s3:DeleteObject"} & {
        action for statement in reader_statements for action in statement["Action"]
    }
    assert "iceberg" not in (INFRA / "minio" / "writer-policy.json").read_text(encoding="utf-8")
    reset = json.loads((INFRA / "minio" / "reset-policy.json").read_text(encoding="utf-8"))
    reset_listing = [statement for statement in reset["Statement"] if "s3:ListBucket" in statement["Action"]]
    assert len(reset_listing) == 1
    assert {"iceberg", "iceberg/*"} <= set(reset_listing[0]["Condition"]["StringLike"]["s3:prefix"])
    assert reset_listing[0]["Action"] == ["s3:ListBucket"]
    admin_source = (INFRA / "minio" / "lab_admin.go").read_text(encoding="utf-8")
    go_reader = re.search(r'"reader": `([^`]*)`', admin_source)
    assert go_reader is not None
    assert json.loads(go_reader.group(1)) == reader
    go_reset = re.search(r'"reset":\s*`([^`]*)`', admin_source)
    assert go_reset is not None
    assert json.loads(go_reset.group(1)) == reset
    test_source = (INFRA / "minio" / "lab_admin_test.go").read_text(encoding="utf-8")
    for role, expected in (("reader", reader), ("reset", reset)):
        fixture = re.search(rf'"{role}":\s*json\.RawMessage\(`([^`]*)`\)', test_source)
        assert fixture is not None
        assert json.loads(fixture.group(1)) == expected


def test_catalog_targets_iceberg_prefix_with_catalog_scoped_purge() -> None:
    """DROP ... purgeRequested=true is enabled only for this catalog, whose files live under iceberg/."""
    catalog = polaris_start._catalog(polaris_start.settings(CONFIG))  # pylint: disable=protected-access
    assert catalog["properties"] == {
        "default-base-location": "s3://fabric-inventory-demo/iceberg/",
        "polaris.config.drop-with-purge.enabled": "true",
    }
    storage = catalog["storageConfigInfo"]
    assert storage["allowedLocations"] == ["s3://fabric-inventory-demo/iceberg/"]
    assert storage["endpoint"] == storage["stsEndpoint"] == "https://s3.example.com:9000"
    assert storage["pathStyleAccess"] is True
    assert "DROP_WITH_PURGE" not in json.dumps(COMPOSE)


# ---- VM startup ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "change",
    [
        {"POLARIS_FQDN": ""},
        {"POLARIS_FQDN": "s3.example.com"},
        {"POLARIS_FQDN": "polaris.s3.example.com"},
        {"MINIO_HOST_IP": "20.1.2.3"},
        {"POLARIS_VAULT_URL": "https://attacker.example.com/"},
    ],
)
def test_settings_fail_closed(change: dict[str, str]) -> None:
    """An empty hostname keeps the route disabled; ambiguous targets are rejected."""
    with pytest.raises(polaris_start.StartupError):
        polaris_start.settings(CONFIG | change)


def test_runtime_files_isolate_secrets_and_owners() -> None:
    """Only the secrets directory holds secret values, readable solely by the consuming container user."""
    raw = _raw_secrets()
    files = polaris_start.runtime_files(polaris_start.parse_secrets(raw))
    secret_values = [raw[name] for name in ("polaris-postgres-password", "polaris-token-key", "polaris-tls-key")]
    for path, (content, uid, _gid, mode) in files.items():
        if not path.startswith("secrets/"):
            assert all(value not in content for value in secret_values), path
        else:
            assert mode == 0o400
            assert uid == (0 if path.endswith("postgres-password") else polaris_start.POLARIS_UID)
    root = json.loads(raw["polaris-root-credentials"])
    assert json.loads(files["secrets/polaris-root-credentials"][0]) == {
        "INVENTORY": {"client-id": root["client_id"], "client-secret": root["client_secret"]}
    }
    assert SECRET_MARK not in "".join(content for content, *_ in files.values())


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("polaris-root-credentials", '{"realm":"OTHER","client_id":"aaaaaaaaaaaaaaaa","client_secret":"x"}'),
        ("polaris-storage-identity", '{"access_key":"root","secret_key":"bbbbbbbbbbbbbbbbbbbb"}'),
        ("polaris-tls-key", "not a key"),
        ("polaris-postgres-password", "short"),
    ],
)
def test_malformed_secrets_are_rejected(name: str, value: str) -> None:
    """Nothing is written or started from malformed vault material."""
    with pytest.raises(polaris_start.StartupError):
        polaris_start.parse_secrets(_raw_secrets() | {name: value})


def test_write_files_replaces_stale_bind_directories(tmp_path: Path) -> None:
    """Docker may create directories at missing bind sources; startup replaces them with files."""
    (tmp_path / "secrets" / "polaris-tls-key").mkdir(parents=True)
    files = polaris_start.runtime_files(polaris_start.parse_secrets(_raw_secrets()))
    owners = []
    polaris_start.write_files(files, tmp_path, lambda path, uid, gid: owners.append((path.name, uid)))
    assert (tmp_path / "secrets" / "polaris-tls-key").is_file()
    assert ("polaris-tls-key", polaris_start.POLARIS_UID) in owners
    if os.name != "nt":
        assert (tmp_path / "secrets" / "polaris-tls-key").stat().st_mode & 0o777 == 0o400


def test_storage_identity_keeps_root_credentials_out_of_argv(tmp_path: Path) -> None:
    """The MinIO root secret is passed via the environment and the policy is attached when missing."""
    calls: list[tuple[list[str], dict[str, str]]] = []

    def run(command: list[str], env: dict[str, str], _stage: str, **_: Any) -> str:
        calls.append((command, env))
        return '{"policyName":""}' if "info" in command else ""

    values = polaris_start.parse_secrets(_raw_secrets())
    original = polaris_start.MC
    polaris_start.MC = tmp_path / "mc"
    polaris_start.MC.write_text("", encoding="utf-8")
    try:
        polaris_start.ensure_storage_identity(polaris_start.settings(CONFIG), values, tmp_path, run)
    finally:
        polaris_start.MC = original
    assert all("root/pass:word@" not in " ".join(command) for command, _ in calls)
    assert calls[0][1]["MC_HOST_inventory"].startswith("https://rootuser:root%2Fpass%3Aword%40@s3.example.com:9000")
    assert calls[-1][0][-5:] == [
        "attach",
        "inventory",
        polaris_start.POLICY_NAME,
        "--user",
        values["storage"]["access_key"],
    ]


def test_stack_starts_database_schema_bootstrap_then_polaris() -> None:
    """The realm bootstrap runs only after the schema exists; Polaris starts last."""
    stages: list[str] = []
    polaris_start.start_stack(polaris_start.settings(CONFIG), lambda _c, env, stage, **_: stages.append(stage) or "")
    assert stages == [
        "Docker Compose check",
        "PostgreSQL start",
        "Metastore schema",
        "Trust store",
        "Realm bootstrap",
        "Polaris start",
    ]


class _FakeClient(polaris_start.PolarisClient):
    def __init__(self, catalog: dict[str, Any] | None = None) -> None:  # pylint: disable=super-init-not-called
        self.token = None
        self.calls: list[tuple[str, str, Any]] = []
        self.catalog = catalog

    def request(self, method: str, path: str, body: Any = None, *, form: dict[str, str] | None = None) -> Any:
        self.calls.append((method, path, body if form is None else form))
        if path.endswith("/oauth/tokens"):
            return 200, {"access_token": "token"}
        if method == "GET" and path.endswith(f"/catalogs/{polaris_start.CATALOG}"):
            return (200, self.catalog) if self.catalog else (404, None)
        if method == "PUT" and path.endswith(f"/catalogs/{polaris_start.CATALOG}"):
            assert self.catalog is not None
            storage = self.catalog.get("storageConfigInfo", {}) | body["storageConfigInfo"]
            self.catalog = self.catalog | {"storageConfigInfo": storage}
            return 200, self.catalog
        if method == "GET" and path.endswith(f"/principals/{polaris_start.PRINCIPAL}"):
            return 200, {"clientId": "0123456789abcdef"}
        if method == "GET":
            return 404, None
        return (200 if path.endswith("/reset") else 201), {}


def test_catalog_bootstrap_resets_the_fabric_secret_and_grants_one_catalog() -> None:
    """The Fabric principal gets the vault-held secret and content rights on inventory_v2 only."""
    config = polaris_start.settings(CONFIG)
    values = polaris_start.parse_secrets(_raw_secrets())
    client = _FakeClient()
    assert polaris_start.bootstrap_catalog(client, config, values) == "0123456789abcdef"
    sent = {(method, path): body for method, path, body in client.calls}
    assert sent[("POST", "/api/management/v1/principals/inventory_fabric/reset")] == {
        "clientId": "0123456789abcdef",
        "clientSecret": SECRET_MARK,
    }
    assert sent[("POST", "/api/catalog/v1/oauth/tokens")]["scope"] == "PRINCIPAL_ROLE:ALL"
    assert sent[("POST", "/api/management/v1/catalogs")]["catalog"]["storageConfigInfo"]["kmsUnavailable"] is True
    assert sent[("PUT", "/api/management/v1/catalogs/inventory_v2/catalog-roles/inventory_writer/grants")] == {
        "grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
    }
    # Root's reset needs DROP_TABLE_WITH_PURGE, which the default catalog_admin role lacks (live HTTP 403).
    assert sent[("PUT", "/api/management/v1/catalogs/inventory_v2/catalog-roles/catalog_admin/grants")] == {
        "grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}
    }


def test_existing_catalog_disables_kms_policies_with_version_guard() -> None:
    """Existing MinIO catalogs disable KMS with optimistic concurrency."""
    config = polaris_start.settings(CONFIG)
    catalog = polaris_start._catalog(config)  # pylint: disable=protected-access
    storage = catalog["storageConfigInfo"] | {"kmsUnavailable": False}
    existing = catalog | {"storageConfigInfo": storage, "entityVersion": 12}
    client = _FakeClient(existing)

    polaris_start.bootstrap_catalog(client, config, polaris_start.parse_secrets(_raw_secrets()))

    update = next(
        body
        for method, path, body in client.calls
        if method == "PUT" and path == "/api/management/v1/catalogs/inventory_v2"
    )
    assert update == {
        "storageConfigInfo": storage | {"kmsUnavailable": True},
        "currentEntityVersion": 12,
    }
    assert client.catalog["storageConfigInfo"]["kmsUnavailable"] is True


def test_existing_catalog_with_another_location_is_rejected() -> None:
    """A catalog pointing outside iceberg/ or without catalog-scoped purge is never adopted."""
    config = polaris_start.settings(CONFIG)
    catalog = polaris_start._catalog(config)  # pylint: disable=protected-access
    values = polaris_start.parse_secrets(_raw_secrets())
    assert polaris_start.bootstrap_catalog(_FakeClient(catalog), config, values)
    moved = catalog | {"properties": {"default-base-location": "s3://fabric-inventory-demo/silver/"}}
    no_purge = catalog | {"properties": {"default-base-location": polaris_start.BASE_LOCATION}}
    for existing in (moved, no_purge):
        with pytest.raises(polaris_start.StartupError):
            polaris_start.bootstrap_catalog(_FakeClient(existing), config, values)


def test_main_never_prints_secret_bearing_errors(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """An unexpected exception carrying a secret is reduced to a fixed stage message."""
    monkeypatch.setattr(polaris_start.os, "environ", CONFIG)
    monkeypatch.setattr(polaris_start.runpy, "run_path", lambda _path: {})
    monkeypatch.setattr(polaris_start, "fetch_secrets", lambda *_: _raw_secrets())

    def leak(*_: Any) -> None:
        raise RuntimeError(SECRET_MARK)

    monkeypatch.setattr(polaris_start, "write_files", leak)
    assert polaris_start.main() == 1
    captured = capsys.readouterr()
    assert SECRET_MARK not in captured.out + captured.err
    assert "runtime files" in captured.err


# ---- Template and cloud-init --------------------------------------------------------------------------------------


def _bicep_block(template: str, resource: str) -> str:
    start = template.index(f"resource {resource} ")
    end = template.find("\nresource ", start + 1)
    return template[start:] if end < 0 else template[start:end]


def test_template_routes_polaris_only_in_an_opted_in_lab() -> None:
    """The added private route uses the same gateway backend and leaves PostgreSQL internal."""
    template = (INFRA / "main.bicep").read_text(encoding="utf-8")
    assert "param polarisFqdn string = ''" in template
    assert "var polarisEnabled = !empty(polarisFqdn)" in template
    assert (
        "concat([{ name: 's3', port: 9000 }], polarisEnabled ? [{ name: 'polaris', port: polarisPort }] : [])"
        in template
    )
    for resource in ("loadBalancer", "privateLinkService", "minioNic", "gatewayNic", "minioNsg", "gatewayNsg"):
        block = _bicep_block(template, resource)
        assert "5432" not in block, resource
    load_balancer = _bicep_block(template, "loadBalancer")
    assert "loadBalancingRules: [for service in privateServices" in load_balancer
    assert "frontendPort: service.port" in load_balancer and "backendPort: service.port" in load_balancer
    assert "name: 'allow-private-link-polaris'" in _bicep_block(template, "gatewayNsg")
    assert "polarisEnabled ? [string(polarisPort)] : []" in _bicep_block(template, "minioNsg")
    assert "loadBalancerBackendAddressPools" not in _bicep_block(template, "minioNic")
    assert "output polarisHostname string = polarisFqdn" in template
    assert (
        "output polarisCatalogUri string = polarisEnabled ? 'https://${polarisFqdn}:${polarisPort}/api/catalog'"
        in template
    )


def test_cloud_init_installs_polaris_without_enabling_it() -> None:
    """The unit and assets are written at boot, but only confirmed setup enables Polaris."""
    cloud_init = (INFRA / "minio-cloud-init.yaml").read_text(encoding="utf-8")
    for placeholder in ("__POLARIS_START_SCRIPT__", "__POLARIS_COMPOSE__", "__POLARIS_FQDN__", "__S3_FQDN__"):
        assert placeholder in cloud_init
    assert "inventory-polaris" not in cloud_init.split("runcmd:", 1)[1]
    assert "RuntimeDirectory=inventory-polaris" in cloud_init
    assert "compose.json stop" in cloud_init and " down" not in cloud_init


# ---- Operator-side gates ------------------------------------------------------------------------------------------


def _polaris_lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[deploy_lab.Lab, Path]:
    _, config_path = isolated_lab(tmp_path, monkeypatch)
    config = json.loads(config_path.read_text(encoding="utf-8")) | {"polaris_fqdn": "polaris.example.com"}
    config_path.write_text(json.dumps(config), encoding="utf-8")
    return deploy_lab.load_lab(config_path), config_path


def test_lab_polaris_fqdn_is_optional_validated_and_passed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Existing configs stay valid; a Polaris lab passes polarisFqdn and checks both outputs."""
    lab, config_path = _polaris_lab(tmp_path, monkeypatch)
    parameters = deploy_lab._parameters(lab, "key")["parameters"]  # pylint: disable=protected-access
    assert parameters["polarisFqdn"] == {"value": "polaris.example.com"}
    (tmp_path / "plain").mkdir()
    plain, _ = isolated_lab(tmp_path / "plain", monkeypatch)
    assert plain.polaris_fqdn is None
    assert "polarisFqdn" not in deploy_lab._parameters(plain, "key")["parameters"]  # pylint: disable=protected-access
    nested = json.loads(config_path.read_text(encoding="utf-8")) | {"polaris_fqdn": "api.s3.example.com"}
    config_path.write_text(json.dumps(nested), encoding="utf-8")
    with pytest.raises(ValueError, match="nested"):
        deploy_lab.load_lab(config_path)
    link = (
        f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
        "/providers/Microsoft.Network/privateLinkServices/inventory-private-link"
    )
    outputs = {"keyVaultName": {"value": "kv-abcdefghijklm"}, "privateLinkServiceId": {"value": link}}
    result = {"provisioningState": "Succeeded", "outputs": outputs}
    with pytest.raises(RuntimeError):
        deploy_lab._check_outputs(lab, result)  # pylint: disable=protected-access
    outputs["polarisHostname"] = {"value": "polaris.example.com"}
    outputs["polarisCatalogUri"] = {"value": "https://polaris.example.com:8181/api/catalog"}
    assert deploy_lab._check_outputs(lab, result) is outputs  # pylint: disable=protected-access
    with pytest.raises(RuntimeError):
        deploy_lab._check_outputs(plain, result)  # pylint: disable=protected-access


def test_polaris_provisioning_is_plan_only_without_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any
) -> None:
    """Plan mode validates the Polaris hostname certificate locally and never calls Azure."""
    lab, config_path = _polaris_lab(tmp_path, monkeypatch)
    monkeypatch.setattr(provision_minio, "_safe_output", lambda path: path)
    monkeypatch.setattr(provision_minio, "_az", lambda *_: pytest.fail("Azure was called"))
    certificate, key, ca = tls_pair(lab.polaris_fqdn or "")
    paths = {}
    for name, value in (("server.crt", certificate), ("server.key", key), ("ca.crt", ca)):
        paths[name] = config_path.parent / name
        paths[name].write_text(value, encoding="ascii")
    args = ["--config", str(config_path), "--certificate", str(paths["server.crt"]), "--private-key"]
    args += [str(paths["server.key"]), "--ca-bundle", str(paths["ca.crt"]), "--polaris"]
    assert provision_minio.main(args) == 0
    assert provision_minio.main([*args, "--confirm", "--vault-tunnel-port", "18443"]) == 1
    output = capsys.readouterr()
    assert "Plan only" in output.out and "exclusive-lab" in output.err
    assert key.splitlines()[1] not in output.out + output.err
    s3_certificate, _, _ = tls_pair("s3.example.com")
    paths["server.crt"].write_text(s3_certificate, encoding="ascii")
    assert provision_minio.main(args) == 1


def test_polaris_values_have_the_documented_shapes() -> None:
    """The lead integration contract depends on these exact names and JSON keys."""
    certificate, key, ca = tls_pair("polaris.example.com")
    values = provision_minio.polaris_values(certificate, key, ca)
    assert tuple(values) == provision_minio.POLARIS_SECRET_NAMES
    assert set(json.loads(values["polaris-root-credentials"])) == {"realm", "client_id", "client_secret"}
    assert set(json.loads(values["polaris-storage-identity"])) == {"access_key", "secret_key"}
    polaris_start.parse_secrets(values | {"minio-root-user": "u", "minio-root-password": "p"})


def test_setup_polaris_plan_only_and_run_output_parsing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Plan mode makes no Azure calls; VM output must be exactly the client ID line then the marker."""
    lab, config_path = _polaris_lab(tmp_path, monkeypatch)
    monkeypatch.setattr(setup_minio, "_safe_output", lambda path: path)
    monkeypatch.setattr(setup_minio, "_raw_az", lambda *_: pytest.fail("Azure was called"))
    _, _, ca = tls_pair("polaris.example.com")
    ca_path = config_path.parent / "ca.crt"
    ca_path.write_text(ca, encoding="ascii")
    assert setup_minio.main(["--config", str(config_path), "--ca-bundle", str(ca_path), "--polaris"]) == 0

    def run_with(message: str) -> Any:
        monkeypatch.setattr(
            setup_minio,
            "_az",
            lambda *_: {"value": [{"code": "ProvisioningState/succeeded", "message": message}]},
        )
        return setup_minio._run_vm(  # pylint: disable=protected-access
            lab, "inventory-minio", "#!/bin/sh\n", value_prefix=setup_minio.POLARIS_CLIENT_PREFIX
        )

    good = f"Enable succeeded:\n[stdout]\nPOLARIS_FABRIC_CLIENT_ID=0123456789abcdef\n{setup_minio.MARKER}\n[stderr]\n"
    assert run_with(good) == "0123456789abcdef"
    with pytest.raises(RuntimeError):
        run_with(good.replace("0123456789abcdef", "bad id;rm"))
    with pytest.raises(RuntimeError):
        run_with(f"Enable succeeded:\n[stdout]\n{setup_minio.MARKER}\n[stderr]\n")

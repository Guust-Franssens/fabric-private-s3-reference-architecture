"""Start the private Apache Polaris catalog on the MinIO VM.

Runs as root from inventory-polaris.service. Every secret comes from Key Vault through the VM's managed
identity, is written only to the systemd runtime tmpfs, and is never printed. The Compose project keeps
PostgreSQL on an internal network; only Polaris HTTPS is published, on the VM's private address.
"""

# pylint: disable=duplicate-code  # Secret names are mirrored across VM and provisioning boundaries.

from __future__ import annotations

import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import socket
import ssl
import subprocess
import sys
from typing import Any, Callable
from urllib.parse import quote, urlencode, urlsplit

RUN_DIR = Path("/run/inventory-polaris")
STATE_DIR = Path("/var/lib/inventory-polaris")
COMPOSE_FILE = Path("/etc/inventory-polaris/compose.json")
MINIO_STARTUP = Path("/usr/local/bin/inventory-minio-start.py")
MC = Path("/usr/local/bin/mc")
MC_MODULE = "github.com/minio/mc@7394ce0dd2a80935aded936b09fa12cbb3cb8096"
PROJECT = "inventory-polaris"
POLARIS_UID = 10000
POLARIS_GID = 10001
POLARIS_PORT = 8181
REALM = "INVENTORY"
BUCKET = "fabric-inventory-demo"
BASE_LOCATION = f"s3://{BUCKET}/iceberg/"
CATALOG = "inventory_v2"
CATALOG_ROLE = "inventory_writer"
PRINCIPAL = "inventory_fabric"
PRINCIPAL_ROLE = "inventory_fabric_writer"
# MinIO's AssumeRole ignores the role; Polaris requires a syntactically valid ARN.
ROLE_ARN = "arn:aws:iam::000000000000:role/inventory-polaris"
POLICY_NAME = "inventory-polaris-iceberg"
SECRET_NAMES = (
    "minio-root-user",
    "minio-root-password",
    "polaris-tls-cert",
    "polaris-tls-key",
    "polaris-ca-bundle",
    "polaris-postgres-password",
    "polaris-token-key",
    "polaris-root-credentials",
    "polaris-storage-identity",
    "polaris-fabric-client-secret",
)
# Must equal infra/minio/polaris-policy.json: Polaris and its vended credentials see only iceberg/.
STORAGE_POLICY = {
    "Version": "2012-10-17",
    "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": [f"arn:aws:s3:::{BUCKET}"]},
        {
            "Effect": "Allow",
            "Action": ["s3:ListBucket"],
            "Resource": [f"arn:aws:s3:::{BUCKET}"],
            "Condition": {"StringLike": {"s3:prefix": ["iceberg", "iceberg/*"]}},
        },
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
            "Resource": [f"arn:aws:s3:::{BUCKET}/iceberg/*"],
        },
    ],
}
_TOKEN = re.compile(r"[A-Za-z0-9_-]{16,128}")
_HOST = re.compile(r"(?=.{4,253}$)[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+")
_CERTIFICATE = re.compile(r"-----BEGIN CERTIFICATE-----[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----")
_KEY = re.compile(
    r"\s*-----BEGIN (?:RSA |EC )?PRIVATE KEY-----[A-Za-z0-9+/=\s]+-----END (?:RSA |EC )?PRIVATE KEY-----\s*"
)


class StartupError(RuntimeError):
    """A fixed, secret-free diagnostic."""


def settings(environ: dict[str, str]) -> dict[str, str]:
    """Validate the non-secret unit environment rendered by the Bicep template."""
    vault = environ.get("POLARIS_VAULT_URL", "")
    parsed = urlsplit(vault)
    if parsed.scheme != "https" or not parsed.hostname or not parsed.hostname.endswith(".vault.azure.net"):
        raise StartupError("POLARIS_VAULT_URL must be an Azure Key Vault HTTPS URL.")
    polaris, s3 = environ.get("POLARIS_FQDN", ""), environ.get("S3_FQDN", "")
    if not _HOST.fullmatch(polaris) or not _HOST.fullmatch(s3):
        raise StartupError("POLARIS_FQDN and S3_FQDN must be lowercase DNS hostnames; Polaris is disabled.")
    if polaris == s3 or polaris.endswith("." + s3) or s3.endswith("." + polaris):
        raise StartupError("POLARIS_FQDN must be distinct from and not nested with S3_FQDN.")
    try:
        address = ipaddress.IPv4Address(environ.get("MINIO_HOST_IP", ""))
    except ValueError:
        raise StartupError("MINIO_HOST_IP must be an IPv4 address.") from None
    if not address.is_private:
        raise StartupError("MINIO_HOST_IP must be a private address.")
    return {"vault": vault.rstrip("/"), "polaris_fqdn": polaris, "s3_fqdn": s3, "host_ip": str(address)}


def fetch_secrets(vault: str, helpers: dict[str, Any]) -> dict[str, str]:
    """Read secrets with the VM identity using the MinIO startup's hardened, proxy-free helpers."""
    token = helpers["_token"]()
    values = {}
    for name in SECRET_NAMES:
        data = helpers["_read_json"](f"{vault}/secrets/{name}?api-version=7.4", {"Authorization": f"Bearer {token}"})
        value = data.get("value") if isinstance(data, dict) else None
        if not isinstance(value, str) or not value:
            raise StartupError(f"Key Vault secret {name} is missing or empty.")
        values[name] = value
    return values


def _json_secret(raw: str, name: str, keys: set[str]) -> dict[str, str]:
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        raise StartupError(f"Key Vault secret {name} is not JSON.") from None
    if not isinstance(value, dict) or set(value) != keys or any(not isinstance(item, str) for item in value.values()):
        raise StartupError(f"Key Vault secret {name} has an invalid shape.")
    return value


def _token(value: str, name: str) -> str:
    if not _TOKEN.fullmatch(value):
        raise StartupError(f"Key Vault secret {name} has an invalid format.")
    return value


def parse_secrets(raw: dict[str, str]) -> dict[str, Any]:
    """Reject malformed material before anything is written or started."""
    root = _json_secret(
        raw["polaris-root-credentials"], "polaris-root-credentials", {"realm", "client_id", "client_secret"}
    )
    storage = _json_secret(raw["polaris-storage-identity"], "polaris-storage-identity", {"access_key", "secret_key"})
    if root["realm"] != REALM:
        raise StartupError("The Polaris root credentials target an unexpected realm.")
    for name, value in (
        ("polaris-root-credentials", root["client_id"]),
        ("polaris-root-credentials", root["client_secret"]),
        ("polaris-storage-identity", storage["secret_key"]),
        ("polaris-postgres-password", raw["polaris-postgres-password"]),
        ("polaris-token-key", raw["polaris-token-key"]),
        ("polaris-fabric-client-secret", raw["polaris-fabric-client-secret"]),
    ):
        _token(value, name)
    if not re.fullmatch(r"[0-9a-f]{20}", storage["access_key"]):
        raise StartupError("Key Vault secret polaris-storage-identity has an invalid access key.")
    cas = _CERTIFICATE.findall(raw["polaris-ca-bundle"])
    chain = _CERTIFICATE.findall(raw["polaris-tls-cert"])
    for name, blocks in (("polaris-ca-bundle", cas), ("polaris-tls-cert", chain)):
        if not blocks or re.sub(r"\s", "", "".join(blocks)) != re.sub(r"\s", "", raw[name]):
            raise StartupError(f"Key Vault secret {name} must contain only certificates.")
    if not _KEY.fullmatch(raw["polaris-tls-key"]):
        raise StartupError("Key Vault secret polaris-tls-key must be one unencrypted PEM private key.")
    return {
        "root": root,
        "storage": storage,
        "minio_root": {"user": raw["minio-root-user"], "password": raw["minio-root-password"]},
        "postgres_password": raw["polaris-postgres-password"],
        "token_key": raw["polaris-token-key"],
        "fabric_secret": raw["polaris-fabric-client-secret"],
        "tls_cert": raw["polaris-tls-cert"],
        "tls_key": raw["polaris-tls-key"],
        "ca_pem": "\n".join(cas) + "\n",
        "cas": cas,
    }


def runtime_files(values: dict[str, Any]) -> dict[str, tuple[str, int, int, int]]:
    """Map runtime-relative paths to (content, uid, gid, mode); container readers own their files."""
    polaris = (POLARIS_UID, POLARIS_GID, 0o400)
    database = f"quarkus.datasource.password={values['postgres_password']}\n"
    root = values["root"]
    files = {
        "secrets/polaris-postgres-password": (values["postgres_password"], 0, 0, 0o400),
        "secrets/polaris-admin-properties": (database, *polaris),
        "secrets/polaris-runtime-properties": (
            database
            + f"polaris.storage.aws.access-key={values['storage']['access_key']}\n"
            + f"polaris.storage.aws.secret-key={values['storage']['secret_key']}\n",
            *polaris,
        ),
        "secrets/polaris-root-credentials": (
            json.dumps({REALM: {"client-id": root["client_id"], "client-secret": root["client_secret"]}}),
            *polaris,
        ),
        "secrets/polaris-tls-cert": (values["tls_cert"], *polaris),
        "secrets/polaris-tls-key": (values["tls_key"], *polaris),
        "secrets/polaris-token-key": (values["token_key"], *polaris),
        "mc/certs/CAs/inventory-private-ca.pem": (values["ca_pem"], 0, 0, 0o444),
        "storage-policy.json": (json.dumps(STORAGE_POLICY), 0, 0, 0o400),
    }
    for index, certificate in enumerate(values["cas"], 1):
        files[f"ca/ca-{index}.pem"] = (certificate + "\n", 0, 0, 0o444)
    return files


def write_files(
    files: dict[str, tuple[str, int, int, int]], root: Path, chown: Callable[[Path, int, int], None] | None = None
) -> None:
    """Replace stale runtime content, including directories Docker may create at missing bind sources."""
    for directory in ("secrets", "ca", "mc"):
        if (root / directory).is_symlink():
            raise StartupError("Runtime directories must not be symbolic links.")
        shutil.rmtree(root / directory, ignore_errors=True)
    for relative, (content, uid, gid, mode) in sorted(files.items()):
        path = root / relative
        path.parent.mkdir(mode=0o700 if relative.startswith("secrets/") else 0o755, parents=True, exist_ok=True)
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(content)
        if chown is not None:
            chown(path, uid, gid)
        os.chmod(path, mode)


def _run(command: list[str], env: dict[str, str], stage: str, *, timeout: int = 900) -> str:
    try:
        result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise StartupError(f"{stage} could not run.") from None
    if result.returncode:
        # Tool diagnostics may echo credentials; report only the fixed stage.
        raise StartupError(f"{stage} failed with exit code {result.returncode}.")
    return result.stdout


def ensure_storage_identity(
    config: dict[str, str], values: dict[str, Any], root: Path, run: Callable[..., str] = _run
) -> None:
    """Create or refresh the MinIO user Polaris uses for S3 and STS; it can touch only iceberg/."""
    base = {key: value for key, value in os.environ.items() if key in ("PATH", "LANG")}
    if not MC.exists():
        build = base | {
            "GOPATH": "/var/cache/inventory-minio-go",
            "GOMODCACHE": "/var/cache/inventory-minio-go/pkg/mod",
            "GOCACHE": "/var/cache/inventory-minio-build",
            "GOBIN": str(MC.parent),
            "GOTOOLCHAIN": "auto",
        }
        run(["go", "install", MC_MODULE], build, "Building the pinned MinIO client", timeout=1800)
    minio = values["minio_root"]
    env = base | {
        "MC_HOST_inventory": (
            f"https://{quote(minio['user'], safe='')}:{quote(minio['password'], safe='')}@{config['s3_fqdn']}:9000"
        ),
        "SSL_CERT_FILE": str(root / "mc" / "certs" / "CAs" / "inventory-private-ca.pem"),
    }
    mc = [str(MC), "--config-dir", str(root / "mc"), "--quiet", "--no-color"]
    access, secret = values["storage"]["access_key"], values["storage"]["secret_key"]
    run([*mc, "admin", "policy", "create", "inventory", POLICY_NAME, str(root / "storage-policy.json")], env, "Policy")
    run([*mc, "admin", "user", "add", "inventory", access, secret], env, "Storage identity")
    info = run([*mc, "--json", "admin", "user", "info", "inventory", access], env, "Storage identity check")
    try:
        policies = str(json.loads(info).get("policyName", "")).split(",")
    except (json.JSONDecodeError, AttributeError):
        raise StartupError("Storage identity check returned invalid JSON.") from None
    if POLICY_NAME not in policies:
        run([*mc, "admin", "policy", "attach", "inventory", POLICY_NAME, "--user", access], env, "Policy attachment")


def start_stack(config: dict[str, str], run: Callable[..., str] = _run) -> None:
    """Start PostgreSQL, create the metastore schema, bootstrap the realm and start Polaris."""
    env = {key: value for key, value in os.environ.items() if key in ("PATH", "LANG", "DOCKER_HOST")}
    env |= {"S3_FQDN": config["s3_fqdn"], "MINIO_HOST_IP": config["host_ip"]}
    compose = ["docker", "compose", "--project-name", PROJECT, "--file", str(COMPOSE_FILE)]
    run(["docker", "compose", "version"], env, "Docker Compose check", timeout=60)
    run([*compose, "up", "--detach", "--wait", "postgres"], env, "PostgreSQL start")
    run(
        [*compose, "exec", "-T", "postgres", "psql", "--username=polaris", "--dbname=polaris"]
        + ["--set=ON_ERROR_STOP=1", "--command=CREATE SCHEMA IF NOT EXISTS polaris_schema"],
        env,
        "Metastore schema",
    )
    run([*compose, "run", "--rm", "polaris-truststore"], env, "Trust store")
    # The admin tool's bootstrap is idempotent: an already bootstrapped realm is left unchanged.
    run([*compose, "--profile", "bootstrap", "run", "--rm", "polaris-bootstrap"], env, "Realm bootstrap")
    run([*compose, "up", "--detach", "--wait", "--no-deps", "polaris"], env, "Polaris start")


class _PinnedConnection(http.client.HTTPSConnection):
    """Connect to the published private address while validating the Polaris hostname."""

    def __init__(self, hostname: str, address: str, context: ssl.SSLContext) -> None:
        super().__init__(hostname, POLARIS_PORT, timeout=30, context=context)
        self.address = address

    def connect(self) -> None:
        raw = socket.create_connection((self.address, POLARIS_PORT), self.timeout)
        try:
            self.sock = self._context.wrap_socket(raw, server_hostname=self.host)  # pylint: disable=no-member
        except Exception:
            raw.close()
            raise


class PolarisClient:
    """Minimal management client; every request carries the required realm header."""

    def __init__(self, config: dict[str, str], ca_pem: str, connection: Callable[[], Any] | None = None) -> None:
        context = ssl.create_default_context(cadata=ca_pem)
        self._connection = connection or (lambda: _PinnedConnection(config["polaris_fqdn"], config["host_ip"], context))
        self.token: str | None = None

    def request(
        self, method: str, path: str, body: Any = None, *, form: dict[str, str] | None = None
    ) -> tuple[int, Any]:
        """Send one request and return the status with the decoded JSON body, if any."""
        headers = {"Polaris-Realm": REALM, "Accept": "application/json"}
        payload = None
        if form is not None:
            payload = urlencode(form)
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif body is not None:
            payload = json.dumps(body)
            headers["Content-Type"] = "application/json"
        if self.token is not None:
            headers["Authorization"] = f"Bearer {self.token}"
        connection = self._connection()
        try:
            connection.request(method, path, body=payload, headers=headers)
            response = connection.getresponse()
            data = response.read()
        except (OSError, http.client.HTTPException):
            raise StartupError(f"Polaris {method} request could not complete.") from None
        finally:
            connection.close()
        try:
            return response.status, json.loads(data) if data else None
        except json.JSONDecodeError:
            return response.status, None

    def expect(self, method: str, path: str, statuses: set[int], body: Any = None) -> Any:
        """Fail closed with a fixed message when Polaris returns an unexpected status."""
        status, data = self.request(method, path, body)
        if status not in statuses:
            raise StartupError(f"Polaris {method} {path.split('?')[0]} returned HTTP {status}.")
        return data


def _catalog(config: dict[str, str]) -> dict[str, Any]:
    endpoint = f"https://{config['s3_fqdn']}:9000"
    return {
        "type": "INTERNAL",
        "name": CATALOG,
        # Purge is scoped to this catalog, so DROP with purgeRequested deletes only files under iceberg/.
        "properties": {"default-base-location": BASE_LOCATION, "polaris.config.drop-with-purge.enabled": "true"},
        "storageConfigInfo": {
            "storageType": "S3",
            "allowedLocations": [BASE_LOCATION],
            "endpoint": endpoint,
            "stsEndpoint": endpoint,
            "pathStyleAccess": True,
            "region": "us-east-1",
            "roleArn": ROLE_ARN,
            # MinIO implements STS but not KMS; avoid Polaris adding unsupported KMS actions.
            "kmsUnavailable": True,
        },
    }


def bootstrap_catalog(client: PolarisClient, config: dict[str, str], values: dict[str, Any]) -> str:
    """Idempotently ensure the catalog, writer roles and Fabric principal; return its client ID."""
    root = values["root"]
    status, token = client.request(
        "POST",
        "/api/catalog/v1/oauth/tokens",
        form={
            "grant_type": "client_credentials",
            "client_id": root["client_id"],
            "client_secret": root["client_secret"],
            "scope": "PRINCIPAL_ROLE:ALL",
        },
    )
    if status != 200 or not isinstance(token, dict) or not isinstance(token.get("access_token"), str):
        raise StartupError("Polaris did not issue a root token.")
    client.token = token["access_token"]
    management = "/api/management/v1"
    status, existing = client.request("GET", f"{management}/catalogs/{CATALOG}")
    if status == 404:
        client.expect("POST", f"{management}/catalogs", {201}, {"catalog": _catalog(config)})
    elif status != 200 or not isinstance(existing, dict):
        raise StartupError(f"Polaris catalog lookup returned HTTP {status}.")
    else:
        storage = existing.get("storageConfigInfo") or {}
        expected_catalog = _catalog(config)
        expected = expected_catalog["storageConfigInfo"]
        properties = existing.get("properties") or {}
        if any(properties.get(key) != value for key, value in expected_catalog["properties"].items()) or any(
            storage.get(key) != expected[key]
            for key in ("storageType", "allowedLocations", "endpoint", "pathStyleAccess")
        ):
            raise StartupError("The existing Polaris catalog does not target the isolated iceberg/ prefix.")
        if storage.get("kmsUnavailable") is not True:
            client.expect(
                "PUT",
                f"{management}/catalogs/{CATALOG}",
                {200},
                {
                    "storageConfigInfo": storage | {"kmsUnavailable": True},
                    **(
                        {"currentEntityVersion": existing["entityVersion"]}
                        if isinstance(existing.get("entityVersion"), int)
                        and not isinstance(existing.get("entityVersion"), bool)
                        else {}
                    ),
                },
            )
            status, existing = client.request("GET", f"{management}/catalogs/{CATALOG}")
            if (
                status != 200
                or not isinstance(existing, dict)
                or (existing.get("storageConfigInfo") or {}).get("kmsUnavailable") is not True
            ):
                raise StartupError("The Polaris catalog could not disable unsupported KMS policies.")
    if client.request("GET", f"{management}/principals/{PRINCIPAL}")[0] == 404:
        client.expect("POST", f"{management}/principals", {201}, {"principal": {"name": PRINCIPAL}})
    principal = client.expect("GET", f"{management}/principals/{PRINCIPAL}", {200})
    client_id = principal.get("clientId") if isinstance(principal, dict) else None
    if not isinstance(client_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", client_id):
        raise StartupError("Polaris returned an invalid principal client ID.")
    # Reset to the vault-held secret so the Fabric credential is reproducible without printing it.
    client.expect(
        "POST",
        f"{management}/principals/{PRINCIPAL}/reset",
        {200},
        {"clientId": client_id, "clientSecret": values["fabric_secret"]},
    )
    if client.request("GET", f"{management}/principal-roles/{PRINCIPAL_ROLE}")[0] == 404:
        client.expect("POST", f"{management}/principal-roles", {201}, {"principalRole": {"name": PRINCIPAL_ROLE}})
    client.expect(
        "PUT",
        f"{management}/principals/{PRINCIPAL}/principal-roles",
        {200, 201, 204},
        {"principalRole": {"name": PRINCIPAL_ROLE}},
    )
    roles = f"{management}/catalogs/{CATALOG}/catalog-roles"
    # The reset uses root, whose default catalog_admin role cannot DROP_TABLE_WITH_PURGE without content rights.
    client.expect(
        "PUT",
        f"{roles}/catalog_admin/grants",
        {200, 201, 204},
        {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}},
    )
    if client.request("GET", f"{roles}/{CATALOG_ROLE}")[0] == 404:
        client.expect("POST", roles, {201}, {"catalogRole": {"name": CATALOG_ROLE}})
    client.expect(
        "PUT",
        f"{roles}/{CATALOG_ROLE}/grants",
        {200, 201, 204},
        {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}},
    )
    client.expect(
        "PUT",
        f"{management}/principal-roles/{PRINCIPAL_ROLE}/catalog-roles/{CATALOG}",
        {200, 201, 204},
        {"catalogRole": {"name": CATALOG_ROLE}},
    )
    return client_id


def main() -> int:
    """Fetch secrets, start the stack and record the non-secret Fabric client ID."""
    stage = "configuration"
    try:
        config = settings(dict(os.environ))
        stage = "Key Vault"
        values = parse_secrets(fetch_secrets(config["vault"], runpy.run_path(str(MINIO_STARTUP))))
        stage = "runtime files"
        write_files(runtime_files(values), RUN_DIR, os.chown)  # pylint: disable=no-member  # Linux VM bootstrap only.
        stage = "storage identity"
        ensure_storage_identity(config, values, RUN_DIR)
        stage = "containers"
        start_stack(config)
        stage = "catalog bootstrap"
        client_id = bootstrap_catalog(PolarisClient(config, values["ca_pem"]), config, values)
        STATE_DIR.mkdir(mode=0o755, exist_ok=True)
        (STATE_DIR / "fabric-client-id").write_text(client_id + "\n", encoding="ascii")
        return 0
    except StartupError as error:
        print(f"Polaris startup failed: {error}", file=sys.stderr)
    except Exception:  # pylint: disable=broad-exception-caught
        # Unexpected exceptions may carry secret-bearing context; never print them.
        print(f"Polaris startup failed during {stage}.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())

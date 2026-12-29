"""
purpose: Switch the dedicated v2.1 Linux lab VM to an empty RustFS store with a cloned Polaris metastore.
usage:   python3 -m scripts.switch_storage switch|rollback --vault-url URL [--confirm --exclusive-lab]
"""

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
import http.client
import importlib
import json
import os
from pathlib import Path
import shutil
import ssl
import subprocess
import time
from typing import Any

from infra import polaris_start as polaris, rustfs_start
from scripts.polaris_targets import TABLES, validate_vault_url

INFRA = Path(__file__).resolve().parents[1] / "infra"
LOCK_FILE = Path("/run/inventory-switch-storage.lock")
BACKUP = Path("/var/lib/inventory-v21")
UNIT = Path("/etc/systemd/system/inventory-polaris.service")
ORIGINAL = (UNIT, polaris.COMPOSE_FILE, Path("/usr/local/bin/inventory-polaris-start.py"))
OLD_PROJECT = "inventory-polaris"
OLD_VOLUME = f"{OLD_PROJECT}_polaris-postgres-data"
NEW_VOLUME = f"{polaris.PROJECT}_polaris-postgres-data"


@contextmanager
def _operation_lock() -> Iterator[None]:
    # Load only on the VM. Closing releases the lock; never unlink it and split contenders across inodes.
    fcntl = importlib.import_module("fcntl")
    with LOCK_FILE.open("a", encoding="ascii") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise SystemExit("Another storage switch or rollback is already running on this VM.") from exc
        yield


def _run(*args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.run(args, env=env, text=True, check=True, stdout=subprocess.PIPE, timeout=2500).stdout.strip()


def _configuration(unit: Path, vault: str) -> dict[str, str]:
    env = dict(
        line.removeprefix("Environment=").split("=", 1)
        for line in unit.read_text(encoding="utf-8").splitlines()
        if line.startswith("Environment=")
    )
    env["STORAGE_HOST_IP"] = env["MINIO_HOST_IP"]
    config = polaris.settings(env)
    if config["vault"] != vault:
        raise ValueError("The installed lab does not match the requested vault.")
    return config


def _assets(config: dict[str, str]) -> list[dict[str, Any]]:
    # Use the exact same files as a fresh deployment, never cloud-init's first-boot commands.
    text = (INFRA / "rustfs-cloud-init.yaml").read_text(encoding="utf-8")
    for token, path in (
        ("__RUSTFS_START_SCRIPT__", "rustfs_start.py"),
        ("__POLARIS_START_SCRIPT__", "polaris_start.py"),
        ("__POLARIS_COMPOSE__", "polaris-compose.json"),
    ):
        text = text.replace(token, (INFRA / path).read_text(encoding="utf-8").replace("\n", "\n      "))
    for key in ("s3_fqdn", "polaris_fqdn", "host_ip", "vault"):
        token = {"host_ip": "STORAGE_IP", "vault": "VAULT_URI"}.get(key, key.upper())
        text = text.replace(f"__{token}__", config[key])
    # Ubuntu cloud-init provides PyYAML on the VM, not a new operator-side dependency.
    return importlib.import_module("yaml").safe_load(text)["write_files"]


def _registrations(client: polaris.PolarisClient) -> dict[str, str]:
    entries = {}
    for namespace, name in TABLES:
        path = f"/api/catalog/v1/{polaris.CATALOG}/namespaces/{namespace}/tables/{name}"
        body = client.expect("GET", path, {200})
        prefix = f"{polaris.BASE_LOCATION}{namespace}/{name}"
        metadata = body["metadata-location"]
        if body["metadata"]["location"].rstrip("/") != prefix or not metadata.startswith(prefix + "/metadata/"):
            raise ValueError(f"Unexpected Iceberg location for {namespace}.{name}.")
        entries[path] = metadata
    return entries


def _check_mount(project: str, expected: str) -> None:
    mount = _run(
        "docker",
        "inspect",
        "--format",
        "{{if .State.Running}}{{range .Mounts}}"
        '{{if eq .Destination "/var/lib/postgresql"}}{{.Name}}{{end}}{{end}}{{end}}',
        f"{project}-postgres-1",
    )
    if mount != expected:
        raise RuntimeError(f"The running {project} metastore must use {expected}.")


def _clone_database(image: str) -> None:
    # Copy a cleanly stopped cluster. The source mount is read-only, including on failure.
    _run(
        "docker",
        "volume",
        "create",
        "--label",
        f"com.docker.compose.project={polaris.PROJECT}",
        "--label",
        "com.docker.compose.volume=polaris-postgres-data",
        NEW_VOLUME,
    )
    _run(
        "docker",
        "run",
        "--rm",
        "--network",
        "none",
        "--entrypoint",
        "sh",
        "-v",
        f"{OLD_VOLUME}:/var/lib/postgresql:ro",
        "-v",
        f"{NEW_VOLUME}:/copy",
        image,
        "-ec",
        """test -z "$(ls -A /copy)"
         pg_controldata "$PGDATA" | grep -Eq '^Database cluster state: +shut down$'
         cp -a /var/lib/postgresql/. /copy/
         diff -qr /var/lib/postgresql /copy""",
    )


def _switch(vault: str) -> None:
    config = _configuration(UNIT, vault)
    _check_mount(OLD_PROJECT, OLD_VOLUME)
    # Run the same presence checks as RustFS startup, without retaining or logging the credentials.
    rustfs_start._secrets(vault)  # pylint: disable=protected-access
    assets = _assets(config)
    client_id = (polaris.STATE_DIR / "fabric-client-id").read_text(encoding="ascii").strip()
    values = polaris.parse_secrets(polaris.fetch_secrets(vault, vars(rustfs_start)))
    client = polaris.PolarisClient(config, values["ca_pem"])
    polaris.bootstrap_catalog(client, config, values, existing_id=client_id)
    original = _registrations(client)
    image = json.loads((INFRA / "polaris-compose.json").read_text(encoding="utf-8"))["services"]["postgres"]["image"]
    volumes = _run("docker", "volume", "ls", "--format", "{{.Name}}").splitlines()
    if OLD_VOLUME not in volumes or NEW_VOLUME in volumes or "inventory-rustfs-data" in volumes:
        raise RuntimeError("Expected the original database and no prior RustFS volumes.")
    _run("systemctl", "is-active", "inventory-minio")
    _run("docker", "pull", rustfs_start.IMAGE)
    BACKUP.mkdir(mode=0o700)
    for path in ORIGINAL:
        shutil.copy2(path, BACKUP / path.name)
    (BACKUP / "metadata.json").write_text(json.dumps(original), encoding="utf-8")
    _run("systemctl", "disable", "--now", "inventory-polaris")
    _clone_database(image)
    for item in assets:
        path = Path(item["path"])
        path.write_text(item["content"], encoding="utf-8")
        path.chmod(int(item["permissions"], 8))
    _run("systemctl", "daemon-reload")
    _run("systemctl", "start", "inventory-polaris")
    _check_mount(polaris.PROJECT, NEW_VOLUME)
    # Unregister only in the clone, while the old files can still be read. Never invoke the purge helper.
    polaris.bootstrap_catalog(client, config, values, existing_id=client_id)
    if _registrations(client) != original:
        raise RuntimeError("Table metadata changed; stop writers and roll back.")
    for path in original:
        client.expect("DELETE", path + "?purgeRequested=false", {200, 204})
        client.expect("GET", path, {404})
    _run("systemctl", "stop", "inventory-polaris")
    _run("systemctl", "disable", "--now", "inventory-minio")
    _run("systemctl", "enable", "--now", "inventory-rustfs")
    print("RustFS ready. Complete setup_rustfs --cutover before enabling Polaris.")


def _wait_for_minio(host: str, ca_pem: str) -> None:
    context = ssl.create_default_context(cadata=ca_pem)
    for _ in range(60):
        connection = http.client.HTTPSConnection(host, 9000, context=context, timeout=10)
        try:
            connection.request("GET", "/minio/health/ready")
            if connection.getresponse().status == 200:
                return
        except (OSError, http.client.HTTPException):
            pass
        finally:
            connection.close()
        time.sleep(5)
    raise RuntimeError("MinIO HTTPS did not become ready; Polaris was not started.")


def _restore_services(config: dict[str, str], ca_pem: str) -> None:
    _run("systemctl", "disable", "--now", "inventory-polaris")
    # A failed oneshot skips ExecStop. Use the clone's definition even if installation was interrupted.
    _run(
        "docker",
        "compose",
        "--project-name",
        polaris.PROJECT,
        "--file",
        str(INFRA / "polaris-compose.json"),
        "stop",
        env={**os.environ, "STORAGE_HOST_IP": config["host_ip"], "S3_FQDN": config["s3_fqdn"]},
    )
    if Path("/etc/systemd/system/inventory-rustfs.service").is_file():
        _run("systemctl", "disable", "--now", "inventory-rustfs")
    for path in ORIGINAL:
        shutil.copy2(BACKUP / path.name, path)
    _run("systemctl", "daemon-reload")
    _run("systemctl", "enable", "--now", "inventory-minio")
    _wait_for_minio(config["s3_fqdn"], ca_pem)
    _run("systemctl", "enable", "--now", "inventory-polaris")


def _rollback(vault: str) -> None:
    config = _configuration(BACKUP / UNIT.name, vault)
    original = json.loads((BACKUP / "metadata.json").read_text(encoding="utf-8"))
    values = polaris.parse_secrets(polaris.fetch_secrets(vault, vars(rustfs_start)))
    _restore_services(config, values["ca_pem"])
    client = polaris.PolarisClient(config, values["ca_pem"])
    client_id = (polaris.STATE_DIR / "fabric-client-id").read_text(encoding="ascii").strip()
    polaris.bootstrap_catalog(client, config, values, existing_id=client_id)
    if _registrations(client) != original:
        raise RuntimeError("Original table metadata could not be verified.")
    print("Original services and five metadata references restored. Check gateway reads.")


def main() -> None:
    """Never stop services or touch storage without both confirmations."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", choices=["switch", "rollback"])
    parser.add_argument("--vault-url", required=True)
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--exclusive-lab", action="store_true", help="Dedicated demo only; all writers stopped.")
    args = parser.parse_args()
    vault = validate_vault_url(args.vault_url)
    if not args.confirm:
        print(f"Plan only: {args.action} storage on the Linux VM for {vault}. No services or data changed.")
        return
    if not args.exclusive_lab or os.name != "posix" or os.geteuid() != 0:  # pylint: disable=no-member
        parser.error("Run as root on the dedicated VM with --exclusive-lab and all writers stopped.")
    with _operation_lock():
        if args.action == "switch":
            _switch(vault)
        else:
            _rollback(vault)


if __name__ == "__main__":
    main()

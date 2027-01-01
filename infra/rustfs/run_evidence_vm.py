"""Apply, remove or inspect the v2.5 run-evidence settings on the storage VM, as root under Azure Run Command.

scripts/setup_run_evidence.py appends a main(<configuration>) call to this file and runs it on inventory-minio.
Neither the configuration nor the output contains a credential: rc reads the RustFS root credentials from the
container's own files, and the OpenID probe sends a fake, unsigned token. The only output is one STATUS line and the
completion marker, so Run Command logs cannot capture anything else.

Stages: check the systemd unit belongs to the validated lab, install the start script (apply only), create, update or
remove RustFS policies with the bundled rc, then restart RustFS when a restart is requested, the fake-token STS probe
disagrees with the expected provider state, or the container's OpenID settings differ from the expected ones (for
example a new client id), and confirm both afterwards.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from typing import Any

MARKER = "__INVENTORY_DEMO_COMPLETED__"
UNIT = "inventory-rustfs.service"
CONTAINER = "inventory-rustfs"
START_SCRIPT = Path("/usr/local/bin/inventory-rustfs-start.py")
BACKUP = Path("/var/lib/inventory-run-evidence/inventory-rustfs-start.py.before-v25")
CA_FILE = Path("/run/inventory-rustfs/files/ca.pem")
PROBE_ATTEMPTS = 20
PROBE_DELAY_SECONDS = 3
RESTART_TIMEOUT_SECONDS = 900
# Reads the root credentials inside the container, so they never appear in Run Command or docker arguments.
ALIAS = (
    'access="$(cat /run/rustfs/access_key)"\n'
    'secret="$(cat /run/rustfs/secret_key)"\n'
    'rc alias set admin "$1" --ca-bundle /run/rustfs/ca.pem --bucket-lookup path -- "$access" "$secret" >/dev/null'
)


class StageError(RuntimeError):
    """A failed stage, reported only through its fixed status token."""


def _run(args: list[str], data: str = "", timeout: int = 60) -> subprocess.CompletedProcess:
    return subprocess.run(args, input=data, text=True, capture_output=True, check=False, timeout=timeout)


def check_unit(environment: dict[str, str]) -> None:
    """The installed unit must render exactly the vault, address and hostname validated in Azure."""
    result = _run(["systemctl", "show", UNIT, "-p", "Environment", "--value"])
    actual = dict(item.split("=", 1) for item in result.stdout.split() if "=" in item)
    actual["RUSTFS_VAULT_URL"] = actual.get("RUSTFS_VAULT_URL", "").rstrip("/")
    if result.returncode or any(actual.get(key) != value for key, value in environment.items()):
        raise StageError("failed-unit")


def _write(path: Path, data: bytes, mode: int) -> None:
    path.unlink(missing_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(data)
    path.chmod(mode)


def install_start(encoded: str, digest: str) -> bool:
    """Atomically replace the start script; keep the first replaced version for a manual rollback."""
    data = base64.b64decode(encoded)
    if hashlib.sha256(data).hexdigest() != digest:
        raise StageError("failed-install")
    current = START_SCRIPT.read_bytes()
    if current == data:
        return False
    compile(data, str(START_SCRIPT), "exec")
    BACKUP.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not BACKUP.exists():
        _write(BACKUP, current, 0o600)
    temporary = START_SCRIPT.with_name(START_SCRIPT.name + ".v25-tmp")
    _write(temporary, data, 0o700)
    os.replace(temporary, START_SCRIPT)
    return True


class Rc:
    """The rc client bundled in the RustFS container, with its alias on container tmpfs."""

    def __init__(self, s3_fqdn: str) -> None:
        self.endpoint = f"https://{s3_fqdn}:9000"
        self.home = "/dev/shm/inventory-" + secrets.token_hex(12)
        self.command = ["docker", "exec", "-i", "-e", f"HOME={self.home}", CONTAINER]

    def run(self, *args: str, data: str = "") -> subprocess.CompletedProcess:
        """Run one command inside the container."""
        return _run([*self.command, *args], data)

    def __enter__(self) -> Rc:
        if self.run("mkdir", "-m", "700", self.home).returncode:
            raise StageError("failed-policy")
        if self.run("sh", "-ec", ALIAS, "alias", self.endpoint).returncode:
            self.__exit__()
            raise StageError("failed-policy")
        return self

    def __exit__(self, *_: object) -> None:
        self.run("rm", "-rf", "--", self.home)

    def _query(self, *args: str) -> Any:
        result = self.run("rc", "--json", *args)
        if result.returncode:
            raise StageError("failed-policy")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise StageError("failed-policy") from None

    def policy(self, name: str) -> Any:
        """Return a stored policy document, or None when the listing does not contain it."""
        names = self._query("admin", "policy", "list", "admin").get("policies")
        if not isinstance(names, list):
            raise StageError("failed-policy")
        if name not in names:
            return None
        stored = self._query("admin", "policy", "info", "admin", name)
        try:
            return stored["policy"]["policy"]
        except (KeyError, TypeError):
            raise StageError("failed-policy") from None

    def create(self, name: str, document: dict) -> bool:
        """Create or overwrite a policy; condition-free documents round-trip unchanged in RustFS 1.1.0."""
        if self.policy(name) == document:
            return False
        if (
            self.run("sh", "-ec", 'cat > "$HOME/policy.json"', data=json.dumps(document)).returncode
            or self.run("rc", "admin", "policy", "create", "admin", name, f"{self.home}/policy.json").returncode
            or self.policy(name) != document
        ):
            raise StageError("failed-policy")
        return True

    def remove(self, name: str) -> bool:
        """Remove a policy if it exists."""
        if self.policy(name) is None:
            return False
        if self.run("rc", "admin", "policy", "rm", "admin", name).returncode or self.policy(name) is not None:
            raise StageError("failed-policy")
        return True


def _base64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def fake_token(tenant_id: str) -> str:
    """An unsigned token from the lab tenant's v2.0 issuer with an audience no client uses."""
    header = {"alg": "RS256", "typ": "JWT", "kid": "inventory-probe"}
    payload = {
        "iss": f"https://login.microsoftonline.com/{tenant_id}/v2.0",
        "aud": "inventory-probe",
        "sub": "inventory-probe",
        "exp": 4102444800,
        "iat": 1,
    }
    parts = [json.dumps(part, separators=(",", ":")).encode() for part in (header, payload)]
    return ".".join([*map(_base64url, parts), _base64url(b"inventory-probe")])


def probe(environment: dict[str, str], tenant_id: str) -> str:
    """Classify the STS reply: a loaded Entra provider rejects the audience, none rejects the issuer."""
    host, address = environment["S3_FQDN"], environment["STORAGE_HOST_IP"]
    result = _run(
        [
            "curl",
            "--silent",
            "--noproxy",
            "*",
            "--max-time",
            "10",
            "--resolve",
            f"{host}:9000:{address}",
            "--cacert",
            str(CA_FILE),
            "--request",
            "POST",
            "--data-urlencode",
            "Action=AssumeRoleWithWebIdentity",
            "--data-urlencode",
            "Version=2011-06-15",
            "--data-urlencode",
            f"WebIdentityToken={fake_token(tenant_id)}",
            "--data-urlencode",
            "DurationSeconds=900",
            f"https://{host}:9000/",
        ],
        timeout=30,
    )
    if "<Message>token verification failed: invalid audience</Message>" in result.stdout:
        return "oidc-live"
    if "<Message>token verification failed: untrusted issuer</Message>" in result.stdout:
        return "oidc-off"
    return "oidc-unknown"


def container_openid() -> dict[str, str] | None:
    """The running container's OpenID settings (its environment holds no credentials), or None if unreadable."""
    result = _run(["docker", "inspect", "--format", "{{json .Config.Env}}", CONTAINER])
    try:
        environment = json.loads(result.stdout) if result.returncode == 0 else None
    except ValueError:
        return None
    if not isinstance(environment, list) or not all(isinstance(item, str) for item in environment):
        return None
    pairs = (item.split("=", 1) for item in environment if "=" in item)
    return {key: value for key, value in pairs if key.startswith("RUSTFS_IDENTITY_OPENID_")}


def _settle(config: dict[str, Any]) -> tuple[bool, str]:
    # The probe proves a provider for the tenant loaded; the container settings prove which client id it uses.
    state = probe(config["environment"], config["tenant_id"])
    restarted = False
    if config["restart"] or state != config["expect"] or container_openid() != config["openid"]:
        if _run(["systemctl", "restart", UNIT], timeout=RESTART_TIMEOUT_SECONDS).returncode:
            raise StageError("failed-restart")
        restarted = True
        for attempt in range(PROBE_ATTEMPTS):
            state = probe(config["environment"], config["tenant_id"])
            if state == config["expect"]:
                break
            if attempt + 1 < PROBE_ATTEMPTS:
                time.sleep(PROBE_DELAY_SECONDS)
        if container_openid() != config["openid"]:
            raise StageError("failed-openid")
    return restarted, state


def status(config: dict[str, Any]) -> str:
    """Summarize the start script, both policies and the OpenID provider without changing anything."""
    current = hashlib.sha256(START_SCRIPT.read_bytes()).hexdigest() == config["start_sha256"]
    references = config["references"]
    with Rc(config["environment"]["S3_FQDN"]) as rc:
        evidence = rc.policy("inventory-lab-run-evidence")
        reader = rc.policy("inventory-lab-reader")
    evidence_state = (
        "evidence-ok"
        if evidence == references["evidence"]
        else "evidence-none"
        if evidence is None
        else "evidence-other"
    )
    reader_state = {
        json.dumps(references["reader-v25"], sort_keys=True): "reader-v25",
        json.dumps(references["reader-v24"], sort_keys=True): "reader-v24",
    }.get(json.dumps(reader, sort_keys=True), "reader-other")
    state = probe(config["environment"], config["tenant_id"])
    return f"start-{'current' if current else 'other'}_{evidence_state}_{reader_state}_{state}"


def execute(config: dict[str, Any]) -> str:
    """Run the requested mode and return its status token."""
    stage = "unit"
    try:
        check_unit(config["environment"])
        if config["mode"] == "status":
            stage = "status"
            return status(config)
        stage = "install"
        changed = install_start(config["start_script"], config["start_sha256"]) if "start_script" in config else False
        stage = "policy"
        with Rc(config["environment"]["S3_FQDN"]) as rc:
            if any(rc.policy(name) is None for name in config["require"]):
                raise StageError("failed-policy")
            count = sum(rc.create(name, document) for name, document in config["policies"].items())
            count += sum(rc.remove(name) for name in config["remove"])
        stage = "restart"
        restarted, state = _settle(config)
    except StageError:
        raise
    except Exception:  # pylint: disable=broad-exception-caught
        raise StageError(f"failed-{stage}") from None
    return f"ok_policies-{count}_script-{int(changed)}_restart-{int(restarted)}_{state}"


def main(config: dict[str, Any]) -> None:
    """Print exactly one status line and the completion marker."""
    try:
        token = execute(config)
    except StageError as error:
        token = str(error)
    print(f"STATUS={token}\n{MARKER}")

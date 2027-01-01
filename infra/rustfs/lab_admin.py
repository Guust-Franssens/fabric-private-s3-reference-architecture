"""One-shot RustFS bootstrap, embedded in the VM command by scripts.setup_rustfs."""

from __future__ import annotations

import hashlib
import json
import re
import runpy
import secrets
import subprocess
from typing import Any

BUCKET = "fabric-inventory-demo"
# Pin the reviewed JSON documents, not their whitespace. The default inventory is from RustFS 1.1.0.
DEFAULT_POLICIES = "01eeb958bb9dbd47835f94d37986c7b659ad69e65d785f837624a67a011d6460"
POLICIES = {
    "reader": "fe9ebcd5ad1cd89cc9ab13440f01b28f85780e4c260fc6cd7ab37ae5ac241883",
    "reset": "cd907c3d7386104d7e57baa20cf432acda1ccc2eef16711175dc3e1a4d31d000",
    "polaris": "ac6b9b50fa678808922d19064639c81bbe8cf8803e370bb037bcf69cebcc349e",
}
# Policies without a static user. RustFS maps the Entra app role value inventory-lab-run-evidence to this policy
# for AssumeRoleWithWebIdentity sessions (scripts/setup_run_evidence.py enables the OpenID provider).
USERLESS_POLICIES = {
    "run-evidence": "eac25deb971923c325f7e7b938b7525991ab833a3b6e53ee14faa10407970ec3",
}


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _validate(public: dict, root: dict, users: dict) -> None:
    if not re.fullmatch(r"https://[a-z0-9.-]+:9000", public["endpoint"]) or not public["ca_pem"]:
        raise ValueError("A trusted TLS endpoint is required.")
    if set(users) != set(POLICIES) or users["reader"]["access_key"] != "inventory-reader":
        raise ValueError("Unexpected RustFS roles or reader identity.")
    if {role: _digest(policy) for role, policy in public["policies"].items()} != POLICIES | USERLESS_POLICIES:
        raise ValueError("Unexpected RustFS policy.")
    identities = [root, *users.values()]
    for identity in identities:
        if set(identity) != {"access_key", "secret_key"} or not all(
            isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-]+", value) for value in identity.values()
        ):
            raise ValueError("Invalid RustFS identity.")
    if len({identity["access_key"] for identity in identities}) != len(identities):
        raise ValueError("Duplicate access key.")
    if not public["seeds"] or not all(re.fullmatch(r"staging/[\w.-]+\.csv", key) for key in public["seeds"]):
        raise ValueError("Unexpected seed keys.")


class _Client:
    """Keep rc aliases on container tmpfs and pass credentials via Docker stdin, never Docker arguments."""

    def __init__(self, container: str) -> None:
        self.home = "/dev/shm/inventory-" + secrets.token_hex(12)
        self.command = ["docker", "exec", "-i", "-e", f"HOME={self.home}", container]

    def run(self, *args: str, data: str = "") -> str:
        """Capture all command output so it cannot reach Run Command logs."""
        return subprocess.run(
            [*self.command, *args], input=data, text=True, capture_output=True, check=True, timeout=60
        ).stdout

    def query(self, *args: str) -> dict:
        """Read a machine-formatted rc reply."""
        return json.loads(self.run("rc", "--json", *args))

    def policy(self, role: str, document: dict) -> None:
        """Create the inventory-lab-<role> policy from a reviewed document."""
        self.run("sh", "-ec", 'cat > "$HOME/policy.json"', data=json.dumps(document))
        self.run("rc", "admin", "policy", "create", "admin", f"inventory-lab-{role}", f"{self.home}/policy.json")

    def alias(self, role: str, endpoint: str, identity: dict) -> None:
        """Create a scoped user if needed and bind rc to the supplied endpoint."""
        self.run(
            "sh",
            "-ec",
            """
            read -r access
            read -r password
            if [ "$1" != admin ]; then
                rc admin user add admin -- "$access" "$password"
                rc admin policy attach admin "inventory-lab-$1" --user "$access"
            fi
            rc alias set "$@" --ca-bundle "$HOME/ca.pem" --bucket-lookup path -- "$access" "$password"
            """,
            "bootstrap",
            role,
            endpoint,
            data=f"{identity['access_key']}\n{identity['secret_key']}\n",
        )

    def require_empty(self) -> None:
        """Reject any existing buckets, identities or unexpected policies before mutation."""
        if (
            self.query("bucket", "list", "admin/") != {"items": [], "truncated": False}
            or self.query("admin", "user", "list", "admin") != {"users": []}
            or self.query("admin", "group", "list", "admin") != {"groups": []}
            or self.query("admin", "service-account", "list", "admin") != {"accounts": []}
        ):
            raise ValueError("RustFS is not empty.")
        names = self.query("admin", "policy", "list", "admin")["policies"]
        policies = {name: self.query("admin", "policy", "info", "admin", name)["policy"]["policy"] for name in names}
        if _digest(policies) != DEFAULT_POLICIES:
            raise ValueError("Unexpected RustFS policy inventory.")

    def check_access(self, seeds: dict[str, str]) -> None:
        """Check reader discovery and content, versioning, and scoped Iceberg listing."""
        if [row["key"] for row in self.query("bucket", "list", "reader/")["items"]] != [BUCKET]:
            raise ValueError("Reader bucket discovery failed.")
        for key, body in seeds.items():
            if self.run("rc", "object", "show", f"reader/{BUCKET}/{key}") != body:
                raise ValueError("Reader seed verification failed.")
        # rc version info issues an unscoped HEAD first, which the list-only reset identity cannot perform.
        if self.query("bucket", "version", "info", f"admin/{BUCKET}")["status"] != "Not configured":
            raise ValueError("Expected an unversioned bucket.")
        for role in ("reset", "polaris"):
            if self.query("bucket", "list", f"{role}/{BUCKET}/iceberg/") != {"items": [], "truncated": False}:
                raise ValueError("Expected an empty Iceberg prefix.")


def provision(container: str, public: dict, root: dict, users: dict) -> None:
    """Bootstrap an empty container using bundled rc.

    public holds endpoint URL, ca_pem, seeds (staging/*.csv keys to text), and parsed policies by role.
    root and users[role] hold access_key and secret_key. Roles: reader (inventory-reader), reset, polaris.
    """
    _validate(public, root, users)
    client = _Client(container)
    client.run("mkdir", "-m", "700", client.home)
    try:
        client.run("sh", "-ec", 'cat > "$HOME/ca.pem"', data=public["ca_pem"])
        client.alias("admin", public["endpoint"], root)
        client.require_empty()
        client.run("rc", "bucket", "create", f"admin/{BUCKET}")
        for role in USERLESS_POLICIES:
            client.policy(role, public["policies"][role])
            # Condition-free documents round-trip unchanged in RustFS 1.1.0, so an exact comparison is safe here.
            stored = client.query("admin", "policy", "info", "admin", f"inventory-lab-{role}")["policy"]["policy"]
            if stored != public["policies"][role]:
                raise ValueError("RustFS stored an unexpected user-less policy.")
        for role, identity in users.items():
            client.policy(role, public["policies"][role])
            client.alias(role, public["endpoint"], identity)
        for key, body in public["seeds"].items():
            client.run("rc", "pipe", f"admin/{BUCKET}/{key}", data=body)
        client.check_access(public["seeds"])
    finally:
        client.run("rm", "-rf", "--", client.home)


def from_vault(vault: str, public: dict) -> None:
    """Resolve secrets locally on the lab VM; no credentials are supplied by Run Command."""
    if not re.fullmatch(r"https://[a-z0-9.-]+:9000", public["endpoint"]) or len(public["seeds"]) != 2:
        raise ValueError("Expected the dedicated TLS endpoint and two synthetic seeds.")
    startup = runpy.run_path("/usr/local/bin/inventory-rustfs-start.py")
    headers = {"Authorization": "Bearer " + startup["_token"]()}

    def secret(name: str) -> str:
        url = f"https://{vault}.vault.azure.net/secrets/{name}?api-version=7.4"
        return startup["_read_json"](url, headers)["value"]

    root = {"access_key": secret("rustfs-root-user"), "secret_key": secret("rustfs-root-password")}
    users = {
        "reader": {"access_key": "inventory-reader", "secret_key": secret("inventory-s3-reader-secret-key")},
        "reset": json.loads(secret("inventory-s3-reset")),
        "polaris": json.loads(secret("polaris-storage-identity")),
    }
    provision("inventory-rustfs", public, root, users)

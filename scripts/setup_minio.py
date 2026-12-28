"""
purpose: Plan or run private MinIO demo setup on the dedicated lab VM.
usage:   python -m scripts.setup_minio --config <path> --ca-bundle <path> --seeds <directory>
         [--confirm --exclusive-lab --vault-tunnel-port <port>]
         python -m scripts.setup_minio --config <path> --ca-bundle <path> --polaris
         [--confirm --exclusive-lab --vault-tunnel-port <port>]
         python -m scripts.setup_minio --config <path> --ca-bundle <path> --upgrade-reader
         [--confirm --exclusive-lab --vault-tunnel-port <port>]
Seeds must be the exact exports generated from data/inventory/source_snapshot.json.
Confirmed setup requires a user-opened loopback SSH tunnel to the lab vault.
"""

from __future__ import annotations

import argparse
import base64
import csv
import io
import json
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

from scripts.bind_notebook import ROOT, _safe_output, public_ca
from scripts.build_inventory_raw_dumps import RAW_FIELDS, raw_rows
from scripts.deploy_lab import (
    Lab,
    OWNER,
    _az as _raw_az,
    _read_state,
    _state_lock,
    _write_state,
    load_lab,
)
from scripts.provision_minio import (
    POLARIS_REALM,
    POLARIS_SECRET_NAMES,
    SECRET_NAMES,
    _lab_vault,
    _vault_request as _raw_vault_request,
)

READER_ID = "inventory-reader"
READER_SECRET = "inventory-s3-reader-secret-key"
ROLE_SECRETS = {"reader": READER_SECRET, "writer": "inventory-s3-writer", "reset": "inventory-s3-reset"}
ROLES = tuple(ROLE_SECRETS)
MARKER = "__INVENTORY_DEMO_COMPLETED__"
POLARIS_CLIENT_PREFIX = "POLARIS_FABRIC_CLIENT_ID="
POLARIS_PRINCIPAL_SECRET = "polaris-fabric-principal"
POLARIS_CATALOG = "inventory_v2"
POLARIS_SCOPE = "PRINCIPAL_ROLE:inventory_fabric_writer"


class SafeOperationError(RuntimeError):
    """A fixed, secret-free diagnostic from an external operation."""


class SafeArgumentParser(argparse.ArgumentParser):
    """Avoid printing untrusted argument values in parse errors."""

    def error(self, message: str) -> None:
        raise ValueError("Invalid command-line arguments.") from None


def _encoded(value: Any) -> str:
    return base64.b64encode(json.dumps(value, separators=(",", ":")).encode("utf-8")).decode("ascii")


def _az(lab: Lab, *arguments: str) -> Any:
    try:
        return _raw_az(lab, *arguments)
    except Exception:  # pylint: disable=broad-exception-caught
        operation = arguments[0] if arguments and arguments[0] in ("vm", "account") else "request"
        raise SafeOperationError(f"Azure CLI {operation} operation failed; inspect before retrying.") from None


def _validate_tunnel_port(port: Any) -> int:
    if type(port) is not int or not 1 <= port <= 65535:  # pylint: disable=unidiomatic-typecheck
        raise ValueError("A local vault tunnel port from 1 to 65535 is required.")
    return port


def _vault_request(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    vault: str, token: str, method: str, path: str, value: str | None = None, *, tunnel_port: int
) -> Any:
    try:
        return _raw_vault_request(vault, token, method, path, value, tunnel_port=_validate_tunnel_port(tunnel_port))
    except Exception:  # pylint: disable=broad-exception-caught
        operation = method if method in ("GET", "PUT") else "request"
        raise SafeOperationError(f"Key Vault {operation} operation failed; inspect before retrying.") from None


def _seeds(seed_dir: Path) -> dict[str, str]:
    # Accept only the deterministic exports of the checked-in synthetic snapshot.
    source = json.loads((ROOT / "data" / "inventory" / "source_snapshot.json").read_text(encoding="utf-8"))
    day, rows = raw_rows(source)
    groups = [[row for row in rows if row["site_id"] <= 3], [row for row in rows if row["site_id"] >= 4]]
    groups[0].append(dict(rows[0]))
    groups[1].append(dict(rows[-1], on_hand_units="not-a-quantity"))
    expected = {}
    for index, group in enumerate(groups, 1):
        output = io.StringIO(newline="")
        writer = csv.DictWriter(output, fieldnames=RAW_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(group)
        expected[f"inventory_stock_{day:%Y%m%d}_000000_{index:03d}.csv"] = output.getvalue()
    paths = sorted(seed_dir.glob("*.csv"))
    if {path.name for path in paths} != set(expected) or any(path.is_symlink() or not path.is_file() for path in paths):
        raise ValueError("Seed files must be the two exports of the checked-in synthetic snapshot.")
    for path in paths:
        if path.read_bytes() != expected[path.name].encode("utf-8"):
            raise ValueError("Seed contents must match the checked-in synthetic snapshot exports.")
    return {f"staging/{name}": contents for name, contents in expected.items()}


def _public_inputs(lab: Lab, ca_path: Path, seed_dir: Path) -> tuple[dict[str, Any], dict[str, str]]:
    ca = public_ca(ca_path.read_text(encoding="ascii"))
    seeds = _seeds(seed_dir)
    policies = {}
    for role in ROLES:
        policy = ROOT / "infra" / "minio" / f"{role}-policy.json"
        policies[role] = json.loads(policy.read_text(encoding="utf-8"))
    sources = {
        name: (ROOT / "infra" / "minio" / name).read_text(encoding="utf-8")
        for name in ("lab_admin.go", "go.mod", "go.sum")
    }
    return {
        "endpoint": f"{lab.s3_fqdn}:9000",
        "ca_pem": ca,
        "policies": policies,
        "seeds": seeds,
    }, sources


def _owned_vm(lab: Lab, state: dict[str, Any]) -> str:
    outputs = state.get("outputs")
    item = outputs.get("minioVmName") if isinstance(outputs, dict) else None
    name = item.get("value") if isinstance(item, dict) else None
    if name != "inventory-minio" or state.get("minio_secrets_provisioned") is not True:
        raise ValueError("The recorded MinIO VM or provisioned root secrets are missing.")
    vm = _az(lab, "vm", "show", "--resource-group", lab.resource_group, "--name", name)
    expected = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    expected += f"/providers/Microsoft.Compute/virtualMachines/{name}"
    tags = vm.get("tags") if isinstance(vm, dict) else None
    if (
        not isinstance(vm, dict)
        or str(vm.get("id", "")).lower() != expected.lower()
        or not isinstance(tags, dict)
        or tags.get("managedBy") != OWNER
        or tags.get("labId") != lab.lab_id
    ):
        raise ValueError("The selected VM is not the recorded, owned lab VM.")
    return name


def _status_metadata_ok(item: dict[str, Any]) -> bool:
    # Unknown or localized labels cannot safely corroborate a successful code.
    label = item.get("displayStatus")
    return ("level" not in item or item["level"] == "Info") and (
        "displayStatus" not in item or (isinstance(label, str) and label.strip().casefold() == "provisioning succeeded")
    )


def _run_vm(lab: Lab, name: str, script: str, *, value_prefix: str | None = None) -> str | None:
    path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".sh",
            prefix="inventory-run-",
            dir=lab.state_path.parent,
            delete=False,
            newline="\n",
        ) as stream:
            path = Path(stream.name)
            stream.write(script)
        result = _az(
            lab,
            "vm",
            "run-command",
            "invoke",
            "--resource-group",
            lab.resource_group,
            "--name",
            name,
            "--command-id",
            "RunShellScript",
            "--scripts",
            f"@{path}",
        )
    finally:
        if path is not None:
            path.unlink(missing_ok=True)
    values = result.get("value") if isinstance(result, dict) else None
    if (
        not isinstance(values, list)
        or not values
        or any(not isinstance(item, dict) or not isinstance(item.get("message"), str) for item in values)
    ):
        raise RuntimeError("The VM command status was unsuccessful or unknown; inspect the VM before retrying.")
    if any(not _status_metadata_ok(item) for item in values):
        raise RuntimeError("The VM command status was unsuccessful or ambiguous; inspect the VM before retrying.")
    envelope = len(values) == 1 and values[0].get("code") == "ProvisioningState/succeeded"
    if envelope:
        message = values[0]["message"]
    else:
        stdout = [item["message"] for item in values if item.get("code") == "ComponentStatus/StdOut/succeeded"]
        stderr = [item["message"] for item in values if item.get("code") == "ComponentStatus/StdErr/succeeded"]
        if len(values) != 2 or len(stdout) != 1 or len(stderr) != 1:
            raise RuntimeError("The VM command status was unsuccessful or ambiguous; inspect the VM before retrying.")
        if stderr[0].strip():
            raise RuntimeError("The VM command reported diagnostics; inspect the VM before retrying.")
        message = stdout[0]
    lines = message.splitlines()
    headers = [
        (index, line.strip())
        for index, line in enumerate(lines)
        if line.strip().startswith(("[stdout", "[stderr")) or (line.strip().startswith("[") and "]" in line)
    ]
    if headers or envelope:
        prefix = [line.strip() for line in lines[: headers[0][0]] if line.strip()] if headers else []
        if (
            len(headers) != 2
            or headers[0][1] != "[stdout]"
            or headers[1][1] != "[stderr]"
            or (prefix != ["Enable succeeded:"] if envelope else prefix not in ([], ["Enable succeeded:"]))
            or any(line.strip() for line in lines[headers[1][0] + 1 :])
        ):
            raise RuntimeError("The VM output sections were ambiguous; inspect the VM before retrying.")
        lines = lines[headers[0][0] + 1 : headers[1][0]]
    return _vm_value([line for line in lines if line.strip()], value_prefix)


def _vm_value(content: list[str], value_prefix: str | None) -> str | None:
    """Accept only the marker, or one validated identifier line followed by the marker."""
    if value_prefix is None:
        if content != [MARKER]:
            raise RuntimeError("The VM command output was unexpected; inspect the VM before retrying.")
        return None
    if (
        len(content) != 2
        or content[1] != MARKER
        or not content[0].startswith(value_prefix)
        or re.fullmatch(r"[A-Za-z0-9_-]{8,128}", content[0][len(value_prefix) :]) is None
    ):
        raise RuntimeError("The VM command output was unexpected; inspect the VM before retrying.")
    return content[0][len(value_prefix) :]


def _ready_script(lab: Lab, ca: str) -> str:
    data = _encoded({"ca": ca, "url": f"https://{lab.s3_fqdn}:9000/minio/health/ready"})
    return f"""#!/bin/sh
set -eu
timeout 900 cloud-init status --wait >/dev/null 2>&1
test -x /usr/local/bin/minio
systemctl start --no-block inventory-minio.service >/dev/null 2>&1
python3 - <<'PY'
import base64, json, ssl, sys, time, urllib.error, urllib.request
data = json.loads(base64.b64decode("{data}"))
context = ssl.create_default_context(cadata=data["ca"])
opener = urllib.request.build_opener(urllib.request.ProxyHandler({{}}), urllib.request.HTTPSHandler(context=context))
for attempt in range(60):
    try:
        with opener.open(data["url"], timeout=10) as response:
            if response.status == 200:
                break
    except (OSError, urllib.error.URLError):
        time.sleep(10)
else:
    print("MinIO TLS health did not become ready.", file=sys.stderr)
    sys.exit(1)
PY
printf '%s\\n' '{MARKER}'
"""


def _setup_script(vault: str, public: dict[str, Any], sources: dict[str, str]) -> str:
    data = _encoded(
        {"vault": vault, "public": public, "sources": sources, "secrets": ROLE_SECRETS, "reader": READER_ID}
    )
    return f"""#!/bin/sh
set -eu
umask 077
mkdir -m 700 /tmp/inventory-demo-admin
cleanup() {{
    rm -f -- /tmp/inventory-demo-admin/lab_admin.go /tmp/inventory-demo-admin/go.mod /tmp/inventory-demo-admin/go.sum /tmp/inventory-demo-admin/lab-admin
    rmdir -- /tmp/inventory-demo-admin
}}
trap cleanup EXIT
if python3 - <<'PY' >/dev/null 2>&1
import base64, json, os, runpy, subprocess, sys
from pathlib import Path
data = json.loads(base64.b64decode("{data}"))
work = Path("/tmp/inventory-demo-admin")
for name in ("lab_admin.go", "go.mod", "go.sum"):
    (work / name).write_text(data["sources"][name], encoding="utf-8")
env = os.environ.copy()
env["GOTOOLCHAIN"] = "auto"
env["GOWORK"] = "off"
env["GOPATH"] = "/var/cache/inventory-minio-go"
env["GOCACHE"] = "/var/cache/inventory-minio-build"
subprocess.run(["go", "build", "-mod=readonly", "-o", "lab-admin", "lab_admin.go"],
               cwd=work, env=env, check=True, timeout=900, capture_output=True)
startup = runpy.run_path("/usr/local/bin/inventory-minio-start.py")
token = startup["_token"]()
def secret(name):
    response = startup["_read_json"](
        "https://" + data["vault"] + ".vault.azure.net/secrets/" + name + "?api-version=7.4",
        {{"Authorization": "Bearer " + token}})
    value = response.get("value")
    if not isinstance(value, str) or not value:
        raise ValueError("A required vault secret is empty.")
    return value
users = {{}}
for role, name in data["secrets"].items():
    if role == "reader":
        users[role] = {{"access_key": data["reader"], "secret_key": secret(name)}}
        continue
    value = json.loads(secret(name))
    expected = {{"access_key", "secret_key", "region", "endpoint_url"}} if role == "writer" else {{"access_key", "secret_key"}}
    if set(value) != expected:
        raise ValueError("A scoped identity has an invalid shape.")
    if role == "writer" and (value["region"] != "us-east-1" or value["endpoint_url"] != "https://" + data["public"]["endpoint"]):
        raise ValueError("The writer target does not match the dedicated endpoint.")
    users[role] = {{"access_key": value["access_key"], "secret_key": value["secret_key"]}}
payload = data["public"] | {{
    "root": {{"access_key": secret("minio-root-user"), "secret_key": secret("minio-root-password")}},
    "users": users,
}}
result = subprocess.run([str(work / "lab-admin"), "--confirm"], input=json.dumps(payload),
                        text=True, capture_output=True, timeout=300)
if result.returncode:
    sys.exit(1)
PY
then
    :
else
    printf '%s\\n' 'Private VM setup failed; inspect the dedicated bucket and identities before retrying.' >&2
    exit 1
fi
trap - EXIT
cleanup
printf '%s\\n' '{MARKER}'
"""


def _check_deleted_secrets(vault: str, token: str, tunnel_port: int) -> None:
    # Key Vault can return an empty page with a continuation even when no secrets are deleted.
    path = "deletedsecrets"
    for _ in range(10):
        page = _vault_request(vault, token, "GET", path, tunnel_port=tunnel_port)
        if not isinstance(page, dict) or page.get("value") != []:
            raise ValueError("The dedicated vault contains deleted secrets or an invalid inventory.")
        if page.get("nextLink") is None:
            return
        link = urlsplit(page["nextLink"])
        if (
            link.scheme != "https"
            or link.netloc not in {f"{vault}.vault.azure.net", f"{vault}.vault.azure.net:443"}
            or link.path != "/deletedsecrets"
            or link.fragment
        ):
            raise ValueError("Invalid Key Vault deleted-secret continuation.")
        query = parse_qs(link.query, strict_parsing=True, keep_blank_values=True)
        cursor = query.pop("$skiptoken", [])
        if query != {"api-version": ["7.4"]} or len(cursor) != 1 or not cursor[0]:
            raise ValueError("Invalid Key Vault deleted-secret cursor.")
        path = "deletedsecrets?" + urlencode({"$skiptoken": cursor[0]}, safe="$")
    raise ValueError("Incomplete Key Vault deleted-secret inventory.")


def _vault_names(vault: str, token: str, tunnel_port: int) -> set[str]:
    live = _vault_request(vault, token, "GET", "secrets", tunnel_port=tunnel_port)
    if not isinstance(live, dict):
        raise RuntimeError("Key Vault returned an invalid secret inventory.")
    rows = live.get("value")
    if not isinstance(rows, list) or live.get("nextLink") is not None:
        raise RuntimeError("Key Vault returned an incomplete secret inventory.")
    names = set()
    for row in rows:
        identifier = row.get("id") if isinstance(row, dict) else None
        parsed = urlsplit(identifier) if isinstance(identifier, str) else None
        parts = parsed.path.strip("/").split("/") if parsed else []
        if not parsed or parsed.scheme != "https" or parsed.hostname != f"{vault}.vault.azure.net" or len(parts) != 2:
            raise RuntimeError("Key Vault returned an invalid secret identifier.")
        if parts[0] != "secrets" or parts[1] in names:
            raise RuntimeError("Key Vault returned an invalid secret inventory.")
        names.add(parts[1])
    _check_deleted_secrets(vault, token, tunnel_port)
    return names


def _clean_vault(
    vault: str, token: str, tunnel_port: int, *, identities_expected: bool = False, polaris_expected: bool = False
) -> None:
    expected_names = set(SECRET_NAMES)
    if identities_expected:
        expected_names.update(ROLE_SECRETS.values())
    if polaris_expected:
        expected_names.update(POLARIS_SECRET_NAMES)
    if _vault_names(vault, token, tunnel_port) != expected_names:
        raise ValueError("The dedicated vault contains unexpected live or deleted secrets.")


def _clean_vault_for_state(
    vault: str, token: str, tunnel_port: int, state: dict[str, Any], *, identities_expected: bool = False
) -> None:
    if state.get("polaris_secrets_provisioned") is True:
        _clean_vault(vault, token, tunnel_port, identities_expected=identities_expected, polaris_expected=True)
    elif identities_expected:
        _clean_vault(vault, token, tunnel_port, identities_expected=True)
    else:
        _clean_vault(vault, token, tunnel_port)


def _identity_values(endpoint: str) -> dict[str, str]:
    # Fabric supplies the access key ID separately and resolves the entire vault value as the password.
    identities = {READER_SECRET: secrets.token_urlsafe(30)}
    access_keys = {READER_ID}
    for role in ("writer", "reset"):
        access = secrets.token_hex(10)
        if access in access_keys:
            raise RuntimeError("Generated access keys unexpectedly collided.")
        access_keys.add(access)
        value = {"access_key": access, "secret_key": secrets.token_urlsafe(30)}
        if role == "writer":
            value.update(region="us-east-1", endpoint_url=f"https://{endpoint}")
        identities[ROLE_SECRETS[role]] = json.dumps(value, separators=(",", ":"))
    return identities


def _reader_script(lab: Lab, vault: str, ca: str) -> str:
    """Use the installed MinIO client and VM identity; no secrets travel in Run Command."""
    policy = json.loads((ROOT / "infra" / "minio" / "reader-policy.json").read_text(encoding="utf-8"))
    data = _encoded({"host": lab.s3_fqdn, "vault": vault, "ca": ca, "policy": policy})
    return f"""#!/bin/sh
set -eu
umask 077
python3 - <<'PY' >/dev/null 2>&1
import base64, json, runpy, subprocess, tempfile
from pathlib import Path
from urllib.parse import quote
data = json.loads(base64.b64decode("{data}"))
startup = runpy.run_path("/usr/local/bin/inventory-minio-start.py")
headers = {{"Authorization": "Bearer " + startup["_token"]()}}
def secret(name):
    url = "https://" + data["vault"] + ".vault.azure.net/secrets/" + name + "?api-version=7.4"
    return startup["_read_json"](url, headers)["value"]
def host(user, password):
    return "https://" + quote(user, safe="") + ":" + quote(password, safe="") + "@" + data["host"] + ":9000"
with tempfile.TemporaryDirectory(dir="/run") as directory:
    ca = Path(directory) / "certs" / "CAs" / "ca.pem"
    ca.parent.mkdir(parents=True)
    ca.write_text(data["ca"], encoding="ascii")
    env = {{"HOME": directory, "SSL_CERT_FILE": str(ca),
           "MC_HOST_inventory": host(secret("minio-root-user"), secret("minio-root-password"))}}
    def mc(*args, stdin=None):
        return subprocess.run(["/usr/local/bin/mc", "--config-dir", directory, "--json", *args],
            input=stdin, text=True, env=env, capture_output=True, check=True, timeout=30).stdout
    users = [json.loads(line)["accessKey"] for line in mc("admin", "user", "list", "inventory").splitlines()]
    if "{READER_ID}" in users or json.loads(secret("inventory-s3-reader"))["access_key"] not in users:
        raise ValueError("Unexpected reader inventory")
    path = Path(directory) / "policy.json"
    mc("admin", "policy", "info", "inventory", "inventory-lab-reader", "--policy-file", str(path))
    def normalize(policy):
        for statement in policy["Statement"]:
            for key in ("Action", "Resource"):
                values = statement[key]
                statement[key] = sorted(values) if isinstance(values, list) else [values]
        return policy
    if normalize(json.loads(path.read_text())) != normalize(data["policy"]):
        raise ValueError("Unexpected reader policy")
    password = secret("{READER_SECRET}")
    mc("admin", "user", "add", "inventory", "{READER_ID}", stdin=password + "\\n")
    mc("admin", "policy", "attach", "inventory", "inventory-lab-reader", "--user", "{READER_ID}")
    env["MC_HOST_inventory"] = host("{READER_ID}", password)
    if not mc("ls", "inventory/fabric-inventory-demo/staging/").strip():
        raise ValueError("No staging files")
PY
printf '%s\\n' '{MARKER}'
"""


def upgrade_reader(lab: Lab, ca: str, tunnel_port: int) -> None:
    """Add a reference-ready reader to an existing v2 lab without touching its rollback identity."""
    _validate_tunnel_port(tunnel_port)
    with _state_lock(lab):
        state = _read_state(lab)
        if not (state.get("minio_setup_complete") is True and state.get("polaris_setup_complete") is True):
            raise ValueError("Reader upgrade requires a completed Polaris lab.")
        if "reader_upgrade_attempted" in state:
            raise ValueError("Inspect the previous reader upgrade before making further changes.")
        vault = _lab_vault(lab, state)
        name = _owned_vm(lab, state)
        token = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")["accessToken"]
        expected = {
            *SECRET_NAMES,
            *POLARIS_SECRET_NAMES,
            POLARIS_PRINCIPAL_SECRET,
            "inventory-s3-reader",
            ROLE_SECRETS["writer"],
            ROLE_SECRETS["reset"],
        }
        if _vault_names(vault, token, tunnel_port) != expected:
            raise ValueError("Expected the original v2.0 vault without a new reader secret.")
        script = _reader_script(lab, vault, ca)
        state["reader_upgrade_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        _vault_request(
            vault, token, "PUT", f"secrets/{READER_SECRET}", secrets.token_urlsafe(30), tunnel_port=tunnel_port
        )
        _run_vm(lab, name, script)
        state["reader_upgrade_complete"] = True
        _write_state(_safe_output(lab.state_path), state)


def apply(
    lab: Lab, public: dict[str, Any], sources: dict[str, str], tunnel_port: int, *, retry_inspected_setup: bool = False
) -> None:
    """Apply once to the owned lab; preserve a record before every ambiguous write."""
    _validate_tunnel_port(tunnel_port)
    with _state_lock(lab):
        state = _read_state(lab)
        if bool(state.get("polaris_secrets_attempted")) != bool(state.get("polaris_secrets_provisioned")):
            raise ValueError("A Polaris secret attempt is incomplete; inspect the vault before MinIO setup.")
        try:
            vault = _lab_vault(lab, state)
        except Exception:  # pylint: disable=broad-exception-caught
            raise SafeOperationError("Lab vault verification failed; inspect before retrying.") from None
        name = _owned_vm(lab, state)
        if retry_inspected_setup:
            required = (
                "minio_service_ready",
                "minio_identity_attempted",
                "minio_identities_provisioned",
                "minio_setup_attempted",
            )
            if (
                any(state.get(key) is not True for key in required)
                or state.get("minio_setup_complete") is True
                or "minio_recovery_attempted" in state
            ):
                raise ValueError("The recorded setup is not eligible for an inspected retry.")
            credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
            token = credential.get("accessToken") if isinstance(credential, dict) else None
            if not isinstance(token, str) or not token:
                raise RuntimeError("Azure CLI did not return a Key Vault access token.")
            _clean_vault_for_state(vault, token, tunnel_port, state, identities_expected=True)
            state["minio_recovery_attempted"] = True
            _write_state(_safe_output(lab.state_path), state)
            _run_vm(lab, name, _setup_script(vault, public, sources))
            state["minio_setup_complete"] = True
            _write_state(_safe_output(lab.state_path), state)
            return
        if state.get("minio_setup_attempted") or state.get("minio_identity_attempted"):
            raise ValueError("A previous identity setup was attempted; inspect the lab before any recovery.")
        if state.get("minio_readiness_attempted") and not state.get("minio_service_ready"):
            raise ValueError("A previous service readiness attempt has an unknown outcome; inspect the VM.")
        if not state.get("minio_service_ready"):
            state["minio_readiness_attempted"] = True
            _write_state(_safe_output(lab.state_path), state)
            _run_vm(lab, name, _ready_script(lab, public["ca_pem"]))
            state["minio_service_ready"] = True
            _write_state(_safe_output(lab.state_path), state)
        credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
        token = credential.get("accessToken") if isinstance(credential, dict) else None
        if not isinstance(token, str) or not token:
            raise RuntimeError("Azure CLI did not return a Key Vault access token.")
        _clean_vault_for_state(vault, token, tunnel_port, state)
        values = _identity_values(public["endpoint"])
        state["minio_identity_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        for secret_name, value in values.items():
            _vault_request(vault, token, "PUT", f"secrets/{secret_name}", value, tunnel_port=tunnel_port)
        state["minio_identities_provisioned"] = True
        state["minio_setup_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        _run_vm(lab, name, _setup_script(vault, public, sources))
        state["minio_setup_complete"] = True
        _write_state(_safe_output(lab.state_path), state)


def _polaris_script(lab: Lab, ca: str) -> str:
    data = _encoded({"ca": ca, "host": lab.polaris_fqdn, "realm": POLARIS_REALM})
    return f"""#!/bin/sh
set -eu
timeout 900 cloud-init status --wait >/dev/null 2>&1
systemctl enable inventory-polaris.service >/dev/null 2>&1
systemctl start inventory-polaris.service >/dev/null 2>&1
python3 - <<'PY'
import base64, http.client, json, re, ssl, sys
data = json.loads(base64.b64decode("{data}"))
context = ssl.create_default_context(cadata=data["ca"])
connection = http.client.HTTPSConnection(data["host"], 8181, timeout=30, context=context)
connection.request("GET", "/api/management/v1/catalogs", headers={{"Polaris-Realm": data["realm"]}})
if connection.getresponse().status != 401:
    print("Polaris TLS endpoint did not require authentication.", file=sys.stderr)
    sys.exit(1)
client_id = open("/var/lib/inventory-polaris/fabric-client-id", encoding="ascii").read().strip()
if not re.fullmatch(r"[A-Za-z0-9_-]{{8,128}}", client_id):
    sys.exit(1)
print("{POLARIS_CLIENT_PREFIX}" + client_id)
PY
printf '%s\\n' '{MARKER}'
"""


def _polaris_vault_ready(vault: str, token: str, tunnel_port: int) -> None:
    live = _vault_request(vault, token, "GET", "secrets", tunnel_port=tunnel_port)
    rows = live.get("value") if isinstance(live, dict) else None
    if not isinstance(rows, list) or live.get("nextLink") is not None:
        raise RuntimeError("Key Vault returned an incomplete secret inventory.")
    names = {
        row["id"].rstrip("/").rsplit("/", 1)[-1]
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("id"), str)
    }
    if len(names) != len(rows) or not set(POLARIS_SECRET_NAMES) <= names or POLARIS_PRINCIPAL_SECRET in names:
        raise ValueError("The dedicated vault does not hold exactly the expected Polaris inputs.")


def apply_polaris(lab: Lab, ca: str, tunnel_port: int) -> None:
    """Start Polaris once on the owned VM and publish the Fabric principal secret to the lab vault."""
    _validate_tunnel_port(tunnel_port)
    if lab.polaris_fqdn is None:
        raise ValueError("The lab configuration has no polaris_fqdn; Polaris is disabled.")
    with _state_lock(lab):
        state = _read_state(lab)
        try:
            vault = _lab_vault(lab, state)
        except Exception:  # pylint: disable=broad-exception-caught
            raise SafeOperationError("Lab vault verification failed; inspect before retrying.") from None
        name = _owned_vm(lab, state)
        if state.get("minio_setup_complete") is not True or state.get("polaris_secrets_provisioned") is not True:
            raise ValueError("MinIO setup and Polaris secret provisioning must complete first.")
        if state.get("polaris_setup_attempted"):
            raise ValueError("A previous Polaris setup was attempted; inspect the VM and vault before any recovery.")
        credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
        token = credential.get("accessToken") if isinstance(credential, dict) else None
        if not isinstance(token, str) or not token:
            raise RuntimeError("Azure CLI did not return a Key Vault access token.")
        _polaris_vault_ready(vault, token, tunnel_port)
        state["polaris_setup_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        client_id = _run_vm(lab, name, _polaris_script(lab, ca), value_prefix=POLARIS_CLIENT_PREFIX)
        secret = _vault_request(vault, token, "GET", "secrets/polaris-fabric-client-secret", tunnel_port=tunnel_port)
        client_secret = secret.get("value") if isinstance(secret, dict) else None
        if not isinstance(client_secret, str) or not client_secret:
            raise RuntimeError("The Fabric principal secret is missing from the vault.")
        principal = {
            "realm": POLARIS_REALM,
            "catalog": POLARIS_CATALOG,
            "uri": f"https://{lab.polaris_fqdn}:8181/api/catalog",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": POLARIS_SCOPE,
        }
        _vault_request(
            vault,
            token,
            "PUT",
            f"secrets/{POLARIS_PRINCIPAL_SECRET}",
            json.dumps(principal, separators=(",", ":")),
            tunnel_port=tunnel_port,
        )
        state["polaris_fabric_client_id"] = client_id
        state["polaris_setup_complete"] = True
        _write_state(_safe_output(lab.state_path), state)


def _worker_entry(payload: dict[str, Any]) -> None:
    tunnel_port = _validate_tunnel_port(payload.get("vault_tunnel_port"))
    lab = load_lab(_safe_output(Path(payload["config"])))
    if payload.get("polaris") is True or payload.get("upgrade_reader") is True:
        operation = upgrade_reader if payload.get("upgrade_reader") is True else apply_polaris
        operation(lab, public_ca(Path(payload["ca"]).read_text(encoding="ascii")), tunnel_port)
        return
    public, sources = _public_inputs(lab, Path(payload["ca"]), Path(payload["seeds"]))
    if payload.get("retry_inspected_setup") is True:
        apply(lab, public, sources, tunnel_port, retry_inspected_setup=True)
    else:
        apply(lab, public, sources, tunnel_port)


def _worker_command() -> list[str]:
    code = """\
import contextlib, io, json, runpy, sys
try:
    output, diagnostics = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(diagnostics):
        payload = json.load(sys.stdin)
        runpy.run_path(sys.argv[1], run_name='minio_worker')['_worker_entry'](payload)
    if output.getvalue() or diagnostics.getvalue():
        raise RuntimeError('Unexpected worker output')
    sys.stdout.write(payload['nonce'])
except (Exception, SystemExit):
    sys.stderr.write('Lab setup failed or is ambiguous; inspect the lab before retrying.\\n')
    sys.exit(1)
"""
    return [sys.executable, "-B", "-c", code, str(Path(__file__).resolve())]


def _run_worker(payload: dict[str, Any]) -> bool:
    nonce = secrets.token_hex(32)
    result = subprocess.run(
        _worker_command(),
        input=json.dumps(payload | {"nonce": nonce}).encode("utf-8"),
        capture_output=True,
        check=False,
        cwd=ROOT,
    )
    return result.returncode == 0 and result.stdout == nonce.encode("ascii") and not result.stderr


def _validate_mode(args: argparse.Namespace, lab: Lab) -> None:
    """Validate local inputs for the selected setup mode before any Azure call."""
    if args.polaris or args.upgrade_reader:
        if args.seeds is not None or args.retry_inspected_setup or lab.polaris_fqdn is None:
            raise ValueError("This mode takes no seeds or retry option and needs polaris_fqdn.")
        public_ca(args.ca_bundle.read_text(encoding="ascii"))
        return
    if args.seeds is None:
        raise ValueError("MinIO setup requires --seeds.")
    _public_inputs(lab, args.ca_bundle, args.seeds)


def _plan_message(args: argparse.Namespace) -> str:
    if args.upgrade_reader:
        return f"Plan only: add {READER_ID} and {READER_SECRET}; retain the old reader. No Azure or Fabric calls."
    if args.polaris:
        return "Plan only: start Polaris and publish its Fabric principal secret; no Azure calls."
    if args.retry_inspected_setup:
        return "Plan only: retry an inspected setup using existing identities; no Azure calls."
    return "Plan only: start MinIO, provision scoped identities and seed two CSVs; no Azure calls."


def main(argv: list[str] | None = None) -> int:
    """Print a plan unless both explicit confirmation and exclusivity are provided."""
    parser = SafeArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--ca-bundle", type=Path, required=True)
    parser.add_argument("--seeds", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--polaris", action="store_true", help="Start Polaris and publish its Fabric principal.")
    modes.add_argument("--upgrade-reader", action="store_true", help="Add the v2.1 gateway reader to a v2.0 lab.")
    parser.add_argument("--vault-tunnel-port", type=int)
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--exclusive-lab", action="store_true")
    parser.add_argument(
        "--retry-inspected-setup",
        action="store_true",
        help="After inspecting a prior failure, reuse recorded identities and retry the guarded setup once.",
    )
    stage = "Input validation"
    try:
        try:
            args = parser.parse_args(argv)
        except SystemExit as exc:
            if exc.code == 0:
                return 0
            raise
        if args.confirm or args.vault_tunnel_port is not None:
            _validate_tunnel_port(args.vault_tunnel_port)
        lab = load_lab(_safe_output(args.config))
        _validate_mode(args, lab)
        if not args.confirm:
            print(_plan_message(args))
            return 0
        if not args.exclusive_lab:
            raise ValueError("Confirmed setup requires --exclusive-lab.")
        stage = "Lab setup"
        payload = {
            "config": str(args.config),
            "ca": str(args.ca_bundle),
            "seeds": str(args.seeds),
            "vault_tunnel_port": args.vault_tunnel_port,
        }
        for option in ("polaris", "upgrade_reader", "retry_inspected_setup"):
            if getattr(args, option):
                payload[option] = True
        if not _run_worker(payload):
            raise SafeOperationError("Worker failed")
        stage = "Setup completed; local reporting"
        if args.polaris:
            print("Polaris started; the Fabric principal secret was published to the lab vault.")
        elif args.upgrade_reader:
            print(f"Added {READER_ID}. Configure the Fabric password reference to {READER_SECRET} separately.")
        else:
            print("Dedicated MinIO identities, synthetic seed and access checks completed.")
        return 0
    except (Exception, SystemExit):  # pylint: disable=broad-exception-caught
        message = {
            "Input validation": "Input validation failed; inspect before retrying.",
            "Lab setup": "Lab setup failed or is ambiguous; inspect the lab before retrying.",
            "Setup completed; local reporting": "Setup completed; local reporting failed.",
        }[stage]
        print(f"MinIO setup stopped: {message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

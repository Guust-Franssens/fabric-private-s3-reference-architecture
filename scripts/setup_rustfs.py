"""
purpose: Plan or run private RustFS demo setup on the dedicated lab VM.
usage:   python -m scripts.setup_rustfs --config <path> --ca-bundle <path> --seeds <directory> [--cutover]
         [--confirm --exclusive-lab --vault-tunnel-port <port>]
         python -m scripts.setup_rustfs --config <path> --ca-bundle <path> --polaris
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
from scripts.provision_rustfs import (
    ADMIN_NAMES,
    POLARIS_PRINCIPAL_SECRET,
    POLARIS_REALM,
    POLARIS_SECRET_NAMES,
    READER_SECRET,
    RESET_SECRET,
    SECRET_NAMES,
    V21_NAMES,
    _lab_vault,
    _vault_request as _raw_vault_request,
    check_vault,
    require_v21,
)

MARKER = "__INVENTORY_DEMO_COMPLETED__"
POLARIS_CLIENT_PREFIX = "POLARIS_FABRIC_CLIENT_ID="
POLARIS_CATALOG = "inventory_v2"
POLARIS_SCOPE = "PRINCIPAL_ROLE:inventory_fabric_writer"
BOOTSTRAP_NAMES = {*SECRET_NAMES, *POLARIS_SECRET_NAMES}
SETUP_NAMES = {*BOOTSTRAP_NAMES, READER_SECRET, RESET_SECRET}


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


def _public_inputs(lab: Lab, ca_path: Path, seed_dir: Path) -> dict[str, Any]:
    directory = ROOT / "infra" / "rustfs"
    return {
        "endpoint": f"https://{lab.s3_fqdn}:9000",
        "ca_pem": public_ca(ca_path.read_text(encoding="ascii")),
        "seeds": _seeds(seed_dir),
        "policies": {
            role: json.loads((directory / f"{role}-policy.json").read_text(encoding="utf-8"))
            for role in ("reader", "reset", "polaris", "run-evidence")
        },
    }


def _owned_vm(lab: Lab, state: dict[str, Any]) -> str:
    outputs = state.get("outputs")
    item = outputs.get("minioVmName") if isinstance(outputs, dict) else None
    name = item.get("value") if isinstance(item, dict) else None
    if name != "inventory-minio" or state.get("rustfs_secrets_provisioned") is not True:
        raise ValueError("The recorded storage VM or provisioned RustFS root secrets are missing.")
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


def _run_vm(  # pylint: disable=too-many-locals
    lab: Lab, name: str, script: str, *, value_prefix: str | None = None, windows: bool = False
) -> str | None:
    path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".ps1" if windows else ".sh",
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
            "RunPowerShellScript" if windows else "RunShellScript",
            "--scripts",
            f"@{path}",
        )
    finally:
        if path is not None:
            path.unlink(missing_ok=True)
    return vm_output(result, value_prefix)


def vm_output(result: Any, value_prefix: str | None) -> str | None:
    """Parse a Run Command v1 reply strictly: success, no diagnostics, then _vm_value's contract."""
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


def _ready_script(lab: Lab, ca: str, cutover: bool) -> str:
    data = _encoded({"ca": ca, "host": lab.s3_fqdn})
    service = "systemctl start --no-block inventory-rustfs.service"
    if cutover:
        service = """test "$(systemctl show inventory-minio.service -p ActiveState --value)" = inactive
systemctl is-active --quiet inventory-rustfs.service"""
    return f"""#!/bin/sh
set -eu
timeout 900 cloud-init status --wait >/dev/null 2>&1
test -f /usr/local/bin/inventory-rustfs-start.py
{service}
python3 - <<'PY'
import base64, http.client, json, ssl, time
data = json.loads(base64.b64decode("{data}"))
context = ssl.create_default_context(cadata=data["ca"])
for attempt in range(60):
    connection = http.client.HTTPSConnection(data["host"], 9000, timeout=10, context=context)
    try:
        connection.request("GET", "/health/ready")
        if connection.getresponse().status == 200:
            break
    except (OSError, http.client.HTTPException):
        pass
    finally:
        connection.close()
    time.sleep(10)
else:
    raise SystemExit("RustFS TLS health did not become ready.")
PY
printf '%s\\n' '{MARKER}'
"""


def _setup_script(vault: str, public: dict[str, Any]) -> str:
    source = (ROOT / "infra" / "rustfs" / "lab_admin.py").read_text(encoding="utf-8")
    return f"""#!/bin/sh
set -eu
umask 077
python3 - <<'PY' >/dev/null 2>&1
{source}
import base64
from_vault({vault!r}, json.loads(base64.b64decode("{_encoded(public)}")))
PY
printf '%s\\n' '{MARKER}'
"""


def _targets(lab: Lab, state: dict[str, Any], port: int, expected: set[str]) -> tuple[str, str, str]:
    if lab.polaris_fqdn is None or any(
        state.get(key) is not True for key in ("polaris_secrets_attempted", "polaris_secrets_provisioned")
    ):
        raise ValueError("Provision Polaris secrets before RustFS setup.")
    try:
        vault = _lab_vault(lab, state)
    except Exception:  # pylint: disable=broad-exception-caught
        raise SafeOperationError("Lab vault verification failed; inspect before retrying.") from None
    name = _owned_vm(lab, state)
    credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
    token = credential.get("accessToken") if isinstance(credential, dict) else None
    if not isinstance(token, str) or not token:
        raise RuntimeError("Azure CLI did not return a Key Vault access token.")
    check_vault(vault, token, port, expected)
    return vault, name, token


def _identity_values() -> dict[str, str]:
    # Fabric resolves the entire vault value as the password for the fixed inventory-reader access key.
    return {
        READER_SECRET: secrets.token_urlsafe(30),
        RESET_SECRET: json.dumps({"access_key": secrets.token_hex(10), "secret_key": secrets.token_urlsafe(30)}),
    }


def _guard_setup(lab: Lab, state: dict[str, Any], cutover: bool, retry: bool) -> set[str]:
    if state.get("rustfs_cutover") is not cutover:
        raise ValueError("Setup must match the recorded RustFS provisioning mode.")
    if cutover:
        require_v21(lab, state)
    if retry:
        required = (
            "rustfs_service_ready",
            "rustfs_identity_attempted",
            "rustfs_identities_provisioned",
            "rustfs_setup_attempted",
        )
        if any(state.get(key) is not True for key in required) or any(
            key in state for key in ("rustfs_setup_complete", "rustfs_recovery_attempted")
        ):
            raise ValueError("The recorded setup is not eligible for an inspected retry.")
    elif any(key in state for key in ("rustfs_setup_attempted", "rustfs_identity_attempted", "rustfs_setup_complete")):
        raise ValueError("A previous identity setup was attempted; inspect the lab before any recovery.")
    elif "rustfs_readiness_attempted" in state and state.get("rustfs_service_ready") is not True:
        raise ValueError("A previous service readiness attempt has an unknown outcome; inspect the VM.")
    if cutover:
        return {*V21_NAMES, *ADMIN_NAMES}
    return SETUP_NAMES if retry else BOOTSTRAP_NAMES


def apply(
    lab: Lab, public: dict[str, Any], tunnel_port: int, *, cutover: bool = False, retry_inspected_setup: bool = False
) -> None:
    """Apply once to the owned lab; preserve a record before every ambiguous write."""
    _validate_tunnel_port(tunnel_port)
    with _state_lock(lab):
        state = _read_state(lab)
        expected = _guard_setup(lab, state, cutover, retry_inspected_setup)
        vault, name, token = _targets(lab, state, tunnel_port, expected)
        path = _safe_output(lab.state_path)
        state["rustfs_recovery_attempted" if retry_inspected_setup else "rustfs_readiness_attempted"] = True
        _write_state(path, state)
        _run_vm(lab, name, _ready_script(lab, public["ca_pem"], cutover))
        if not retry_inspected_setup:
            state["rustfs_service_ready"] = True
            state["rustfs_identity_attempted"] = True
            _write_state(path, state)
            if not cutover:
                for secret_name, value in _identity_values().items():
                    _vault_request(vault, token, "PUT", f"secrets/{secret_name}", value, tunnel_port=tunnel_port)
            state["rustfs_identities_provisioned"] = True
            state["rustfs_setup_attempted"] = True
            _write_state(path, state)
        _run_vm(lab, name, _setup_script(vault, public))
        state["rustfs_setup_complete"] = True
        _write_state(path, state)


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


def apply_polaris(lab: Lab, ca: str, tunnel_port: int) -> None:
    """Start Polaris once on a new lab VM and publish the Fabric principal secret to the lab vault."""
    _validate_tunnel_port(tunnel_port)
    with _state_lock(lab):
        state = _read_state(lab)
        if state.get("rustfs_setup_complete") is not True or state.get("rustfs_cutover") is not False:
            raise ValueError("Complete new-lab RustFS setup before starting Polaris.")
        if "polaris_setup_attempted" in state or "polaris_setup_complete" in state:
            raise ValueError("A previous Polaris setup was attempted; inspect the VM and vault before any recovery.")
        vault, name, token = _targets(lab, state, tunnel_port, SETUP_NAMES)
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
    if payload.get("polaris") is True:
        apply_polaris(lab, public_ca(Path(payload["ca"]).read_text(encoding="ascii")), tunnel_port)
        return
    public = _public_inputs(lab, Path(payload["ca"]), Path(payload["seeds"]))
    apply(
        lab,
        public,
        tunnel_port,
        cutover=payload.get("cutover") is True,
        retry_inspected_setup=payload.get("retry_inspected_setup") is True,
    )


def _worker_command() -> list[str]:
    code = """\
import contextlib, io, json, runpy, sys
try:
    output, diagnostics = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(output), contextlib.redirect_stderr(diagnostics):
        payload = json.load(sys.stdin)
        runpy.run_path(sys.argv[1], run_name='rustfs_worker')['_worker_entry'](payload)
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
    if lab.polaris_fqdn is None:
        raise ValueError("RustFS setup requires polaris_fqdn.")
    if args.polaris:
        if args.seeds is not None or args.retry_inspected_setup:
            raise ValueError("This mode takes no seeds or retry option.")
        public_ca(args.ca_bundle.read_text(encoding="ascii"))
        return
    if args.seeds is None:
        raise ValueError("RustFS setup requires --seeds.")
    _public_inputs(lab, args.ca_bundle, args.seeds)


def _plan_message(args: argparse.Namespace) -> str:
    if args.polaris:
        return "Plan only: start Polaris and publish its Fabric principal secret; no Azure calls."
    if args.retry_inspected_setup:
        return "Plan only: retry an inspected setup using existing identities; no Azure calls."
    if args.cutover:
        return "Plan only: reuse v2.1 vault identities on empty RustFS and seed two CSVs; no Azure calls."
    return "Plan only: start RustFS, provision scoped identities and seed two CSVs; no Azure calls."


def main(argv: list[str] | None = None) -> int:
    """Print a plan unless both explicit confirmation and exclusivity are provided."""
    parser = SafeArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--ca-bundle", type=Path, required=True)
    parser.add_argument("--seeds", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--polaris", action="store_true", help="Start Polaris and publish its Fabric principal.")
    modes.add_argument("--cutover", action="store_true", help="Use the upgraded v2.1 lab's existing identities.")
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
        for option in ("polaris", "cutover", "retry_inspected_setup"):
            if getattr(args, option):
                payload[option] = True
        if not _run_worker(payload):
            raise SafeOperationError("Worker failed")
        stage = "Setup completed; local reporting"
        if args.polaris:
            print("Polaris started; the Fabric principal secret was published to the lab vault.")
        else:
            print("Dedicated RustFS identities, synthetic seed and access checks completed.")
        return 0
    except (Exception, SystemExit):  # pylint: disable=broad-exception-caught
        message = {
            "Input validation": "Input validation failed; inspect before retrying.",
            "Lab setup": "Lab setup failed or is ambiguous; inspect the lab before retrying.",
            "Setup completed; local reporting": "Setup completed; local reporting failed.",
        }[stage]
        print(f"RustFS setup stopped: {message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

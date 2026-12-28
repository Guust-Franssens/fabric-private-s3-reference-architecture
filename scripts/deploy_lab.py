"""
purpose: Plan or deploy an exclusive Azure lab, and inspect prior deployments without deleting resources.
usage:   python -m scripts.deploy_lab deploy|resume|teardown --config .cache\\lab.json [--confirm --exclusive-lab]
         python -m scripts.deploy_lab gateway-password --config .cache\\lab.json  (copy the VM password)
         Use deploy --base-only to pause before gateway verification; resume separately after policy review.

For a new disposable lab, --current-network-review opts into current-state checks instead of signed
provenance. Deploy with --base-only, review the resulting resource inventory, then resume with the same
option. This does not prove resource history or prevent changes between checks.
The older signed-evidence mode remains experimental and requires externally prepared evidence.
"""

# pylint: disable=too-many-lines
from __future__ import annotations

import argparse
import base64
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import datetime, timedelta, timezone
import errno
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import string
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib import error as urlerror, request as urlrequest
from urllib.parse import parse_qsl, urlsplit

from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.asymmetric import rsa

from scripts import local_secrets
from scripts.bind_notebook import ROOT, _safe_output, canonical_id

if os.name == "nt":
    import msvcrt  # pylint: disable=import-error
else:
    import fcntl  # pylint: disable=import-error

OWNER = "fabric-private-s3-medallion-demo"
KNOWN_FORWARDER_SHA256 = "209e6c39f8c5b5e86c76f764724bf345726ea89e32b33e39e4dd3e91ddf40be7"
KNOWN_INBOUND_FAILURE = "Active inbound allow rule may permit traffic outside the intended remote addresses."
GOVERNANCE_BASELINE_FORMAT = "gateway-governance-baseline/v1"
GOVERNANCE_TRUST_FORMAT = "gateway-governance-trust/v1"
GOVERNANCE_TRUST_PUBLIC_KEY_PEM: str | None = """-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEATVb2jTS0QdBfNV06PNx5ovBMMxbP/zKrqSPZArdMJn0=
-----END PUBLIC KEY-----
"""
EXCLUSIVITY_WARNING = (
    "Exclusive control is required for the new lab during deployment and cleanup. Azure and Fabric do not "
    "atomically guard every create or cleanup; another administrator racing the checks can modify resources."
)
BOUNDARY_WARNING = (
    "The effective NSG and security-admin policy are a snapshot, not protection against VM-local access, "
    "later policy changes, or identity spoofing inside allowed subnets."
)
_LOCK_GUARD = threading.Lock()
_LOCKED_PATHS: set[Path] = set()


@dataclass(frozen=True)
class Lab:  # pylint: disable=too-many-instance-attributes
    """Validated, non-secret inputs for a single dedicated lab."""

    lab_id: str
    subscription_id: str
    location: str
    gateway_admin_username: str
    minio_admin_username: str
    minio_ssh_public_key_file: Path
    operator_object_id: str
    s3_fqdn: str
    gateway_vm_size: str
    minio_vm_size: str
    polaris_fqdn: str | None = None

    @property
    def resource_group(self) -> str:
        """Return the unique group name derived from the operator-generated lab ID."""
        return f"rg-inventory-s3-{self.lab_id}"

    @property
    def state_path(self) -> Path:
        """Keep deployment ownership records out of the public tree."""
        return ROOT / ".cache" / f"azure-lab-{self.lab_id}.json"


@dataclass(frozen=True)
class _GovernancePin:
    key: Ed25519PublicKey
    fingerprint: str

    def __post_init__(self) -> None:
        if not isinstance(self.key, Ed25519PublicKey):
            raise ValueError("The governance verification key must be Ed25519.")
        if not isinstance(self.fingerprint, str) or re.fullmatch(r"[0-9a-fA-F]{64}", self.fingerprint) is None:
            raise ValueError("The governance fingerprint must be 64 hexadecimal SHA-256 characters.")
        canonical = self.key.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        if hashlib.sha256(canonical).hexdigest() != self.fingerprint.lower():
            raise ValueError("The governance key does not match the independently supplied fingerprint.")
        object.__setattr__(self, "fingerprint", self.fingerprint.lower())


def _validate_governance_options(public_key: str | None, fingerprint: str | None) -> None:
    if public_key is None and fingerprint is None:
        return
    if public_key is None or fingerprint is None:
        raise ValueError("Supply both --governance-public-key and --governance-key-sha256.")
    if not isinstance(fingerprint, str) or re.fullmatch(r"[0-9a-fA-F]{64}", fingerprint) is None:
        raise ValueError("The governance fingerprint must be 64 hexadecimal SHA-256 characters.")


def _load_governance_pin(public_key: str | None, fingerprint: str | None) -> _GovernancePin | None:
    """Validate public material supplied directly by the operator, never a path."""
    _validate_governance_options(public_key, fingerprint)
    if public_key is None and fingerprint is None:
        return None
    assert public_key is not None and fingerprint is not None
    try:
        if not isinstance(public_key, str) or len(public_key) > 1024:
            raise ValueError
        data = public_key.encode("ascii").strip()
        if data.startswith(b"-----BEGIN"):
            key = serialization.load_pem_public_key(data)
            canonical = key.public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
            if data.replace(b"\r\n", b"\n").strip() != canonical.strip():
                raise ValueError
        else:
            der = base64.b64decode(data, validate=True)
            key = serialization.load_der_public_key(der)
            canonical = key.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
            if der != canonical:
                raise ValueError
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError
    except (ValueError, TypeError, UnicodeError, UnsupportedAlgorithm):
        raise ValueError(
            "The governance public key must be inline Ed25519 SubjectPublicKeyInfo PEM or base64 DER; "
            "file paths are not supported."
        ) from None
    return _GovernancePin(key, fingerprint)


def _require_governance_pin(pin: _GovernancePin | None, bounded_provenance: bool) -> None:
    if pin is not None and not isinstance(pin, _GovernancePin):
        raise ValueError("The governance verification key and fingerprint must be validated together.")
    if bounded_provenance and pin is None:
        raise ValueError("Bounded provenance requires an independently pinned governance public key.")


def _text(data: dict[str, Any], key: str, pattern: str) -> str:
    value = data.get(key)
    if not isinstance(value, str) or re.fullmatch(pattern, value) is None:
        raise ValueError(f"Invalid {key}.")
    return value


def _hostname(data: dict[str, Any], key: str) -> str:
    fqdn = _text(data, key, r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?")
    labels = fqdn.split(".")
    if len(labels) < 2 or any(
        len(label) > 63 or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", label) for label in labels
    ):
        raise ValueError(f"{key} must be a lowercase DNS hostname with at least two valid labels.")
    return fqdn


def load_lab(path: Path) -> Lab:
    """Reject ambiguous targets before planning or contacting Azure."""
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("The lab configuration must be a JSON object.")
    expected = {field.name for field in fields(Lab)}
    required = expected - {"polaris_fqdn"}
    if not required <= set(data) <= expected:
        raise ValueError(
            f"Lab configuration fields must be exactly: {', '.join(sorted(required))}, optionally polaris_fqdn."
        )
    lab_id = _text(data, "lab_id", r"[0-9a-f]{32}")
    if lab_id == "0" * 32:
        raise ValueError("lab_id must be a randomly generated, nonzero 128-bit identifier.")
    subscription = canonical_id(data["subscription_id"])
    operator = canonical_id(data["operator_object_id"])
    fqdn = _hostname(data, "s3_fqdn")
    polaris = _hostname(data, "polaris_fqdn") if "polaris_fqdn" in data else None
    if polaris is not None and (polaris == fqdn or polaris.endswith("." + fqdn) or fqdn.endswith("." + polaris)):
        raise ValueError("polaris_fqdn must be distinct from and not nested with s3_fqdn.")
    gateway_user = _text(data, "gateway_admin_username", r"[A-Za-z][A-Za-z0-9._-]{0,19}")
    minio_user = _text(data, "minio_admin_username", r"[a-z_][a-z0-9_-]{0,31}")
    if gateway_user.lower() in {"admin", "administrator", "root"} or minio_user in {"admin", "root"}:
        raise ValueError("Choose non-reserved VM administrator names.")
    return Lab(
        lab_id=lab_id,
        subscription_id=subscription,
        location=_text(data, "location", r"[a-z0-9]{2,30}"),
        gateway_admin_username=gateway_user,
        minio_admin_username=minio_user,
        minio_ssh_public_key_file=Path(_text(data, "minio_ssh_public_key_file", r"[^\r\n]+")).expanduser(),
        operator_object_id=operator,
        s3_fqdn=fqdn,
        gateway_vm_size=_text(data, "gateway_vm_size", r"Standard_[A-Za-z0-9_]+"),
        minio_vm_size=_text(data, "minio_vm_size", r"Standard_[A-Za-z0-9_]+"),
        polaris_fqdn=polaris,
    )


def _public_key(path: Path) -> str:
    key_text = path.read_text(encoding="ascii").strip()
    if "\n" in key_text or "\r" in key_text:
        raise ValueError("The SSH file must contain one public key.")
    try:
        key = serialization.load_ssh_public_key(key_text.encode("ascii"))
    except (ValueError, UnsupportedAlgorithm):
        raise ValueError("The SSH file must contain an OpenSSH public key, not a private key.") from None
    if not isinstance(key, rsa.RSAPublicKey) or key.key_size < 2048:
        raise ValueError("Azure Bastion Basic requires an RSA public key of at least 2048 bits.")
    return key_text


def _azure_cli() -> str:
    executable = shutil.which("az")
    if executable:
        return executable
    if os.name == "nt":
        for directory in os.get_exec_path():
            candidate = Path(directory) / "az.cmd"
            if candidate.is_file():
                return str(candidate.resolve())
    return "az"


def _azure_command(*arguments: str) -> list[str] | str:
    command = [_azure_cli(), *arguments]
    if os.name != "nt" or not command[0].lower().endswith((".cmd", ".bat")):
        return command
    # Windows executes batch files through cmd.exe, which expands variables and shell metacharacters.
    if any(re.search(r'[%!"\r\n]', argument) for argument in command):
        raise ValueError("The Windows Azure CLI cannot safely receive %, !, quotes or line breaks in arguments.")
    return " ".join('"' + argument + "\\" * (len(argument) - len(argument.rstrip("\\"))) + '"' for argument in command)


def _az(lab: Lab, *arguments: str) -> Any:
    command = _azure_command(*arguments, "--subscription", lab.subscription_id, "--output", "json")
    result = subprocess.run(command, check=False, capture_output=True, text=True, encoding="utf-8")
    if result.returncode:
        detail = result.stderr.strip() or f"exit code {result.returncode}"
        raise RuntimeError(f"Azure CLI {' '.join(arguments[:2])} failed: {detail}")
    if not result.stdout.strip():
        return None
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError:
        raise RuntimeError(f"Azure CLI {' '.join(arguments[:2])} did not return JSON.") from None


def _state(
    lab: Lab,
    *,
    base_only: bool = False,
    governance_pin: _GovernancePin | None = None,
    current_network_review: bool = False,
) -> dict[str, Any]:
    base_deployment_name = f"inventory-lab-{lab.lab_id}" if base_only else "inventory-lab"
    state = {
        "version": 1,
        "lab_id": lab.lab_id,
        "subscription_id": lab.subscription_id,
        "resource_group": lab.resource_group,
        "s3_fqdn": lab.s3_fqdn,
        "base_deployment_name": base_deployment_name,
        "forwarder_deployment_name": "inventory-gateway-forwarder",
        "base_deployment_id": _resource_id(lab, f"Microsoft.Resources/deployments/{base_deployment_name}"),
        "forwarder_deployment_id": _resource_id(lab, "Microsoft.Resources/deployments/inventory-gateway-forwarder"),
        "gateway_vm_id": _resource_id(lab, "Microsoft.Compute/virtualMachines/inventory-gw"),
        "gateway_nic_id": _resource_id(lab, "Microsoft.Network/networkInterfaces/inventory-gateway-nic"),
        "gateway_vnet_id": _resource_id(lab, "Microsoft.Network/virtualNetworks/inventory-vnet"),
        "forwarder_run_command_id": _forwarder_id(lab),
        "phase": "creating-group",
    }
    if lab.polaris_fqdn is not None:
        state["polaris_fqdn"] = lab.polaris_fqdn
    if base_only:
        state["deployment_mode"] = "base-only"
    if governance_pin is not None:
        state["governance_key_sha256"] = governance_pin.fingerprint
    if current_network_review:
        state["network_review"] = "current-state"
    return state


def _resource_id(lab: Lab, suffix: str) -> str:
    return f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}/providers/{suffix}"


def _forwarder_id(lab: Lab) -> str:
    return _resource_id(lab, "Microsoft.Compute/virtualMachines/inventory-gw/runCommands/configure-forwarder")


def _same_id(value: Any, expected: str) -> bool:
    return isinstance(value, dict) and isinstance(value.get("id"), str) and value["id"].lower() == expected.lower()


@contextmanager
def _state_lock(lab: Lab) -> Iterator[None]:
    """Fail fast if another process or reentrant call is operating on this lab."""
    path = _safe_output(lab.state_path.with_suffix(".lock"))
    with _LOCK_GUARD:
        if path in _LOCKED_PATHS:
            raise RuntimeError("The lab state is in use; wait for the other operation to finish and retry.")
        _LOCKED_PATHS.add(path)
    try:
        with path.open("a+b") as stream:
            stream.seek(0)
            try:
                if os.name == "nt":
                    msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as error:
                if error.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                    raise
                raise RuntimeError(
                    "The lab state is in use; wait for the other operation to finish and retry."
                ) from None
            try:
                yield
            finally:
                stream.seek(0)
                if os.name == "nt":
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    finally:
        with _LOCK_GUARD:
            _LOCKED_PATHS.remove(path)


def _write_state(path: Path, state: dict[str, Any], *, create: bool = False) -> None:
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".json", prefix="lab-state-", dir=path.parent, delete=False
        ) as stream:
            temporary_path = Path(stream.name)
            json.dump(state, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        if create:
            # Linking publishes a completely written file without replacing a competing record.
            os.link(temporary_path, path)
            return
        # Windows can briefly deny replacement while another process has the target open.
        for delay in (0.05, 0.1, 0.2, 0.4, 0.8):
            try:
                os.replace(temporary_path, path)
                break
            except PermissionError as error:
                if os.name != "nt" or getattr(error, "winerror", None) not in {5, 32}:
                    raise
                time.sleep(delay)
        else:
            os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def _read_state(lab: Lab) -> dict[str, Any]:
    path = _safe_output(lab.state_path)
    state = json.loads(path.read_text(encoding="utf-8"))
    expected = _state(lab, base_only=isinstance(state, dict) and state.get("deployment_mode") == "base-only")
    if not isinstance(state, dict) or any(
        state.get(key) != expected.get(key)
        for key in ("version", "lab_id", "subscription_id", "resource_group", "s3_fqdn", "polaris_fqdn")
    ):
        raise ValueError("The local ownership record does not match the selected lab.")
    correlation_keys = (
        "base_deployment_name",
        "forwarder_deployment_name",
        "base_deployment_id",
        "forwarder_deployment_id",
        "gateway_vm_id",
        "gateway_nic_id",
        "gateway_vnet_id",
        "forwarder_run_command_id",
    )
    if any(key in state and state[key] != expected[key] for key in correlation_keys) or (
        state.get("phase") == "forwarder-deploying" and any(key not in state for key in correlation_keys)
    ):
        raise ValueError("The deployment correlation does not match the selected lab.")
    return state


def _check_group(lab: Lab, group: Any) -> None:
    expected_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    if not isinstance(group, dict) or str(group.get("id", "")).lower() != expected_id.lower():
        raise ValueError("Azure returned a different resource group.")
    tags = group.get("tags")
    if not isinstance(tags, dict) or tags.get("managedBy") != OWNER or tags.get("labId") != lab.lab_id:
        raise ValueError("The resource group does not have this lab's ownership tags.")


_PASSWORD_SYMBOLS = "-_.!@#%^*+="


def _password_path(lab: Lab) -> Path:
    return lab.state_path.with_name(f"gateway-password-{lab.lab_id}.dpapi")


def _new_password(length: int = 32) -> str:
    alphabet = string.ascii_letters + string.digits + _PASSWORD_SYMBOLS
    classes = (string.ascii_lowercase, string.ascii_uppercase, string.digits, _PASSWORD_SYMBOLS)
    while True:
        candidate = "".join(secrets.choice(alphabet) for _ in range(length))
        if all(any(character in group for character in candidate) for group in classes):
            return candidate


def _gateway_password(lab: Lab, *, create: bool) -> str:
    """Return this lab's Windows administrator password from its DPAPI file, creating it if allowed."""
    path = _safe_output(_password_path(lab))
    password = local_secrets.read_secret(path)
    if password:
        return password
    if not create:
        raise RuntimeError(f"No gateway password is stored at {path}.")
    local_secrets.write_secret(path, _new_password())
    password = local_secrets.read_secret(path)
    if not password:
        raise RuntimeError("The newly stored gateway password could not be read back.")
    print(f"Generated the gateway password and stored it DPAPI-encrypted for this Windows user at {path}.")
    return password


def _copy_gateway_password(lab: Lab) -> None:
    password = _gateway_password(lab, create=False)
    if sys.platform != "win32":
        raise RuntimeError("Clipboard copy uses Windows clip.exe; run this helper on Windows.")
    result = subprocess.run(["clip"], input=password, text=True, check=False)
    if result.returncode:
        raise RuntimeError("clip.exe could not copy the gateway password.")
    print(f"Resource group: {lab.resource_group}")
    print(f"VM username: {lab.gateway_admin_username}")
    print("Gateway password copied to the clipboard. Paste it into the Bastion sign-in, then clear the clipboard.")


def _parameters(lab: Lab, ssh_public_key: str) -> dict[str, Any]:
    values = {
        "labId": lab.lab_id,
        "location": lab.location,
        "gatewayAdminUsername": lab.gateway_admin_username,
        "minioAdminUsername": lab.minio_admin_username,
        "minioSshPublicKey": ssh_public_key,
        "operatorObjectId": lab.operator_object_id,
        "s3Fqdn": lab.s3_fqdn,
        "gatewayVmSize": lab.gateway_vm_size,
        "minioVmSize": lab.minio_vm_size,
    }
    if lab.polaris_fqdn is not None:
        values["polarisFqdn"] = lab.polaris_fqdn
    return {
        "$schema": "https://schema.management.azure.com/schemas/2019-04-01/deploymentParameters.json#",
        "contentVersion": "1.0.0.0",
        "parameters": {name: {"value": value} for name, value in values.items()},
    }


def _deploy_template(lab: Lab, parameter_path: Path, *, deployment_name: str = "inventory-lab") -> dict[str, Any]:
    command = _azure_command(
        "deployment",
        "group",
        "create",
        "--resource-group",
        lab.resource_group,
        "--name",
        deployment_name,
        "--template-file",
        str(ROOT / "infra" / "main.bicep"),
        "--parameters",
        f"@{parameter_path}",
        "--subscription",
        lab.subscription_id,
        "--query",
        "properties.provisioningState",
        "--output",
        "tsv",
    )
    result = subprocess.run(command, check=False)
    if result.returncode:
        raise RuntimeError(f"Azure deployment failed with exit code {result.returncode}; inspect before retrying.")
    query = "{provisioningState:properties.provisioningState,outputs:properties.outputs}"
    if deployment_name != "inventory-lab":
        query = "{id:id,correlationId:properties.correlationId," + query[1:]
    deployment = _az(
        lab,
        "deployment",
        "group",
        "show",
        "--resource-group",
        lab.resource_group,
        "--name",
        deployment_name,
        "--query",
        query,
    )
    if not isinstance(deployment, dict):
        raise RuntimeError("Azure did not return deployment status and outputs.")
    return deployment


def _check_outputs(lab: Lab, result: dict[str, Any]) -> dict[str, Any]:
    outputs = result.get("outputs")
    if result.get("provisioningState") != "Succeeded" or not isinstance(outputs, dict):
        raise RuntimeError("The Azure deployment did not report a successful result with outputs.")
    vault = outputs.get("keyVaultName")
    link = outputs.get("privateLinkServiceId")
    expected_link = (
        f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
        "/providers/Microsoft.Network/privateLinkServices/inventory-private-link"
    )
    vault_name = vault.get("value") if isinstance(vault, dict) else None
    link_id = link.get("value") if isinstance(link, dict) else None
    if not isinstance(vault_name, str) or not re.fullmatch(r"kv-[a-z0-9]{13}", vault_name):
        raise RuntimeError("Azure deployment outputs do not match the dedicated lab; inspect before proceeding.")
    if not isinstance(link_id, str) or link_id.lower() != expected_link.lower():
        raise RuntimeError("Azure deployment outputs do not match the dedicated lab; inspect before proceeding.")
    polaris = outputs.get("polarisHostname")
    polaris_host = polaris.get("value") if isinstance(polaris, dict) else None
    if lab.polaris_fqdn is not None:
        catalog = outputs.get("polarisCatalogUri")
        catalog_uri = catalog.get("value") if isinstance(catalog, dict) else None
        if polaris_host != lab.polaris_fqdn or catalog_uri != f"https://{lab.polaris_fqdn}:8181/api/catalog":
            raise RuntimeError("Azure deployment outputs do not match the dedicated lab; inspect before proceeding.")
    elif polaris_host not in (None, ""):
        raise RuntimeError(
            "Azure deployment enabled Polaris for a lab without polaris_fqdn; inspect before proceeding."
        )
    return outputs


def _base_correlation(value: Any) -> str:
    if not isinstance(value, str):
        raise RuntimeError("The base deployment correlation ID is missing or invalid.")
    try:
        return canonical_id(value.lower())
    except ValueError:
        raise RuntimeError("The base deployment correlation ID is missing or invalid.") from None


def _check_base_deployment(lab: Lab, result: Any) -> tuple[dict[str, Any], str]:
    expected_id = _state(lab, base_only=True)["base_deployment_id"]
    if not _same_id(result, expected_id):
        raise RuntimeError("The base deployment identity is missing or mismatched.")
    outputs = _check_outputs(lab, result)
    return outputs, _base_correlation(result.get("correlationId"))


def _check_gateway_attachments(lab: Lab) -> str | None:  # pylint: disable=too-many-branches
    vm_id = _resource_id(lab, "Microsoft.Compute/virtualMachines/inventory-gw")
    nic_id = _resource_id(lab, "Microsoft.Network/networkInterfaces/inventory-gateway-nic")
    nsg_id = _resource_id(lab, "Microsoft.Network/networkSecurityGroups/inventory-gateway-nsg")
    subnet_id = _resource_id(lab, "Microsoft.Network/virtualNetworks/inventory-vnet/subnets/compute")
    vm = _az(lab, "vm", "show", "--resource-group", lab.resource_group, "--name", "inventory-gw")
    if (
        not _same_id(vm, vm_id)
        or vm.get("properties") is not None
        or vm.get("provisioningState") != "Succeeded"
        or _has_continuation(vm)
    ):
        raise RuntimeError("Gateway VM identity is unknown.")
    profile = vm.get("networkProfile")
    if not isinstance(profile, dict) or any(
        value not in (None, [])
        for key, value in profile.items()
        if key not in {"networkInterfaces", "networkApiVersion"}
    ):
        raise RuntimeError("Gateway VM network profile is unknown or unexpected.")
    if profile.get("networkApiVersion") not in (None, "2020-11-01", "2022-11-01"):
        raise RuntimeError("Gateway VM network API version is unknown.")
    nics = profile.get("networkInterfaces") if isinstance(profile, dict) else None
    if not isinstance(nics, list) or len(nics) != 1 or not isinstance(nics[0], dict):
        raise RuntimeError("Gateway VM NIC attachment is unknown or unexpected.")
    nic_ref = {key: value for key, value in nics[0].items() if key != "primary"}
    if (_subresource_id(nic_ref, allow_resource_group=True) or "").lower() != nic_id.lower() or nics[0].get(
        "primary", True
    ) is not True:
        raise RuntimeError("Gateway VM NIC attachment is unknown or unexpected.")
    nic = _az(lab, "network", "nic", "show", "--resource-group", lab.resource_group, "--name", "inventory-gateway-nic")
    if (
        not _same_id(nic, nic_id)
        or nic.get("properties") is not None
        or nic.get("provisioningState") != "Succeeded"
        or _has_continuation(nic)
        or (_subresource_id(nic.get("virtualMachine"), allow_resource_group=True) or "").lower() != vm_id.lower()
    ):
        raise RuntimeError("Gateway NIC VM attachment is unknown or unexpected.")
    if (_subresource_id(nic.get("networkSecurityGroup"), allow_resource_group=True) or "").lower() != nsg_id.lower():
        raise RuntimeError("Gateway NIC NSG attachment is unknown or unexpected.")
    configs = nic.get("ipConfigurations")
    if not isinstance(configs, list) or len(configs) != 1 or not isinstance(configs[0], dict):
        raise RuntimeError("Gateway NIC IP configuration is unknown or unexpected.")
    config = configs[0]
    if (
        (_subresource_id(config.get("subnet"), allow_resource_group=True) or "").lower() != subnet_id.lower()
        or config.get("properties") is not None
        or config.get("provisioningState") != "Succeeded"
        or config.get("primary", True) is not True
    ):
        raise RuntimeError("Gateway NIC subnet or address is unknown or unexpected.")
    if (
        config.get("privateIPAddress") != "10.76.1.4"
        or config.get("privateIPAllocationMethod") != "Static"
        or config.get("privateIPAddressVersion") != "IPv4"
        or config.get("publicIPAddress") is not None
    ):
        raise RuntimeError("Gateway NIC subnet or address is unknown or unexpected.")
    subnet = _az(
        lab,
        "network",
        "vnet",
        "subnet",
        "show",
        "--resource-group",
        lab.resource_group,
        "--vnet-name",
        "inventory-vnet",
        "--name",
        "compute",
    )
    if (
        not _same_id(subnet, subnet_id)
        or subnet.get("properties") is not None
        or _has_continuation(subnet)
        or subnet.get("addressPrefix") != "10.76.1.0/24"
        or subnet.get("addressPrefixes") not in (None, [], ["10.76.1.0/24"])
    ):
        raise RuntimeError("Gateway subnet is unknown or unexpected.")
    if subnet.get("provisioningState") != "Succeeded":
        raise RuntimeError("Gateway subnet provisioning is incomplete.")
    reference = subnet.get("networkSecurityGroup")
    if reference is None:
        return None
    subnet_nsg_id = _resource_id(
        lab, f"Microsoft.Network/networkSecurityGroups/inventory-vnet-compute-nsg-{lab.location}"
    )
    if (_subresource_id(reference, allow_resource_group=True) or "").lower() != subnet_nsg_id.lower():
        raise RuntimeError("Unexpected subnet NSG; inspect its effective policy.")
    return subnet_nsg_id


def _check_subnet_nsg(
    lab: Lab, nsg_id: str, subnet_id: str, *, expected: dict[str, Any] | None = None
) -> dict[str, Any]:
    nsg = _az(lab, "network", "nsg", "show", "--resource-group", lab.resource_group, "--name", nsg_id.rsplit("/", 1)[1])
    allowed = {
        "defaultSecurityRules",
        "etag",
        "id",
        "location",
        "name",
        "networkInterfaces",
        "provisioningState",
        "resourceGroup",
        "resourceGuid",
        "securityRules",
        "subnets",
        "tags",
        "type",
    }
    if (
        not isinstance(nsg, dict)
        or set(nsg) - allowed
        or not {"id", "resourceGroup"}.issubset(nsg)
        or _has_continuation(nsg)
    ):
        raise RuntimeError("Subnet NSG response is unknown.")
    reference = {key: nsg[key] for key in ("id", "resourceGroup") if key in nsg}
    tags = nsg.get("tags")
    subnets = nsg.get("subnets")
    if (  # pylint: disable=too-many-boolean-expressions
        (_subresource_id(reference, allow_resource_group=True) or "").lower() != nsg_id.lower()
        or not isinstance(nsg.get("name"), str)
        or nsg["name"].lower() != nsg_id.rsplit("/", 1)[1].lower()
        or not isinstance(nsg.get("location"), str)
        or nsg["location"].lower() != lab.location.lower()
        or not isinstance(nsg.get("type"), str)
        or nsg["type"].lower() != "microsoft.network/networksecuritygroups"
        or nsg.get("provisioningState") != "Succeeded"
        or not isinstance(tags, dict)
        or tags.get("managedBy") != OWNER
        or tags.get("labId") != lab.lab_id
        or nsg.get("securityRules") != []
        or nsg.get("networkInterfaces") not in (None, [])
        or not isinstance(subnets, list)
        or len(subnets) != 1
        or (_subresource_id(subnets[0], allow_resource_group=True) or "").lower() != subnet_id.lower()
    ):
        raise RuntimeError("Subnet NSG identity, ownership, or attachments are unexpected.")
    defaults = nsg.get("defaultSecurityRules")
    if not _stock_subnet_defaults(defaults, effective=False, nsg_id=nsg_id):
        raise RuntimeError("Subnet NSG defaults are incomplete.")
    if expected is not None and (
        nsg.get("type") != expected["type"]
        or nsg.get("tags") != expected["tags"]
        or nsg.get("provisioningState") != expected["state"]
        or _json_sha256(nsg["securityRules"]) != expected["security_rules_sha256"]
    ):
        raise RuntimeError("Subnet NSG evidence does not match the trusted governance baseline.")
    return nsg


def _check_rule(  # pylint: disable=too-many-arguments
    rule: Any,
    *,
    name: str,
    priority: int,
    access: str,
    protocol: str,
    source: list[str],
    destination: list[str],
    port: str,
) -> bool:
    if not isinstance(rule, dict):
        return False
    expected = {
        "name": name,
        "priority": priority,
        "direction": "Inbound",
        "access": access,
        "protocol": protocol,
        "sourceAddressPrefix": source[0],
        "sourceAddressPrefixes": source,
        "destinationAddressPrefix": destination[0],
        "destinationAddressPrefixes": destination,
        "sourcePortRange": "0-65535",
        "sourcePortRanges": ["0-65535"],
        "destinationPortRange": port,
        "destinationPortRanges": [port],
    }
    return set(rule) - {"expandedSourceAddressPrefix", "expandedDestinationAddressPrefix"} == set(expected) and all(
        rule.get(key) == value for key, value in expected.items()
    )


def _has_continuation(value: Any) -> bool:
    if isinstance(value, dict):
        return any(
            (key.lower() in {"nextlink", "skiptoken"} and item is not None) or _has_continuation(item)
            for key, item in value.items()
        )
    if isinstance(value, list):
        return any(_has_continuation(item) for item in value)
    return False


def _subresource_id(value: Any, *, allow_resource_group: bool = False) -> str | None:
    # Azure's effective-NSG association and NSG references are SubResource objects.
    expected_keys = {"id", "resourceGroup"} if allow_resource_group else {"id"}
    if not isinstance(value, dict) or set(value) != expected_keys:
        return None
    resource_id = value["id"]
    if not isinstance(resource_id, str) or resource_id.strip() != resource_id or not resource_id:
        return None
    if "resourceGroup" in value:
        match = re.match(r"^/subscriptions/[^/\s]+/resourceGroups/([^/\s]+)/", resource_id, re.IGNORECASE)
        group = value["resourceGroup"]
        if not match or not isinstance(group, str) or group.lower() != match.group(1).lower():
            return None
    return resource_id


def _valid_tag_map(value: Any) -> bool:
    return isinstance(value, dict) and all(
        isinstance(tag, str)
        and bool(tag)
        and tag.strip() == tag
        and isinstance(prefixes, list)
        and bool(prefixes)
        and all(isinstance(prefix, str) and _address(prefix, expanded=True) is not None for prefix in prefixes)
        for tag, prefixes in value.items()
    )


def _address(value: str, *, expanded: bool = False) -> str | None:
    if not expanded and value in {"*", "VirtualNetwork", "AzureLoadBalancer", "Internet"}:
        return value
    try:
        return str(ipaddress.ip_network(value, strict=False))
    except ValueError:
        return None


def _port(value: str) -> tuple[int, int] | None:
    if value == "*":
        return (0, 65535)
    if not re.fullmatch(r"[0-9]{1,5}(?:-[0-9]{1,5})?", value):
        return None
    parts = value.split("-")
    start = int(parts[0])
    end = int(parts[-1])
    return (start, end) if 0 <= start <= end <= 65535 else None


def _rule_values(rule: dict[str, Any], single: str, plural: str, *, address: bool) -> bool:
    normalize = _address if address else _port
    scalar = rule.get(single)
    values = rule.get(plural)
    if not scalar and not values:
        return False
    normalized_scalar = normalize(scalar) if scalar else None
    normalized_values = [normalize(value) for value in values] if values else []
    return (
        (not scalar or normalized_scalar is not None)
        and all(value is not None for value in normalized_values)
        and (not scalar or not values or normalized_scalar in normalized_values)
    )


def _expanded_addresses_consistent(rule: dict[str, Any], side: str, tag_map: dict[str, Any] | None) -> bool:
    expanded = rule.get(f"expanded{side}AddressPrefix") or []
    if not expanded:
        return True
    declared = rule.get(f"{side.lower()}AddressPrefixes") or [rule[f"{side.lower()}AddressPrefix"]]
    normalized = [_address(value) for value in declared]
    tags = {"VirtualNetwork", "AzureLoadBalancer", "Internet"}
    if any(value in tags | {"*"} for value in normalized):
        if not all(value in tags | {"*"} for value in normalized):
            return False
        if "*" in normalized or tag_map is None:
            return True
        if any(tag not in tag_map for tag in normalized):
            return False
        normalized = [_address(prefix, expanded=True) for tag in normalized for prefix in tag_map[tag]]
    for version in (4, 6):
        original = [
            ipaddress.ip_network(value) for value in normalized if ipaddress.ip_network(value).version == version
        ]
        resolved = [ipaddress.ip_network(value, strict=False) for value in expanded]
        resolved = [value for value in resolved if value.version == version]
        if list(ipaddress.collapse_addresses(original)) != list(ipaddress.collapse_addresses(resolved)):
            return False
    return True


def _known_nsg_rule(rule: Any, tag_map: dict[str, Any] | None = None) -> bool:  # pylint: disable=too-many-return-statements
    if not isinstance(rule, dict):
        return False
    scalar = {
        "name",
        "protocol",
        "sourceAddressPrefix",
        "destinationAddressPrefix",
        "sourcePortRange",
        "destinationPortRange",
    }
    lists = {
        "sourceAddressPrefixes",
        "destinationAddressPrefixes",
        "sourcePortRanges",
        "destinationPortRanges",
        "expandedSourceAddressPrefix",
        "expandedDestinationAddressPrefix",
    }
    if set(rule) - (scalar | lists | {"direction", "access", "priority", "nextLink", "skipToken"}):
        return False
    if (  # pylint: disable=too-many-boolean-expressions
        not isinstance(rule.get("name"), str)
        or not rule["name"]
        or rule.get("direction") not in ("Inbound", "Outbound")
        or rule.get("access") not in ("Allow", "Deny")
        or rule.get("protocol") not in ("Tcp", "Udp", "All")
    ):
        return False
    if (
        isinstance(rule.get("priority"), bool)
        or not isinstance(rule.get("priority"), int)
        or not 0 <= rule["priority"] <= 65535
    ):
        return False
    for key, value in rule.items():
        if value is None:
            continue
        if key in scalar and (not isinstance(value, str) or not value):
            return False
        if key in lists and (not isinstance(value, list) or not all(isinstance(item, str) and item for item in value)):
            return False
    return (
        all(
            _rule_values(rule, single, plural, address=address)
            for single, plural, address in (
                ("sourceAddressPrefix", "sourceAddressPrefixes", True),
                ("destinationAddressPrefix", "destinationAddressPrefixes", True),
                ("sourcePortRange", "sourcePortRanges", False),
                ("destinationPortRange", "destinationPortRanges", False),
            )
        )
        and all(
            _address(value, expanded=True) is not None
            for key in ("expandedSourceAddressPrefix", "expandedDestinationAddressPrefix")
            for value in (rule.get(key) or [])
        )
        and all(_expanded_addresses_consistent(rule, side, tag_map) for side in ("Source", "Destination"))
    )


def _outbound_manager_deny(rule: Any, tag_map: dict[str, Any] | None) -> bool:
    return _known_nsg_rule(rule, tag_map) and rule["direction"] == "Outbound" and rule["access"] == "Deny"


def _stock_subnet_defaults(  # pylint: disable=too-many-locals,too-many-return-statements
    rules: Any, *, effective: bool, tag_map: dict[str, Any] | None = None, nsg_id: str | None = None
) -> bool:
    wildcard = ["0.0.0.0/0", "::/0"]
    expected = (
        ("AllowVnetInBound", "Inbound", "Allow", 65000, ["VirtualNetwork"], ["VirtualNetwork"]),
        ("AllowAzureLoadBalancerInBound", "Inbound", "Allow", 65001, ["AzureLoadBalancer"], wildcard),
        ("DenyAllInBound", "Inbound", "Deny", 65500, wildcard, wildcard),
        ("AllowVnetOutBound", "Outbound", "Allow", 65000, ["VirtualNetwork"], ["VirtualNetwork"]),
        ("AllowInternetOutBound", "Outbound", "Allow", 65001, wildcard, ["Internet"]),
        ("DenyAllOutBound", "Outbound", "Deny", 65500, wildcard, wildcard),
    )
    if not isinstance(rules, list) or len(rules) != len(expected):
        return False
    for name, direction, access, priority, source, destination in expected:
        matches = [
            rule
            for rule in rules
            if isinstance(rule, dict)
            and rule.get("name") in ((name, f"defaultSecurityRules/{name}") if effective else (name,))
        ]
        if len(matches) != 1:
            return False
        rule = matches[0]
        if (  # pylint: disable=too-many-boolean-expressions
            rule.get("direction") != direction
            or rule.get("access") != access
            or isinstance(rule.get("priority"), bool)
            or not isinstance(rule.get("priority"), int)
            or rule["priority"] != priority
            or rule.get("protocol") != ("All" if effective else "*")
        ):
            return False
        if effective:
            if not _known_nsg_rule(rule, tag_map):
                return False
            for side, expected_addresses in (("source", source), ("destination", destination)):
                prefixes = rule.get(f"{side}AddressPrefixes")
                if (
                    not isinstance(prefixes, list)
                    or len(prefixes) != len(expected_addresses)
                    or set(prefixes) != set(expected_addresses)
                    or rule.get(f"{side}AddressPrefix") not in prefixes
                ):
                    return False
            for side in ("source", "destination"):
                if rule.get(f"{side}PortRange") != "0-65535" or rule.get(f"{side}PortRanges") != ["0-65535"]:
                    return False
        elif not _stock_subnet_default_metadata(rule, source, destination, nsg_id):
            return False
    return True


def _stock_subnet_default_metadata(
    rule: dict[str, Any], source: list[str], destination: list[str], nsg_id: str | None
) -> bool:
    allowed = {
        "access",
        "description",
        "destinationAddressPrefix",
        "destinationAddressPrefixes",
        "destinationApplicationSecurityGroups",
        "destinationPortRange",
        "destinationPortRanges",
        "direction",
        "etag",
        "id",
        "name",
        "priority",
        "protocol",
        "provisioningState",
        "resourceGroup",
        "sourceAddressPrefix",
        "sourceAddressPrefixes",
        "sourceApplicationSecurityGroups",
        "sourcePortRange",
        "sourcePortRanges",
        "type",
    }
    if set(rule) - allowed:
        return False
    if "id" in rule or "resourceGroup" in rule:
        reference = {key: rule[key] for key in ("id", "resourceGroup") if key in rule}
        if not nsg_id or (_subresource_id(reference, allow_resource_group=True) or "").lower() != (
            f"{nsg_id}/defaultSecurityRules/{rule['name']}".lower()
        ):
            return False
    if rule.get("provisioningState") not in (None, "Succeeded"):
        return False
    if "type" in rule and (
        not isinstance(rule["type"], str)
        or rule["type"].lower() != "microsoft.network/networksecuritygroups/defaultsecurityrules"
    ):
        return False
    for side, prefixes in (("source", source), ("destination", destination)):
        expected = "*" if prefixes == ["0.0.0.0/0", "::/0"] else prefixes[0]
        if (
            rule.get(f"{side}AddressPrefix") != expected
            or rule.get(f"{side}AddressPrefixes") not in (None, [], [expected])
            or rule.get(f"{side}ApplicationSecurityGroups") not in (None, [])
            or rule.get(f"{side}PortRange") != "*"
            or rule.get(f"{side}PortRanges") not in (None, [], ["*"])
        ):
            return False
    return True


def _json_sha256(value: Any) -> str:
    serialized = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _inventory_sha256(resource_ids: list[str]) -> str:
    normalized = "\n".join(sorted(resource_id.lower() for resource_id in resource_ids)) + "\n"
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def _governance_paths(lab: Lab, *, require_scoped: bool = False) -> tuple[Path, Path]:
    parent = lab.state_path.parent
    names = ("gateway-governance-trust", "gateway-governance-baseline")
    scoped = tuple(parent / f"{name}-{lab.lab_id}.json" for name in names)
    selected = (
        scoped
        if require_scoped or any(os.path.lexists(path) for path in scoped)
        else tuple(parent / f"{name}.json" for name in names)
    )
    return _safe_output(selected[0]), _safe_output(selected[1])


def _inventory_resource_id(group_id: str, resource_id: Any) -> bool:
    if not isinstance(resource_id, str):
        return False
    prefix = f"{group_id}/providers/"
    if not resource_id.lower().startswith(prefix.lower()):
        return False
    segments = resource_id[len(prefix) :].split("/")
    if len(segments) < 3 or len(segments) % 2 != 1:
        return False
    if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", segments[0]) is None:
        return False
    return all(
        segment not in {".", ".."} and re.fullmatch(r"[^/\\\s?#%]+", segment) is not None for segment in segments[1:]
    )


def _governance_trust(lab: Lab, pin: _GovernancePin | None = None) -> dict[str, Any]:  # pylint: disable=too-many-branches
    _require_governance_pin(pin, False)
    path, _ = _governance_paths(lab, require_scoped=pin is not None)
    if pin is None and (not isinstance(GOVERNANCE_TRUST_PUBLIC_KEY_PEM, str) or not GOVERNANCE_TRUST_PUBLIC_KEY_PEM):
        raise RuntimeError("The gateway governance trust root is not pinned in the deployment source.")
    try:
        envelope = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(envelope, dict) or set(envelope) != {"format", "payload", "signature"}:
            raise ValueError
        if envelope["format"] != GOVERNANCE_TRUST_FORMAT or not isinstance(envelope["payload"], dict):
            raise ValueError
        signature = base64.b64decode(envelope["signature"], validate=True)
        key = (
            pin.key
            if pin is not None
            else serialization.load_pem_public_key(GOVERNANCE_TRUST_PUBLIC_KEY_PEM.encode("ascii"))
        )
        if not isinstance(key, Ed25519PublicKey):
            raise ValueError
        payload = envelope["payload"]
        serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        key.verify(signature, serialized)
    except InvalidSignature:
        raise RuntimeError("The private gateway governance trust record signature is invalid.") from None
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, json.JSONDecodeError, UnsupportedAlgorithm):
        raise RuntimeError("The private gateway governance trust record is unavailable or malformed.") from None

    expected_keys = {
        "format",
        "lab_id",
        "subscription_id",
        "resource_group_id",
        "trusted_application_id",
        "trusted_object_id",
        "original_inventory_resource_ids",
        "network_manager",
        "subnet_nsgs",
    }
    if set(payload) != expected_keys:
        raise RuntimeError("The private gateway governance trust record has an unexpected schema.")
    uuid_pattern = r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    if (
        payload.get("format") != GOVERNANCE_TRUST_FORMAT
        or payload.get("lab_id") != lab.lab_id
        or str(payload.get("subscription_id", "")).lower() != lab.subscription_id.lower()
        or str(payload.get("resource_group_id", "")).lower() != group_id.lower()
    ):
        raise RuntimeError("The private gateway governance trust record targets a different lab.")
    if any(
        re.fullmatch(uuid_pattern, str(payload.get(key, ""))) is None
        for key in ("trusted_application_id", "trusted_object_id")
    ):
        raise RuntimeError("The private gateway governance trust record has invalid identity pins.")
    manager = payload.get("network_manager")
    if (
        not isinstance(manager, dict)
        or set(manager) != {"id", "effective_rule"}
        or not isinstance(manager.get("id"), str)
        or not isinstance(manager.get("effective_rule"), dict)
        or re.fullmatch(
            r"/subscriptions/[^/\s]+/resourceGroups/[^/\s]+"
            r"/providers/Microsoft\.Network/(?:networkManagers|adminNetworkSecurityGroups)/[^/\s]+",
            manager["id"],
            re.IGNORECASE,
        )
        is None
    ):
        raise RuntimeError("The private gateway governance trust record has no exact Network Manager policy.")
    original_ids = payload.get("original_inventory_resource_ids")
    subnet_nsgs = payload.get("subnet_nsgs")
    if not isinstance(original_ids, list) or not isinstance(subnet_nsgs, list):
        raise RuntimeError("The private gateway governance trust record has malformed inventory evidence.")
    if (
        len(subnet_nsgs) not in (0, 3)
        or bool(original_ids) != bool(subnet_nsgs)
        or any(not isinstance(entry, dict) for entry in subnet_nsgs)
        or any(not _inventory_resource_id(group_id, resource_id) for resource_id in original_ids)
        or len({resource_id.lower() for resource_id in original_ids}) != len(original_ids)
    ):
        raise RuntimeError("The private gateway governance trust record has malformed inventory evidence.")
    return payload


def _governance_baseline(  # pylint: disable=too-many-branches,too-many-boolean-expressions,too-many-locals,too-many-statements
    lab: Lab, pin: _GovernancePin | None = None
) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    trust = _governance_trust(lab, pin)
    _, path = _governance_paths(lab, require_scoped=pin is not None)
    try:
        baseline = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise RuntimeError("The private gateway governance baseline is unavailable or malformed.") from None
    expected_keys = {
        "format",
        "lab_id",
        "subscription_id",
        "resource_group_id",
        "original_inventory_sha256",
        "current_inventory_sha256",
        "trusted_application_id",
        "trusted_object_id",
        "subnet_nsgs",
    }
    if not isinstance(baseline, dict) or set(baseline) != expected_keys:
        raise RuntimeError("The gateway governance baseline has an unexpected schema.")
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    subscription_id = baseline.get("subscription_id")
    resource_group_id = baseline.get("resource_group_id")
    if (
        baseline.get("format") != GOVERNANCE_BASELINE_FORMAT
        or baseline.get("lab_id") != lab.lab_id
        or not isinstance(subscription_id, str)
        or subscription_id.lower() != lab.subscription_id.lower()
        or not isinstance(resource_group_id, str)
        or resource_group_id.lower() != group_id.lower()
    ):
        raise RuntimeError("The gateway governance baseline targets a different lab.")
    for key in ("trusted_application_id", "trusted_object_id"):
        if baseline.get(key) != trust.get(key):
            raise RuntimeError("The gateway governance baseline identities do not match the signed trust record.")
    for key in ("original_inventory_sha256", "current_inventory_sha256"):
        if not isinstance(baseline.get(key), str) or re.fullmatch(r"[0-9a-f]{64}", baseline[key]) is None:
            raise RuntimeError("The gateway governance baseline has an invalid inventory digest.")
    trusted_ids = {}
    for key in ("trusted_application_id", "trusted_object_id"):
        value = baseline.get(key)
        if (
            not isinstance(value, str)
            or re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", value)
            is None
        ):
            raise RuntimeError("The gateway governance baseline has an invalid trusted identity.")
        trusted_ids[key] = value.lower()
    entries = baseline.get("subnet_nsgs")
    if not isinstance(entries, list) or len(entries) != 3:
        raise RuntimeError("The gateway governance baseline must attest exactly three subnet NSGs.")
    if entries != trust["subnet_nsgs"] or not trust["original_inventory_resource_ids"]:
        raise RuntimeError("The gateway governance baseline differs from its signed private evidence.")
    expected_entry_keys = {"id", "type", "tags", "state", "subnet_id", "security_rules_sha256", "activity_event"}
    resource_ids = set()
    subnet_ids = set()
    event_ids = set()
    progress_ids = set()
    event_times = set()
    correlation_ids = set()
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != expected_entry_keys:
            raise RuntimeError("The gateway governance baseline has a malformed subnet NSG record.")
        resource_id = entry.get("id")
        subnet_id = entry.get("subnet_id")
        if not isinstance(resource_id, str) or not isinstance(subnet_id, str):
            raise RuntimeError("The gateway governance baseline has an invalid subnet NSG identity.")
        subnet_match = re.fullmatch(
            re.escape(group_id)
            + r"/providers/Microsoft\.Network/virtualNetworks/inventory-vnet/subnets/([A-Za-z0-9_-]+)",
            subnet_id,
            re.IGNORECASE,
        )
        expected_resource_id = (
            f"{group_id}/providers/Microsoft.Network/networkSecurityGroups/"
            f"inventory-vnet-{subnet_match.group(1)}-nsg-{lab.location}"
            if subnet_match
            else ""
        )
        if (
            not subnet_match
            or resource_id.lower() != expected_resource_id.lower()
            or resource_id.lower() in resource_ids
            or subnet_id.lower() in subnet_ids
            or entry.get("type") != "Microsoft.Network/networkSecurityGroups"
            or not isinstance(entry.get("tags"), dict)
            or entry["tags"].get("managedBy") != OWNER
            or entry["tags"].get("labId") != lab.lab_id
            or any(
                not isinstance(key, str) or not key.strip() or not isinstance(value, str) or not value.strip()
                for key, value in entry["tags"].items()
            )
            or entry.get("state") != "Succeeded"
            or not isinstance(entry.get("security_rules_sha256"), str)
            or re.fullmatch(r"[0-9a-f]{64}", entry["security_rules_sha256"]) is None
        ):
            raise RuntimeError("The gateway governance baseline contains an unexpected subnet NSG.")
        event = entry.get("activity_event")
        event_keys = {
            "id",
            "time",
            "correlation_id",
            "authorization_scope",
            "caller_application_id",
            "caller_object_id",
            "status",
            "operation_name",
        }
        if not isinstance(event, dict) or set(event) not in (event_keys, event_keys | {"progress_event_ids"}):
            raise RuntimeError("The gateway governance baseline has incomplete activity provenance.")
        signed_progress = event.get("progress_event_ids", {})
        if not isinstance(signed_progress, dict) or set(signed_progress) - {"Started", "Accepted"}:
            raise RuntimeError("The gateway governance baseline has incomplete activity provenance.")
        for progress_id in signed_progress.values():
            if not _valid_operation_id(progress_id) or progress_id.lower() in progress_ids:
                raise RuntimeError("The gateway governance activity provenance is unexpected or contradictory.")
            progress_ids.add(progress_id.lower())
        event_id = event.get("id")
        correlation_id = event.get("correlation_id")
        event_time = event.get("time")
        try:
            parsed_time = (
                datetime.fromisoformat(event_time.replace("Z", "+00:00")) if isinstance(event_time, str) else None
            )
            if parsed_time is not None:
                _activity_fraction_tail(event_time)
        except ValueError:
            parsed_time = None
        if (
            not isinstance(event_id, str)
            or re.fullmatch(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
                event_id,
            )
            is None
            or not isinstance(correlation_id, str)
            or re.fullmatch(
                r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
                correlation_id,
            )
            is None
            or parsed_time is None
            or parsed_time.tzinfo is None
            or event_id.lower() in event_ids
            or parsed_time.astimezone(timezone.utc).isoformat() in event_times
            or correlation_id.lower() in correlation_ids
            or str(event.get("authorization_scope", "")).lower() != resource_id.lower()
            or str(event.get("caller_application_id", "")).lower() != trusted_ids["trusted_application_id"]
            or str(event.get("caller_object_id", "")).lower() != trusted_ids["trusted_object_id"]
            or event.get("status") != "Succeeded"
            or event.get("operation_name") != "Microsoft.Network/networkSecurityGroups/write"
        ):
            raise RuntimeError("The gateway governance activity provenance is unexpected or contradictory.")
        resource_ids.add(resource_id.lower())
        subnet_ids.add(subnet_id.lower())
        event_ids.add(event_id.lower())
        event_times.add(parsed_time.astimezone(timezone.utc).isoformat())
        correlation_ids.add(correlation_id.lower())
    if event_ids.intersection(progress_ids):
        raise RuntimeError("The gateway governance activity provenance is unexpected or contradictory.")
    if resource_ids.intersection(resource_id.lower() for resource_id in trust["original_inventory_resource_ids"]):
        raise RuntimeError("The signed original inventory overlaps the governance subnet NSGs.")
    return baseline, entries, trust


def _check_governance_inventory(
    lab: Lab, baseline: dict[str, Any], entries: list[dict[str, Any]], trust: dict[str, Any]
) -> None:
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    resources = _az(lab, "resource", "list", "--resource-group", lab.resource_group)
    signed_ids = {resource_id.lower() for resource_id in trust["original_inventory_resource_ids"]}
    subnet_nsg_ids = {entry["id"].lower() for entry in entries}
    expected_ids = signed_ids | subnet_nsg_ids
    if not isinstance(resources, list) or _has_continuation(resources) or len(resources) != len(expected_ids):
        raise RuntimeError("The current resource inventory is incomplete or differs from the attested resources.")
    resource_ids = []
    for resource in resources:
        if not isinstance(resource, dict):
            raise RuntimeError("The current resource inventory contains an unknown resource.")
        resource_id = resource.get("id")
        if not _inventory_resource_id(group_id, resource_id):
            raise RuntimeError("The current resource inventory contains an invalid identity.")
        resource_ids.append(resource_id)
    if len({resource_id.lower() for resource_id in resource_ids}) != len(resource_ids):
        raise RuntimeError("The current resource inventory contains duplicate identities.")
    original_ids = [resource_id for resource_id in resource_ids if resource_id.lower() not in subnet_nsg_ids]
    if {resource_id.lower() for resource_id in resource_ids} != expected_ids:
        raise RuntimeError("The current resources differ from the signed original inventory evidence.")
    if _inventory_sha256(trust["original_inventory_resource_ids"]) != baseline["original_inventory_sha256"]:
        raise RuntimeError("The original inventory digest does not match the signed original inventory evidence.")
    if _inventory_sha256(resource_ids) != baseline["current_inventory_sha256"] or _inventory_sha256(
        original_ids
    ) != _inventory_sha256(trust["original_inventory_resource_ids"]):
        raise RuntimeError("The current resources are not the signed original inventory plus the three subnet NSGs.")


def _check_governance_baseline(lab: Lab, attached_nsg_id: str, pin: _GovernancePin | None = None) -> None:
    baseline, entries, trust = _governance_baseline(lab, pin)
    if attached_nsg_id.lower() not in {entry["id"].lower() for entry in entries}:
        raise RuntimeError("The attached subnet NSG is not covered by trusted governance provenance.")
    _check_governance_inventory(lab, baseline, entries, trust)
    for entry in entries:
        subnet_name = entry["subnet_id"].rsplit("/", 1)[1]
        subnet = _az(
            lab,
            "network",
            "vnet",
            "subnet",
            "show",
            "--resource-group",
            lab.resource_group,
            "--vnet-name",
            "inventory-vnet",
            "--name",
            subnet_name,
        )
        if (
            not _same_id(subnet, entry["subnet_id"])
            or subnet.get("properties") is not None
            or subnet.get("provisioningState") != "Succeeded"
            or _has_continuation(subnet)
            or (_subresource_id(subnet.get("networkSecurityGroup"), allow_resource_group=True) or "").lower()
            != entry["id"].lower()
        ):
            raise RuntimeError("A governance-attested subnet does not reference its expected NSG.")
        _check_subnet_nsg(
            lab,
            entry["id"],
            entry["subnet_id"],
            expected=entry,
        )


def _bounded_snapshot(  # pylint: disable=too-many-locals,too-many-branches,too-many-statements,too-many-boolean-expressions
    lab: Lab, pin: _GovernancePin | None = None
) -> tuple[dict[str, Any], list[dict[str, Any]], datetime]:
    """Authenticate an externally signed, per-lab point-in-time snapshot."""
    _require_governance_pin(pin, True)
    if pin is None:
        raise ValueError("Bounded provenance requires an independently pinned governance public key.")
    _, entries, trust = _governance_baseline(lab, pin)
    path = _safe_output(lab.state_path.parent / f"gateway-governance-snapshot-{lab.lab_id}.json")
    try:
        envelope = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(envelope, dict) or set(envelope) != {"format", "payload", "signature"}:
            raise ValueError
        if envelope["format"] != "gateway-governance-snapshot/v1" or not isinstance(envelope["payload"], dict):
            raise ValueError
        payload = envelope["payload"]
        serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        pin.key.verify(base64.b64decode(envelope["signature"], validate=True), serialized)
    except (OSError, UnicodeError, ValueError, TypeError, KeyError, InvalidSignature, UnsupportedAlgorithm):
        raise RuntimeError("The bounded snapshot is unavailable, malformed, or untrusted.") from None
    expected = {
        "format",
        "lab_id",
        "subscription_id",
        "resource_group_id",
        "trusted_application_id",
        "trusted_object_id",
        "capture_time",
        "subnet_nsgs",
    }
    if set(payload) != expected or payload["format"] != "gateway-governance-snapshot/v1":
        raise RuntimeError("The bounded snapshot has an unexpected schema.")
    for field in ("lab_id", "subscription_id", "resource_group_id", "trusted_application_id", "trusted_object_id"):
        if not isinstance(payload[field], str) or payload[field].lower() != trust[field].lower():
            raise RuntimeError("The bounded snapshot targets a different lab or governance actor.")
    try:
        capture_instant = _activity_time(payload["capture_time"])
        captured = capture_instant[0]
    except (ValueError, TypeError, AttributeError, OverflowError):
        raise RuntimeError("The bounded snapshot capture time is invalid.") from None
    now = datetime.now(timezone.utc)
    if not (now - timedelta(hours=24), "") <= capture_instant <= (now, ""):
        raise RuntimeError("The bounded snapshot is stale or outside activity-log retention.")
    snapshots = payload["subnet_nsgs"]
    if not isinstance(snapshots, list) or len(snapshots) != len(entries):
        raise RuntimeError("The bounded snapshot inventory is incomplete.")
    if any(not isinstance(item, dict) or set(item) != {"id", "nsg"} for item in snapshots):
        raise RuntimeError("The bounded snapshot NSG records are malformed.")
    by_id = {}
    for item in snapshots:
        if not isinstance(item["id"], str) or item["id"].lower() in by_id:
            raise RuntimeError("The bounded snapshot contains duplicate or invalid identities.")
        by_id[item["id"].lower()] = item["nsg"]
    if set(by_id) != {entry["id"].lower() for entry in entries}:
        raise RuntimeError("The bounded snapshot does not match the signed governance inventory.")
    seen_guids = set()
    for entry in entries:
        snapshot = by_id[entry["id"].lower()]
        if not isinstance(snapshot, dict):
            raise RuntimeError("The bounded snapshot NSG is malformed.")
        guid = snapshot.get("resourceGuid")
        etag = snapshot.get("etag")
        if (
            not isinstance(guid, str)
            or re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", guid)
            is None
            or guid.lower() in seen_guids
            or not isinstance(etag, str)
            or not etag.strip()
            or _activity_time(entry["activity_event"]["time"]) >= capture_instant
        ):
            raise RuntimeError("The bounded snapshot lacks fresh NSG identity metadata.")
        seen_guids.add(guid.lower())
    return by_id, entries, captured


class _NoRedirect(urlrequest.HTTPRedirectHandler):
    # pylint: disable=too-many-arguments,too-many-positional-arguments
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        return None


def _activity_cursor(lab: Lab, url: str, expected_filter: str) -> str | None:  # pylint: disable=too-many-return-statements
    endpoint = f"/subscriptions/{lab.subscription_id}/providers/Microsoft.Insights/eventtypes/management/values"
    try:
        if any(ord(c) <= 32 or ord(c) == 127 for c in url) or "#" in url or re.search(r"%(?![0-9a-fA-F]{2})", url):
            return None
        parsed = urlsplit(url)
        if not (
            parsed.scheme == "https"
            and parsed.hostname == "management.azure.com"
            and parsed.netloc.lower() in {"management.azure.com", "management.azure.com:443"}
            and parsed.port in (None, 443)
            and parsed.username is None
            and parsed.password is None
            and parsed.path.lower() == endpoint.lower()
            and bool(parsed.query)
            and not parsed.fragment
        ):
            return None
        params = {}
        for name, value in parse_qsl(parsed.query, keep_blank_values=True, strict_parsing=True, errors="strict"):
            name = name.lower()
            if name not in {"api-version", "$filter", "$skiptoken"} or name in params:
                return None
            if not value.strip() or any(ord(c) < 32 or ord(c) == 127 for c in value):
                return None
            params[name] = value
        if (
            "$skiptoken" not in params
            or ("api-version" in params and params["api-version"] != "2015-04-01")
            or ("$filter" in params and params["$filter"] != expected_filter)
        ):
            return None
        return params["$skiptoken"]
    except (ValueError, UnicodeError):
        return None


def _activity_continuation(lab: Lab, url: str, expected_filter: str) -> Any:
    if _activity_cursor(lab, url, expected_filter) is None:
        raise RuntimeError("The activity-log continuation is unsafe.")
    try:
        token = _az(lab, "account", "get-access-token", "--resource", "https://management.azure.com")
        access_token = token.get("accessToken") if isinstance(token, dict) else None
        if not isinstance(access_token, str) or not access_token or "\r" in access_token or "\n" in access_token:
            raise ValueError
        req = urlrequest.Request(url, headers={"Authorization": f"Bearer {access_token}"})
        opener = urlrequest.build_opener(urlrequest.ProxyHandler({}), _NoRedirect())
        with opener.open(req, timeout=75) as response:
            return json.load(response)
    except (RuntimeError, ValueError, OSError, urlerror.URLError, UnicodeError, json.JSONDecodeError):
        raise RuntimeError("The activity-log continuation failed or was malformed.") from None


def _activity_fraction_tail(value: str) -> str:
    """Keep sub-microsecond precision that datetime.fromisoformat otherwise discards."""
    match = re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.(\d+))?(?:Z|[+-]\d\d:\d\d)", value)
    if match is None:
        raise ValueError("Invalid activity timestamp")
    return (match.group(1) or "")[6:].rstrip("0")


def _activity_time(value: str) -> tuple[datetime, str]:
    """Compare UTC instants without discarding fractional digits beyond microseconds."""
    tail = _activity_fraction_tail(value)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.utcoffset() is None:
        raise ValueError("Activity timestamp requires an offset")
    return parsed.astimezone(timezone.utc), tail


def _activity_digest(event: dict[str, Any]) -> str:
    comparable = dict(event)
    if "submissionTimestamp" in comparable:
        _activity_time(comparable["submissionTimestamp"])
        comparable["submissionTimestamp"] = None
    return _json_sha256(comparable)


def _valid_operation_id(value: Any) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", value)
        is not None
    )


def _creation_progress(event: dict[str, Any], entry: dict[str, Any]) -> bool:
    """Require independent identifiers and actor evidence linking progress to one creation."""
    attested = entry["activity_event"]
    claims = event.get("claims")
    operation_id = event.get("operationId")
    substatus = event.get("subStatus", {"value": ""})
    status = event["status"]["value"]
    return (
        event["operationName"]["value"] == attested["operation_name"]
        and status in {"Started", "Accepted"}
        and event["eventDataId"].lower() == str(attested.get("progress_event_ids", {}).get(status, "")).lower()
        and isinstance(substatus, dict)
        and substatus.get("value") == ("" if status == "Started" else "Created")
        and _activity_time(event["eventTimestamp"]) < _activity_time(attested["time"])
        and str(event.get("correlationId", "")).lower() == attested["correlation_id"].lower()
        and isinstance(claims, dict)
        and str(claims.get("appid", "")).lower() == attested["caller_application_id"].lower()
        and str(claims.get("http://schemas.microsoft.com/identity/claims/objectidentifier", "")).lower()
        == attested["caller_object_id"].lower()
        and _valid_operation_id(operation_id)
    )


def _remember_creation_progress(
    event: dict[str, Any],
    entry: dict[str, Any] | None,
    progress: dict[str, dict[str, tuple[datetime, str]]],
) -> bool:
    if not entry or not _creation_progress(event, entry):
        return False
    attested_id = entry["activity_event"]["id"].lower()
    status = event["status"]["value"]
    records = progress.setdefault(attested_id, {})
    if status in records:
        raise RuntimeError("Activity-log creation progress attribution is ambiguous.")
    records[status] = _activity_time(event["eventTimestamp"])
    return True


def _verify_creation_progress(
    progress: dict[str, dict[str, tuple[datetime, str]]], success_operations: dict[str, Any]
) -> None:
    for event_id, records in progress.items():
        operation_id = success_operations[event_id]
        if not _valid_operation_id(operation_id) or (
            "Started" in records and "Accepted" in records and records["Started"] >= records["Accepted"]
        ):
            raise RuntimeError("Activity-log creation progress attribution is incomplete or contradictory.")


def _activity_filter(lab: Lab, start: datetime, end: datetime) -> str:
    return (
        f"eventTimestamp ge '{start.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')}' "
        f"and eventTimestamp le '{end.astimezone(timezone.utc).isoformat().replace('+00:00', 'Z')}' "
        f"and resourceGroupName eq '{lab.resource_group}'"
    )


def _verify_activity_partitions(  # pylint: disable=too-many-locals,too-many-branches
    lab: Lab, start: datetime, end: datetime, observed: dict[str, str]
) -> None:
    """Cross-check cursor results against single-page scoped queries with overlapping endpoints."""
    endpoint = f"https://management.azure.com/subscriptions/{lab.subscription_id}"
    endpoint += "/providers/Microsoft.Insights/eventtypes/management/values"
    midpoint = start + (end - start) // 2
    if midpoint in (start, end):
        raise RuntimeError("Activity-log partition is too dense to verify.")
    pending = [(start, midpoint), (midpoint, end)]
    verified: dict[str, str] = {}
    queries = 0
    while pending:
        lower, upper = pending.pop()
        queries += 1
        if queries > 10000:
            raise RuntimeError("Activity-log partition verification exceeded its limit.")
        url = f"{endpoint}?api-version=2015-04-01&$filter={_activity_filter(lab, lower, upper)}"
        try:
            page = _az(lab, "rest", "--method", "get", "--url", url, "--resource", "https://management.azure.com")
        except (RuntimeError, ValueError, OSError):
            raise RuntimeError("Activity-log partition verification failed.") from None
        if not isinstance(page, dict) or set(page) - {"value", "nextLink"} or not isinstance(page.get("value"), list):
            raise RuntimeError("Activity-log partition verification is incomplete or malformed.")
        if page.get("nextLink") is not None:
            if not isinstance(page["nextLink"], str) or not page["nextLink"]:
                raise RuntimeError("Activity-log partition continuation is malformed.")
            if _activity_cursor(lab, page["nextLink"], _activity_filter(lab, lower, upper)) is None:
                raise RuntimeError("Activity-log partition continuation is unsafe.")
            midpoint = lower + (upper - lower) // 2
            if midpoint in (lower, upper):
                raise RuntimeError("Activity-log partition is too dense to verify.")
            pending.extend(((lower, midpoint), (midpoint, upper)))
            continue
        for event in page["value"]:
            try:
                identity = event["eventDataId"]
                timestamp = _activity_time(event["eventTimestamp"])
                if (
                    not isinstance(identity, str)
                    or re.fullmatch(
                        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", identity
                    )
                    is None
                    or not (lower, "") <= timestamp <= (upper, "")
                ):
                    raise ValueError
                identity = identity.lower()
                digest = _activity_digest(event)
                if identity in verified and verified[identity] != digest:
                    raise ValueError
                verified[identity] = digest
            except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
                raise RuntimeError("Activity-log partition contains malformed or contradictory events.") from None
    if verified != observed:
        raise RuntimeError("Activity-log pagination disagrees with independently scoped partitions.")


def _check_bounded_activity(  # pylint: disable=too-many-locals,too-many-branches,too-many-boolean-expressions,too-many-statements
    lab: Lab, entries: list[dict[str, Any]], captured: datetime
) -> None:
    """Read every REST page; Azure may still publish events after this check."""
    end = datetime.now(timezone.utc)
    start = min(datetime.fromisoformat(entry["activity_event"]["time"].replace("Z", "+00:00")) for entry in entries)
    if captured > end or captured < end - timedelta(hours=24) or start < end - timedelta(hours=24):
        raise RuntimeError("The bounded snapshot is stale or outside activity-log retention.")
    endpoint = f"/subscriptions/{lab.subscription_id}/providers/Microsoft.Insights/eventtypes/management/values"
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    filt = _activity_filter(lab, start, end)
    url = f"https://management.azure.com{endpoint}?api-version=2015-04-01&$filter={filt}"
    visited = set()
    cursors = set()
    event_ids = set()
    observed_events: dict[str, str] = {}
    nsg_ids = {entry["id"].lower() for entry in entries}
    expected_events = {entry["activity_event"]["id"].lower(): entry for entry in entries}
    expected_targets = {entry["id"].lower(): entry for entry in entries}
    progress: dict[str, dict[str, tuple[datetime, str]]] = {}
    success_operations: dict[str, Any] = {}
    matched_events = set()
    while url:
        if url in visited or len(visited) >= 10000:
            raise RuntimeError("Activity-log pagination is cyclic or incomplete.")
        visited.add(url)
        try:
            page = (
                _az(lab, "rest", "--method", "get", "--url", url, "--resource", "https://management.azure.com")
                if len(visited) == 1
                else _activity_continuation(lab, url, filt)
            )
        except (RuntimeError, ValueError, OSError):
            raise RuntimeError("The activity-log query failed or its continuation is unsupported.") from None
        if not isinstance(page, dict) or set(page) - {"value", "nextLink"} or not isinstance(page.get("value"), list):
            raise RuntimeError("The activity-log page is incomplete or malformed.")
        for event in page["value"]:
            if not isinstance(event, dict):
                raise RuntimeError("The activity-log event is malformed.")
            identity, target, operation = event.get("eventDataId"), event.get("resourceId"), event.get("operationName")
            try:
                timestamp = _activity_time(event["eventTimestamp"])
            except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
                raise RuntimeError("The activity-log event time is missing or malformed.") from None
            if (
                not isinstance(identity, str)
                or re.fullmatch(
                    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", identity
                )
                is None
                or identity.lower() in event_ids
                or not isinstance(target, str)
                or not (target.lower() == group_id.lower() or _inventory_resource_id(group_id, target))
                or not isinstance(operation, dict)
                or not isinstance(operation.get("value"), str)
                or not operation["value"]
                or not (start, "") <= timestamp <= (end, "")
            ):
                raise RuntimeError("The activity-log event is incomplete or contradictory.")
            event_ids.add(identity.lower())
            try:
                observed_events[identity.lower()] = _activity_digest(event)
            except (TypeError, ValueError, AttributeError, OverflowError):
                raise RuntimeError("The activity-log event submission time is malformed.") from None
            target = target.lower()
            if target == group_id.lower() or any(target == nsg or target.startswith(nsg + "/") for nsg in nsg_ids):
                authorization = event.get("authorization")
                status = event.get("status")
                if (
                    not isinstance(authorization, dict)
                    or str(authorization.get("scope", "")).lower() != target
                    or str(authorization.get("action", "")).lower() != operation["value"].lower()
                    or not isinstance(status, dict)
                    or not isinstance(status.get("value"), str)
                    or not status["value"]
                ):
                    raise RuntimeError("The activity-log event attribution is incomplete or contradictory.")
                if identity.lower() in expected_events:
                    entry = expected_events[identity.lower()]
                    attested = entry["activity_event"]
                    claims = event.get("claims")
                    if (
                        target != entry["id"].lower()
                        or timestamp != _activity_time(attested["time"])
                        or str(event.get("correlationId", "")).lower() != attested["correlation_id"].lower()
                        or operation["value"] != attested["operation_name"]
                        or status["value"] != attested["status"]
                        or not isinstance(claims, dict)
                        or str(claims.get("appid", "")).lower() != attested["caller_application_id"].lower()
                        or str(claims.get("http://schemas.microsoft.com/identity/claims/objectidentifier", "")).lower()
                        != attested["caller_object_id"].lower()
                    ):
                        raise RuntimeError("The attested creation event is contradictory.")
                    matched_events.add(identity.lower())
                    success_operations[identity.lower()] = event.get("operationId")
                else:
                    action = operation["value"].lower()
                    group_read = target == group_id.lower() and action == (
                        "microsoft.resources/subscriptions/resourcegroups/read"
                    )
                    nsg_read = target in nsg_ids and action == "microsoft.network/networksecuritygroups/read"
                    child_read = (
                        any(target.startswith(nsg + "/") for nsg in nsg_ids)
                        and action.startswith("microsoft.network/networksecuritygroups/")
                        and action.endswith("/read")
                    )
                    if not (group_read or nsg_read or child_read) and not _remember_creation_progress(
                        event, expected_targets.get(target), progress
                    ):
                        raise RuntimeError("Activity-log history contains an NSG or resource-group mutation.")
        next_link = page.get("nextLink")
        if next_link is None:
            break
        if not isinstance(next_link, str) or not next_link:
            raise RuntimeError("The activity-log continuation is malformed.")
        cursor = _activity_cursor(lab, next_link, filt)
        if cursor is None:
            raise RuntimeError("The activity-log continuation is unsafe.")
        if cursor in cursors:
            raise RuntimeError("Activity-log pagination is cyclic or incomplete.")
        cursors.add(cursor)
        url = next_link
    if matched_events != set(expected_events):
        raise RuntimeError("Activity-log history is missing an attested creation event.")
    _verify_creation_progress(progress, success_operations)
    if len(visited) > 1:
        _verify_activity_partitions(lab, start, end, observed_events)


def _check_bounded_provenance(lab: Lab, snapshot: tuple[dict[str, Any], list[dict[str, Any]], datetime]) -> None:
    snapshots, entries, captured = snapshot
    _check_bounded_activity(lab, entries, captured)
    for entry in entries:
        subnet = _az(
            lab,
            "network",
            "vnet",
            "subnet",
            "show",
            "--resource-group",
            lab.resource_group,
            "--vnet-name",
            "inventory-vnet",
            "--name",
            entry["subnet_id"].rsplit("/", 1)[1],
        )
        if (
            not _same_id(subnet, entry["subnet_id"])
            or subnet.get("properties") is not None
            or subnet.get("provisioningState") != "Succeeded"
            or _has_continuation(subnet)
            or (_subresource_id(subnet.get("networkSecurityGroup"), allow_resource_group=True) or "").lower()
            != entry["id"].lower()
        ):
            raise RuntimeError("A governance-attested subnet association changed.")
        actual = _check_subnet_nsg(lab, entry["id"], entry["subnet_id"], expected=entry)
        if actual != snapshots[entry["id"].lower()]:
            raise RuntimeError("The live NSG differs from its signed point-in-time snapshot.")


def _check_effective_nsg(  # pylint: disable=too-many-branches,too-many-boolean-expressions,too-many-locals,too-many-statements
    lab: Lab,
    response: Any,
    subnet_nsg_id: str | None = None,
    pin: _GovernancePin | None = None,
    *,
    current_network_review: bool = False,
) -> None:
    if not isinstance(response, dict) or set(response) - {"value", "nextLink"}:
        raise RuntimeError("Effective NSG response is malformed or incomplete.")
    entries = response.get("value")
    if (
        not isinstance(entries, list)
        or (
            len(entries) not in ({2, 3} if subnet_nsg_id is not None else {1, 2})
            if current_network_review
            else len(entries) != (3 if subnet_nsg_id is not None else 2)
        )
        or _has_continuation(response)
    ):
        raise RuntimeError("Effective NSG response is missing or paginated.")
    nic_id = _resource_id(lab, "Microsoft.Network/networkInterfaces/inventory-gateway-nic")
    nsg_id = _resource_id(lab, "Microsoft.Network/networkSecurityGroups/inventory-gateway-nsg")
    nic_rules = None
    nic_tag_map = None
    subnet_seen = False
    manager_seen = False
    subnet_id = _resource_id(lab, "Microsoft.Network/virtualNetworks/inventory-vnet/subnets/compute")
    for entry in entries:
        if (
            not isinstance(entry, dict)
            or set(entry)
            - {"association", "networkSecurityGroup", "effectiveSecurityRules", "tagMap", "nextLink", "skipToken"}
            or not isinstance(entry.get("association"), dict)
            or ("tagMap" in entry and not _valid_tag_map(entry["tagMap"]))
        ):
            raise RuntimeError("Effective NSG association is unknown.")
        association = entry["association"]
        tag_map = entry.get("tagMap")
        rules = entry.get("effectiveSecurityRules")
        if not isinstance(rules, list):
            raise RuntimeError("Effective NSG rules are unknown.")
        if (
            set(association) == {"networkInterface"}
            and (_subresource_id(association["networkInterface"], allow_resource_group=True) or "").lower()
            == nic_id.lower()
        ):
            if (
                nic_rules is not None
                or (_subresource_id(entry.get("networkSecurityGroup"), allow_resource_group=True) or "").lower()
                != nsg_id.lower()
            ):
                raise RuntimeError("Gateway NIC effective NSG is ambiguous.")
            nic_rules = rules
            nic_tag_map = tag_map
        elif set(association) == {"subnet"}:
            if (  # pylint: disable=too-many-boolean-expressions
                subnet_nsg_id is None
                or subnet_seen
                or (_subresource_id(association["subnet"], allow_resource_group=True) or "").lower()
                != subnet_id.lower()
                or (_subresource_id(entry.get("networkSecurityGroup"), allow_resource_group=True) or "").lower()
                != subnet_nsg_id.lower()
                or not isinstance(tag_map, dict)
                or not {"AzureLoadBalancer", "Internet", "VirtualNetwork"}.issubset(tag_map)
                or not _stock_subnet_defaults(rules, effective=True, tag_map=tag_map)
            ):
                raise RuntimeError("Subnet effective NSG is unknown or unexpected.")
            subnet_seen = True
        elif set(association) == {"networkManager"} and entry.get("networkSecurityGroup") in (None, {}):
            manager_id = _subresource_id(association["networkManager"], allow_resource_group=True)
            if (
                not manager_id
                or not re.fullmatch(
                    r"/subscriptions/[^/\s]+/resourceGroups/[^/\s]+"
                    r"/providers/Microsoft\.Network/(?:networkManagers|adminNetworkSecurityGroups)/[^/\s]+",
                    manager_id,
                    re.IGNORECASE,
                )
                or manager_seen
            ):
                raise RuntimeError("Network Manager association is unknown or duplicated.")
            manager_seen = True
            if not current_network_review:
                trust = _governance_trust(lab, pin)
                expected_manager = trust["network_manager"]
                if manager_id.lower() != expected_manager["id"].lower() or rules != [
                    expected_manager["effective_rule"]
                ]:
                    raise RuntimeError("Network Manager identity or policy differs from the signed private evidence.")
            if not rules or any(not _outbound_manager_deny(rule, tag_map) for rule in rules):
                raise RuntimeError("Network Manager effective rule may affect inbound traffic.")
        else:
            raise RuntimeError("Unexpected effective NSG association.")
    if nic_rules is None:
        raise RuntimeError("Gateway NIC effective NSG is missing.")
    nic_defaults = [
        rule
        for rule in nic_rules
        if isinstance(rule, dict)
        and isinstance(rule.get("name"), str)
        and rule["name"].startswith("defaultSecurityRules/")
    ]
    expected_custom = 6 if lab.polaris_fqdn else 4
    if (
        len(nic_defaults) != 6
        or len(nic_rules) - len(nic_defaults) != expected_custom
        or not _stock_subnet_defaults(nic_defaults, effective=True, tag_map=nic_tag_map)
    ):
        raise RuntimeError(
            f"Gateway NIC effective NSG must contain exactly {expected_custom} approved and six stock rules."
        )
    if subnet_seen != (subnet_nsg_id is not None):
        raise RuntimeError("Subnet effective NSG is missing.")
    inbound = []
    for rule in nic_rules:
        if not _known_nsg_rule(rule, nic_tag_map):
            raise RuntimeError("Effective NSG rule is unknown or malformed.")
        if rule["direction"] == "Inbound":
            priority = rule.get("priority")
            if isinstance(priority, bool) or not isinstance(priority, int):
                raise RuntimeError("Effective NSG rule priority is unknown.")
            if priority <= 4096:
                inbound.append(rule)
    wildcard = ["0.0.0.0/0", "::/0"]
    expected = [
        {
            "name": "securityRules/allow-bastion-rdp",
            "priority": 100,
            "access": "Allow",
            "protocol": "Tcp",
            "source": ["10.76.0.0/26"],
            "destination": ["0.0.0.0/0"],
            "port": "3389-3389",
        },
        {
            "name": "securityRules/allow-private-link-s3",
            "priority": 110,
            "access": "Allow",
            "protocol": "Tcp",
            "source": ["10.76.2.0/24"],
            "destination": ["0.0.0.0/0"],
            "port": "9000-9000",
        },
        {
            "name": "securityRules/allow-load-balancer-probe",
            "priority": 120,
            "access": "Allow",
            "protocol": "Tcp",
            "source": ["AzureLoadBalancer"],
            "destination": wildcard,
            "port": "9000-9000",
        },
        {
            "name": "securityRules/deny-other-inbound",
            "priority": 4096,
            "access": "Deny",
            "protocol": "All",
            "source": wildcard,
            "destination": wildcard,
            "port": "0-65535",
        },
    ]
    if lab.polaris_fqdn:
        expected.extend(
            [
                expected[1]
                | {"name": "securityRules/allow-private-link-polaris", "priority": 130, "port": "8181-8181"},
                expected[2] | {"name": "securityRules/allow-polaris-probe", "priority": 140, "port": "8181-8181"},
            ]
        )
    if len(inbound) != len(expected) or not all(
        any(_check_rule(rule, **shape) for rule in inbound) for shape in expected
    ):
        raise RuntimeError("Effective gateway inbound NSG policy is unexpected.")


def _verify_gateway_boundary(
    lab: Lab,
    pin: _GovernancePin | None = None,
    *,
    current_network_review: bool = False,
    retry_failed_forwarder: bool = False,
) -> bool:
    _check_group(lab, _az(lab, "group", "show", "--name", lab.resource_group))
    subnet_nsg_id = _check_gateway_attachments(lab)
    response = _az(
        lab,
        "network",
        "nic",
        "list-effective-nsg",
        "--resource-group",
        lab.resource_group,
        "--name",
        "inventory-gateway-nic",
    )
    if current_network_review:
        _check_effective_nsg(lab, response, subnet_nsg_id, pin, current_network_review=True)
    else:
        _check_effective_nsg(lab, response, subnet_nsg_id, pin)
    vnet_id = _resource_id(lab, "Microsoft.Network/virtualNetworks/inventory-vnet")
    admin = _az(
        lab,
        "rest",
        "--method",
        "post",
        "--url",
        f"https://management.azure.com{vnet_id}/listNetworkManagerEffectiveSecurityAdminRules?api-version=2024-05-01",
        "--headers",
        "Content-Type=application/json",
        "--body",
        "{}",
    )
    if not isinstance(admin, dict) or set(admin) - {"value", "skipToken"} or admin.get("value") != []:
        raise RuntimeError("Security-admin rules are present, unknown, or unavailable.")
    if admin.get("skipToken") not in (None, ""):
        raise RuntimeError("Security-admin rule list is incomplete.")
    if subnet_nsg_id is not None:
        if current_network_review:
            subnet_id = _resource_id(lab, "Microsoft.Network/virtualNetworks/inventory-vnet/subnets/compute")
            _check_subnet_nsg(lab, subnet_nsg_id, subnet_id)
        else:
            _check_governance_baseline(lab, subnet_nsg_id, pin)
    commands = _az(
        lab, "vm", "run-command", "list", "--resource-group", lab.resource_group, "--vm-name", "inventory-gw"
    )
    if retry_failed_forwarder:
        if not isinstance(commands, list) or len(commands) != 1 or not _same_id(commands[0], _forwarder_id(lab)):
            raise RuntimeError("The gateway run-command inventory does not match the failed forwarder.")
    elif commands != []:
        raise RuntimeError("Gateway run commands already exist or their absence is unknown.")
    print(BOUNDARY_WARNING)
    return subnet_nsg_id is not None


def _forwarder_source(lab: Lab) -> str:
    source = (ROOT / "infra" / "configure_gateway.ps1").read_text(encoding="utf-8")
    if not lab.polaris_fqdn:
        return source
    return (
        "param([string] $DestinationIp, [string] $InboundReview = 'strict')\n"
        "$ErrorActionPreference = 'Stop'\n"
        f"$configurePort = {{\n{source}\n}}\n"
        "foreach ($port in 9000, 8181) {\n"
        "    & $configurePort -DestinationIp $DestinationIp -InboundReview $InboundReview -ListenPort $port\n"
        "}\n"
    )


def _deploy_forwarder(lab: Lab, state_path: Path, *, allow_existing_inbound_rules: bool = False) -> None:
    parameters = [{"name": "DestinationIp", "value": "10.76.1.5"}]
    if allow_existing_inbound_rules:
        parameters.append({"name": "InboundReview", "value": "allow-existing"})
    template = {
        "$schema": "https://schema.management.azure.com/schemas/2019-04-01/deploymentTemplate.json#",
        "contentVersion": "1.0.0.0",
        "resources": [
            {
                "type": "Microsoft.Compute/virtualMachines/runCommands",
                "apiVersion": "2024-03-01",
                "name": "inventory-gw/configure-forwarder",
                "location": lab.location,
                "properties": {
                    "asyncExecution": False,
                    "treatFailureAsDeploymentFailure": True,
                    "parameters": parameters,
                    "source": {"script": _forwarder_source(lab)},
                },
            }
        ],
    }
    temporary_path = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            suffix=".json",
            prefix="gateway-template-",
            dir=state_path.parent,
            delete=False,
        ) as stream:
            temporary_path = Path(stream.name)
            json.dump(template, stream)
        result = _az(
            lab,
            "deployment",
            "group",
            "create",
            "--resource-group",
            lab.resource_group,
            "--name",
            "inventory-gateway-forwarder",
            "--template-file",
            str(temporary_path),
        )
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
    properties = result.get("properties") if isinstance(result, dict) else None
    deployment_id = _resource_id(lab, "Microsoft.Resources/deployments/inventory-gateway-forwarder")
    if (
        not _same_id(result, deployment_id)
        or not isinstance(properties, dict)
        or properties.get("provisioningState") != "Succeeded"
    ):
        raise RuntimeError("Gateway deployment outcome is unknown or unsuccessful; inspect before proceeding.")


def _check_gateway_forwarder(lab: Lab) -> str:
    view = _az(
        lab,
        "vm",
        "run-command",
        "show",
        "--resource-group",
        lab.resource_group,
        "--vm-name",
        "inventory-gw",
        "--name",
        "configure-forwarder",
        "--instance-view",
        "--query",
        "{id:id,executionState:instanceView.executionState,exitCode:instanceView.exitCode}",
    )
    expected_id = _forwarder_id(lab)
    if not isinstance(view, dict) or not isinstance(view.get("id"), str) or view["id"].lower() != expected_id.lower():
        raise RuntimeError("Gateway run command identity is unknown or mismatched; inspect before proceeding.")
    if view.get("executionState") != "Succeeded":
        raise RuntimeError("Gateway run command has an unknown or unsuccessful outcome; inspect before proceeding.")
    exit_code = view.get("exitCode")
    if isinstance(exit_code, bool) or not isinstance(exit_code, int) or exit_code != 0:
        raise RuntimeError("Gateway run command failed; inspect before proceeding.")
    return expected_id


def _check_known_failed_forwarder(lab: Lab) -> None:
    view = _az(
        lab,
        "vm",
        "run-command",
        "show",
        "--resource-group",
        lab.resource_group,
        "--vm-name",
        "inventory-gw",
        "--name",
        "configure-forwarder",
        "--instance-view",
    )
    instance = view.get("instanceView") if isinstance(view, dict) else None
    source = view.get("source") if isinstance(view, dict) else None
    script = source.get("script") if isinstance(source, dict) else None
    expected_script_hash = (
        hashlib.sha256(_forwarder_source(lab).encode("utf-8")).hexdigest()
        if lab.polaris_fqdn
        else KNOWN_FORWARDER_SHA256
    )
    if (  # pylint: disable=too-many-boolean-expressions
        not _same_id(view, _forwarder_id(lab))
        or view.get("provisioningState") != "Failed"
        or view.get("parameters") != [{"name": "DestinationIp", "value": "10.76.1.5"}]
        or view.get("asyncExecution") is not False
        or view.get("treatFailureAsDeploymentFailure") is not True
        or not isinstance(script, str)
        or hashlib.sha256(script.encode("utf-8")).hexdigest() != expected_script_hash
        or not isinstance(instance, dict)
        or instance.get("executionState") != "Failed"
        or type(instance.get("exitCode")) is not int  # pylint: disable=unidiomatic-typecheck
        or instance["exitCode"] != 1
        or not isinstance(instance.get("error"), str)
        or not instance["error"].startswith(KNOWN_INBOUND_FAILURE)
    ):
        raise RuntimeError("The prior forwarder is not the known, failed inbound-rule check; inspect it manually.")


def _inspect_partial_deployment(lab: Lab, state: dict[str, Any]) -> None:
    if state.get("phase") not in {
        "creating-group",
        "group-created",
        "azure-deploying",
        "gateway-verifying",
        "forwarder-deploying",
    }:
        raise ValueError("This lab already has a local ownership record; inspect it before proceeding.")
    guidance = (
        f"Inspect the Azure deployment and its operation history in {lab.resource_group}; "
        "verify resource ownership with an administrator, preserving secrets and backups. "
        "Do not rerun the template or delete the group based on tags alone."
    )
    try:
        _check_group(lab, _az(lab, "group", "show", "--name", lab.resource_group))
        deployment = _az(
            lab,
            "deployment",
            "group",
            "show",
            "--resource-group",
            lab.resource_group,
            "--name",
            (
                "inventory-gateway-forwarder"
                if state["phase"] == "forwarder-deploying"
                else state.get("base_deployment_name", "inventory-lab")
            ),
            "--query",
            "{provisioningState:properties.provisioningState}",
        )
    except RuntimeError as error:
        raise RuntimeError(f"The previous Azure deployment outcome is unknown. {guidance}") from error
    status = deployment.get("provisioningState") if isinstance(deployment, dict) else None
    if not isinstance(status, str) or not status:
        raise RuntimeError(f"Azure returned no usable deployment status. {guidance}")
    if state["phase"] == "forwarder-deploying":
        try:
            forwarder_id = _check_gateway_forwarder(lab)
            print(f"The previously recorded forwarder reports success: {forwarder_id}")
        except RuntimeError as error:
            raise RuntimeError(
                f"The previous gateway command outcome is unknown or unsuccessful. {guidance}"
            ) from error
    raise RuntimeError(
        f"Azure reports the previous deployment status as {status}; resource ownership is not proven. {guidance}"
    )


def _finish_forwarder(  # pylint: disable=too-many-arguments
    lab: Lab,
    state: dict[str, Any],
    state_path: Path,
    *,
    resuming: bool = False,
    bounded_provenance: bool = False,
    governance_pin: _GovernancePin | None = None,
    current_network_review: bool = False,
    retry_failed_forwarder: bool = False,
    allow_existing_inbound_rules: bool = False,
) -> None:
    _require_governance_pin(governance_pin, bounded_provenance)
    if retry_failed_forwarder:
        _check_known_failed_forwarder(lab)
    if current_network_review:
        options = {"current_network_review": True}
        if retry_failed_forwarder:
            options["retry_failed_forwarder"] = True
        subnet_nsg_attached = _verify_gateway_boundary(lab, **options)
    else:
        subnet_nsg_attached = (
            _verify_gateway_boundary(lab) if governance_pin is None else _verify_gateway_boundary(lab, governance_pin)
        )
    if subnet_nsg_attached and not bounded_provenance and not current_network_review:
        raise RuntimeError("Subnet NSG provenance freshness requires explicit bounded-risk acceptance.")
    snapshot = _bounded_snapshot(lab, governance_pin) if subnet_nsg_attached and not current_network_review else None
    if resuming:
        if retry_failed_forwarder:
            _check_no_forwarder_deployment(lab, state["base_deployment_id"], snapshot, retry_failed_forwarder=True)
        else:
            _check_no_forwarder_deployment(lab, state["base_deployment_id"], snapshot)
    if retry_failed_forwarder:
        _check_known_failed_forwarder(lab)
    if snapshot is not None:
        _check_bounded_provenance(lab, snapshot)
    state["phase"] = "forwarder-deploying"
    _write_state(state_path, state)
    if allow_existing_inbound_rules:
        _deploy_forwarder(lab, state_path, allow_existing_inbound_rules=True)
    else:
        _deploy_forwarder(lab, state_path)
    _check_gateway_forwarder(lab)
    state["exclusive_deployment"] = True
    state["phase"] = "azure-ready"
    _write_state(state_path, state)
    print(f"Azure lab deployed. Private ownership record: {state_path}")
    print("RustFS, Fabric items, gateway registration and shortcuts still require setup.")


def _create_group(lab: Lab, state_path: Path, state: dict[str, Any]) -> None:
    account = _az(lab, "account", "show")
    if not isinstance(account, dict) or str(account.get("id", "")).lower() != lab.subscription_id:
        raise ValueError("Azure CLI did not select the requested subscription.")
    exists = _az(lab, "group", "exists", "--name", lab.resource_group)
    if exists is not False:
        raise ValueError("The dedicated resource group exists or its absence is unknown; it will not be reused.")
    _write_state(state_path, state, create=True)
    group = _az(
        lab,
        "group",
        "create",
        "--name",
        lab.resource_group,
        "--location",
        lab.location,
        "--tags",
        f"managedBy={OWNER}",
        f"labId={lab.lab_id}",
    )
    _check_group(lab, group)
    state["phase"] = "group-created"
    _write_state(state_path, state)
    resources = _az(lab, "resource", "list", "--resource-group", lab.resource_group)
    if not isinstance(resources, list) or resources:
        raise ValueError("The new resource group is not verifiably empty; inspect it before proceeding.")


def deploy(  # pylint: disable=too-many-arguments,too-many-branches
    lab: Lab,
    ssh_public_key: str | None = None,
    *,
    base_only: bool = False,
    bounded_provenance: bool = False,
    governance_pin: _GovernancePin | None = None,
    current_network_review: bool = False,
) -> None:
    """Deploy a new group under the operator's exclusive-control precondition."""
    _require_governance_pin(governance_pin, bounded_provenance)
    if current_network_review and (not base_only or governance_pin is not None or bounded_provenance):
        raise ValueError("Current network review requires base-only deployment without governance evidence options.")
    if governance_pin is None and not current_network_review:
        raise ValueError("New labs require an independently pinned governance public key.")
    if base_only and bounded_provenance:
        raise ValueError("Bounded provenance applies only to forwarder deployment or resume.")
    with _state_lock(lab):
        state_path = _safe_output(lab.state_path)
        if state_path.exists():
            _inspect_partial_deployment(lab, _read_state(lab))
        if ssh_public_key is None:
            ssh_public_key = _public_key(lab.minio_ssh_public_key_file)
        if not ssh_public_key:
            raise ValueError("An SSH public key is required.")
        admin_password = _gateway_password(lab, create=True)
        state = _state(
            lab, base_only=base_only, governance_pin=governance_pin, current_network_review=current_network_review
        )
        _create_group(lab, state_path, state)
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                suffix=".json",
                prefix="arm-parameters-",
                dir=state_path.parent,
                delete=False,
            ) as stream:
                temporary_path = Path(stream.name)
                parameters = _parameters(lab, ssh_public_key)
                # Short-lived file in the user-only .cache folder keeps the secret out of process arguments.
                parameters["parameters"]["gatewayAdminPassword"] = {"value": admin_password}
                json.dump(parameters, stream)
            state["phase"] = "azure-deploying"
            _write_state(state_path, state)
            if base_only:
                result = _deploy_template(lab, temporary_path, deployment_name=state["base_deployment_name"])
            else:
                result = _deploy_template(lab, temporary_path)
        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
        if base_only:
            outputs, correlation = _check_base_deployment(lab, result)
            state["base_deployment_correlation_id"] = correlation
        else:
            outputs = _check_outputs(lab, result)
        state["outputs"] = outputs
        state["phase"] = "gateway-verifying"
        _write_state(state_path, state)
        if base_only:
            print(f"Base deployment complete. Gateway verification is paused; ownership record: {state_path}")
            if current_network_review:
                print("Review the resource inventory, then resume with --current-network-review.")
            else:
                print("Review governance policy and explicitly resume. Attached NSGs require bounded-risk acceptance.")
            return
        _finish_forwarder(lab, state, state_path, bounded_provenance=bounded_provenance, governance_pin=governance_pin)


def _other_operation_details(group_id: str, prefix: str, operation: Any) -> tuple[str, str, str]:
    identity = operation.get("id") if isinstance(operation, dict) else None
    details = operation.get("properties") if isinstance(operation, dict) else None
    if (
        not isinstance(identity, str)
        or not identity.lower().startswith(prefix)
        or re.fullmatch(r"[A-Za-z0-9._-]+", identity[len(prefix) :]) is None
        or not isinstance(details, dict)
    ):
        raise RuntimeError("Another deployment contains ambiguous or out-of-scope operations.")
    target = details.get("targetResource")
    target_id = target.get("id") if isinstance(target, dict) else None
    action = details.get("provisioningOperation")
    if not isinstance(action, str) or action not in {"Create", "Delete", "Read", "Action"}:
        raise RuntimeError("Another deployment contains ambiguous or out-of-scope operations.")
    if not _inventory_resource_id(group_id, target_id):
        raise RuntimeError("Another deployment contains ambiguous or out-of-scope operations.")
    return identity.lower(), target_id.lower(), action


def _check_other_deployment(  # pylint: disable=too-many-locals,too-many-boolean-expressions
    lab: Lab,
    deployment: dict[str, Any],
    name: str,
    snapshot: tuple[dict[str, Any], list[dict[str, Any]], datetime] | None,
    *,
    base: bool = False,
) -> None:
    properties = deployment.get("properties")
    if not base and (not isinstance(properties, dict) or properties.get("provisioningState") != "Succeeded"):
        raise RuntimeError("Another deployment has an unknown or unfinished outcome; forwarder absence is unknown.")
    operations = _az(
        lab,
        "deployment",
        "operation",
        "group",
        "list",
        "--resource-group",
        lab.resource_group,
        "--name",
        name,
    )
    if not isinstance(operations, list) or _has_continuation(operations):
        raise RuntimeError("Another deployment's operations are unavailable or incomplete.")
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    operation_prefix = deployment["id"].lower() + "/operations/"
    gateway_vm_id = _resource_id(lab, "Microsoft.Compute/virtualMachines/inventory-gw").lower()
    seen = set()
    for operation in operations:
        identity, normalized_target, action = _other_operation_details(group_id, operation_prefix, operation)
        if identity in seen:
            raise RuntimeError("Another deployment contains ambiguous or out-of-scope operations.")
        seen.add(identity)
        if (
            "/providers/microsoft.resources/deployments/" in normalized_target
            or (not base and normalized_target.startswith(gateway_vm_id + "/runcommands/"))
            or (
                not base
                and action != "Read"
                and (normalized_target == gateway_vm_id or normalized_target.startswith(gateway_vm_id + "/"))
            )
        ):
            raise RuntimeError("Another deployment may have written the gateway; inspect it instead of resuming.")
        matching = (
            next(
                (
                    entry
                    for entry in snapshot[1]
                    if normalized_target == entry["id"].lower()
                    or normalized_target.startswith(entry["id"].lower() + "/")
                ),
                None,
            )
            if snapshot is not None
            else None
        )
        if matching is not None:
            try:
                timestamp = datetime.fromisoformat(operation["properties"]["timestamp"].replace("Z", "+00:00"))
                creation = datetime.fromisoformat(matching["activity_event"]["time"].replace("Z", "+00:00"))
                _activity_fraction_tail(operation["properties"]["timestamp"])
                if (
                    timestamp.utcoffset() is None
                    or timestamp > datetime.now(timezone.utc)
                    or (action != "Read" and timestamp >= creation)
                ):
                    raise ValueError
            except (KeyError, AttributeError, TypeError, ValueError, OverflowError):
                raise RuntimeError("Another deployment has a later or ambiguous NSG mutation.") from None


def _check_no_forwarder_deployment(
    lab: Lab,
    base_deployment_id: str,
    snapshot: tuple[dict[str, Any], list[dict[str, Any]], datetime] | None,
    *,
    retry_failed_forwarder: bool = False,
) -> None:
    deployments = _az(lab, "deployment", "group", "list", "--resource-group", lab.resource_group)
    if not isinstance(deployments, list) or _has_continuation(deployments):
        raise RuntimeError("The deployment inventory is unavailable or incomplete; forwarder absence is unknown.")
    group_id = f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
    seen = set()
    for deployment in deployments:
        name = deployment.get("name") if isinstance(deployment, dict) else None
        if (
            not isinstance(name, str)
            or re.fullmatch(r"[A-Za-z0-9._()-]{1,64}", name) is None
            or name in {".", ".."}
            or not _same_id(deployment, f"{group_id}/providers/Microsoft.Resources/deployments/{name}")
            or deployment["id"].lower() in seen
        ):
            raise RuntimeError("The deployment inventory is ambiguous; forwarder absence is unknown.")
        seen.add(deployment["id"].lower())
        if name.lower() == "inventory-gateway-forwarder":
            if not retry_failed_forwarder or deployment.get("properties", {}).get("provisioningState") != "Failed":
                raise RuntimeError("A prior forwarder deployment exists; inspect it instead of resuming.")
            continue
        if deployment["id"].lower() != base_deployment_id.lower():
            _check_other_deployment(lab, deployment, name, snapshot)
        elif snapshot is not None:
            _check_other_deployment(lab, deployment, name, snapshot, base=True)
    if base_deployment_id.lower() not in seen:
        raise RuntimeError("The deployment inventory does not include the recorded base deployment.")
    if (
        retry_failed_forwarder
        and _resource_id(lab, "Microsoft.Resources/deployments/inventory-gateway-forwarder").lower() not in seen
    ):
        raise RuntimeError("The failed forwarder deployment is missing from the deployment inventory.")


def resume(  # pylint: disable=too-many-arguments,too-many-branches
    lab: Lab,
    *,
    bounded_provenance: bool = False,
    governance_pin: _GovernancePin | None = None,
    current_network_review: bool = False,
    retry_failed_forwarder: bool = False,
    allow_existing_inbound_rules: bool = False,
) -> None:
    """Resume only a deliberately paused, uniquely correlated base deployment."""
    _require_governance_pin(governance_pin, bounded_provenance)
    if current_network_review and (governance_pin is not None or bounded_provenance):
        raise ValueError("Current network review cannot be combined with governance evidence options.")
    if (retry_failed_forwarder or allow_existing_inbound_rules) and not current_network_review:
        raise ValueError("The temporary forwarder options require current network review.")
    if retry_failed_forwarder and not allow_existing_inbound_rules:
        raise ValueError("Retrying this known failure requires the explicit inbound-rule exception.")
    with _state_lock(lab):
        state = _read_state(lab)
        if state.get("phase") == "azure-deploying":
            raise RuntimeError(
                "A verified base deployment correlation was not committed for this phase; a matching Azure deployment "
                "cannot prove "
                "ownership. Ask an administrator to inspect the deployment and operation history, preserving "
                "resources, secrets and backups; do not rerun or adopt it based on tags or name alone."
            )
        expected_phase = "forwarder-deploying" if retry_failed_forwarder else "gateway-verifying"
        if state.get("phase") != expected_phase:
            raise RuntimeError("Only a paused gateway-verifying deployment can be resumed.")
        expected = _state(lab, base_only=True, current_network_review=current_network_review)
        expected["phase"] = expected_phase
        if current_network_review:
            if state.get("network_review") != "current-state" or "governance_key_sha256" in state:
                raise RuntimeError("Only a new lab started with current network review can use this mode.")
        elif "governance_key_sha256" in state:
            if governance_pin is None or state["governance_key_sha256"] != governance_pin.fingerprint:
                raise RuntimeError("The governance key does not match the fingerprint bound at base deployment.")
            expected["governance_key_sha256"] = governance_pin.fingerprint
        elif governance_pin is not None:
            raise RuntimeError("An unpinned existing lab cannot be upgraded to a new governance trust root.")
        else:
            raise RuntimeError(
                "Unpinned paused labs cannot be distinguished safely from new labs; inspect manually instead of "
                "resuming with the legacy root."
            )
        if set(state) != set(expected) | {"outputs", "base_deployment_correlation_id"} or any(
            state[key] != value for key, value in expected.items() if key != "phase"
        ):
            raise RuntimeError("The paused base deployment record is incomplete or ambiguous.")
        correlation = _base_correlation(state["base_deployment_correlation_id"])
        _check_outputs(lab, {"provisioningState": "Succeeded", "outputs": state["outputs"]})
        account = _az(lab, "account", "show")
        if not isinstance(account, dict) or str(account.get("id", "")).lower() != lab.subscription_id.lower():
            raise ValueError("Azure CLI did not select the requested subscription.")
        _check_group(lab, _az(lab, "group", "show", "--name", lab.resource_group))
        deployment = _az(
            lab,
            "deployment",
            "group",
            "show",
            "--resource-group",
            lab.resource_group,
            "--name",
            state["base_deployment_name"],
            "--query",
            "{id:id,correlationId:properties.correlationId,"
            "provisioningState:properties.provisioningState,outputs:properties.outputs}",
        )
        outputs, current_correlation = _check_base_deployment(lab, deployment)
        if current_correlation != correlation or _json_sha256(outputs) != _json_sha256(state["outputs"]):
            raise RuntimeError("The current base deployment does not match the recorded correlation and outputs.")
        options = {
            "resuming": True,
            "bounded_provenance": bounded_provenance,
            "governance_pin": governance_pin,
        }
        if current_network_review:
            options["current_network_review"] = True
        if retry_failed_forwarder:
            options["retry_failed_forwarder"] = True
        if allow_existing_inbound_rules:
            options["allow_existing_inbound_rules"] = True
        _finish_forwarder(lab, state, _safe_output(lab.state_path), **options)


def teardown(lab: Lab) -> None:
    """Verify group absence without deleting a group whose contents can change concurrently."""
    with _state_lock(lab):
        state = _read_state(lab)
        fabric = state.get("fabric")
        if state.get("fabric_workspace_id") or (
            "fabric" in state and (not isinstance(fabric, dict) or fabric.get("deleted") is not True)
        ):
            raise ValueError("A Fabric workspace is recorded; remove it separately before deleting Azure resources.")
        exists = _az(lab, "group", "exists", "--name", lab.resource_group)
        if exists is False:
            state["phase"] = "azure-deleted"
            _write_state(_safe_output(lab.state_path), state)
            print("Azure reports the recorded resource group absent; the ownership record was retained.")
            if local_secrets.delete_secret(_safe_output(_password_path(lab))):
                print("Removed the lab's stored gateway password.")
            return
        if exists is not True:
            raise RuntimeError("Azure did not return a definite resource-group existence result; state was retained.")
        raise RuntimeError(
            "Automatic resource-group deletion is disabled: group contents, including secrets or backups, can change "
            "after inspection. Ask an administrator to verify ownership and preserve secrets and backups; never delete "
            "an unrelated group. After separately approved cleanup, rerun teardown to verify group absence."
        )


def _deploy_action(lab: Lab, args: argparse.Namespace) -> None:
    if not args.confirm:
        _public_key(lab.minio_ssh_public_key_file)
    print(f"Azure deployment target: subscription {lab.subscription_id}, group {lab.resource_group}.")
    print(EXCLUSIVITY_WARNING)
    if args.bounded_provenance:
        print("Bounded NSG provenance accepts delayed logs and metadata reuse; it does not prove incarnation.")
    if args.base_only:
        print("Base only: pause before gateway verification and require a separate confirmed resume.")
    if args.current_network_review:
        print("Current-state network review does not prove resource history or prevent changes between checks.")
    if args.governance_public_key is not None:
        print("The independently supplied governance fingerprint will be bound to this new lab.")
    if not args.confirm:
        print("Plan only. No Azure calls were made; add --confirm --exclusive-lab to deploy.")
    elif not args.exclusive_lab:
        raise ValueError("Confirmed deployment requires explicit --exclusive-lab acceptance.")
    else:
        options = {}
        if args.base_only:
            options["base_only"] = True
        if args.bounded_provenance:
            options["bounded_provenance"] = True
        if args.governance_pin is not None:
            options["governance_pin"] = args.governance_pin
        if args.current_network_review:
            options["current_network_review"] = True
        deploy(lab, **options)


def _resume_action(lab: Lab, args: argparse.Namespace) -> None:
    print(f"Azure continuation target: subscription {lab.subscription_id}, group {lab.resource_group}.")
    print(EXCLUSIVITY_WARNING)
    if args.bounded_provenance:
        print("Bounded NSG provenance accepts delayed logs and metadata reuse; it does not prove incarnation.")
    if args.current_network_review:
        print("Current-state network review does not prove resource history or prevent changes between checks.")
    if args.allow_existing_inbound_rules:
        print("Existing Windows inbound allow rules will not be checked for broader access to the listener.")
    if args.retry_known_forwarder_failure:
        print("Retry only the specifically identified failed forwarder after rechecking its recorded outcome.")
    if not args.confirm:
        print("Plan only. No Azure calls were made; add --confirm --exclusive-lab to resume.")
    elif not args.exclusive_lab:
        raise ValueError("Confirmed continuation requires explicit --exclusive-lab acceptance.")
    else:
        options = {}
        if args.bounded_provenance:
            options["bounded_provenance"] = True
        if args.governance_pin is not None:
            options["governance_pin"] = args.governance_pin
        if args.current_network_review:
            options["current_network_review"] = True
        if args.allow_existing_inbound_rules:
            options["allow_existing_inbound_rules"] = True
        if args.retry_known_forwarder_failure:
            options["retry_failed_forwarder"] = True
        resume(lab, **options)


def _teardown_action(lab: Lab, args: argparse.Namespace) -> None:
    print(f"Azure recovery target: subscription {lab.subscription_id}, group {lab.resource_group}.")
    print("Automatic group deletion is disabled; confirmed teardown only verifies whether the group is absent.")
    if not args.confirm:
        print("Plan only. No Azure calls were made; add --confirm --exclusive-lab to verify absence.")
    elif not args.exclusive_lab:
        raise ValueError("Confirmed recovery requires explicit --exclusive-lab acceptance.")
    else:
        teardown(lab)


def main(argv: list[str] | None = None) -> int:
    """Show a local plan unless the operator explicitly confirms the requested action."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", choices=("deploy", "resume", "teardown", "gateway-password"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--confirm", action="store_true")
    parser.add_argument("--exclusive-lab", action="store_true")
    parser.add_argument("--base-only", action="store_true", help="Deploy only the base, then pause for evidence.")
    parser.add_argument(
        "--current-network-review",
        action="store_true",
        help="For a new base-only lab, use current network checks instead of signed provenance.",
    )
    parser.add_argument(
        "--allow-existing-inbound-rules",
        action="store_true",
        help="For current-network resume, omit the additional Windows inbound-allow cross-check.",
    )
    parser.add_argument(
        "--retry-known-forwarder-failure",
        action="store_true",
        help="Retry only the known failed inbound-rule check after explicit review.",
    )
    parser.add_argument(
        "--governance-public-key",
        help="Inline Ed25519 SubjectPublicKeyInfo PEM or its base64 DER body; file paths are not supported.",
    )
    parser.add_argument(
        "--governance-key-sha256",
        help="Independently obtained SHA-256 fingerprint of the public key's DER SubjectPublicKeyInfo (64 hex).",
    )
    parser.add_argument(
        "--bounded-provenance",
        action="store_true",
        help="Accept residual delayed-log and metadata-reuse risk for signed NSG provenance; not proof of incarnation.",
    )
    args = parser.parse_args(argv)
    try:
        _validate_governance_options(args.governance_public_key, args.governance_key_sha256)
        if args.base_only and args.action != "deploy":
            raise ValueError("--base-only applies only to deploy.")
        if (args.allow_existing_inbound_rules or args.retry_known_forwarder_failure) and (
            args.action != "resume" or not args.current_network_review
        ):
            raise ValueError("The temporary forwarder options require resume with current network review.")
        if args.retry_known_forwarder_failure and not args.allow_existing_inbound_rules:
            raise ValueError("Retrying this known failure requires the explicit inbound-rule exception.")
        if args.current_network_review and (  # pylint: disable=too-many-boolean-expressions
            args.action == "teardown"
            or (args.action == "deploy" and not args.base_only)
            or args.bounded_provenance
            or args.governance_public_key is not None
        ):
            raise ValueError("Current network review requires a new base-only lab and no governance evidence options.")
        if args.bounded_provenance and (args.action == "teardown" or args.base_only):
            raise ValueError("--bounded-provenance applies only to forwarder deployment or resume.")
        if args.action == "teardown" and args.governance_public_key is not None:
            raise ValueError("Governance key options apply only to deployment or resume.")
        if args.bounded_provenance and args.governance_public_key is None:
            raise ValueError("Bounded provenance requires an independently pinned governance public key.")
        if args.confirm and not args.exclusive_lab:
            raise ValueError("Confirmed operations require explicit --exclusive-lab acceptance.")
        args.governance_pin = _load_governance_pin(args.governance_public_key, args.governance_key_sha256)
        lab = load_lab(_safe_output(args.config))
        if args.action == "gateway-password":
            _copy_gateway_password(lab)
            return 0
        {"deploy": _deploy_action, "resume": _resume_action, "teardown": _teardown_action}[args.action](lab, args)
        return 0
    except (ValueError, OSError, RuntimeError, json.JSONDecodeError) as error:
        print(f"Lab {args.action} failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

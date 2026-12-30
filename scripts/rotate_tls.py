"""
purpose: Renew the lab's private TLS server certificates, or roll over to a new lab CA, without an outage.
usage:   python -m scripts.rotate_tls status --config .cache\\lab.json
         python -m scripts.rotate_tls new-ca --config .cache\\lab.json [--replace] [--confirm]
         python -m scripts.rotate_tls trust|swap|retire --config .cache\\lab.json
             [--confirm --exclusive-lab --vault-tunnel-port <port>] [--notebooks-trust-ca] [--current-expired]

A CA rollover runs new-ca, trust, swap and retire in that order, rebinding both notebooks after trust and retire.
A routine renewal under an unchanged CA runs swap only. Each completed phase leaves Key Vault consistent, so a
VM restart between phases is safe; a failed swap restores the previous server certificates and keys. If the
current server certificates or their CA have already expired, trust --current-expired starts the rollover without
proving the (already broken) current chain. The CA private key never leaves this machine: it is stored
DPAPI-encrypted next to the lab record and only new-ca and swap need it. Server keys are generated in memory and
written only to Key Vault.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import ipaddress
import json
from pathlib import Path
import re
import sys
from typing import Any

from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
from cryptography.x509.verification import PolicyBuilder, Store, VerificationError

from scripts import local_secrets
from scripts.bind_notebook import _safe_output
from scripts.deploy_lab import EXCLUSIVITY_WARNING, OWNER, Lab, _read_state, _state_lock, _write_state, load_lab
from scripts.provision_rustfs import _lab_vault
from scripts.setup_rustfs import MARKER, SafeArgumentParser, _az, _run_vm, _vault_request

CA_DAYS = 3652
LEAF_DAYS = 365
MIN_LEAF_DAYS = 30
BUNDLE_SECRET = "polaris-ca-bundle"
PHASES = ("trusted", "swapped", "retired")
LAB_CA_PREFIX = "Inventory Private S3 Lab CA"
# deploy_fabric rebinds both notebook items, so one deploy run refreshes the CA in each of them.
NOTEBOOKS = "inventory_nb_000_medallion and inventory_nb_000_medallion_polars"
MISSING_KEY = (
    "The lab CA private key is missing; restore it from your backup. Without it, trust and retire still run: "
    "before swap, replace the CA with new-ca --replace and rerun trust; after swap, finish with retire, then "
    "roll over with new-ca --replace."
)
_BLOCK = re.compile(r"-----BEGIN CERTIFICATE-----[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----")


@dataclass(frozen=True)
class Endpoint:
    """One private HTTPS endpoint and the Key Vault secrets holding its certificate and key."""

    host: str
    port: int
    cert_secret: str
    key_secret: str


@dataclass(frozen=True)
class _Live:
    vault: str
    token: str
    storage: str
    gateway: str
    storage_ip: str
    tunnel_port: int


def endpoints(lab: Lab) -> tuple[Endpoint, Endpoint]:
    """Return the S3 and Polaris endpoints; the historical minio-tls-* names hold the RustFS certificate."""
    if lab.polaris_fqdn is None:
        raise ValueError("Certificate rotation covers the v2 lab; the configuration has no polaris_fqdn.")
    return (
        Endpoint(lab.s3_fqdn, 9000, "minio-tls-cert", "minio-tls-key"),
        Endpoint(lab.polaris_fqdn, 8181, "polaris-tls-cert", "polaris-tls-key"),
    )


def ca_paths(lab: Lab) -> tuple[Path, Path]:
    """Return the public CA certificate and its DPAPI-encrypted key, both beside the ignored lab record."""
    directory = lab.state_path.parent
    return directory / f"lab-ca-{lab.lab_id}.crt", directory / f"lab-ca-{lab.lab_id}.key.dpapi"


def bundle_path(lab: Lab) -> Path:
    """Return the public bundle that the notebook and VM-side tools should currently trust."""
    return lab.state_path.parent / f"lab-ca-bundle-{lab.lab_id}.pem"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def fingerprint(certificate: x509.Certificate) -> str:
    """Return the lowercase SHA-256 fingerprint used to compare certificates."""
    return certificate.fingerprint(hashes.SHA256()).hex()


def thumbprint(certificate: x509.Certificate) -> str:
    """Return the Windows certificate store key; SHA-1 here is only an identifier, not a trust decision."""
    return certificate.fingerprint(hashes.SHA1()).hex().upper()


def to_pem(certificates: list[x509.Certificate]) -> str:
    """Serialize certificates as a PEM bundle."""
    return "".join(item.public_bytes(serialization.Encoding.PEM).decode("ascii") for item in certificates)


def _is_ca(certificate: x509.Certificate) -> bool:
    try:
        return certificate.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
    except x509.ExtensionNotFound:
        return False


def parse_bundle(text: str) -> list[x509.Certificate]:
    """Parse public certificates only, without judging their validity period."""
    blocks = _BLOCK.findall(text)
    if not blocks or re.sub(r"\s", "", "".join(blocks)) != re.sub(r"\s", "", text):
        raise ValueError("A CA bundle must contain only public CERTIFICATE blocks.")
    try:
        return [x509.load_pem_x509_certificate(block.encode("ascii")) for block in blocks]
    except ValueError:
        raise ValueError("A CA bundle contains an invalid certificate.") from None


def create_ca(lab_id: str, now: datetime) -> tuple[x509.Certificate, rsa.RSAPrivateKey]:
    """Create a single-tier lab CA that may sign server certificates but no further CAs."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, f"{LAB_CA_PREFIX} {lab_id[:8]} {now:%Y-%m}")])
    identifier = x509.SubjectKeyIdentifier.from_public_key(key.public_key())
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=CA_DAYS))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False),
            critical=True,
        )
        .add_extension(identifier, critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(identifier), critical=False)
        .sign(key, hashes.SHA256())
    )
    return certificate, key


def verify_leaf(
    leaf: x509.Certificate, roots: list[x509.Certificate], hostname: str, now: datetime | None = None
) -> None:
    """Verify the chain and hostname the same way a strict TLS client would."""
    builder = PolicyBuilder().store(Store(roots))
    if now is not None:
        builder = builder.time(now)
    try:
        builder.build_server_verifier(x509.DNSName(hostname)).verify(leaf, [])
    except VerificationError as error:
        raise ValueError(f"The server certificate for {hostname} does not verify: {error}") from None


def issue_leaf(
    ca: x509.Certificate, ca_key: rsa.RSAPrivateKey, hostname: str, now: datetime
) -> tuple[x509.Certificate, str]:
    """Issue a server certificate in memory; its key is returned only to be written to Key Vault."""
    not_after = min(now + timedelta(days=LEAF_DAYS), ca.not_valid_after_utc)
    if not_after - now < timedelta(days=MIN_LEAF_DAYS):
        raise ValueError("The lab CA expires within 30 days; roll over to a new CA before renewing.")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    authority = ca.extensions.get_extension_for_class(x509.SubjectKeyIdentifier).value
    certificate = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hostname)]))
        .issuer_name(ca.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(not_after)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(True, False, True, False, False, False, False, False, False),
            critical=True,
        )
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(hostname)]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(authority), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    verify_leaf(certificate, [ca], hostname, now)
    key_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode("ascii")
    return certificate, key_pem


def trusted_bundle(
    current: list[x509.Certificate], ca: x509.Certificate, now: datetime
) -> tuple[list[x509.Certificate], list[x509.Certificate]]:
    """Return (bundle, dropped): every still-valid trusted CA plus the lab CA, and the expired CAs left out."""
    if not all(_is_ca(item) for item in current):
        raise ValueError("The Key Vault CA bundle contains a certificate that is not a CA; inspect it first.")
    bundle: list[x509.Certificate] = []
    dropped: list[x509.Certificate] = []
    seen: set[str] = set()
    for item in [*current, ca]:
        if fingerprint(item) in seen:
            continue
        seen.add(fingerprint(item))
        (dropped if item.not_valid_after_utc <= now else bundle).append(item)
    return bundle, dropped


def check_phase(action: str, rotation: Any, ca_sha256: str, *, notebooks_trust_ca: bool = False) -> str | None:
    """Enforce trust, then swap, then retire for one CA; return the recorded phase."""
    if rotation is not None and (not isinstance(rotation, dict) or rotation.get("phase") not in PHASES):
        raise ValueError("The recorded certificate rotation is invalid; inspect the lab record.")
    phase = rotation.get("phase") if rotation else None
    same_ca = bool(rotation) and rotation.get("ca_sha256") == ca_sha256
    if action == "trust":
        if phase == "swapped" and not same_ca:
            raise ValueError("Finish the current rollover with retire before trusting another CA.")
        return phase
    if not same_ca:
        raise ValueError(f"Run trust for the current lab CA before {action}.")
    if action == "swap" and phase == "trusted" and not notebooks_trust_ca:
        raise ValueError(
            f"Rebind both notebooks ({NOTEBOOKS}) with the trusted bundle, then confirm swap with --notebooks-trust-ca."
        )
    if action == "retire" and phase == "trusted":
        raise ValueError("Swap the server certificates before retiring the previous CA.")
    if action == "retire" and rotation.get("swap_attempted"):
        raise ValueError("A swap did not finish; rerun swap before retiring the previous CA.")
    return phase


def load_ca_certificate(lab: Lab) -> x509.Certificate:
    """Load the lab CA certificate and require that it is a currently valid CA; trust and retire need no key."""
    try:
        certificate = x509.load_pem_x509_certificate(ca_paths(lab)[0].read_bytes())
    except FileNotFoundError:
        raise ValueError("No lab CA exists yet; run new-ca first.") from None
    if not _is_ca(certificate) or not certificate.not_valid_before_utc <= _now() < certificate.not_valid_after_utc:
        raise ValueError("The lab CA certificate is not a currently valid CA.")
    return certificate


def load_ca(lab: Lab) -> tuple[x509.Certificate, rsa.RSAPrivateKey]:
    """Load the lab CA and require that its DPAPI-protected key matches it."""
    certificate = load_ca_certificate(lab)
    key_pem = local_secrets.read_secret(ca_paths(lab)[1])
    if key_pem is None:
        raise ValueError(MISSING_KEY)
    try:
        key = serialization.load_pem_private_key(key_pem.encode("ascii"), password=None)
    except (ValueError, TypeError, UnsupportedAlgorithm):
        raise ValueError("The lab CA private key is unreadable.") from None
    if (
        not isinstance(key, rsa.RSAPrivateKey)
        or key.public_key().public_numbers() != certificate.public_key().public_numbers()
    ):
        raise ValueError("The lab CA private key does not match its certificate.")
    return certificate, key


def new_ca(lab: Lab, *, replace: bool, confirm: bool) -> None:
    """Create the lab CA locally; replacing one is the first step of a CA rollover."""
    cert_path, key_path = (_safe_output(path) for path in ca_paths(lab))
    exists = cert_path.exists() or key_path.exists()
    if exists and not replace:
        raise ValueError("A lab CA already exists; pass --replace only to start a CA rollover.")
    rotation = _read_state(lab).get("tls_rotation")
    if exists and isinstance(rotation, dict) and rotation.get("phase") == "swapped":
        raise ValueError(
            "A CA rollover is in progress; finish it with retire (no CA key needed) before replacing the CA."
        )
    print(f"Lab CA: RSA 3072, valid {CA_DAYS} days, key DPAPI-encrypted in {key_path.name}.")
    if exists:
        print("The current CA files are kept with a .replaced-<timestamp> suffix.")
    if not confirm:
        print("Plan only. No files were written; add --confirm to create the CA.")
        return
    if exists:
        stamp = f".replaced-{_now():%Y%m%d%H%M%S}"
        for path in (cert_path, key_path):
            if path.exists():
                path.rename(path.with_name(path.name + stamp))
    certificate, key = create_ca(lab.lab_id, _now())
    pem = key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    local_secrets.write_secret(key_path, pem.decode("ascii"))
    with cert_path.open("x", encoding="ascii", newline="\n") as stream:
        stream.write(to_pem([certificate]))
    print(f"Created {cert_path.name}, valid until {certificate.not_valid_after_utc:%Y-%m-%d}. Next: trust.")


def _output(state: dict[str, Any], key: str) -> Any:
    outputs = state.get("outputs")
    item = outputs.get(key) if isinstance(outputs, dict) else None
    return item.get("value") if isinstance(item, dict) else None


def _running_vm(lab: Lab, state: dict[str, Any], output: str, expected: str) -> str:
    if _output(state, output) != expected:
        raise ValueError(f"The deployment record does not name the {expected} VM.")
    vm = _az(lab, "vm", "show", "--show-details", "--resource-group", lab.resource_group, "--name", expected)
    expected_id = (
        f"/subscriptions/{lab.subscription_id}/resourceGroups/{lab.resource_group}"
        f"/providers/Microsoft.Compute/virtualMachines/{expected}"
    )
    tags = vm.get("tags") if isinstance(vm, dict) else None
    if (
        not isinstance(vm, dict)
        or str(vm.get("id", "")).lower() != expected_id.lower()
        or not isinstance(tags, dict)
        or tags.get("managedBy") != OWNER
        or tags.get("labId") != lab.lab_id
    ):
        raise ValueError(f"{expected} is not the recorded, owned lab VM.")
    if vm.get("powerState") != "VM running":
        raise ValueError(f"Start {expected} first; run commands need a running VM.")
    return expected


def _connect(lab: Lab, state: dict[str, Any], tunnel_port: int) -> _Live:
    if state.get("rustfs_setup_complete") is not True or state.get("polaris_setup_complete") is not True:
        raise ValueError("Rotation needs a lab whose RustFS and Polaris setup completed.")
    address = _output(state, "minioPrivateIp")
    try:
        if not isinstance(address, str) or not ipaddress.IPv4Address(address).is_private:
            raise ValueError
    except ValueError:
        raise ValueError("The deployment record has no private storage IP address.") from None
    vault = _lab_vault(lab, state)
    storage = _running_vm(lab, state, "minioVmName", "inventory-minio")
    gateway = _running_vm(lab, state, "gatewayVmName", "inventory-gw")
    credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
    token = credential.get("accessToken") if isinstance(credential, dict) else None
    if not isinstance(token, str) or not token:
        raise RuntimeError("Azure CLI did not return a Key Vault access token.")
    return _Live(vault, token, storage, gateway, address, tunnel_port)


def _get(live: _Live, name: str) -> str:
    body = _vault_request(live.vault, live.token, "GET", f"secrets/{name}", tunnel_port=live.tunnel_port)
    value = body.get("value") if isinstance(body, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError(f"Key Vault secret {name} is missing or empty.")
    return value


def _put(live: _Live, name: str, value: str) -> None:
    _vault_request(live.vault, live.token, "PUT", f"secrets/{name}", value, tunnel_port=live.tunnel_port)


def _served_leaf(secret: str) -> x509.Certificate:
    blocks = _BLOCK.findall(secret)
    if not blocks:
        raise RuntimeError("A Key Vault server certificate secret holds no certificate.")
    return x509.load_pem_x509_certificate(blocks[0].encode("ascii"))


def storage_script(lab: Lab, address: str, bundle: str, expected: dict[str, str]) -> str:
    """Restart RustFS and Polaris from Key Vault, then verify each endpoint against bundle and fingerprint."""
    targets = [{"host": item.host, "port": item.port, "sha256": expected[item.host]} for item in endpoints(lab)]
    data = base64.b64encode(json.dumps({"ca": bundle, "ip": address, "targets": targets}).encode("utf-8")).decode()
    return f"""#!/bin/sh
set -eu
# Only the RustFS lab is supported; its --rm container must be gone before the name can be reused.
test "$(systemctl is-active inventory-minio.service || true)" != active
# Enabled rather than active, so a rerun works while RustFS is restarting after a failed attempt.
systemctl is-enabled --quiet inventory-rustfs.service
systemctl stop inventory-rustfs.service
for _ in $(seq 60); do docker container inspect inventory-rustfs >/dev/null 2>&1 || break; sleep 1; done
if docker container inspect inventory-rustfs >/dev/null 2>&1; then
    systemctl start --no-block inventory-rustfs.service || true
    exit 1
fi
systemctl start inventory-rustfs.service
systemctl restart inventory-polaris.service
python3 - <<'PY'
import base64, hashlib, json, socket, ssl, time
data = json.loads(base64.b64decode("{data}"))
context = ssl.create_default_context(cadata=data["ca"])
for target in data["targets"]:
    deadline = time.monotonic() + 120
    while True:
        try:
            raw = socket.create_connection((data["ip"], target["port"]), timeout=10)
            break
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)
    with context.wrap_socket(raw, server_hostname=target["host"]) as tls:
        served = hashlib.sha256(tls.getpeercert(binary_form=True)).hexdigest()
    if served != target["sha256"]:
        raise SystemExit("An endpoint serves an unexpected certificate.")
print("{MARKER}")
PY
"""


def _powershell(body: str) -> str:
    return f"""$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
{body}
Write-Output '{MARKER}'
"""


def _require_root(ca: x509.Certificate, message: str) -> str:
    return f"if (-not (Test-Path -LiteralPath 'Cert:\\LocalMachine\\Root\\{thumbprint(ca)}')) {{ throw '{message}' }}"


def gateway_trust_script(ca: x509.Certificate) -> str:
    """Add the CA to the gateway machine's trusted roots, idempotently."""
    der = base64.b64encode(ca.public_bytes(serialization.Encoding.DER)).decode("ascii")
    return _powershell(f"""$certificate = [System.Security.Cryptography.X509Certificates.X509Certificate2]::new(
    [Convert]::FromBase64String('{der}'))
if ($certificate.Thumbprint -ne '{thumbprint(ca)}') {{ throw 'Unexpected CA certificate.' }}
$store = [System.Security.Cryptography.X509Certificates.X509Store]::new('Root', 'LocalMachine')
$store.Open('ReadWrite')
try {{ $store.Add($certificate) }} finally {{ $store.Close() }}
{_require_root(ca, "The CA is not trusted.")}""")


def gateway_check_script(ca: x509.Certificate) -> str:
    """Require the CA in the gateway machine's trusted roots."""
    return _powershell(_require_root(ca, "The gateway does not trust the lab CA."))


def gateway_https_script(lab: Lab) -> str:
    """Read the RustFS health endpoint through the gateway machine's own Windows trust."""
    url = f"https://{lab.s3_fqdn}:9000/health/ready"
    return _powershell(f"""[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$response = Invoke-WebRequest -UseBasicParsing -Uri '{url}' -TimeoutSec 30
if ($response.StatusCode -ne 200) {{ throw 'The gateway could not read the S3 endpoint.' }}""")


def gateway_retire_script(ca: x509.Certificate, removed: list[str]) -> str:
    """Remove exactly the retired CA thumbprints from the gateway machine's trusted roots."""
    if thumbprint(ca) in removed or not all(re.fullmatch(r"[0-9A-F]{40}", item) for item in removed):
        raise ValueError("Refusing to remove the current CA or an invalid thumbprint.")
    listed = ", ".join(f"'{item}'" for item in removed)
    return _powershell(f"""foreach ($thumbprint in @({listed})) {{
    $path = "Cert:\\LocalMachine\\Root\\$thumbprint"
    if (Test-Path -LiteralPath $path) {{ Remove-Item -LiteralPath $path }}
}}
{_require_root(ca, "The lab CA is missing.")}""")


def _write_bundle(lab: Lab, pem: str) -> Path:
    path = _safe_output(bundle_path(lab))
    path.write_text(pem, encoding="ascii", newline="\n")
    return path


def _rebind_hint(state: dict[str, Any], path: Path, config: str, when: str = "") -> str:
    fabric = state.get("fabric") if isinstance(state.get("fabric"), dict) else {}
    return (
        f"Rebind both notebooks ({NOTEBOOKS}){when}: uv run python -m scripts.deploy_fabric deploy --config {config} "
        f'--workspace-name "{fabric.get("workspace_name", "<workspace>")}" '
        f"--capacity-id {fabric.get('capacity_id', '<capacity-id>')} --ca-bundle .cache\\{path.name} "
        "--polaris-route-verified --confirm --exclusive-lab (add --bucket or --s3-region if you changed them)."
    )


def _save(lab: Lab, state: dict[str, Any], rotation: dict[str, Any]) -> None:
    state["tls_rotation"] = rotation
    _write_state(_safe_output(lab.state_path), state)


def _lab_named(certificate: x509.Certificate) -> bool:
    names = certificate.subject.get_attributes_for_oid(NameOID.COMMON_NAME)
    return any(str(item.value).startswith(f"{LAB_CA_PREFIX} ") for item in names)


def trust(  # pylint: disable=too-many-locals
    lab: Lab, tunnel_port: int, config: str = "<lab-config>", *, current_expired: bool = False
) -> None:
    """Add the lab CA to every trust point while the servers keep presenting their current certificates."""
    ca = load_ca_certificate(lab)
    with _state_lock(lab):
        state = _read_state(lab)
        recorded = state.get("tls_rotation")
        check_phase("trust", recorded, fingerprint(ca))
        live = _connect(lab, state, tunnel_port)
        current = parse_bundle(_get(live, BUNDLE_SECRET))
        now = _now()
        bundle, dropped = trusted_bundle(current, ca, now)
        leaves = {item.host: _served_leaf(_get(live, item.cert_secret)) for item in endpoints(lab)}
        broken = []
        for host, leaf in leaves.items():
            try:
                verify_leaf(leaf, bundle, host, now)
            except ValueError:
                broken.append(host)
        expired = any(leaf.not_valid_after_utc <= now for leaf in leaves.values()) or bool(dropped)
        if broken and not (current_expired and expired):
            raise ValueError(
                f"The current certificate for {', '.join(broken)} does not verify against the trusted bundle. "
                + ("If it or its CA has expired, rerun trust with --current-expired." if expired else "Inspect it.")
            )
        if current_expired and not broken:
            raise ValueError("The current certificates still verify; run trust without --current-expired.")
        # Only CAs that issued a served certificate or carry the lab CA name are lab CAs that retire may remove.
        issuers = {leaf.issuer for leaf in leaves.values()}
        previous = {thumbprint(item) for item in current if item.subject in issuers or _lab_named(item)}
        same_ca = isinstance(recorded, dict) and recorded.get("ca_sha256") == fingerprint(ca)
        if isinstance(recorded, dict):
            previous |= set(recorded.get("previous_thumbprints", []))
        _run_vm(lab, live.gateway, gateway_trust_script(ca), windows=True)
        pem = to_pem(bundle)
        if [fingerprint(item) for item in bundle] != [fingerprint(item) for item in current]:
            _put(live, BUNDLE_SECRET, pem)
        if not current_expired:
            served = {host: fingerprint(leaf) for host, leaf in leaves.items()}
            _run_vm(lab, live.storage, storage_script(lab, live.storage_ip, pem, served))
            _run_vm(lab, live.gateway, gateway_https_script(lab), windows=True)
        phase = recorded.get("phase") if same_ca else None
        leaf_end = min(leaf.not_valid_after_utc for leaf in leaves.values())
        bundle_end = min(item.not_valid_after_utc for item in bundle)
        _save(
            lab,
            state,
            {
                "phase": phase if phase in ("swapped", "retired") else "trusted",
                "ca_sha256": fingerprint(ca),
                "previous_thumbprints": sorted(previous - {thumbprint(ca)}),
                "leaf_not_after": leaf_end.isoformat(timespec="seconds"),
                "bundle_not_after": bundle_end.isoformat(timespec="seconds"),
                "updated": _now().isoformat(timespec="seconds"),
            },
        )
    path = _write_bundle(lab, pem)
    if current_expired:
        print(
            f"WARNING: the current certificate for {', '.join(broken)} no longer verifies, so clients are already "
            "broken. Trust was not checked by restarting the servers; rebind and swap now."
        )
    if dropped:
        print(f"Left {len(dropped)} expired CA(s) out of the bundle; retire removes them from the gateway.")
    print(f"Every trust point accepts the lab CA; the trusted bundle is .cache\\{path.name}.")
    print(f"Current server certificates valid until {leaf_end:%Y-%m-%d %H:%M} UTC; swap before then.")
    print(f"Earliest CA expiry in the trusted bundle: {bundle_end:%Y-%m-%d %H:%M} UTC; retire and rebind before then.")
    print(_rebind_hint(state, path, config))
    print("Then run swap with --notebooks-trust-ca.")


def swap(lab: Lab, tunnel_port: int, *, notebooks_trust_ca: bool) -> None:  # pylint: disable=too-many-locals
    """Issue new server certificates from the lab CA, write them to Key Vault and verify every client path."""
    ca, ca_key = load_ca(lab)
    with _state_lock(lab):
        state = _read_state(lab)
        rotation = state.get("tls_rotation")
        phase = check_phase("swap", rotation, fingerprint(ca), notebooks_trust_ca=notebooks_trust_ca)
        live = _connect(lab, state, tunnel_port)
        if fingerprint(ca) not in {fingerprint(item) for item in parse_bundle(_get(live, BUNDLE_SECRET))}:
            raise ValueError("Key Vault does not trust the lab CA; run trust first.")
        _run_vm(lab, live.gateway, gateway_check_script(ca), windows=True)
        previous = {name: _get(live, name) for item in endpoints(lab) for name in (item.key_secret, item.cert_secret)}
        now = _now()
        issued = {item: issue_leaf(ca, ca_key, item.host, now) for item in endpoints(lab)}
        _save(lab, state, {**rotation, "swap_attempted": True})
        touched: list[str] = []
        try:
            for item, (certificate, key_pem) in issued.items():
                touched += [item.key_secret, item.cert_secret]
                _put(live, item.key_secret, key_pem)
                _put(live, item.cert_secret, to_pem([certificate]))
            expected = {item.host: fingerprint(certificate) for item, (certificate, _) in issued.items()}
            _run_vm(lab, live.storage, storage_script(lab, live.storage_ip, to_pem([ca]), expected))
            _run_vm(lab, live.gateway, gateway_https_script(lab), windows=True)
        except (RuntimeError, OSError, ValueError) as error:
            failed = []
            for name in touched:
                try:
                    _put(live, name, previous[name])
                except (RuntimeError, OSError):
                    failed.append(name)
            if failed:
                raise RuntimeError(
                    f"The swap failed and restoring {', '.join(failed)} also failed: Key Vault may pair a new key "
                    "with an old certificate, so RustFS and Polaris cannot restart. Rerun swap now, or restore the "
                    "previous versions of those secrets in Key Vault."
                ) from error
            raise RuntimeError(
                "The swap failed; Key Vault again holds the previous certificates and keys, so a restart serves "
                "them. Inspect the storage VM, then rerun swap."
            ) from error
        not_after = min(certificate.not_valid_after_utc for certificate, _ in issued.values())
        rotation = {key: value for key, value in rotation.items() if key != "swap_attempted"}
        rotation.update(
            phase="retired" if phase == "retired" else "swapped",
            leaf_not_after=not_after.isoformat(timespec="seconds"),
            updated=_now().isoformat(timespec="seconds"),
        )
        _save(lab, state, rotation)
    print(f"Both endpoints serve certificates from the lab CA until {not_after:%Y-%m-%d}.")
    if phase != "retired":
        print("Next: retire the previous CA before it expires.")


def retire(lab: Lab, tunnel_port: int, config: str = "<lab-config>") -> None:  # pylint: disable=too-many-locals
    """Trust only the lab CA once both endpoints serve certificates issued by it."""
    ca = load_ca_certificate(lab)
    with _state_lock(lab):
        state = _read_state(lab)
        rotation = state.get("tls_rotation")
        check_phase("retire", rotation, fingerprint(ca))
        live = _connect(lab, state, tunnel_port)
        current = parse_bundle(_get(live, BUNDLE_SECRET))
        if fingerprint(ca) not in {fingerprint(item) for item in current}:
            raise ValueError("Key Vault does not trust the lab CA; run trust first.")
        served = {}
        for item in endpoints(lab):
            leaf = _served_leaf(_get(live, item.cert_secret))
            verify_leaf(leaf, [ca], item.host)
            served[item.host] = fingerprint(leaf)
        others = [item for item in current if fingerprint(item) != fingerprint(ca)]
        labs = {thumbprint(item) for item in others if _lab_named(item)}
        removed = sorted(labs | set(rotation.get("previous_thumbprints", [])))
        pem = to_pem([ca])
        if others:
            _put(live, BUNDLE_SECRET, pem)
        _run_vm(lab, live.storage, storage_script(lab, live.storage_ip, pem, served))
        _run_vm(lab, live.gateway, gateway_retire_script(ca, removed), windows=True)
        _run_vm(lab, live.gateway, gateway_https_script(lab), windows=True)
        _save(
            lab,
            state,
            {
                "phase": "retired",
                "ca_sha256": fingerprint(ca),
                "previous_thumbprints": [],
                "leaf_not_after": rotation.get("leaf_not_after"),
                "bundle_not_after": ca.not_valid_after_utc.isoformat(timespec="seconds"),
                "updated": _now().isoformat(timespec="seconds"),
            },
        )
    path = _write_bundle(lab, pem)
    print(f"Only the lab CA is trusted; the bundle is .cache\\{path.name}.")
    kept = [item.subject.rfc4514_string() for item in others if thumbprint(item) not in removed]
    if kept:
        print(f"Left non-lab CA(s) in the gateway's Root store; remove them by hand if only the lab used them: {kept}.")
    deadline = min((item.not_valid_after_utc for item in others if item.not_valid_after_utc > _now()), default=None)
    when = f" before {deadline:%Y-%m-%d %H:%M} UTC, when the notebooks would refuse the expired CA" if deadline else ""
    print(_rebind_hint(state, path, config, when))


def status(lab: Lab) -> None:
    """Show the local CA and the recorded rotation phase without contacting Azure."""
    cert_path, key_path = ca_paths(lab)
    if cert_path.exists():
        certificate = x509.load_pem_x509_certificate(cert_path.read_bytes())
        print(
            f"Lab CA: {certificate.subject.rfc4514_string()}, valid until {certificate.not_valid_after_utc:%Y-%m-%d}."
        )
        print(f"CA key file present: {key_path.exists()}.")
    else:
        print("Lab CA: none. Start with new-ca.")
    rotation = _read_state(lab).get("tls_rotation")
    if isinstance(rotation, dict):
        print(f"Rotation phase: {rotation.get('phase')}.")
        unknown = "unknown until trust or swap runs"
        print(f"Server certificates valid until: {rotation.get('leaf_not_after') or unknown}.")
        print(f"Earliest CA expiry in the trusted bundle: {rotation.get('bundle_not_after') or unknown}.")
        if rotation.get("swap_attempted"):
            print("A swap did not finish; rerun swap.")
    else:
        print("Rotation phase: none recorded.")


PLANS = {
    "trust": "Add the lab CA to the Key Vault CA bundle (keeping every still-valid CA) and the gateway machine's "
    "Root store, restart RustFS and Polaris, and verify both still serve their current certificates.",
    "swap": f"Issue {LEAF_DAYS}-day server certificates from the lab CA, write them to Key Vault, restart RustFS and "
    "Polaris, and verify both endpoints and the gateway against the lab CA alone.",
    "retire": "Reduce the Key Vault CA bundle to the lab CA, restart and verify RustFS and Polaris, and remove the "
    "previous CAs from the gateway machine's Root store.",
}


def _rotate(args: argparse.Namespace, lab: Lab) -> None:
    ca = load_ca(lab)[0] if args.action == "swap" else load_ca_certificate(lab)
    if getattr(args, "legacy_notebook_flag", False):
        raise ValueError(
            f"--notebook-trusts-ca was replaced by --notebooks-trust-ca: rebind both notebooks ({NOTEBOOKS})."
        )
    notebook = getattr(args, "notebooks_trust_ca", False)
    expired = getattr(args, "current_expired", False)
    check_phase(args.action, _read_state(lab).get("tls_rotation"), fingerprint(ca), notebooks_trust_ca=notebook)
    print(PLANS[args.action])
    if expired:
        print("Recovery: the current certificates must already have expired; the servers are not restarted or checked.")
    print(EXCLUSIVITY_WARNING)
    if not args.confirm:
        print("Plan only. No Azure calls were made; add --confirm --exclusive-lab --vault-tunnel-port <port>.")
        return
    if not args.exclusive_lab:
        raise ValueError("Confirmed rotation requires explicit --exclusive-lab acceptance.")
    if args.vault_tunnel_port is None or not 1 <= args.vault_tunnel_port <= 65535:
        raise ValueError("Confirmed rotation requires a local --vault-tunnel-port from 1 to 65535.")
    if args.action == "trust":
        trust(lab, args.vault_tunnel_port, str(args.config), current_expired=expired)
    elif args.action == "swap":
        swap(lab, args.vault_tunnel_port, notebooks_trust_ca=notebook)
    else:
        retire(lab, args.vault_tunnel_port, str(args.config))


def main(argv: list[str] | None = None) -> int:
    """Plan by default; change Key Vault and the VMs only with --confirm --exclusive-lab."""
    parser = SafeArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("status", "new-ca", "trust", "swap", "retire"):
        command = commands.add_parser(name, allow_abbrev=False)
        command.add_argument("--config", type=Path, required=True)
        if name == "status":
            continue
        command.add_argument("--confirm", action="store_true")
        if name == "new-ca":
            command.add_argument("--replace", action="store_true")
            continue
        command.add_argument("--exclusive-lab", action="store_true")
        command.add_argument("--vault-tunnel-port", type=int)
        if name == "swap":
            command.add_argument("--notebooks-trust-ca", action="store_true")
            command.add_argument(
                "--notebook-trusts-ca", dest="legacy_notebook_flag", action="store_true", help=argparse.SUPPRESS
            )
        if name == "trust":
            command.add_argument("--current-expired", action="store_true")
    try:
        args = parser.parse_args(argv)
        lab = load_lab(_safe_output(args.config))
        endpoints(lab)
        if args.action == "status":
            status(lab)
        elif args.action == "new-ca":
            new_ca(lab, replace=args.replace, confirm=args.confirm)
        else:
            _rotate(args, lab)
        return 0
    except (ValueError, OSError, RuntimeError) as error:
        print(f"TLS rotation failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

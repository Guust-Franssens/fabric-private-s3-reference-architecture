"""
purpose: Provision RustFS and Polaris secrets once in the dedicated lab vault.
usage:   python -m scripts.provision_rustfs --help
"""

# pylint: disable=duplicate-code  # Secret names are mirrored across VM and provisioning boundaries.

from __future__ import annotations

import argparse
from http.client import HTTPSConnection
import json
from pathlib import Path
import re
import secrets
import socket
import ssl
import sys
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener

from cryptography import x509
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.x509.verification import PolicyBuilder, Store, VerificationError

from scripts.bind_notebook import _safe_output, public_ca
from scripts.deploy_lab import (
    EXCLUSIVITY_WARNING,
    Lab,
    OWNER,
    _az,
    _check_group,
    _read_state,
    _state_lock,
    _write_state,
    load_lab,
)

ADMIN_NAMES = ("rustfs-root-user", "rustfs-root-password")
TLS_NAMES = ("minio-tls-cert", "minio-tls-key")
SECRET_NAMES = ADMIN_NAMES + TLS_NAMES
READER_SECRET = "inventory-s3-reader-secret-key"
RESET_SECRET = "inventory-s3-reset"
POLARIS_PRINCIPAL_SECRET = "polaris-fabric-principal"
POLARIS_REALM = "INVENTORY"
POLARIS_SECRET_NAMES = (
    "polaris-tls-cert",
    "polaris-tls-key",
    "polaris-ca-bundle",
    "polaris-postgres-password",
    "polaris-token-key",
    "polaris-root-credentials",
    "polaris-storage-identity",
    "polaris-fabric-client-secret",
)
V21_NAMES = {
    *TLS_NAMES,
    "minio-root-user",
    "minio-root-password",
    "inventory-s3-reader",
    "inventory-s3-writer",
    READER_SECRET,
    RESET_SECRET,
    *POLARIS_SECRET_NAMES,
    POLARIS_PRINCIPAL_SECRET,
}


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(  # pylint: disable=too-many-arguments,too-many-positional-arguments,unused-argument
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        return None


class _TunnelConnection(HTTPSConnection):
    def __init__(self, host: str, tunnel_port: int, **kwargs: Any) -> None:
        super().__init__(host, **kwargs)
        self.tunnel_port = tunnel_port

    def connect(self) -> None:
        """Connect to loopback while verifying TLS against the actual vault hostname."""
        raw_socket = socket.create_connection(("127.0.0.1", self.tunnel_port), self.timeout, self.source_address)
        try:
            self.sock = self._context.wrap_socket(raw_socket, server_hostname=self.host)
        finally:
            if self.sock is None:
                raw_socket.close()


class _TunnelHandler(HTTPSHandler):
    def __init__(self, tunnel_port: int) -> None:
        super().__init__(context=ssl.create_default_context())
        self.tunnel_port = tunnel_port

    def https_open(self, req: Request) -> Any:
        return self.do_open(
            lambda host, **kwargs: _TunnelConnection(host, self.tunnel_port, **kwargs),
            req,
            context=self._context,
        )


def _certificates(pem: str) -> list[x509.Certificate]:
    blocks = re.findall(r"-----BEGIN CERTIFICATE-----[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----", pem)
    if not blocks or re.sub(r"\s", "", "".join(blocks)) != re.sub(r"\s", "", pem):
        raise ValueError("Certificate files must contain only public CERTIFICATE blocks.")
    try:
        return [x509.load_pem_x509_certificate(block.encode("ascii")) for block in blocks]
    except ValueError:
        raise ValueError("The certificate chain contains an invalid certificate.") from None


def validate_tls(cert_path: Path, key_path: Path, ca_path: Path, hostname: str) -> tuple[str, str]:
    """Verify the certificate chain, hostname and corresponding private key entirely locally."""
    cert_pem = cert_path.read_text(encoding="ascii")
    key_pem = key_path.read_text(encoding="ascii")
    ca_pem = public_ca(ca_path.read_text(encoding="ascii"))
    chain = _certificates(cert_pem)
    roots = _certificates(ca_pem)
    try:
        private_key = serialization.load_pem_private_key(key_pem.encode("ascii"), password=None)
    except (ValueError, TypeError, UnsupportedAlgorithm):
        raise ValueError("The TLS key must be a supported, unencrypted PEM private key.") from None
    expected = (
        chain[0].public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    )
    actual = private_key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    if actual != expected:
        raise ValueError("The TLS certificate does not match the private key.")
    try:
        verifier = PolicyBuilder().store(Store(roots)).build_server_verifier(x509.DNSName(hostname))
        verifier.verify(chain[0], chain[1:])
    except VerificationError as error:
        raise ValueError(f"The TLS certificate chain or hostname is invalid: {error}") from None
    return cert_pem, key_pem


def _lab_vault(lab: Lab, state: dict[str, Any]) -> str:
    if state.get("phase") != "azure-ready":
        raise ValueError("The Azure lab deployment must finish successfully before provisioning secrets.")
    if state.get("exclusive_deployment") is not True:
        raise ValueError("This record does not establish a newly deployed exclusive lab; inspect before proceeding.")
    outputs = state.get("outputs")
    vault_output = outputs.get("keyVaultName") if isinstance(outputs, dict) else None
    vault_name = vault_output.get("value") if isinstance(vault_output, dict) else None
    if not isinstance(vault_name, str) or not re.fullmatch(r"kv-[a-z0-9]{13}", vault_name):
        raise ValueError("The deployment record does not contain a valid lab Key Vault name.")
    group = _az(lab, "group", "show", "--name", lab.resource_group)
    _check_group(lab, group)
    vault = _az(lab, "keyvault", "show", "--resource-group", lab.resource_group, "--name", vault_name)
    expected_id = f"{group['id']}/providers/Microsoft.KeyVault/vaults/{vault_name}"
    tags = vault.get("tags") if isinstance(vault, dict) else None
    properties = vault.get("properties") if isinstance(vault, dict) else None
    network = properties.get("networkAcls") if isinstance(properties, dict) else None
    if (
        not isinstance(vault, dict)
        or str(vault.get("id", "")).lower() != expected_id.lower()
        or not isinstance(tags, dict)
        or tags.get("managedBy") != OWNER
        or tags.get("labId") != lab.lab_id
    ):
        raise ValueError("The selected Key Vault is not the recorded, owned lab vault.")
    if (
        not isinstance(properties, dict)
        or properties.get("publicNetworkAccess") != "Disabled"
        or not isinstance(network, dict)
        or network.get("bypass") != "None"
        or network.get("defaultAction") != "Deny"
    ):
        raise ValueError("The lab Key Vault must have public access and trusted-service bypass disabled.")
    return vault_name


def _vault_request(  # pylint: disable=too-many-arguments
    vault_name: str,
    token: str,
    method: str,
    path: str,
    value: str | None = None,
    *,
    tunnel_port: int,
) -> Any:
    separator = "&" if "?" in path else "?"
    url = f"https://{vault_name}.vault.azure.net/{path}{separator}api-version=7.4"
    payload = None if value is None else json.dumps({"value": value}).encode("utf-8")
    request = Request(url, data=payload, method=method, headers={"Authorization": f"Bearer {token}"})
    if payload is not None:
        request.add_header("Content-Type", "application/json")
    if not 1 <= tunnel_port <= 65535:
        raise ValueError("The vault tunnel port must be between 1 and 65535.")
    try:
        with build_opener(ProxyHandler({}), _NoRedirect(), _TunnelHandler(tunnel_port)).open(
            request, timeout=30
        ) as response:
            if response.status != 200:
                raise RuntimeError(f"Key Vault {method} returned an unexpected HTTP status.")
            if method == "GET":
                return json.loads(response.read())
            return None
    except HTTPError as error:
        raise RuntimeError(f"Key Vault {method} failed with HTTP {error.code}.") from None
    except (URLError, OSError, json.JSONDecodeError) as error:
        raise RuntimeError(f"Key Vault {method} failed or returned invalid JSON.") from error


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


def check_vault(vault: str, token: str, tunnel_port: int, expected: set[str]) -> None:
    """Require the exact live inventory and an empty deleted inventory before writing."""
    page = _vault_request(vault, token, "GET", "secrets", tunnel_port=tunnel_port)
    rows = page.get("value") if isinstance(page, dict) else None
    if not isinstance(rows, list) or page.get("nextLink") is not None:
        raise RuntimeError("Key Vault returned an invalid or incomplete secret inventory.")
    ids = {row.get("id") for row in rows if isinstance(row, dict)}
    if len(rows) != len(expected) or ids != {f"https://{vault}.vault.azure.net/secrets/{name}" for name in expected}:
        raise ValueError("The dedicated vault does not hold exactly the expected secrets.")
    _check_deleted_secrets(vault, token, tunnel_port)


def require_v21(lab: Lab, state: dict[str, Any]) -> None:
    """Only the completed v2.1 upgrade path has a rollback reader and a fixed gateway password."""
    required = (
        "minio_secrets_provisioned",
        "minio_setup_complete",
        "polaris_secrets_provisioned",
        "polaris_setup_complete",
        "reader_upgrade_complete",
    )
    if lab.polaris_fqdn is None or any(state.get(key) is not True for key in required):
        raise ValueError("Cutover requires the completed v2.1 reader upgrade and Polaris setup.")


def provision(lab: Lab, certificate: str, private_key: str, tunnel_port: int, *, cutover: bool = False) -> None:
    """Provision a new lab, or add only administrator credentials to an upgraded v2.1 lab."""
    if not cutover and (not certificate or not private_key):
        raise ValueError("The validated TLS certificate and private key are required.")
    if not 1 <= tunnel_port <= 65535:
        raise ValueError("The vault tunnel port must be between 1 and 65535.")
    with _state_lock(lab):
        state = _read_state(lab)
        if "rustfs_secrets_provisioned" in state:
            raise ValueError("RustFS secrets are already recorded as provisioned; they will not be overwritten.")
        if "rustfs_secrets_attempted" in state:
            raise ValueError(
                "A previous secret attempt may have created versions; inspect the vault before any manual recovery."
            )
        if cutover:
            require_v21(lab, state)
        elif "minio_secrets_attempted" in state or "minio_secrets_provisioned" in state:
            raise ValueError("An existing MinIO lab cannot be provisioned as a new lab.")
        vault_name = _lab_vault(lab, state)
        credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
        token = credential.get("accessToken") if isinstance(credential, dict) else None
        if not isinstance(token, str) or not token:
            raise RuntimeError("Azure CLI did not return a Key Vault access token.")
        check_vault(vault_name, token, tunnel_port, V21_NAMES if cutover else set())
        values = dict(zip(ADMIN_NAMES, (secrets.token_hex(10), secrets.token_urlsafe(30)), strict=True))
        if not cutover:
            values.update(zip(TLS_NAMES, (certificate, private_key), strict=True))
        state["rustfs_cutover"] = cutover
        state["rustfs_secrets_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        try:
            for name, value in values.items():
                _vault_request(vault_name, token, "PUT", f"secrets/{name}", value, tunnel_port=tunnel_port)
            state["rustfs_secrets_provisioned"] = True
            _write_state(_safe_output(lab.state_path), state)
        except (RuntimeError, OSError, ValueError) as error:
            raise RuntimeError(
                "Secrets may be partially provisioned; inspect the vault before any recovery."
            ) from error
        print("RustFS secrets were provisioned in the dedicated lab vault.")


def polaris_values(certificate: str, private_key: str, ca_pem: str) -> dict[str, str]:
    """Generate the Polaris bootstrap material; only Key Vault ever receives these values."""
    compact = {"separators": (",", ":")}
    values = {
        "polaris-tls-cert": certificate,
        "polaris-tls-key": private_key,
        "polaris-ca-bundle": ca_pem,
        "polaris-postgres-password": secrets.token_urlsafe(32),
        "polaris-token-key": secrets.token_urlsafe(48),
        "polaris-root-credentials": json.dumps(
            {"realm": POLARIS_REALM, "client_id": secrets.token_hex(16), "client_secret": secrets.token_urlsafe(32)},
            **compact,
        ),
        "polaris-storage-identity": json.dumps(
            {"access_key": secrets.token_hex(10), "secret_key": secrets.token_urlsafe(30)}, **compact
        ),
        "polaris-fabric-client-secret": secrets.token_urlsafe(32),
    }
    assert tuple(values) == POLARIS_SECRET_NAMES
    return values


def provision_polaris(lab: Lab, certificate: str, private_key: str, ca_pem: str, tunnel_port: int) -> None:
    """Add Polaris secrets once to the provisioned lab vault without touching RustFS secrets."""
    if lab.polaris_fqdn is None:
        raise ValueError("The lab configuration has no polaris_fqdn; Polaris is disabled.")
    if not certificate or not private_key or not ca_pem:
        raise ValueError("The validated Polaris TLS certificate, private key and CA bundle are required.")
    if not 1 <= tunnel_port <= 65535:
        raise ValueError("The vault tunnel port must be between 1 and 65535.")
    with _state_lock(lab):
        state = _read_state(lab)
        if state.get("rustfs_secrets_provisioned") is not True or state.get("rustfs_cutover") is not False:
            raise ValueError("Provision the new lab's RustFS secrets before the Polaris secrets.")
        if state.get("polaris_secrets_provisioned") or state.get("polaris_secrets_attempted"):
            raise ValueError("A previous Polaris secret attempt is recorded; inspect the vault before any recovery.")
        outputs = state.get("outputs")
        host = outputs.get("polarisHostname") if isinstance(outputs, dict) else None
        if not isinstance(host, dict) or host.get("value") != lab.polaris_fqdn:
            raise ValueError("The recorded deployment did not enable Polaris for this hostname.")
        vault_name = _lab_vault(lab, state)
        credential = _az(lab, "account", "get-access-token", "--resource", "https://vault.azure.net")
        token = credential.get("accessToken") if isinstance(credential, dict) else None
        if not isinstance(token, str) or not token:
            raise RuntimeError("Azure CLI did not return a Key Vault access token.")
        check_vault(vault_name, token, tunnel_port, set(SECRET_NAMES))
        values = polaris_values(certificate, private_key, ca_pem)
        state["polaris_secrets_attempted"] = True
        _write_state(_safe_output(lab.state_path), state)
        try:
            for name, value in values.items():
                _vault_request(vault_name, token, "PUT", f"secrets/{name}", value, tunnel_port=tunnel_port)
            state["polaris_secrets_provisioned"] = True
            _write_state(_safe_output(lab.state_path), state)
        except (RuntimeError, OSError, ValueError) as error:
            raise RuntimeError(
                "Polaris secrets may be partially provisioned; inspect the vault before any recovery."
            ) from error
        print("Polaris secrets were provisioned in the dedicated lab vault.")


def main(argv: list[str] | None = None) -> int:
    """Validate local inputs and show a plan unless the operator confirms provisioning."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--certificate", type=Path)
    parser.add_argument("--private-key", type=Path)
    parser.add_argument("--ca-bundle", type=Path)
    parser.add_argument("--vault-tunnel-port", type=int)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--polaris", action="store_true", help="Provision Polaris secrets for polaris_fqdn instead.")
    modes.add_argument("--cutover", action="store_true", help="Add only RustFS admin secrets to an upgraded v2.1 lab.")
    parser.add_argument("--exclusive-lab", action="store_true")
    parser.add_argument("--confirm", action="store_true")
    args = parser.parse_args(argv)
    target = "Polaris" if args.polaris else "RustFS"
    try:
        lab = load_lab(_safe_output(args.config))
        if args.polaris and lab.polaris_fqdn is None:
            raise ValueError("The lab configuration has no polaris_fqdn; Polaris is disabled.")
        tls = (args.certificate, args.private_key, args.ca_bundle)
        if args.cutover:
            if any(tls):
                raise ValueError("Cutover preserves existing TLS secrets and takes no certificate arguments.")
            certificate = private_key = ""
            print("Cutover: add only rustfs-root-user and rustfs-root-password; keep existing identities and TLS.")
        else:
            if not all(tls):
                raise ValueError("Provide --certificate, --private-key and --ca-bundle.")
            hostname = lab.polaris_fqdn if args.polaris else lab.s3_fqdn
            certificate, private_key = validate_tls(
                args.certificate, _safe_output(args.private_key), args.ca_bundle, hostname
            )
        print(f"{target} secret target: the dedicated lab vault in {lab.resource_group}.")
        print(EXCLUSIVITY_WARNING)
        if args.confirm:
            if not args.exclusive_lab:
                raise ValueError("Confirmed provisioning requires explicit --exclusive-lab acceptance.")
            if args.vault_tunnel_port is None or not 1 <= args.vault_tunnel_port <= 65535:
                raise ValueError("Confirmed provisioning requires a local --vault-tunnel-port from 1 to 65535.")
            if args.polaris:
                ca_pem = public_ca(args.ca_bundle.read_text(encoding="ascii"))
                provision_polaris(lab, certificate, private_key, ca_pem, args.vault_tunnel_port)
            else:
                provision(lab, certificate, private_key, args.vault_tunnel_port, cutover=args.cutover)
        else:
            print("Plan only. No Azure calls were made; add --confirm --exclusive-lab to provision secrets.")
        return 0
    except (ValueError, OSError, RuntimeError) as error:
        print(f"{target} provisioning failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

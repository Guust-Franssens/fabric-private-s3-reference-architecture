"""Shared local fixtures for the demo's deployment tests."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
import pytest

from scripts import deploy_lab


def public_certificate(*, ca: bool = True) -> str:
    """Create a short-lived, self-signed public certificate for local tests."""
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Disposable test CA")])
    now = datetime.now(timezone.utc)
    return (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
        .public_bytes(serialization.Encoding.PEM)
        .decode("ascii")
    )


def tls_pair(hostname: str) -> tuple[str, str, str]:
    """Create a test CA and a server leaf for hostname, returning PEM certificate, key and CA."""
    now = datetime.now(timezone.utc)
    ca_key, leaf_key = ec.generate_private_key(ec.SECP256R1()), ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Test CA")])
    ca = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.KeyUsage(False, False, False, False, False, True, True, False, False), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    leaf = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hostname)]))
        .issuer_name(ca_name)
        .public_key(leaf_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=10))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(hostname)]), critical=False)
        .add_extension(x509.KeyUsage(True, False, False, False, False, False, False, False, False), critical=True)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(leaf_key.public_key()), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    key = leaf_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode("ascii")
    return (
        leaf.public_bytes(serialization.Encoding.PEM).decode("ascii"),
        key,
        ca.public_bytes(serialization.Encoding.PEM).decode("ascii"),
    )


def isolated_lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[deploy_lab.Lab, Path]:
    """Create an isolated lab configuration and SSH public key."""
    cache = tmp_path / ".cache"
    cache.mkdir()
    monkeypatch.setattr(deploy_lab, "ROOT", tmp_path)
    monkeypatch.setattr(deploy_lab, "_safe_output", lambda path: path)
    public_key = tmp_path / "id_rsa.pub"
    public_key.write_bytes(
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .public_key()
        .public_bytes(serialization.Encoding.OpenSSH, serialization.PublicFormat.OpenSSH)
    )
    config = {
        "lab_id": uuid4().hex,
        "subscription_id": str(uuid4()),
        "location": "swedencentral",
        "gateway_admin_username": "labgateway",
        "minio_admin_username": "labminio",
        "minio_ssh_public_key_file": str(public_key),
        "operator_object_id": str(uuid4()),
        "s3_fqdn": "s3.example.com",
        "gateway_vm_size": "Standard_D4s_v5",
        "minio_vm_size": "Standard_D2s_v5",
    }
    config_path = cache / "lab.json"
    config_path.write_text(json.dumps(config), encoding="utf-8")
    return deploy_lab.load_lab(config_path), config_path


def write_lab_record(
    lab: deploy_lab.Lab,
    *,
    phase: str = "group-created",
    outputs: dict[str, Any] | None = None,
    fabric_workspace_id: str | None = None,
) -> None:
    """Write independent fixture state without invoking the deployment implementation."""
    fields = ("version", "lab_id", "subscription_id", "resource_group", "s3_fqdn")
    values = (1, lab.lab_id, lab.subscription_id, lab.resource_group, lab.s3_fqdn)
    state: dict[str, Any] = dict(zip(fields, values, strict=True))
    if lab.polaris_fqdn is not None:
        state["polaris_fqdn"] = lab.polaris_fqdn
    state["phase"] = phase
    if outputs is not None:
        state["outputs"] = outputs
    if fabric_workspace_id is not None:
        state["fabric_workspace_id"] = fabric_workspace_id
    lab.state_path.write_text(json.dumps(state), encoding="utf-8")

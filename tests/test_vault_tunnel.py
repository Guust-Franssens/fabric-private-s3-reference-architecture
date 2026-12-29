"""Verify private vault transport identity and proxy behavior."""

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import ssl
from threading import Thread
from typing import Iterator
from urllib.error import HTTPError

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID
import pytest

from infra import rustfs_start
from scripts import provision_rustfs

VAULT = "kv-abcdefghijklm"
HOSTNAME = f"{VAULT}.vault.azure.net"


@contextmanager
def _tls_vault(tmp_path: Path) -> Iterator[tuple[int, ssl.SSLContext, list[str], list[tuple[str, str]]]]:
    now = datetime.now(timezone.utc)
    issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Test CA")])
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca = (
        x509.CertificateBuilder()
        .subject_name(issuer)
        .issuer_name(issuer)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=None,
                decipher_only=None,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    leaf_key = ec.generate_private_key(ec.SECP256R1())
    leaf = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, HOSTNAME)]))
        .issuer_name(issuer)
        .public_key(leaf_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=None,
                decipher_only=None,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectAlternativeName([x509.DNSName(HOSTNAME)]), critical=False)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    (tmp_path / "ca.pem").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    (tmp_path / "server.pem").write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    (tmp_path / "server.key").write_bytes(
        leaf_key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
    )
    seen: list[tuple[str, str]] = []
    names: list[str] = []

    class Handler(BaseHTTPRequestHandler):  # pylint: disable=too-many-ancestors
        """Respond locally without logging the synthetic token."""

        def do_GET(self) -> None:  # noqa: N802  # pylint: disable=invalid-name
            """Record and answer a synthetic vault request."""
            seen.append((self.path, self.headers.get("Authorization", "")))
            payload = json.dumps({"value": []}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: object) -> None:  # pylint: disable=redefined-builtin
            """Suppress HTTP request logs."""
            return None

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.timeout = 1
    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(tmp_path / "server.pem", tmp_path / "server.key")
    server_context.set_servername_callback(lambda _sock, name, _context: names.append(name))
    server.socket = server_context.wrap_socket(server.socket, server_side=True)
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    try:
        yield server.server_port, ssl.create_default_context(cafile=str(tmp_path / "ca.pem")), names, seen
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=5)


def test_tunnel_uses_vault_hostname_and_does_not_use_proxy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The loopback tunnel still authenticates the vault and sends the expected request."""
    with _tls_vault(tmp_path) as (port, context, names, seen):
        monkeypatch.setattr(provision_rustfs.ssl, "create_default_context", lambda: context)
        monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
        result = provision_rustfs._vault_request(  # pylint: disable=protected-access
            VAULT, "synthetic-token", "GET", "secrets", tunnel_port=port
        )
    assert result == {"value": []}
    assert names == [HOSTNAME]
    assert seen == [("/secrets?api-version=7.4", "Bearer synthetic-token")]


def test_tunnel_rejects_a_certificate_for_another_vault(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A loopback listener cannot impersonate the intended vault using another TLS identity."""
    with _tls_vault(tmp_path) as (port, context, names, seen):
        monkeypatch.setattr(provision_rustfs.ssl, "create_default_context", lambda: context)
        with pytest.raises(RuntimeError):
            provision_rustfs._vault_request(  # pylint: disable=protected-access
                "kv-abcdefghijklz", "synthetic-token", "GET", "secrets", tunnel_port=port
            )
    assert names == ["kv-abcdefghijklz.vault.azure.net"]
    assert not seen


def test_vm_vault_requests_do_not_follow_redirects_or_use_proxies(monkeypatch: pytest.MonkeyPatch) -> None:
    """VM credentials stay on the original connection even if the server responds with a redirect."""
    seen: list[tuple[str, str]] = []

    class Handler(BaseHTTPRequestHandler):  # pylint: disable=too-many-ancestors
        """Return a local redirect and record requests without logging tokens."""

        def do_GET(self) -> None:  # noqa: N802  # pylint: disable=invalid-name
            """Record a request and attempt to redirect it."""
            seen.append((self.path, self.headers.get("Authorization", "")))
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/unexpected")
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # pylint: disable=redefined-builtin
            """Suppress HTTP request logs."""

    server = HTTPServer(("127.0.0.1", 0), Handler)
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("NO_PROXY", "")
    monkeypatch.setenv("no_proxy", "")
    try:
        with pytest.raises(HTTPError) as error:
            rustfs_start._read_json(  # pylint: disable=protected-access
                f"http://127.0.0.1:{server.server_port}/original",
                {"Authorization": "Bearer synthetic-token"},
            )
        assert error.value.code == 302
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=5)
    assert seen == [("/original", "Bearer synthetic-token")]


def test_vm_managed_identity_request_uses_metadata_header(monkeypatch: pytest.MonkeyPatch) -> None:
    """The shared private transport retains the IMDS header and Key Vault token audience."""
    seen: list[tuple[str, dict[str, str]]] = []

    def fake_read(url: str, headers: dict[str, str]) -> dict[str, str]:
        seen.append((url, headers))
        return {"access_token": "synthetic-token"}

    monkeypatch.setattr(rustfs_start, "_read_json", fake_read)
    assert rustfs_start._token() == "synthetic-token"  # pylint: disable=protected-access
    assert len(seen) == 1
    assert seen[0][0].startswith(rustfs_start.IDENTITY_ENDPOINT + "?")
    assert "resource=https%3A%2F%2Fvault.azure.net" in seen[0][0]
    assert seen[0][1] == {"Metadata": "true"}

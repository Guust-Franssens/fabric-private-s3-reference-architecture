"""Run RustFS in the foreground under systemd, using the VM identity for Key Vault.

The optional, non-secret Key Vault secret run-evidence-oidc enables RustFS's OpenID provider for Entra
AssumeRoleWithWebIdentity (v2.5 run evidence). It is "absent" only when Key Vault answers HTTP 404 with error code
SecretNotFound; RustFS then starts exactly as in v2.4. Any other failure (401, 403 incl. a disabled secret, 5xx, a
network error, a 404 without that code) or a malformed value stops the start, so a transient vault problem cannot
silently start RustFS without the provider.
"""

from __future__ import annotations

import ipaddress
import json
import os
from pathlib import Path
import re
import ssl
import urllib.error
import urllib.parse
import urllib.request

IDENTITY_ENDPOINT = "http://169.254.169.254/metadata/identity/oauth2/token"
IMAGE = "rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
RUNTIME_FILES = Path("/run/inventory-rustfs/files")
RUSTFS_UID = 10001
# The endpoint certificate is independent of the storage engine.
SECRET_NAMES = ("rustfs-root-user", "rustfs-root-password", "minio-tls-cert", "minio-tls-key", "polaris-ca-bundle")
# Optional, non-secret OpenID provider settings written by scripts/setup_run_evidence.py.
OIDC_SECRET = "run-evidence-oidc"
GUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(  # pylint: disable=too-many-arguments,too-many-positional-arguments,unused-argument
        self, req: urllib.request.Request, fp: object, code: int, msg: str, headers: object, newurl: str
    ) -> None:
        return None


def _read_json(url: str, headers: dict[str, str]) -> dict:
    request = urllib.request.Request(url, headers=headers)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirect())
    with opener.open(request, timeout=30) as response:
        result = json.load(response)
    if not isinstance(result, dict):
        raise ValueError("The identity or vault response is not a JSON object.")
    return result


def _token() -> str:
    query = urllib.parse.urlencode({"api-version": "2018-02-01", "resource": "https://vault.azure.net"})
    data = _read_json(f"{IDENTITY_ENDPOINT}?{query}", {"Metadata": "true"})
    token = data.get("access_token") if isinstance(data, dict) else None
    if not isinstance(token, str) or not token:
        raise ValueError("The VM identity did not return an access token.")
    return token


def _secrets(vault_url: str) -> dict[str, str]:
    token = _token()
    values = {}
    for name in SECRET_NAMES:
        data = _read_json(
            f"{vault_url.rstrip('/')}/secrets/{name}?api-version=7.4",
            {"Authorization": f"Bearer {token}"},
        )
        value = data.get("value")
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Key Vault secret {name} is missing or empty.")
        values[name] = value
    return values


def _secret_not_found(error: urllib.error.HTTPError) -> bool:
    # Only Key Vault's documented "no such secret" reply means absent; any other failure must stop the start.
    if error.code != 404:
        return False
    try:
        body = json.loads(error.read())
    except (OSError, ValueError):
        return False
    detail = body.get("error") if isinstance(body, dict) else None
    return isinstance(detail, dict) and detail.get("code") == "SecretNotFound"


def _oidc(vault_url: str) -> list[str]:
    """Return the OpenID provider's container settings, or none when the optional secret does not exist."""
    try:
        data = _read_json(
            f"{vault_url.rstrip('/')}/secrets/{OIDC_SECRET}?api-version=7.4",
            {"Authorization": f"Bearer {_token()}"},
        )
    except urllib.error.HTTPError as error:
        if _secret_not_found(error):
            return []
        raise RuntimeError(f"Key Vault secret {OIDC_SECRET} could not be read (HTTP {error.code}).") from None
    try:
        settings = json.loads(data["value"])
    except (KeyError, TypeError, ValueError):
        settings = None
    if (
        not isinstance(settings, dict)
        or set(settings) != {"config_url", "client_id"}
        or not all(isinstance(value, str) for value in settings.values())
        or re.fullmatch(rf"https://login\.microsoftonline\.com/{GUID}/v2\.0", settings["config_url"]) is None
        or re.fullmatch(GUID, settings["client_id"]) is None
    ):
        raise ValueError(f"Key Vault secret {OIDC_SECRET} must hold an Entra v2.0 issuer URL and a client GUID.")
    return [
        f"--env=RUSTFS_IDENTITY_OPENID_CONFIG_URL={settings['config_url']}",
        f"--env=RUSTFS_IDENTITY_OPENID_CLIENT_ID={settings['client_id']}",
        # Entra puts application roles in the roles claim; RustFS maps no claim to policies unless told which.
        "--env=RUSTFS_IDENTITY_OPENID_ROLES_CLAIM=roles",
        "--env=RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI=on",
    ]


def _write_private(path: Path, value: str) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(value)
    os.chown(path, RUSTFS_UID, RUSTFS_UID)  # pylint: disable=no-member  # Linux VM only.


def _prepare_files(secrets: dict[str, str]) -> None:
    # systemd gives each start a fresh root-only parent; mount just its child read-only.
    tls = RUNTIME_FILES / "tls"
    tls.mkdir(parents=True)
    RUNTIME_FILES.chmod(0o755)
    tls.chmod(0o755)
    _write_private(RUNTIME_FILES / "access_key", secrets["rustfs-root-user"])
    _write_private(RUNTIME_FILES / "secret_key", secrets["rustfs-root-password"])
    _write_private(RUNTIME_FILES / "ca.pem", secrets["polaris-ca-bundle"])
    _write_private(tls / "rustfs_cert.pem", secrets["minio-tls-cert"])
    _write_private(tls / "rustfs_key.pem", secrets["minio-tls-key"])
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tls / "rustfs_cert.pem", tls / "rustfs_key.pem", password=b"")


def main() -> None:
    """Validate the endpoint and secrets before publishing either private HTTPS port."""
    vault_url = os.environ["RUSTFS_VAULT_URL"]
    parsed = urllib.parse.urlsplit(vault_url)
    if parsed.scheme != "https" or not parsed.hostname or not parsed.hostname.endswith(".vault.azure.net"):
        raise ValueError("RUSTFS_VAULT_URL must be an Azure Key Vault HTTPS URL.")
    address = ipaddress.IPv4Address(os.environ["STORAGE_HOST_IP"])
    if not any(address in ipaddress.IPv4Network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")):
        raise ValueError("STORAGE_HOST_IP must be a private IPv4 address.")
    hostname = os.environ["S3_FQDN"]
    values = _secrets(vault_url)
    oidc = _oidc(vault_url)
    _prepare_files(values)
    os.execv(
        "/usr/bin/docker",
        [
            "docker",
            "run",
            "--rm",
            "--name=inventory-rustfs",
            f"--user={RUSTFS_UID}:{RUSTFS_UID}",
            f"--publish={address}:9000:9000",
            f"--publish={address}:9001:9001",
            # The bundled rc client must see the certificate hostname without hairpin NAT.
            f"--add-host={hostname}:127.0.0.1",
            "--mount=type=volume,src=inventory-rustfs-data,dst=/data",
            f"--mount=type=bind,src={RUNTIME_FILES},dst=/run/rustfs,readonly",
            "--env=RUSTFS_ACCESS_KEY_FILE=/run/rustfs/access_key",
            "--env=RUSTFS_SECRET_KEY_FILE=/run/rustfs/secret_key",
            "--env=RUSTFS_TLS_PATH=/run/rustfs/tls",
            "--env=RUSTFS_CONSOLE_ENABLE=true",
            *oidc,
            IMAGE,
        ],
    )


if __name__ == "__main__":
    main()

"""Start MinIO using its managed identity to retrieve credentials and TLS material."""

from __future__ import annotations

import json
import os
from pathlib import Path
import urllib.parse
import urllib.request

IDENTITY_ENDPOINT = "http://169.254.169.254/metadata/identity/oauth2/token"
SECRET_NAMES = ("minio-root-user", "minio-root-password", "minio-tls-cert", "minio-tls-key")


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
        if not isinstance(value, str) or not value:
            raise ValueError(f"Key Vault secret {name} is missing or empty.")
        values[name] = value
    return values


def _write_private(path: Path, value: str) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(value)


def main() -> None:
    """Fetch secrets into memory and replace this process with the MinIO server."""
    vault_url = os.environ["MINIO_VAULT_URL"]
    parsed = urllib.parse.urlsplit(vault_url)
    if parsed.scheme != "https" or not parsed.hostname or not parsed.hostname.endswith(".vault.azure.net"):
        raise ValueError("MINIO_VAULT_URL must be an Azure Key Vault HTTPS URL.")
    secrets = _secrets(vault_url)
    certificate_dir = Path("/run/inventory-minio/certs")
    certificate_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    _write_private(certificate_dir / "public.crt", secrets["minio-tls-cert"])
    _write_private(certificate_dir / "private.key", secrets["minio-tls-key"])
    environment = os.environ.copy()
    environment["MINIO_ROOT_USER"] = secrets["minio-root-user"]
    environment["MINIO_ROOT_PASSWORD"] = secrets["minio-root-password"]
    os.execve(
        "/usr/local/bin/minio",
        [
            "minio",
            "server",
            "--address",
            ":9000",
            "--console-address",
            ":9001",
            "--certs-dir",
            str(certificate_dir),
            "/var/lib/inventory-minio",
        ],
        environment,
    )


if __name__ == "__main__":
    main()

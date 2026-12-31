"""Exercise the VM startup contract without contacting Azure or starting Docker."""

import io
import json
import os
from pathlib import Path
import ssl
import urllib.error
from unittest.mock import Mock

import pytest

from infra import rustfs_start

SECRETS = {
    "rustfs-root-user": "synthetic-user",
    "rustfs-root-password": "synthetic-password",
    "minio-tls-cert": "synthetic-certificate",
    "minio-tls-key": "synthetic-private-key",
    "polaris-ca-bundle": "synthetic-ca",
}


TENANT = "a3bf65f3-481b-404c-b69d-67e5bd9911af"
CLIENT = "0b5d7c1e-4f6a-4c2b-9d8e-1a2b3c4d5e6f"
OIDC = {"config_url": f"https://login.microsoftonline.com/{TENANT}/v2.0", "client_id": CLIENT}
NOT_FOUND = {"error": {"code": "SecretNotFound", "message": "A secret with (name/id) x was not found."}}


def _http_error(url: str, code: int, body: object) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(url, code, "error", None, io.BytesIO(json.dumps(body).encode()))  # type: ignore[arg-type]


@pytest.fixture(name="vault")
def _vault() -> dict[str, object]:
    """Secret name to value; a missing name answers like Key Vault, an exception instance is raised."""
    return dict(SECRETS)


@pytest.fixture(name="docker")
def _docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, vault: dict[str, object]) -> Mock:
    """Use a fresh systemd runtime directory and intercept all external operations."""

    def read_json(url: str, headers: dict[str, str]) -> dict[str, str]:
        if url.startswith(rustfs_start.IDENTITY_ENDPOINT + "?"):
            assert headers == {"Metadata": "true"}
            return {"access_token": "synthetic-token"}
        assert headers == {"Authorization": "Bearer synthetic-token"}
        assert url.startswith("https://example.vault.azure.net/secrets/")
        name = url.rsplit("/", 1)[1].split("?")[0]
        if name not in vault:
            raise _http_error(url, 404, NOT_FOUND)
        if isinstance(vault[name], Exception):
            raise vault[name]
        return {"value": vault[name]}

    monkeypatch.setenv("RUSTFS_VAULT_URL", "https://example.vault.azure.net/")
    monkeypatch.setenv("STORAGE_HOST_IP", "10.76.1.5")
    monkeypatch.setenv("S3_FQDN", "s3.example.com")
    monkeypatch.setattr(rustfs_start, "RUNTIME_FILES", tmp_path / "files")
    monkeypatch.setattr(rustfs_start, "_read_json", read_json)
    monkeypatch.setattr(os, "chown", Mock(), raising=False)
    execute = Mock()
    monkeypatch.setattr(os, "execv", execute)
    return execute


def test_foreground_container_uses_private_ports_and_file_secrets(
    docker: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only file paths enter the Docker command; the named data volume outlives --rm."""
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", Mock())
    rustfs_start.main()
    executable, args = docker.call_args.args
    assert executable == "/usr/bin/docker"
    assert args[:3] == ["docker", "run", "--rm"]
    assert "--name=inventory-rustfs" in args and "--user=10001:10001" in args
    assert args[-1] == "rustfs/rustfs:1.1.0@sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620"
    assert {arg for arg in args if arg.startswith("--publish")} == {
        "--publish=10.76.1.5:9000:9000",
        "--publish=10.76.1.5:9001:9001",
    }
    assert "--add-host=s3.example.com:127.0.0.1" in args
    files = rustfs_start.RUNTIME_FILES
    assert {arg for arg in args if arg.startswith("--mount")} == {
        "--mount=type=volume,src=inventory-rustfs-data,dst=/data",
        f"--mount=type=bind,src={files},dst=/run/rustfs,readonly",
    }
    assert not any(value in " ".join(args) for value in SECRETS.values())
    assert "--env=RUSTFS_ACCESS_KEY_FILE=/run/rustfs/access_key" in args
    assert "--env=RUSTFS_SECRET_KEY_FILE=/run/rustfs/secret_key" in args
    assert "--env=RUSTFS_TLS_PATH=/run/rustfs/tls" in args
    for relative, secret in {
        "access_key": "rustfs-root-user",
        "secret_key": "rustfs-root-password",
        "ca.pem": "polaris-ca-bundle",
        "tls/rustfs_cert.pem": "minio-tls-cert",
        "tls/rustfs_key.pem": "minio-tls-key",
    }.items():
        path = files / relative
        assert path.read_text(encoding="utf-8") == SECRETS[secret]
        os.chown.assert_any_call(path, 10001, 10001)  # pylint: disable=no-member
        if os.name == "posix":
            assert path.stat().st_mode & 0o777 == 0o400


@pytest.mark.parametrize("address", ["0.0.0.0", "20.1.2.3"])
def test_rejects_non_private_bind(docker: Mock, monkeypatch: pytest.MonkeyPatch, address: str) -> None:
    """Neither wildcard nor public addresses may publish the service."""
    monkeypatch.setenv("STORAGE_HOST_IP", address)
    with pytest.raises(ValueError, match="STORAGE_HOST_IP"):
        rustfs_start.main()
    docker.assert_not_called()


def test_invalid_tls_never_starts_docker(docker: Mock) -> None:
    """An invalid certificate must not cause a fallback to HTTP."""
    with pytest.raises(ssl.SSLError):
        rustfs_start.main()
    docker.assert_not_called()


def test_systemd_owns_restarts_and_waits_for_https() -> None:
    """Setup starts the enabled unit once provisioned; Polaris waits for readiness at reboot."""
    template = Path(__file__).resolve().parents[1] / "infra" / "rustfs-cloud-init.yaml"
    units, commands = template.read_text(encoding="utf-8").split("runcmd:")
    assert "systemctl enable inventory-rustfs.service" in commands
    assert "Restart=always" in units
    assert "ExecStop=/usr/bin/docker stop --time 30 inventory-rustfs" in units
    assert "ExecStartPost=/usr/bin/curl" in units and "https://__S3_FQDN__:9000/health/ready" in units
    assert "After=network-online.target docker.service inventory-rustfs.service" in units


def _env(args: list[str]) -> list[str]:
    return [arg for arg in args if arg.startswith("--env=RUSTFS_IDENTITY_OPENID_")]


def test_absent_oidc_secret_starts_exactly_as_v24(docker: Mock, monkeypatch: pytest.MonkeyPatch) -> None:
    """Without run-evidence-oidc the container command has no OpenID setting at all."""
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", Mock())
    rustfs_start.main()
    args = docker.call_args.args[1]
    assert not [arg for arg in args if "OPENID" in arg or "IDENTITY" in arg]
    assert args[-2:] == ["--env=RUSTFS_CONSOLE_ENABLE=true", rustfs_start.IMAGE]


def test_oidc_secret_enables_the_entra_provider(
    docker: Mock, monkeypatch: pytest.MonkeyPatch, vault: dict[str, object]
) -> None:
    """The issuer, audience and the roles claim mapping reach the container before the image."""
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", Mock())
    vault["run-evidence-oidc"] = json.dumps(OIDC)
    rustfs_start.main()
    args = docker.call_args.args[1]
    assert _env(args) == [
        f"--env=RUSTFS_IDENTITY_OPENID_CONFIG_URL=https://login.microsoftonline.com/{TENANT}/v2.0",
        f"--env=RUSTFS_IDENTITY_OPENID_CLIENT_ID={CLIENT}",
        "--env=RUSTFS_IDENTITY_OPENID_ROLES_CLAIM=roles",
        "--env=RUSTFS_IDENTITY_OPENID_HIDE_FROM_UI=on",
    ]
    assert args[-1] == rustfs_start.IMAGE and args.index(_env(args)[-1]) == len(args) - 2


@pytest.mark.parametrize(
    "value",
    [
        json.dumps(OIDC | {"config_url": f"https://login.microsoftonline.com/{TENANT}/v2.0/"}),
        json.dumps(OIDC | {"config_url": f"https://login.microsoftonline.com/{TENANT}"}),
        json.dumps(OIDC | {"config_url": f"http://login.microsoftonline.com/{TENANT}/v2.0"}),
        json.dumps(OIDC | {"config_url": f"https://login.example.com/{TENANT}/v2.0"}),
        json.dumps(OIDC | {"config_url": "https://login.microsoftonline.com/organizations/v2.0"}),
        json.dumps(OIDC | {"config_url": f"https://login.microsoftonline.com/{TENANT.upper()}/v2.0"}),
        json.dumps(OIDC | {"client_id": CLIENT.upper()}),
        json.dumps(OIDC | {"client_id": "api://" + CLIENT}),
        json.dumps(OIDC | {"client_id": CLIENT + " --privileged"}),
        json.dumps(OIDC | {"client_id": CLIENT + "\n"}),
        json.dumps(OIDC | {"extra": "x"}),
        json.dumps({"config_url": OIDC["config_url"]}),
        json.dumps(OIDC | {"client_id": 7}),
        json.dumps([OIDC]),
        "not json",
    ],
)
def test_malformed_oidc_secret_never_starts_docker(
    docker: Mock, monkeypatch: pytest.MonkeyPatch, vault: dict[str, object], value: str
) -> None:
    """Only the exact Entra v2.0 issuer of a canonical tenant GUID and a canonical client GUID are accepted."""
    monkeypatch.setattr(ssl.SSLContext, "load_cert_chain", Mock())
    vault["run-evidence-oidc"] = value
    with pytest.raises(ValueError, match="run-evidence-oidc"):
        rustfs_start.main()
    docker.assert_not_called()
    assert not rustfs_start.RUNTIME_FILES.exists()


@pytest.mark.parametrize(
    ("code", "body"),
    [
        (404, {"error": {"code": "NotFound", "message": "Not found"}}),
        (404, "not json"),
        (403, {"error": {"code": "Forbidden", "innererror": {"code": "SecretDisabled"}}}),
        (401, {"error": {"code": "Unauthorized"}}),
        (500, NOT_FOUND),
    ],
)
def test_vault_failures_other_than_secret_not_found_stop_the_start(
    docker: Mock, vault: dict[str, object], code: int, body: object
) -> None:
    """Only Key Vault's SecretNotFound reply is treated as an absent OIDC secret."""
    vault["run-evidence-oidc"] = _http_error("https://example.vault.azure.net/secrets/run-evidence-oidc", code, body)
    with pytest.raises(RuntimeError, match=f"HTTP {code}"):
        rustfs_start.main()
    docker.assert_not_called()


def test_network_failure_reading_oidc_secret_stops_the_start(docker: Mock, vault: dict[str, object]) -> None:
    """A transport error is not an absent secret."""
    vault["run-evidence-oidc"] = urllib.error.URLError("timed out")
    with pytest.raises(urllib.error.URLError):
        rustfs_start.main()
    docker.assert_not_called()

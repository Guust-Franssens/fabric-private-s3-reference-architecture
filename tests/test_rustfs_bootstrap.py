"""Exercise the VM startup contract without contacting Azure or starting Docker."""

import os
from pathlib import Path
import ssl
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


@pytest.fixture(name="docker")
def _docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Use a fresh systemd runtime directory and intercept all external operations."""

    def read_json(url: str, headers: dict[str, str]) -> dict[str, str]:
        if url.startswith(rustfs_start.IDENTITY_ENDPOINT + "?"):
            assert headers == {"Metadata": "true"}
            return {"access_token": "synthetic-token"}
        assert headers == {"Authorization": "Bearer synthetic-token"}
        assert url.startswith("https://example.vault.azure.net/secrets/")
        return {"value": SECRETS[url.rsplit("/", 1)[1].split("?")[0]]}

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

"""Shared test isolation for the lab helpers."""

import json
from pathlib import Path

import pytest

from scripts import local_secrets


@pytest.fixture(name="config_file")
def _config_file(tmp_path: Path) -> Path:
    """A valid OpenMetadata lab configuration with placeholder identifiers and a throwaway public key."""
    key = tmp_path / "om.pub"
    key.write_text("ssh-rsa AAAAB3NzaC1yc2E test@example\n", encoding="ascii")
    config = {
        "subscription_id": "11111111-1111-1111-1111-111111111111",
        "resource_group": "rg-inventory-s3-abc",
        "lab_id": "abc",
        "location": "swedencentral",
        "polaris_fqdn": "polaris.example.com",
        "s3_fqdn": "s3.example.com",
        "storage_vm": "inventory-minio",
        "storage_ip": "10.76.1.5",
        "om_ip": "10.76.1.7",
        "admin_username": "omadmin",
        "ssh_public_key_file": str(key),
    }
    path = tmp_path / "lab.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


@pytest.fixture(autouse=True)
def _fake_dpapi(monkeypatch: pytest.MonkeyPatch) -> None:
    """Replace DPAPI with a reversible transform so tests never depend on the real user profile keys."""
    monkeypatch.setattr(local_secrets, "_protect", lambda data: b"fake-dpapi:" + data[::-1])

    def unprotect(data: bytes) -> bytes:
        assert data.startswith(b"fake-dpapi:"), "secret file was not written through _protect"
        return data[len(b"fake-dpapi:") :][::-1]

    monkeypatch.setattr(local_secrets, "_unprotect", unprotect)


def pytest_configure(config: pytest.Config) -> None:
    """Register the marker of the tests that need the pinned dbt toolchain (run by the CI toolchain job)."""
    config.addinivalue_line("markers", "toolchain: needs dbt-core, dbt-spark, dbt-polars and pyspark")

"""Shared test isolation for the lab helpers."""

import pytest

from scripts import local_secrets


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

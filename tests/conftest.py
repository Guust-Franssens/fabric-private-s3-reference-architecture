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

"""Fixtures: one isolated notebook run per test, with every process-global side effect restored."""

import os
from pathlib import Path
import sys
from types import ModuleType

import pytest
import requests

from .support import ONELAKE_HOST, Harness, raw_exports


@pytest.fixture(name="raw", scope="session")
def raw_fixture(tmp_path_factory: pytest.TempPathFactory) -> dict[str, bytes]:
    """The two fixture CSVs, generated once."""
    return raw_exports(tmp_path_factory.mktemp("praw") / "r")


@pytest.fixture(name="harness")
def harness_fixture(
    request: pytest.FixtureRequest, raw: dict[str, bytes], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Fakes installed in sys.modules; TLS bundle in tmp_path; env, sys.path and imported modules restored.

    Indirect parametrization may supply the runtime's OneLake host.
    """
    harness = Harness(raw, tmp_path / "lakehouse-default", getattr(request, "param", ONELAKE_HOST))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", list(sys.path))
    # configure_tls merges the runtime's standard CAs, listed by ssl.get_ca_certs(), into its bundle and refuses an
    # empty list. Fabric's Python runtime has a CA file; uv's standalone Python on Linux has only a CA directory,
    # which that call does not list. A CA file gives every OS the Fabric behavior, as in the Spark notebook tests.
    monkeypatch.setenv("SSL_CERT_FILE", requests.certs.where())
    for name in (
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "FAKE_LINEAGE_MODE",
        "DBT_ENV_SECRET_POLARIS_CREDENTIAL",
        "DBT_POLARIS_SCOPE",
        "DBT_POLARIS_REALM",
        "DBT_SEND_ANONYMOUS_USAGE_STATS",
        "POLARS_ICEBERG_PLANNER",
    ):
        monkeypatch.delenv(name, raising=False)
    for name in ("dbt", "dbt.cli"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    monkeypatch.setitem(sys.modules, "dbt.cli.main", harness.dbt.module())
    monkeypatch.setitem(sys.modules, "deltalake", harness.deltalake())
    yield harness
    for name in ("inventory_lineage", "inventory_iceberg_io", "run_evidence"):
        sys.modules.pop(name, None)
    assert not any(name.startswith("DBT_ENV_SECRET") for name in os.environ)
    assert "POLARS_ICEBERG_PLANNER" not in os.environ

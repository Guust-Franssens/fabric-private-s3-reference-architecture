"""Fixtures and disposable files stay inside the assigned worktree."""

import os
from pathlib import Path
import sys

import pytest

from .support import (
    ONELAKE_HOST,
    cleanup_modules,
    contract,
    fake_dbt_module,
    fake_protobuf_modules,
    notebook_run,
    supplied_fixture,
)


@pytest.fixture(name="scratch")
def scratch_fixture(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Use the explicitly supplied short basetemp parent, never long test-name paths."""
    return tmp_path_factory.mktemp("m")


@pytest.fixture(name="source_payload")
def source_payload_fixture() -> dict:
    """Fresh, independently generated synthetic source tables only for tests."""
    return supplied_fixture()


@pytest.fixture(name="helpers")
def helpers_fixture() -> dict:
    """The actual new notebook's portable helper definitions."""
    return contract()


@pytest.fixture(name="make_run")
def run_factory_fixture(scratch: Path, monkeypatch: pytest.MonkeyPatch):
    """Isolate cwd, environment, sys.modules and sys.path; dispose every local catalog even after a deliberate fault."""
    runs, holder = [], {}
    monkeypatch.chdir(scratch)
    monkeypatch.setenv("DBT_SEND_ANONYMOUS_USAGE_STATS", "unset-by-test")
    for name, module in (fake_dbt_module(holder) | fake_protobuf_modules()).items():
        monkeypatch.setitem(sys.modules, name, module)
    working_dir = os.getcwd()

    def create(transform=None, onelake_host: str = ONELAKE_HOST) -> dict:
        root = scratch / str(len(runs))
        root.mkdir()
        namespace = notebook_run(root, transform, onelake_host)
        holder["namespace"] = namespace
        runs.append(namespace)
        return namespace

    yield create
    os.chdir(working_dir)
    cleanup_modules(scratch)
    for namespace in runs:
        namespace["local_catalog"].engine.dispose()

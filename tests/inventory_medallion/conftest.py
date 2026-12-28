"""Fixtures and disposable files stay inside the assigned worktree."""

from pathlib import Path

import pytest

from .support import contract, notebook_run, supplied_fixture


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
def run_factory_fixture(scratch: Path):
    """Close every local SQL adapter even when a deliberate fault terminates notebook execution."""
    runs = []

    def create(transform=None) -> dict:
        root = scratch / str(len(runs))
        root.mkdir()
        namespace = notebook_run(root, transform)
        runs.append(namespace)
        return namespace

    yield create
    for namespace in runs:
        namespace["spark"].connection.close()
        for catalog in namespace["local_catalogs"]:
            catalog.engine.dispose()

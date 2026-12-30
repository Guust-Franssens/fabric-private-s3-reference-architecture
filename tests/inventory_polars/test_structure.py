"""Notebook artifact shape: Python kernel, cell order, exact pins, no Spark, placeholder payload cell."""

import ast
import json
import re

from .support import NOTEBOOK

PINS = (
    "dbt-core==1.12.8",
    "dbt-adapters==1.25.0",
    "dbt-common==1.39.0",
    '"dbt-polars[iceberg]==0.7.0"',
    "dbt-polars-catalog-local==0.7.0",
    "polars==2.2.0",
    "polars-runtime-32==2.2.0",
    "pyiceberg==0.12.0",
    "pyiceberg-core==0.10.1",
    "pyarrow==25.0.1",
    "deltalake==1.7.0",
    "openlineage-dbt==1.56.0",
    "sqlglot==30.31.0",
)
PARAMETER_NAMES = (
    "RAW_SHORTCUT_PATH",
    "SNAPSHOT_DATE",
    "S3_BUCKET",
    "EXECUTION_ID",
    "PLATFORM_JOB_ID",
    "KEY_VAULT_URL",
    "S3_ENDPOINT",
    "S3_REGION",
    "POLARIS_URI",
    "POLARIS_CATALOG",
    "POLARIS_SECRET_NAME",
    "PUBLIC_CA_PEM",
    "ONELAKE_TIMEOUT_SECONDS",
)
CELL_METADATA = {"microsoft": {"language": "python", "language_group": "jupyter_python"}}


def _notebook() -> dict:
    return json.loads(NOTEBOOK.read_text(encoding="utf-8"))


def _source(cell: dict) -> str:
    return "".join(cell["source"])


def _assigned(cell: dict) -> list[str]:
    return [node.targets[0].id for node in ast.parse(_source(cell)).body if isinstance(node, ast.Assign)]


def test_python_kernel_metadata_without_environment() -> None:
    """A Fabric Python 3.12 notebook: no Spark kernel, no Environment, no lakehouse binding in the template."""
    notebook = _notebook()
    metadata = notebook["metadata"]
    assert (notebook["nbformat"], notebook["nbformat_minor"]) == (4, 5)
    assert metadata["kernel_info"] == {"name": "jupyter", "jupyter_kernel_name": "python3.12"}
    assert metadata["kernelspec"] == {"name": "jupyter", "display_name": "Jupyter"}
    assert metadata["microsoft"] == {"language": "python", "language_group": "jupyter_python"}
    assert "dependencies" not in metadata
    for cell in notebook["cells"]:
        if cell["cell_type"] == "code":
            expected = dict(CELL_METADATA, **({"tags": ["parameters"]} if cell["id"] == "parameters" else {}))
            assert cell["metadata"] == expected, cell["id"]


def test_pip_restart_parameters_order_and_exact_pins() -> None:
    """The only non-Python cell is the pinned %pip line; the kernel restarts before the parameters cell."""
    code = [cell for cell in _notebook()["cells"] if cell["cell_type"] == "code"]
    assert [cell["id"] for cell in code[:3]] == ["pip-install", "restart-kernel", "parameters"]
    assert _source(code[0]) == "%pip install " + " ".join(PINS)
    assert "notebookutils.session.restartPython()" in _source(code[1])
    for cell in code[1:]:
        ast.parse(_source(cell))
    tagged = [cell["id"] for cell in code if "parameters" in cell["metadata"].get("tags", [])]
    assert tagged == ["parameters"]


def test_no_spark_in_any_code_cell() -> None:
    """The user asked for a Python notebook: no Spark session, SQL or Spark package anywhere in code."""
    for cell in _notebook()["cells"]:
        if cell["cell_type"] == "code":
            assert not re.search("spark", _source(cell), re.IGNORECASE), cell["id"]


def test_parameter_names_follow_the_shared_v23_contract() -> None:
    """The v2.3 parameter set shared with the Spark notebook (OUTPUT_PREFIX removed) so one binder serves both."""
    polars = next(cell for cell in _notebook()["cells"] if cell["id"] == "parameters")
    assert _assigned(polars) == list(PARAMETER_NAMES)
    assert 'ONELAKE_TIMEOUT_SECONDS = "600"' in _source(polars)


def test_dbt_project_cell_is_a_placeholder_until_the_sync_script_runs() -> None:
    """The committed template carries no payload; scripts/sync_dbt_payload.py fills it."""
    cell = next(cell for cell in _notebook()["cells"] if cell["id"] == "dbt-project")
    assert _assigned(cell) == ["DBT_PROJECT_ZIP_B64", "DBT_PROJECT_SHA256"]
    assert 'DBT_PROJECT_ZIP_B64 = ""' in _source(cell) and 'DBT_PROJECT_SHA256 = ""' in _source(cell)


def test_overview_states_the_trade_offs() -> None:
    """Optional Iceberg fields, local staging and the Spark comparison are documented; plain ASCII punctuation."""
    notebook = _notebook()
    overview = _source(notebook["cells"][0]).lower()
    for phrase in (
        "every iceberg field as optional",
        "copied to local disk",
        "large-volume",
        "spark notebook",
        "costs less",
    ):
        assert phrase in overview, phrase
    text = NOTEBOOK.read_text(encoding="utf-8")
    assert "\u2014" not in text and "\\u2014" not in text

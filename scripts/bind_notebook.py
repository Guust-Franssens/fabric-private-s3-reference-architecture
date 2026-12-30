"""
purpose: Create ignored, locally bound copies of the Spark and polars notebooks without embedding credentials.
usage:   python -m scripts.bind_notebook --help
"""

from __future__ import annotations

import argparse
import ast
import copy
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import urlsplit
from uuid import UUID

from cryptography import x509

from scripts.reset_demo import validate_bucket

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion.ipynb"
POLARS_TEMPLATE = ROOT / "fabric" / "notebooks" / "inventory_nb_000_medallion_polars.ipynb"
OUTPUT = ROOT / ".cache" / "inventory_nb_000_medallion.ipynb"
POLARS_OUTPUT = ROOT / ".cache" / "inventory_nb_000_medallion_polars.ipynb"
SPARK = "spark"
POLARS = "polars"
ENGINES = (SPARK, POLARS)
# The v2.3 parameter cell of both notebooks defines exactly these names; OUTPUT_PREFIX was removed because dbt writes
# to fixed Polaris default locations, so a leftover prefix would be silently ignored.
PARAMETERS = (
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
ONELAKE_TIMEOUT_SECONDS = "600"
SPARK_KERNEL = "synapse_pyspark"
SPARK_PYTHON_CELL = {"language": "python", "language_group": SPARK_KERNEL}
SCALA_CELL = {"language": "scala", "language_group": SPARK_KERNEL}
POLARS_CELL = {"language": "python", "language_group": "jupyter_python"}
POLARS_METADATA = {
    "kernel_info": {"name": "jupyter", "jupyter_kernel_name": "python3.12"},
    "kernelspec": {"name": "jupyter", "display_name": "Jupyter"},
    "language_info": {"name": "python"},
    "microsoft": POLARS_CELL,
}
_NAME = r"[A-Za-z0-9][A-Za-z0-9._-]*"
_PIN = r"==[A-Za-z0-9][A-Za-z0-9.+_-]*"
# One line of exact pins. Extras must be double-quoted (brackets are shell globs); nothing else a shell interprets.
PIP_LINE = re.compile(rf"%pip install(?: (?:{_NAME}{_PIN}|\"{_NAME}(?:\[{_NAME}(?:,{_NAME})*\])?{_PIN}\"))+")


def canonical_id(value: str) -> str:
    """Require an explicit, canonical nonzero resource ID."""
    try:
        parsed = UUID(value)
    except (ValueError, AttributeError):
        raise ValueError("Resource IDs must be canonical, nonzero lowercase UUIDs.") from None
    if str(parsed) != value or not parsed.int:
        raise ValueError("Resource IDs must be canonical, nonzero lowercase UUIDs.")
    return value


def public_ca(pem: str) -> str:
    """Accept valid public CA certificates only, never private keys or server leaves."""
    blocks = re.findall(r"-----BEGIN CERTIFICATE-----[A-Za-z0-9+/=\s]+-----END CERTIFICATE-----", pem)
    if not blocks or re.sub(r"\s", "", "".join(blocks)) != re.sub(r"\s", "", pem):
        raise ValueError("The CA file must contain only public CERTIFICATE blocks.")
    for block in blocks:
        try:
            certificate = x509.load_pem_x509_certificate(block.encode("ascii"))
            is_ca = certificate.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
        except (ValueError, x509.ExtensionNotFound):
            raise ValueError("Each public certificate must have explicit CA constraints.") from None
        now = datetime.now(timezone.utc)
        if not is_ca or not certificate.not_valid_before_utc <= now <= certificate.not_valid_after_utc:
            raise ValueError("Each public certificate must be a currently valid CA.")
    return pem


def _replace_parameters(source: str, values: dict[str, str]) -> str:
    nodes = {}
    seen = set()
    for node in ast.parse(source).body:
        if not (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
            and node.lineno == node.end_lineno
        ):
            raise ValueError("Parameter cell must contain only single-line literal string assignments.")
        name = node.targets[0].id
        if name in seen:
            raise ValueError(f"{name} must be a unique literal string parameter.")
        seen.add(name)
        if name in values:
            nodes[name] = node.value
    if "OUTPUT_PREFIX" in seen:
        raise ValueError("OUTPUT_PREFIX was removed in v2.3; use the current notebook template.")
    if seen != set(PARAMETERS) or set(nodes) != set(values):
        raise ValueError(f"The parameter cell must define exactly: {', '.join(PARAMETERS)}.")
    lines = source.split("\n")
    for name, node in sorted(nodes.items(), key=lambda item: (item[1].lineno, item[1].col_offset), reverse=True):
        line = lines[node.lineno - 1].encode("utf-8")
        lines[node.lineno - 1] = (
            line[: node.col_offset] + json.dumps(values[name]).encode("utf-8") + line[node.end_col_offset :]
        ).decode("utf-8")
    result = "\n".join(lines)
    ast.parse(result)
    return result


def _safe_output(path: Path) -> Path:
    if any(name in os.environ for name in ("GIT_INDEX_FILE", "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR")):
        raise ValueError("Unset Git index and repository overrides before binding.")
    cache = ROOT / ".cache"
    if cache.resolve() != cache or path.resolve().parent != cache:
        raise ValueError("Output must be a direct child of the repository's real .cache directory.")
    cache.mkdir(exist_ok=True)
    tracked = subprocess.run(["git", "-C", str(ROOT), "ls-files", "--cached", "-z"], check=False, capture_output=True)
    if tracked.returncode:
        raise ValueError("Unable to verify tracked Git paths.")
    for entry in tracked.stdout.split(b"\0"):
        if entry:
            first = Path(os.fsdecode(entry)).parts[0]
            if (ROOT / first).resolve() == cache:
                raise ValueError("The .cache directory must contain no tracked Git paths.")
    output = path.resolve()
    result = subprocess.run(
        ["git", "-C", str(ROOT), "check-ignore", "-q", "--", str(output.relative_to(ROOT))],
        check=False,
        capture_output=True,
    )
    if result.returncode:
        raise ValueError("Output must be ignored and untracked by Git.")
    return output


def notebook_engine(notebook: dict) -> str:
    """Identify the template by its kernel metadata: the Spark notebook or the Python (polars) notebook."""
    metadata = notebook.get("metadata") if isinstance(notebook, dict) else None
    if not isinstance(metadata, dict):
        raise ValueError("The notebook must have a metadata object.")
    if all(metadata.get(key) == value for key, value in POLARS_METADATA.items()):
        return POLARS
    kernelspec = metadata.get("kernelspec")
    kernel_info = metadata.get("kernel_info", {"name": SPARK_KERNEL})
    if (
        isinstance(kernelspec, dict)
        and kernelspec.get("name") == SPARK_KERNEL
        and isinstance(kernel_info, dict)
        and kernel_info.get("name") == SPARK_KERNEL
        and metadata.get("microsoft", SPARK_PYTHON_CELL) == SPARK_PYTHON_CELL
    ):
        return SPARK
    raise ValueError("The notebook kernel is neither the Spark (synapse_pyspark) nor the Python (jupyter) kernel.")


def _parse_python(cell: dict, label: str) -> ast.Module:
    try:
        return ast.parse("".join(cell["source"]), filename=label)
    except SyntaxError:
        raise ValueError(f"Code cell {label} is not valid Python and is not an allowed magic cell.") from None


def _magic_cell(cell: dict, engine: str, position: int, label: str) -> str | None:
    """Return the kind of an allowed non-Python cell, None for a Python cell, or raise for anything else."""
    source = "".join(cell["source"])
    first = source.split("\n", 1)[0]
    microsoft = cell["metadata"].get("microsoft")
    if engine == POLARS:
        if set(cell["metadata"]) - {"microsoft", "tags"} or microsoft != POLARS_CELL:
            raise ValueError(f"Code cell {label} must use the Python (jupyter_python) cell metadata.")
        if source.startswith("%pip"):
            if source.count("\n") != 1 or not PIP_LINE.fullmatch(first):
                raise ValueError(f"Code cell {label} must be one exact-pin %pip install line.")
            return "pip"
        return None
    if microsoft == SCALA_CELL or first == "%%spark":
        if cell["metadata"] != {"microsoft": SCALA_CELL} or first != "%%spark":
            raise ValueError(f"Code cell {label}: %%spark cells need exactly the Scala cell metadata.")
        return "scala"
    if microsoft is not None and microsoft != SPARK_PYTHON_CELL:
        raise ValueError(f"Code cell {label} has unexpected cell language metadata.")
    if first.startswith("%%configure"):
        if position or first != "%%configure":
            raise ValueError("Only the first code cell may be %%configure, followed by a JSON object.")
        try:
            body = json.loads(source[len(first) :])
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise ValueError("The %%configure cell must contain one JSON object.")
        return "configure"
    return None


def _validate_cells(cells: list[dict], engine: str, parameter_cell: dict, names: set[str]) -> None:
    """Allow only the engine's magic cells; parse every other code cell and keep bound parameters untouched."""
    code_cells = [cell for cell in cells if cell.get("cell_type") == "code"]
    pip_cells = 0
    for position, cell in enumerate(code_cells):
        label = str(cell.get("id", position))
        if not isinstance(cell.setdefault("metadata", {}), dict):
            raise ValueError(f"Code cell {label} metadata must be an object.")
        kind = _magic_cell(cell, engine, position, label)
        pip_cells += kind == "pip"
        if pip_cells > 1:
            raise ValueError("The Python notebook may have only one %pip install cell.")
        if kind is not None:
            if cell is parameter_cell:
                raise ValueError("The parameter cell must be Python.")
            continue
        tree = _parse_python(cell, label)
        if cell is parameter_cell:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)) and node.id in names:
                raise ValueError(f"{node.id} must not be assigned or deleted outside the parameter cell.")


def _validate_s3_settings(endpoint: str, region: str) -> None:
    """Require the S3 API as https://<lowercase-host>:<port>; credentials are vended by Polaris, never bound."""
    try:
        parts = urlsplit(endpoint)
        port = parts.port
    except ValueError:
        raise ValueError("Use https://<lowercase-host>:<port> as the S3 endpoint.") from None
    hostname = parts.hostname or ""
    if any(
        (
            endpoint != f"https://{hostname}:{port}",
            port is None or not 1 <= port <= 65535,
            not re.fullmatch(
                r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?",
                hostname,
            ),
        )
    ):
        raise ValueError("Use https://<lowercase-host>:<port> as the S3 endpoint, without path or user info.")
    if not re.fullmatch(r"[a-z0-9-]{1,40}", region):
        raise ValueError("Use an explicit lowercase S3 region.")


def _validate_polaris_settings(uri: str, catalog: str, polaris_secret_name: str) -> None:
    try:
        polaris = urlsplit(uri)
        port = polaris.port
    except ValueError:
        raise ValueError("Use a valid HTTPS Polaris catalog URI.") from None
    hostname = polaris.hostname or ""
    valid_host = bool(
        re.fullmatch(
            r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?",
            hostname,
        )
    )
    authority = f"{hostname}:{port}" if port is not None else hostname
    if any(
        (
            uri != uri.strip(),
            any(character.isspace() for character in uri),
            "%" in uri,
            polaris.scheme != "https",
            port != 8181,
            not valid_host,
            polaris.netloc != authority,
            polaris.username is not None,
            polaris.password is not None,
            polaris.path != "/api/catalog",
            polaris.query,
            polaris.fragment,
        )
    ):
        raise ValueError("Use https://<lowercase-host>:8181/api/catalog without query, user info or escaping.")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", catalog):
        raise ValueError("Use a valid Polaris catalog name.")
    if not re.fullmatch(r"[a-zA-Z0-9-]{1,127}", polaris_secret_name):
        raise ValueError("Use a Polaris Key Vault secret name, not a secret value.")


def _onelake_timeout(value: str) -> str:
    if not re.fullmatch(r"0|[1-9][0-9]{0,3}", value) or int(value) > 3600:
        raise ValueError("ONELAKE_TIMEOUT_SECONDS must be a whole number of seconds from 0 to 3600.")
    return value


def _source_lines(lines: object) -> list[str]:
    """Normalize a cell source to newline-terminated lines with LF endings."""
    if isinstance(lines, str):
        source = lines
    elif isinstance(lines, list) and all(isinstance(line, str) for line in lines):
        source = "".join(lines)
    else:
        raise ValueError("Notebook cell source must be a string or a list of strings.")
    source = source.replace("\r\n", "\n").replace("\r", "\n")
    if source and not source.endswith("\n"):
        source += "\n"
    return [f"{line}\n" for line in source.split("\n")[:-1]]


def _dependencies(values: dict[str, str], engine: str) -> dict:
    """Spark binds the lakehouse and Environment; the Python (polars) notebook binds only the lakehouse."""
    workspace_id = canonical_id(values["workspace_id"])
    lakehouse_id = canonical_id(values["lakehouse_id"])
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,79}", values["lakehouse_name"]):
        raise ValueError("Use the existing lowercase Lakehouse display name.")
    dependencies = {
        "lakehouse": {
            "default_lakehouse": lakehouse_id,
            "default_lakehouse_name": values["lakehouse_name"],
            "default_lakehouse_workspace_id": workspace_id,
        }
    }
    ids = {workspace_id, lakehouse_id}
    if engine == SPARK:
        environment_id = canonical_id(values["environment_id"])
        ids.add(environment_id)
        dependencies = {"environment": {"environmentId": environment_id, "workspaceId": workspace_id}} | dependencies
    if len(ids) != len(dependencies) + 1:
        raise ValueError("Workspace, Lakehouse and Environment IDs must be distinct.")
    return dependencies


def bind(notebook: dict, values: dict[str, str], engine: str | None = None) -> dict:
    """Bind either template in memory without touching the service or the template.

    The Spark notebook gets the lakehouse and Environment dependencies; the Python (polars) notebook gets only the
    lakehouse and keeps its kernel metadata. ``engine``, when given, must match the notebook's kernel.
    """
    detected = notebook_engine(notebook)
    if engine is not None and engine != detected:
        raise ValueError(f"Expected the {engine} notebook, got the {detected} notebook.")
    dependencies = _dependencies(values, detected)
    validate_bucket(values["bucket"])
    if not re.fullmatch(r"https://[a-zA-Z0-9-]{3,24}\.vault\.azure\.net/?", values["vault_url"]):
        raise ValueError("Use an HTTPS Azure Key Vault URL.")
    _validate_s3_settings(values["s3_endpoint"], values["s3_region"])
    _validate_polaris_settings(values["polaris_uri"], values["polaris_catalog"], values["polaris_secret_name"])
    ca = public_ca(values["ca_pem"])
    timeout = _onelake_timeout(values.get("onelake_timeout_seconds", ONELAKE_TIMEOUT_SECONDS))
    result = copy.deepcopy(notebook)
    for cell in result["cells"]:
        cell["source"] = _source_lines(cell.get("source"))
    cells = [
        cell
        for cell in result["cells"]
        if cell.get("cell_type") == "code"
        and isinstance(cell.get("metadata"), dict)
        and "parameters" in cell["metadata"].get("tags", [])
    ]
    if len(cells) != 1:
        raise ValueError("The notebook must have exactly one parameter cell.")
    cell = cells[0]
    parameter_values = {
        "S3_BUCKET": values["bucket"],
        "KEY_VAULT_URL": values["vault_url"],
        "S3_ENDPOINT": values["s3_endpoint"],
        "S3_REGION": values["s3_region"],
        "POLARIS_URI": values["polaris_uri"],
        "POLARIS_CATALOG": values["polaris_catalog"],
        "POLARIS_SECRET_NAME": values["polaris_secret_name"],
        "PUBLIC_CA_PEM": ca,
        "ONELAKE_TIMEOUT_SECONDS": timeout,
    }
    _validate_cells(result["cells"], detected, cell, set(parameter_values))
    source = _replace_parameters(
        "".join(cell["source"]),
        parameter_values,
    )
    cell["source"] = [f"{line}\n" for line in source.split("\n")[:-1]]
    result["metadata"]["dependencies"] = dependencies
    return result


def notebooks(selection: str) -> dict[str, tuple[Path, Path]]:
    """Map the selected engines to their (template, default output) paths."""
    paths = {SPARK: (TEMPLATE, OUTPUT), POLARS: (POLARS_TEMPLATE, POLARS_OUTPUT)}
    return paths if selection == "all" else {selection: paths[selection]}


def main(argv: list[str] | None = None) -> int:
    """Write new local notebook copies; never create or change cloud resources."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--notebook",
        choices=(*ENGINES, "all"),
        default=SPARK,
        help="Which template to bind: the Spark notebook (default), the Python (polars) notebook, or both.",
    )
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--lakehouse-id", required=True)
    parser.add_argument("--lakehouse-name", required=True)
    parser.add_argument("--environment-id", help="Required for the Spark notebook; the polars notebook has none.")
    parser.add_argument("--vault-url", required=True)
    parser.add_argument("--ca-bundle", required=True, type=Path)
    parser.add_argument("--bucket", default="fabric-inventory-demo")
    parser.add_argument("--s3-endpoint", required=True, help="S3 API, for example https://<s3-fqdn>:9000.")
    parser.add_argument("--s3-region", default="us-east-1")
    parser.add_argument("--polaris-uri", required=True)
    parser.add_argument("--polaris-catalog", default="inventory_v2")
    parser.add_argument("--polaris-secret-name", default="polaris-fabric-principal")
    parser.add_argument("--onelake-timeout-seconds", default=ONELAKE_TIMEOUT_SECONDS)
    parser.add_argument("--output", type=Path, help="Output for a single notebook; defaults to .cache/<item>.ipynb.")
    args = parser.parse_args(argv)
    try:
        selected = notebooks(args.notebook)
        if args.output is not None and len(selected) != 1:
            raise ValueError("--output binds one notebook; omit it with --notebook all.")
        if SPARK in selected and args.environment_id is None:
            raise ValueError("--environment-id is required for the Spark notebook.")
        if SPARK not in selected and args.environment_id is not None:
            raise ValueError("The polars notebook binds no Environment; omit --environment-id.")
        outputs = {engine: _safe_output(args.output or output) for engine, (_, output) in selected.items()}
        values = {
            "workspace_id": args.workspace_id,
            "lakehouse_id": args.lakehouse_id,
            "lakehouse_name": args.lakehouse_name,
            "environment_id": args.environment_id,
            "vault_url": args.vault_url,
            "ca_pem": args.ca_bundle.read_text(encoding="ascii"),
            "bucket": args.bucket,
            "s3_endpoint": args.s3_endpoint,
            "s3_region": args.s3_region,
            "polaris_uri": args.polaris_uri,
            "polaris_catalog": args.polaris_catalog,
            "polaris_secret_name": args.polaris_secret_name,
            "onelake_timeout_seconds": args.onelake_timeout_seconds,
        }
        bound = {
            engine: bind(json.loads(template.read_text(encoding="utf-8")), values, engine)
            for engine, (template, _) in selected.items()
        }
        for output in outputs.values():
            if output.exists():
                raise FileExistsError(f"{output} already exists; remove it to bind again.")
        for engine, notebook in bound.items():
            with outputs[engine].open("x", encoding="utf-8", newline="\n") as stream:
                json.dump(notebook, stream, indent=1, ensure_ascii=False)
                stream.write("\n")
            print(f"Bound local {engine} notebook: {outputs[engine]}")
        print("No credentials were embedded, and no Fabric items were changed.")
        return 0
    except (ValueError, OSError, KeyError, TypeError, SyntaxError) as error:
        print(f"Notebook binding failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

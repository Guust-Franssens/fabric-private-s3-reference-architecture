"""
purpose: Create an ignored, locally bound copy of the Fabric notebook without embedding credentials.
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
OUTPUT = ROOT / ".cache" / "inventory_nb_000_medallion.ipynb"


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
    if set(nodes) != set(values):
        raise ValueError("Notebook parameters are missing or duplicated.")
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


def _reject_parameter_assignments(cells: list[dict], parameter_cell: dict, names: set[str]) -> None:
    for cell in cells:
        if cell is parameter_cell or cell.get("cell_type") != "code":
            continue
        tree = ast.parse("".join(cell["source"]))
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)) and node.id in names:
                raise ValueError(f"{node.id} must not be assigned or deleted outside the parameter cell.")


def _validate_s3_settings(endpoint: str, region: str) -> None:
    """Require the MinIO S3 API as https://<lowercase-host>:<port>; credentials are vended by Polaris, never bound."""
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


def bind(notebook: dict, values: dict[str, str]) -> dict:
    """Bind the existing template in memory without touching the service or the template."""
    workspace_id = canonical_id(values["workspace_id"])
    lakehouse_id = canonical_id(values["lakehouse_id"])
    environment_id = canonical_id(values["environment_id"])
    if len({workspace_id, lakehouse_id, environment_id}) != 3:
        raise ValueError("Workspace, Lakehouse and Environment IDs must be distinct.")
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,79}", values["lakehouse_name"]):
        raise ValueError("Use the existing lowercase Lakehouse display name.")
    validate_bucket(values["bucket"])
    if not re.fullmatch(r"https://[a-zA-Z0-9-]{3,24}\.vault\.azure\.net/?", values["vault_url"]):
        raise ValueError("Use an HTTPS Azure Key Vault URL.")
    _validate_s3_settings(values["s3_endpoint"], values["s3_region"])
    _validate_polaris_settings(values["polaris_uri"], values["polaris_catalog"], values["polaris_secret_name"])
    ca = public_ca(values["ca_pem"])
    result = copy.deepcopy(notebook)
    for cell in result["cells"]:
        lines = cell.get("source")
        if isinstance(lines, str):
            source = lines
        elif isinstance(lines, list) and all(isinstance(line, str) for line in lines):
            source = "".join(lines)
        else:
            raise ValueError("Notebook cell source must be a string or a list of strings.")
        source = source.replace("\r\n", "\n").replace("\r", "\n")
        if source and not source.endswith("\n"):
            source += "\n"
        cell["source"] = [f"{line}\n" for line in source.split("\n")[:-1]]
    cells = [
        cell
        for cell in result["cells"]
        if cell.get("cell_type") == "code" and "parameters" in cell.get("metadata", {}).get("tags", [])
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
    }
    _reject_parameter_assignments(result["cells"], cell, set(parameter_values))
    source = _replace_parameters(
        "".join(cell["source"]),
        parameter_values,
    )
    cell["source"] = [f"{line}\n" for line in source.split("\n")[:-1]]
    result["metadata"]["dependencies"] = {
        "environment": {"environmentId": environment_id, "workspaceId": workspace_id},
        "lakehouse": {
            "default_lakehouse": lakehouse_id,
            "default_lakehouse_name": values["lakehouse_name"],
            "default_lakehouse_workspace_id": workspace_id,
        },
    }
    return result


def main(argv: list[str] | None = None) -> int:
    """Write one new local notebook copy; never create or change cloud resources."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--lakehouse-id", required=True)
    parser.add_argument("--lakehouse-name", required=True)
    parser.add_argument("--environment-id", required=True)
    parser.add_argument("--vault-url", required=True)
    parser.add_argument("--ca-bundle", required=True, type=Path)
    parser.add_argument("--bucket", default="fabric-inventory-demo")
    parser.add_argument("--s3-endpoint", required=True, help="MinIO S3 API, for example https://<s3-fqdn>:9000.")
    parser.add_argument("--s3-region", default="us-east-1")
    parser.add_argument("--polaris-uri", required=True)
    parser.add_argument("--polaris-catalog", default="inventory_v2")
    parser.add_argument("--polaris-secret-name", default="polaris-fabric-principal")
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args(argv)
    try:
        output = _safe_output(args.output)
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
        }
        notebook = bind(json.loads(TEMPLATE.read_text(encoding="utf-8")), values)
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(notebook, stream, indent=1, ensure_ascii=False)
            stream.write("\n")
        print(f"Bound local notebook: {output}")
        print("No credentials were embedded, and no Fabric items were changed.")
        return 0
    except (ValueError, OSError, KeyError, TypeError, SyntaxError) as error:
        print(f"Notebook binding failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

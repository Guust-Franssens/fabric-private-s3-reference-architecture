"""
purpose: run one governance task in the OpenMetadata ingestion container, over the private Bastion tunnel
usage:   python -m scripts.om_govern <register|dbt|glossary|check|explain> [task options] [--confirm]

The tasks are the ones in the governance package (see docs/governance.md). register, dbt and glossary change the
catalog, so they are a plan until --confirm is added; check and explain only read it.

Open the tunnel first and leave it running (the VM's resource ID comes from `az vm show`):
  az network bastion tunnel --name <bastion> --resource-group <group> --target-resource-id <inventory-om id> \
      --resource-port 22 --port 22022

The package, and for dbt the artifact folder, are copied to the VM's /tmp, run inside the ingestion container and
removed. The admin password and the Polaris reader credential are read on the VM and never leave it.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import shlex
import subprocess
import sys
import tarfile
import tempfile
from typing import Callable

from scripts.openmetadata_lab import ROOT, LabError, load_config

GOVERNANCE_DIR = ROOT / "governance"
REMOTE_VM = "inventory-om"
OM_URL = "http://openmetadata-server:8585"
MUTATING = ("register", "dbt", "glossary")
ENGINES = ("spark", "polars")
ARTIFACT_FILES = ("manifest.json", "catalog.json", "run_results.json")

Runner = Callable[[list[str], str | None], int]


def run_process(argv: list[str], stdin: str | None = None) -> int:
    """Run a local process (ssh or scp) and return its exit code; stdin goes out as bytes so Windows sends LF."""
    data = None if stdin is None else stdin.encode("utf-8")
    return subprocess.run(argv, input=data, check=False).returncode


def _normalized(info: tarfile.TarInfo) -> tarfile.TarInfo | None:
    """Drop bytecode and give every entry the same owner and mode, whatever the local file system says."""
    if "__pycache__" in info.name or info.name.endswith(".pyc"):
        return None
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    info.mode = 0o755 if info.isdir() else 0o644
    return info


def build_package(target: Path, artifacts: Path | None) -> None:
    """Write the governance package, and the artifact folder as `extra/`, into a gzip tarball."""
    with tarfile.open(target, "w:gz") as archive:
        archive.add(GOVERNANCE_DIR, arcname="governance", filter=_normalized)
        if artifacts is not None:
            archive.add(artifacts, arcname="extra", filter=_normalized)


def check_artifacts(root: Path, engine: str) -> None:
    """Fail early, with a fixed message, when the engine's three dbt artifacts are not all there."""
    folder = root / "dbt" / engine
    missing = [name for name in ARTIFACT_FILES if not (folder / name).is_file()]
    if missing:
        raise LabError(f"{folder} lacks: {', '.join(missing)}.")


def governance_args(args: argparse.Namespace) -> list[str]:
    """The arguments of `python -m governance` that match the chosen task."""
    result = [args.task]
    if args.task == "dbt":
        result.append(args.engine)
    if args.task == "register" and args.snapshot_date:
        result += ["--snapshot-date", args.snapshot_date]
    if args.task == "explain":
        result += ["--engine", args.engine]
        if args.units is not None:
            result += ["--units", str(args.units)]
    return result


def remote_script(config: dict[str, str], task_args: list[str]) -> str:
    """Shell script that runs on the VM (as root): stage the package into the ingestion container and run the task."""
    quoted = " ".join(shlex.quote(value) for value in task_args)
    environment = (
        f"-e OM_ADMIN_PASSWORD -e POLARIS_READER_JSON -e OM_URL={OM_URL} -e PYTHONWARNINGS=ignore "
        f"-e POLARIS_FQDN={shlex.quote(config['polaris_fqdn'])} -e S3_FQDN={shlex.quote(config['s3_fqdn'])}"
    )
    return (
        "set -eu\n"
        f'test "$(hostname)" = {REMOTE_VM} || {{ echo "This is not {REMOTE_VM}: check the tunnel." >&2; exit 2; }}\n'
        "trap 'rm -rf /tmp/gov /tmp/gov.tgz' EXIT\n"
        "name=$(docker ps --filter name=inventory-openmetadata-ingestion --format '{{.Names}}' | head -n 1)\n"
        'test -n "$name" || { echo "The ingestion container is not running." >&2; exit 2; }\n'
        'export OM_ADMIN_PASSWORD="$(cat /etc/inventory-openmetadata/admin-password)"\n'
        'export POLARIS_READER_JSON="$(cat /etc/inventory-openmetadata/polaris-reader.json)"\n'
        "rm -rf /tmp/gov\n"
        "mkdir /tmp/gov\n"
        "tar -xzf /tmp/gov.tgz -C /tmp/gov\n"
        'docker exec -u root "$name" rm -rf /tmp/gov\n'
        'docker cp /tmp/gov "$name:/tmp/gov"\n'
        f'docker exec -w /tmp/gov {environment} "$name" python3 -m governance {quoted}\n'
    )


def ssh_options(args: argparse.Namespace, config: dict[str, str]) -> list[str]:
    """OpenSSH options: the lab key, a dedicated known_hosts file and no prompts."""
    key = args.ssh_key or (ROOT / config["ssh_public_key_file"]).with_suffix("")
    return [
        "-i", str(key), "-o", f"UserKnownHostsFile={args.known_hosts}", "-o", "StrictHostKeyChecking=accept-new",
        "-o", "IdentitiesOnly=yes", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
    ]  # fmt: skip


def build_parser() -> argparse.ArgumentParser:
    """Command-line interface."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", type=Path, default=ROOT / ".cache" / "om" / "lab.json")
    common.add_argument("--port", type=int, default=22022, help="local port of the Bastion tunnel")
    common.add_argument("--ssh-key", type=Path, help="private key; default: the lab public key without .pub")
    common.add_argument("--known-hosts", type=Path, default=ROOT / ".cache" / "om" / "known_hosts")
    common.add_argument("--confirm", action="store_true", help="apply a task that changes the catalog")
    sub = parser.add_subparsers(dest="task", required=True)
    sub.add_parser("register", parents=[common]).add_argument("--snapshot-date")
    ingest = sub.add_parser("dbt", parents=[common])
    ingest.add_argument("engine", choices=ENGINES)
    ingest.add_argument(
        "--artifacts-root",
        type=Path,
        default=ROOT / ".cache" / "om" / "artifacts",
        help="folder that holds dbt/<engine>/",
    )
    for name in ("glossary", "check"):
        sub.add_parser(name, parents=[common])
    why = sub.add_parser("explain", parents=[common])
    why.add_argument("--engine", choices=ENGINES, default="spark")
    why.add_argument("--units", type=int)
    return parser


def main(argv: list[str] | None = None, run: Runner = run_process) -> int:
    """Entry point."""
    args = build_parser().parse_args(argv)
    try:
        config = load_config(args.config)
        artifacts = args.artifacts_root if args.task == "dbt" else None
        if artifacts is not None:
            check_artifacts(artifacts, args.engine)
        task_args = governance_args(args)
        if args.task in MUTATING and not args.confirm:
            print(f"Plan only: run 'governance {' '.join(task_args)}' in the ingestion container on {REMOTE_VM}.")
            print("It changes the OpenMetadata catalog (not Azure). Add --confirm to apply it.")
            return 0
        options = ssh_options(args, config)
        target = f"{config['admin_username']}@127.0.0.1"
        with tempfile.TemporaryDirectory() as work:
            package = Path(work) / "gov.tgz"
            build_package(package, artifacts)
            code = run(["scp", *options, "-P", str(args.port), "-q", str(package), f"{target}:/tmp/gov.tgz"], None)
            if code != 0:
                print("om_govern: could not copy the package; is the Bastion tunnel open?", file=sys.stderr)
                return code
        return run(
            ["ssh", *options, "-p", str(args.port), target, "sudo", "sh", "-s"], remote_script(config, task_args)
        )
    except LabError as error:
        print(f"om_govern: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

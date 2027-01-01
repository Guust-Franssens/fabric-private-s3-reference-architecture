"""
purpose: drive the OpenMetadata Power BI connector on the lab VM and audit the column lineage it produces
usage:   python -m scripts.om_powerbi secret [--days 7] [--confirm]
         python -m scripts.om_powerbi ingest --workspace-name NAME [--confirm]
         python -m scripts.om_powerbi trace --metric "Suggested Units" [--json]
         python -m scripts.om_powerbi cleanup [--confirm]

The connector runs in the OpenMetadata ingestion container (see infra/powerbi_ingest.py), reached the same way as
scripts.om_govern: over the private Bastion tunnel, with the same SSH options. Commands that write are a plan
until --confirm is added. The scanner secret is created on demand, streamed to a root-only file on the VM and never
stored locally. Open the tunnel first and leave it running (see scripts.om_govern).
"""

from __future__ import annotations

import argparse
import base64
from pathlib import Path
import shlex
import sys

from scripts import powerbi_identity
from scripts.om_govern import OM_URL, REMOTE_VM, Runner, run_process, ssh_options
from scripts.openmetadata_lab import ROOT, LabError, load_config

REMOTE_DIR = "/etc/inventory-openmetadata"
SECRET_FILE = f"{REMOTE_DIR}/powerbi-scanner.env"
SCRIPT = ROOT / "infra" / "powerbi_ingest.py"
CONTAINER_SCRIPT = "/tmp/powerbi_ingest.py"  # noqa: S108 - inside the disposable ingestion container
# The container trusts only the lab CA; the Power BI and Entra endpoints need the public roots.
SYSTEM_CA = "/etc/ssl/certs/ca-certificates.crt"
WRITING = ("secret", "ingest", "cleanup")


def remote_script(task_args: list[str], with_secret: bool) -> str:
    """Shell script that runs on the VM as root: stage the script into the ingestion container and run one task."""
    environment = f"-e OM_ADMIN_PASSWORD -e OM_URL={OM_URL} -e PYTHONWARNINGS=ignore"
    if with_secret:
        environment += f" --env-file {SECRET_FILE} -e REQUESTS_CA_BUNDLE={SYSTEM_CA} -e SSL_CERT_FILE={SYSTEM_CA}"
    quoted = " ".join(shlex.quote(value) for value in task_args)
    return (
        "set -eu\n"
        f'test "$(hostname)" = {REMOTE_VM} || {{ echo "This is not {REMOTE_VM}: check the tunnel." >&2; exit 2; }}\n'
        "trap 'rm -f /tmp/powerbi_ingest.py' EXIT\n"
        "name=$(docker ps --filter name=inventory-openmetadata-ingestion --format '{{.Names}}' | head -n 1)\n"
        'test -n "$name" || { echo "The ingestion container is not running." >&2; exit 2; }\n'
        f'export OM_ADMIN_PASSWORD="$(cat {REMOTE_DIR}/admin-password)"\n'
        f'docker cp /tmp/powerbi_ingest.py "$name:{CONTAINER_SCRIPT}"\n'
        f'docker exec {environment} "$name" python3 {CONTAINER_SCRIPT} {quoted}\n'
    )


def forget_secret_script() -> str:
    """Remove the scanner secret file from the VM."""
    return (
        "set -eu\n"
        f'test "$(hostname)" = {REMOTE_VM} || {{ echo "This is not {REMOTE_VM}: check the tunnel." >&2; exit 2; }}\n'
        f"rm -f {SECRET_FILE}\n"
    )


def secret_file_content(tenant_id: str, client_id: str, secret: str) -> str:
    """The env-file the VM keeps at mode 600; values are GUIDs and a generated secret, so no quoting is needed."""
    return f"POWERBI_TENANT_ID={tenant_id}\nPOWERBI_CLIENT_ID={client_id}\nPOWERBI_CLIENT_SECRET={secret}\n"


def write_secret_script() -> str:
    """Shell script that stores stdin as the root-only secret file."""
    return (
        "set -eu\n"
        f'test "$(hostname)" = {REMOTE_VM} || {{ echo "This is not {REMOTE_VM}: check the tunnel." >&2; exit 2; }}\n'
        f"mkdir -p {REMOTE_DIR}\n"
        "umask 077\n"
        f"cat > {SECRET_FILE}\n"
        f"chmod 600 {SECRET_FILE}\n"
    )


def build_parser() -> argparse.ArgumentParser:
    """Command-line interface."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", type=Path, default=ROOT / ".cache" / "om" / "lab.json")
    common.add_argument("--port", type=int, default=22022, help="local port of the open Bastion tunnel")
    common.add_argument("--ssh-key", type=Path, help="private key for the VM; default: the lab public key, no .pub")
    common.add_argument("--known-hosts", type=Path, default=ROOT / ".cache" / "om" / "known_hosts")
    common.add_argument("--confirm", action="store_true", help="apply a command that changes something")
    sub = parser.add_subparsers(dest="task", required=True)
    secret = sub.add_parser("secret", parents=[common], help="create a short-lived scanner secret on the VM")
    secret.add_argument("--days", type=int, default=7)
    secret.add_argument("--identity-state", type=Path, default=powerbi_identity.DEFAULT_STATE)
    ingest = sub.add_parser("ingest", parents=[common], help="run the Power BI connector")
    ingest.add_argument("--workspace-name", required=True, help="exact name of the Fabric workspace to scan")
    sub.add_parser("cleanup", parents=[common], help="delete our Power BI service from OpenMetadata")
    trace = sub.add_parser("trace", parents=[common], help="print the column chain of a measure")
    trace.add_argument("--metric", required=True, help="the measure's name as shown in Power BI")
    trace.add_argument("--json", action="store_true")
    return parser


def _ssh(args: argparse.Namespace, config: dict[str, str]) -> tuple[list[str], str]:
    return ssh_options(args, config), f"{config['admin_username']}@127.0.0.1"


def _copy_script(args: argparse.Namespace, config: dict[str, str], run: Runner) -> int:
    options, target = _ssh(args, config)
    return run(["scp", *options, "-P", str(args.port), "-q", str(SCRIPT), f"{target}:/tmp/powerbi_ingest.py"], None)


def _remote(args: argparse.Namespace, config: dict[str, str], script: str, run: Runner) -> int:
    options, target = _ssh(args, config)
    return run(["ssh", *options, "-p", str(args.port), target, "sudo", "sh", "-s"], script)


def provision_secret(args: argparse.Namespace, config: dict[str, str], run: Runner) -> int:
    """Create a short-lived secret for the scanner application and stream it to the VM."""
    state = powerbi_identity.read_state(args.identity_state)
    secret = powerbi_identity.create_secret(powerbi_identity.Graph(), state, args.days, args.identity_state)
    tenant_id = powerbi_identity.run_az(["account", "show", "--query", "tenantId", "--output", "tsv"]).strip()
    content = secret_file_content(tenant_id, state["application"]["app_id"], secret)
    options, target = _ssh(args, config)
    # The script travels base64-encoded in the command and the secret on stdin: the secret is never in a process list.
    encoded = base64.b64encode(write_secret_script().encode("utf-8")).decode("ascii")
    command = ["ssh", *options, "-p", str(args.port), target, "sudo", "sh", "-c", f'"$(echo {encoded} | base64 -d)"']
    code = run(command, content)
    if code:
        print(
            "om_powerbi: the secret was created but not stored; it expires on its own "
            "and is removed with the application on rollback.",
            file=sys.stderr,
        )
    return code


def main(argv: list[str] | None = None, run: Runner = run_process) -> int:
    """Entry point."""
    args = build_parser().parse_args(argv)
    try:
        config = load_config(args.config)
        if args.task in WRITING and not args.confirm:
            print(f"Plan only: '{args.task}' would run on {REMOTE_VM}. It changes Entra or OpenMetadata, not Azure.")
            print("Add --confirm to apply it.")
            return 0
        if args.task == "secret":
            return provision_secret(args, config, run)
        if args.task == "trace":
            task_args = ["trace", "--metric", args.metric, *(["--json"] if args.json else [])]
        elif args.task == "ingest":
            task_args = ["ingest", "--workspace-name", args.workspace_name]
        else:
            task_args = ["cleanup"]
        code = _copy_script(args, config, run)
        if code:
            print("om_powerbi: could not copy the script; is the Bastion tunnel open?", file=sys.stderr)
            return code
        code = _remote(args, config, remote_script(task_args, args.task != "trace"), run)
        if args.task == "cleanup" and code == 0:
            code = _remote(args, config, forget_secret_script(), run)
        return code
    except (LabError, powerbi_identity.IdentityError) as error:
        print(f"om_powerbi: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

"""
purpose: plan or apply the lab changes that v2.4 needs for OpenMetadata, one small step at a time
usage:   python -m scripts.openmetadata_lab <command> --config .cache/om/lab.json [--confirm]

Commands (every command that changes Azure or Polaris is a plan until --confirm is added):
  status             read-only: VM power states, the temporary NSG rule and the OpenMetadata VM tags
  deploy             what-if of infra/openmetadata.bicep; with --confirm, create the VM, NIC and NSG
  storage-vm         start | stop (deallocate) the existing RustFS/Polaris VM
  nsg-rule           add | remove the one NSG rule that lets the OpenMetadata VM reach Polaris and RustFS
  reader             create | delete the read-only Polaris principal and place its credential on the OpenMetadata VM
  probe              run the Polaris discovery probe inside the OpenMetadata ingestion container (read-only)
  teardown           delete the OpenMetadata VM, NIC, NSG and OS disk (only if they carry the purpose tag)

The configuration file (ignored by git) holds the non-secret lab identifiers; see infra/openmetadata-lab.example.json.
No secret is printed or written to disk: the reader secret travels as a protected Run Command parameter.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "infra" / "openmetadata.bicep"
READER_SCRIPT = ROOT / "infra" / "polaris_reader.py"
PROBE_SCRIPT = ROOT / "infra" / "polaris_probe.py"
PURPOSE_TAG = "v2.4-openmetadata"
NSG_RULE = "allow-openmetadata"
NSG_RULE_PRIORITY = "120"
STORAGE_NSG = "inventory-minio-nsg"
OM_RESOURCES = {  # name -> resource type, in creation-independent order
    "inventory-om": "Microsoft.Compute/virtualMachines",
    "inventory-om-nic": "Microsoft.Network/networkInterfaces",
    "inventory-om-nsg": "Microsoft.Network/networkSecurityGroups",
}
OM_DISK = "inventory-om-os"
REQUIRED_KEYS = (
    "subscription_id",
    "resource_group",
    "lab_id",
    "location",
    "polaris_fqdn",
    "s3_fqdn",
    "storage_vm",
    "storage_ip",
    "om_ip",
    "admin_username",
    "ssh_public_key_file",
)

Runner = Callable[[list[str]], str]


class LabError(RuntimeError):
    """A fixed, secret-free diagnostic."""


def load_config(path: Path) -> dict[str, Any]:
    """Read and validate the lab configuration."""
    try:
        config = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise LabError(f"Cannot read the lab configuration {path}.") from None
    missing = [key for key in REQUIRED_KEYS if not isinstance(config.get(key), str) or not config[key]]
    if missing:
        raise LabError(f"The lab configuration lacks: {', '.join(missing)}.")
    if config["subscription_id"] == "00000000-0000-0000-0000-000000000000":
        raise LabError("Replace the placeholder subscription ID.")
    return config


def _azure_cli() -> list[str]:
    """Command prefix that starts az.

    On Windows az is a batch file; cmd.exe would mangle the multi-line scripts, quotes and percent signs that
    Run Command arguments contain, so start the CLI's bundled Python directly instead.
    """
    executable = shutil.which("az")
    if os.name == "nt" and executable and executable.lower().endswith((".cmd", ".bat")):
        python = Path(executable).resolve().parent.parent / "python.exe"
        if not python.is_file():
            raise LabError("Cannot find the Azure CLI's bundled Python; install the MSI-based Azure CLI.")
        return [str(python), "-IBm", "azure.cli"]
    return [executable or "az"]


def az(args: list[str]) -> str:
    """Run the Azure CLI and return stdout; diagnostics may echo values, so only the exit code is reported."""
    try:
        result = subprocess.run([*_azure_cli(), *args], capture_output=True, text=True, check=False, timeout=3600)
    except (OSError, subprocess.TimeoutExpired):
        raise LabError("The Azure CLI could not run.") from None
    if result.returncode:
        lines = [line for line in (result.stderr or "").strip().splitlines() if not line.startswith("WARNING")]
        raise LabError(f"az {' '.join(args[:3])} failed (exit {result.returncode}): {lines[0] if lines else ''}"[:300])
    return result.stdout


def base(config: dict[str, Any]) -> list[str]:
    """Arguments that pin every call to the lab's subscription and resource group."""
    return ["--subscription", config["subscription_id"], "--resource-group", config["resource_group"]]


def verify_context(config: dict[str, Any], run: Runner = az) -> None:
    """The lab group must carry the project's ownership tags and the expected lab id."""
    tags = json.loads(
        run(
            [
                "group",
                "show",
                "--subscription",
                config["subscription_id"],
                "--name",
                config["resource_group"],
                "--query",
                "tags",
                "--output",
                "json",
            ]
        )
    )
    if not isinstance(tags, dict) or tags.get("managedBy") != "fabric-private-s3-medallion-demo":
        raise LabError("The resource group is not a lab managed by this project.")
    if tags.get("labId") != config["lab_id"]:
        raise LabError("The resource group's labId tag does not match the configuration.")


def deployment_parameters(config: dict[str, Any], directory: Path) -> Path:
    """Write non-secret ARM parameters (including the public SSH key) next to the lab's other private files."""
    key = Path(config["ssh_public_key_file"]).read_text(encoding="ascii").strip()
    if not key.startswith(("ssh-rsa ", "ssh-ed25519 ")) or "PRIVATE" in key:
        raise LabError("ssh_public_key_file must hold one OpenSSH public key.")
    values = {
        "labId": config["lab_id"],
        "location": config["location"],
        "adminUsername": config["admin_username"],
        "sshPublicKey": key,
        "omIp": config["om_ip"],
    }
    if config.get("vm_size"):
        values["vmSize"] = config["vm_size"]
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "deploy-params.json"
    schema = "https://schema.management.azure.com/schemas/2019-04-01/deploymentParameters.json#"
    path.write_text(
        json.dumps(
            {"$schema": schema, "contentVersion": "1.0.0.0", "parameters": {k: {"value": v} for k, v in values.items()}}
        ),
        encoding="utf-8",
    )
    return path


def what_if_creates_only_new_resources(output: str) -> list[str]:
    """Return the created resource names, or raise if the deployment would change anything else.

    An incremental what-if lists every other resource in the group as Ignore: those are not in the template and stay
    untouched, so they are allowed. Anything else on an existing resource (Modify, Delete, Deploy) is refused.
    """
    changes = json.loads(output).get("changes", [])
    created = []
    for change in changes:
        name = change["resourceId"].rsplit("/", 1)[-1]
        if change["changeType"] == "Ignore" and name not in OM_RESOURCES:
            continue
        if change["changeType"] != "Create" or name not in OM_RESOURCES:
            raise LabError(f"The what-if would {change['changeType']} {name}; refusing to continue.")
        created.append(name)
    return created


def cmd_status(config: dict[str, Any], _confirm: bool, run: Runner) -> int:
    """Read-only overview."""
    verify_context(config, run)
    vms = run(
        [
            "vm",
            "list",
            *base(config),
            "--show-details",
            "--query",
            "[].{name:name,size:hardwareProfile.vmSize,power:powerState,ip:privateIps}",
            "--output",
            "table",
        ]
    )
    rules = run(
        [
            "network",
            "nsg",
            "rule",
            "list",
            *base(config),
            "--nsg-name",
            STORAGE_NSG,
            "--query",
            "[].{name:name,priority:priority,src:sourceAddressPrefix,ports:destinationPortRanges}",
            "--output",
            "table",
        ]
    )
    print(vms)
    print(rules)
    return 0


def check_private_ip_free(config: dict[str, Any], run: Runner) -> None:
    """What-if cannot see a taken address, so compare om_ip with every NIC in the group, private endpoints included."""
    nics = json.loads(run(["network", "nic", "list", *base(config), "--output", "json"]) or "[]")
    for nic in nics:
        for ip_config in nic.get("ipConfigurations", []):
            if ip_config.get("privateIPAddress") == config["om_ip"] and nic["name"] != "inventory-om-nic":
                raise LabError(f"{config['om_ip']} is already used by {nic['name']}; choose another om_ip.")


def cmd_deploy(config: dict[str, Any], confirm: bool, run: Runner) -> int:
    """What-if always; create only with --confirm and only when nothing existing would change."""
    verify_context(config, run)
    check_private_ip_free(config, run)
    params = deployment_parameters(config, ROOT / ".cache" / "om")
    common = [*base(config), "--template-file", str(TEMPLATE), "--parameters", f"@{params}"]
    preview = run(
        [
            "deployment",
            "group",
            "what-if",
            *common,
            "--result-format",
            "ResourceIdOnly",
            "--no-pretty-print",
            "--output",
            "json",
        ]
    )
    created = what_if_creates_only_new_resources(preview)
    print(f"What-if: would create {', '.join(sorted(created))} and nothing else.")
    if not confirm:
        print("Plan only. Add --confirm to deploy.")
        return 0
    name = f"om-{int(time.time())}"
    run(["deployment", "group", "create", *common, "--name", name, "--output", "none"])
    print(f"Deployment {name} finished.")
    return 0


def cmd_storage_vm(config: dict[str, Any], confirm: bool, run: Runner, action: str) -> int:
    """Start or deallocate the existing storage VM."""
    verify_context(config, run)
    verb = {"start": "start", "stop": "deallocate"}[action]
    command = ["vm", verb, *base(config), "--name", config["storage_vm"]]
    if not confirm:
        print(f"Plan only: az {' '.join(command)}")
        return 0
    run(command)
    print(f"{config['storage_vm']}: {verb} requested.")
    return 0


def cmd_nsg_rule(config: dict[str, Any], confirm: bool, run: Runner, action: str) -> int:
    """Add or remove the single rule that admits the OpenMetadata VM to Polaris and RustFS."""
    verify_context(config, run)
    if action == "add":
        command = [
            "network", "nsg", "rule", "create", *base(config), "--nsg-name", STORAGE_NSG, "--name", NSG_RULE,
            "--priority", NSG_RULE_PRIORITY, "--direction", "Inbound", "--access", "Allow", "--protocol", "Tcp",
            "--source-address-prefixes", config["om_ip"], "--destination-address-prefixes", "*",
            "--destination-port-ranges", "8181", "9000", "--output", "none",
        ]  # fmt: skip
    else:
        command = ["network", "nsg", "rule", "delete", *base(config), "--nsg-name", STORAGE_NSG, "--name", NSG_RULE]
    if not confirm:
        print(f"Plan only: az {' '.join(command)}")
        return 0
    run(command)
    print(f"NSG rule {NSG_RULE}: {action} done.")
    return 0


def _run_command(  # pylint: disable=too-many-arguments,too-many-positional-arguments
    config: dict[str, Any],
    run: Runner,
    vm: str,
    name: str,
    script: str,
    plain: dict[str, str] | None = None,
    protected: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run a script once through Azure Run Command v2, return its instance view and always delete the resource."""
    command = [
        "vm", "run-command", "create", *base(config), "--vm-name", vm, "--run-command-name", name,
        "--location", config["location"], "--script", script, "--timeout-in-seconds", "900", "--output", "none",
    ]  # fmt: skip
    if plain:
        command += ["--parameters", *[f"{key}={value}" for key, value in plain.items()]]
    if protected:
        command += ["--protected-parameters", *[f"{key}={value}" for key, value in protected.items()]]
    try:
        run(command)
        view = json.loads(
            run(
                ["vm", "run-command", "show", *base(config), "--vm-name", vm, "--run-command-name", name]
                + ["--instance-view", "--query", "instanceView", "--output", "json"]
            )
        )
    finally:
        try:
            run(["vm", "run-command", "delete", *base(config), "--vm-name", vm, "--run-command-name", name, "--yes"])
        except LabError:
            print(f"Warning: could not delete run command {name} on {vm}; delete it manually.", file=sys.stderr)
    return view


def reader_script(action: str) -> str:
    """Shell wrapper that carries infra/polaris_reader.py to the VM and removes it afterwards."""
    body = READER_SCRIPT.read_text(encoding="utf-8").replace("\r", "")
    return (
        "set -eu\n"
        "umask 077\n"
        "work=$(mktemp -d)\n"
        "trap 'rm -rf \"$work\"' EXIT\n"
        f"cat > \"$work/polaris_reader.py\" <<'__READER__'\n{body}__READER__\n"
        f'python3 "$work/polaris_reader.py" {action}\n'
    )


def om_credential_script() -> str:
    """Write the reader credential and the public CA on the OpenMetadata VM (root-only credential file)."""
    return (
        "set -eu\n"
        "umask 077\n"
        "install -d -m 0755 /etc/inventory-openmetadata/ca\n"
        "printf '%s' \"$CA_PEM_B64\" | base64 -d > /etc/inventory-openmetadata/ca/ca.pem\n"
        "chmod 0644 /etc/inventory-openmetadata/ca/ca.pem\n"
        'printf \'{"client_id": "%s", "client_secret": "%s"}\\n\' "$READER_CLIENT_ID" "$READER_SECRET" '
        "> /etc/inventory-openmetadata/polaris-reader.json\n"
        "chmod 0600 /etc/inventory-openmetadata/polaris-reader.json\n"
        "echo credential-installed\n"
    )


def parse_reader_output(output: str) -> tuple[dict[str, Any], str]:
    """Split the reader script's output into its JSON result (last line) and the public CA PEM before it."""
    lines = output.strip().splitlines()
    if not lines:
        raise LabError("The reader script produced no output.")
    try:
        result = json.loads(lines[-1])
    except ValueError:
        raise LabError("The reader script's result line is not JSON (output may have been truncated).") from None
    pem = "\n".join(lines[:-1]) + "\n"
    if "BEGIN CERTIFICATE" not in pem or "PRIVATE KEY" in pem:
        raise LabError("The reader script did not return a public CA bundle.")
    return result, pem


def cmd_reader(config: dict[str, Any], confirm: bool, run: Runner, action: str) -> int:
    """Create or delete the read-only Polaris principal."""
    verify_context(config, run)
    environment = {
        "POLARIS_FQDN": config["polaris_fqdn"],
        "S3_FQDN": config["s3_fqdn"],
        "STORAGE_HOST_IP": config["storage_ip"],
    }
    if not confirm:
        print(f"Plan only: {action} the read-only Polaris principal on {config['storage_vm']} through Run Command.")
        if action == "create":
            print("Then place its credential and the public CA on the OpenMetadata VM. No secret is printed.")
        return 0
    name = f"om-reader-{action}"
    if action == "delete":
        view = _run_command(config, run, config["storage_vm"], name, reader_script("delete"), plain=environment)
        print(view.get("output", "").strip() or view.get("error", "").strip())
        return 0 if view.get("exitCode") == 0 else 1
    reader_secret = secrets.token_urlsafe(32)
    view = _run_command(
        config, run, config["storage_vm"], name, reader_script("create"),
        plain=environment, protected={"READER_SECRET": reader_secret},
    )  # fmt: skip
    if view.get("exitCode") != 0:
        print(f"Reader creation failed: {(view.get('error') or '').strip()[:500]}", file=sys.stderr)
        return 1
    result, ca_pem = parse_reader_output(view.get("output") or "")
    print(
        json.dumps(
            {key: result[key] for key in ("principal", "client_id", "list_status", "namespaces", "write_probe_status")}
        )
    )
    ca_b64 = base64.b64encode(ca_pem.encode("ascii")).decode("ascii")
    placed = _run_command(
        config, run, "inventory-om", "om-reader-credential", om_credential_script(),
        plain={"CA_PEM_B64": ca_b64, "READER_CLIENT_ID": result["client_id"]},
        protected={"READER_SECRET": reader_secret},
    )  # fmt: skip
    print((placed.get("output") or "").strip() or (placed.get("error") or "").strip())
    return 0 if placed.get("exitCode") == 0 else 1


def probe_script() -> str:
    """Shell wrapper: inventory the image's service types and packages, then run the probe inside the container."""
    body = PROBE_SCRIPT.read_text(encoding="utf-8").replace("\r", "")
    inspect = (
        "import importlib.metadata as md\n"
        "from metadata.generated.schema.entity.services.databaseService import DatabaseServiceType as T\n"
        "names = [m.value for m in T]\n"
        "keys = ('iceberg', 'rest', 'polaris', 'trino', 'glue', 'athena', 'unity', 'lake')\n"
        "print('service_types', len(names), [n for n in names if any(k in n.lower() for k in keys)])\n"
        "pkgs = ('iceberg', 'trino', 'boto3', 'requests')\n"
        "print('packages', sorted(f\"{d.metadata['Name']}=={d.version}\" for d in md.distributions()"
        " if any(k in d.metadata['Name'].lower() for k in pkgs)))\n"
    )
    return (
        "set -eu\n"
        "name=$(docker ps --filter name=inventory-openmetadata-ingestion --format '{{.Names}}' | head -n 1)\n"
        'test -n "$name" || { echo "ingestion container is not running"; exit 1; }\n'
        "echo '--- 2.1.2 image: service types and packages'\n"
        f"docker exec -i \"$name\" python3 - <<'__INSPECT__'\n{inspect}__INSPECT__\n"
        "echo '--- discovery probe'\n"
        'export POLARIS_READER_JSON="$(cat /etc/inventory-openmetadata/polaris-reader.json)"\n'
        f"docker exec -i -e POLARIS_READER_JSON -e POLARIS_FQDN \"$name\" python3 - <<'__PROBE__'\n{body}__PROBE__\n"
    )


def cmd_probe(config: dict[str, Any], confirm: bool, run: Runner) -> int:
    """Run the discovery probe on the OpenMetadata VM; its output holds no secret."""
    verify_context(config, run)
    if not confirm:
        print("Plan only: run infra/polaris_probe.py in the ingestion container on inventory-om through Run Command.")
        return 0
    view = _run_command(
        config, run, "inventory-om", "om-probe", probe_script(), plain={"POLARIS_FQDN": config["polaris_fqdn"]}
    )
    print((view.get("output") or "").strip())
    if view.get("error"):
        print((view["error"] or "").strip()[:1500], file=sys.stderr)
    return 0 if view.get("exitCode") == 0 else 1


def cmd_teardown(config: dict[str, Any], confirm: bool, run: Runner) -> int:
    """Delete the OpenMetadata VM, NIC, NSG and disk, but only resources that carry the purpose tag."""
    verify_context(config, run)
    targets = []
    for name, resource_type in list(OM_RESOURCES.items()) + [(OM_DISK, "Microsoft.Compute/disks")]:
        found = json.loads(
            run(
                [
                    "resource",
                    "list",
                    *base(config),
                    "--name",
                    name,
                    "--resource-type",
                    resource_type,
                    "--output",
                    "json",
                ]
            )
            or "[]"
        )
        if not found:
            continue  # a failed or partial deployment may not have created everything
        if (found[0].get("tags") or {}).get("purpose") != PURPOSE_TAG:
            raise LabError(f"{name} lacks the purpose tag {PURPOSE_TAG}; refusing to delete it.")
        targets.append((name, resource_type))
    if not confirm:
        print(
            "Plan only. Would delete: "
            + (", ".join(name for name, _ in targets) or "nothing (no OpenMetadata resources)")
        )
        return 0
    for name, resource_type in targets:
        run(["resource", "delete", *base(config), "--name", name, "--resource-type", resource_type])
        print(f"Deleted {name}.")
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Command-line interface; --config and --confirm follow the command, as in the usage line."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", type=Path, default=ROOT / ".cache" / "om" / "lab.json")
    common.add_argument("--confirm", action="store_true", help="apply the change; without it every command is a plan")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("status", "deploy", "teardown", "probe"):
        sub.add_parser(name, parents=[common])
    for name, choices in (
        ("storage-vm", ("start", "stop")),
        ("nsg-rule", ("add", "remove")),
        ("reader", ("create", "delete")),
    ):
        sub.add_parser(name, parents=[common]).add_argument("action", choices=choices)
    return parser


def main(argv: list[str] | None = None, run: Runner = az) -> int:
    """Entry point."""
    args = build_parser().parse_args(argv)
    try:
        config = load_config(args.config)
        if args.command == "status":
            return cmd_status(config, args.confirm, run)
        if args.command == "deploy":
            return cmd_deploy(config, args.confirm, run)
        if args.command == "teardown":
            return cmd_teardown(config, args.confirm, run)
        if args.command == "probe":
            return cmd_probe(config, args.confirm, run)
        handlers = {"storage-vm": cmd_storage_vm, "nsg-rule": cmd_nsg_rule, "reader": cmd_reader}
        return handlers[args.command](config, args.confirm, run, args.action)
    except LabError as error:
        print(f"openmetadata_lab: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

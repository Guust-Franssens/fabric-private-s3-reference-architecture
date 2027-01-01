# Setup and replay

For v2.2, choose **one** path: [switch an upgraded v2.1 lab](#switch-an-existing-v21-lab) or
[deploy a new lab](#experimental-dedicated-lab). Neither is unattended. For the previous MinIO deployment
and reader upgrade, use the [v2.1.0 instructions](https://github.com/Guust-Franssens/fabric-private-s3-reference-architecture/blob/v2.1.0/docs/setup.md).
The [v2.0.0 spec](https://github.com/Guust-Franssens/fabric-private-s3-reference-architecture/blob/v2.0.0/docs/polaris-v2-development-spec.md)
records the earlier MinIO results. The
[v2.2 rehearsal](#v22-rehearsal-results) exposed a rollback limitation in the OneLake read path.

The v2 deployment, provisioning, setup and reset commands require full option names. Omitting `--confirm`
shows a plan; abbreviations such as `--confir` are rejected before any service calls.

## v2.1: Key Vault-backed gateway reader

The shared `AmazonS3Compatible` gateway connection
still uses **Basic** authentication. Its username is the fixed S3 access key ID `inventory-reader`. The password
is a reference to `inventory-s3-reader-secret-key`, a random **secret key only**, not a JSON credential pair.
Generate a different secret for each lab. A vault reference does not provision the account on the storage server.

**New labs:** `scripts.setup_rustfs --seeds` creates this reader. **Existing labs:** leave the working
v2.1 connection alone. RustFS receives the same reader ID and secret, not a second copy in Fabric.

**One-time Fabric setup** in **Manage connections and gateways**:

1. Create or select an [Azure Key Vault reference](https://learn.microsoft.com/en-us/fabric/data-factory/azure-key-vault-reference-configure)
   for the lab vault, enable gateway use and complete OAuth sign-in. The gateway needs private DNS and HTTPS
   access to the vault. The reference identity needs the documented vault permissions. Do not enable public access.
2. Edit the existing S3-compatible connection in place. Keep the gateway and HTTPS URL. Select **Basic**, enter
   `inventory-reader` for **Username**, select the vault icon beside **Password**, choose the reference and
   enter `inventory-s3-reader-secret-key` as the secret **name**. Apply and save. Never paste the secret value.
3. Reopen the settings and check the username. The picker can reopen empty and the connection API reports
   `Basic`, not the saved secret name. Confirm `Files/staging` and all five table shortcuts retain the same
   connection ID. Read the source files through OneLake and check vault access during the reads. If the
   connection fails, check the username before reapplying the reference. Keep connection testing enabled.
   Restore the previous reader on the same connection if needed.

**v2.1 MinIO result:** the saved connection showed `inventory-reader`. Both staging CSVs matched the originals and
the five shortcuts returned the expected Parquet rows, including seven proposals totaling 373 units. Successful
vault reads coincided with the check, but aggregate metrics do not identify a specific secret or prove that
every read bypassed cache. The last Iceberg conversion logs still showed earlier failures from before the
connection change. This was a read check, not a new Iceberg commit or a test of secret rotation.

## Local RustFS compatibility check

This optional test does not change the MinIO lab. From Linux or WSL with a local Docker daemon, the locked
development dependencies and free loopback ports `9000` and `8181`, run:

```bash
RUN_RUSTFS_PROBE=1 uv run --locked pytest -q tests/test_rustfs_polaris.py
```

The test uses a disposable CA and HTTPS for RustFS 1.1.0 and Polaris 1.9.1. The VM's provisioning helper uses
the bundled `rc` to seed both CSVs and create the three scoped accounts. It checks reader access and reset
preflight. PyIceberg uses the notebook's TLS file IO to commit two snapshots and read the rows back. A sibling
write must fail. Unregistering the test table must leave its metadata readable. The containers are removed
on exit. The catalog is in memory; this is not evidence of Fabric interoperability or VM restart persistence.

## Switch an existing v2.1 lab

Use only the dedicated two-VM demo that completed the `v2.0.0` to `v2.1.0` reader upgrade. A fresh v2.1
installation lacks the legacy reader and upgrade record required by the cutover checks. There is a service
interruption. The process **reseeds synthetic data**, not a migration of arbitrary objects. Keep the same
VM addresses, private DNS names, bucket, gateway connection, reference, notebook and six shortcuts. Never
mount MinIO's directory in RustFS. Do not run `deploy_lab`, `deploy_fabric` or `reset_demo` to perform the switch.
Confirmed switch and rollback commands take the same exclusive VM lock. This does not stop notebooks or
other clients. Keep them stopped during either operation.

1. Confirm exclusive control, stop all writers and check the original staging and five table reads. Verify
   both TLS certificates and CA are valid for the entire rehearsal. If renewal is necessary, renew them manually
   first, including gateway, Polaris and notebook trust: `scripts.rotate_tls` refuses to run before the switch.
   Save the existing Fabric connection ID and shortcut targets.
   Keep a separate backup of anything needed. The local rollback copy is on the same disk.
2. Use the **existing** lab config, ignored ownership record and public CA. Generate the two CSVs per
   [README](../README.md) if missing. Open the [private vault tunnel](#private-vault-tunnel).
   On the operator machine, run both local plans:

```powershell
uv run python -m scripts.provision_rustfs --config .cache\lab.json --cutover
uv run python -m scripts.setup_rustfs --config .cache\lab.json --ca-bundle .cache\ca.crt --seeds data\generated\inventory --cutover
```

3. After approval, add **only** the two RustFS administrator secrets. Never generate a new reader, reset user,
   Polaris identity or certificate for this path.

```powershell
uv run python -m scripts.provision_rustfs --config .cache\lab.json --cutover --vault-tunnel-port 18443 --confirm --exclusive-lab
```

4. On the Linux VM, use a trusted, root-owned copy of the current `infra/` and `scripts/` sources, not `.cache`
   or a checkout containing secrets. Use the existing SSH host-key pin when transferring the files. From the
   directory containing both folders run the plan, then the confirmed switch. Ubuntu needs its system Python
   with cloud-init's PyYAML, Docker, Compose v2, curl and space for a second PostgreSQL volume.

```bash
python3 -m scripts.switch_storage switch --vault-url https://<lab-vault>.vault.azure.net
sudo python3 -m scripts.switch_storage switch --vault-url https://<lab-vault>.vault.azure.net --confirm --exclusive-lab
```

The helper retains the original service definitions and metadata paths under `/var/lib/inventory-v21`.
It stops PostgreSQL, copies and compares its data into the separate `inventory-polaris-rustfs` project,
then verifies the existing principal and registrations against the clone. It unregisters **only the five
demo tables in the clone**, with `purgeRequested=false`. The original PostgreSQL volume and MinIO objects
remain available for rollback. It stops MinIO and starts RustFS on an empty `inventory-rustfs-data` volume.

5. From the operator machine, provision the empty store. The VM retrieves existing secrets through its identity.
   The bundled `rc` runs in the dedicated container. Its temporary configuration lives in memory; local container
   administrators can observe process arguments, so do not share this host with untrusted operators.

```powershell
uv run python -m scripts.setup_rustfs --config .cache\lab.json --ca-bundle .cache\ca.crt --seeds data\generated\inventory --cutover --vault-tunnel-port 18443 --confirm --exclusive-lab
```

6. On the VM run `sudo systemctl enable --now inventory-polaris`. Do not rerun fresh-lab `--polaris` provisioning.
   Verify both CSVs through `Files/staging` and run the existing notebook. Match all five **new** metadata
   filenames to the OneLake conversion logs, not just cached rows. Check the SQL endpoint for 146 Bronze rows,
   one rejection, 144 clean Silver rows, six site summaries and seven proposals totaling 373 units. Restart the
   services once and verify the same snapshots and unchanged shortcut bindings. Recheck the conversion logs
   after the initial success. Compare the execution ID in Bronze and Gold with the notebook receipt.

**Rollback:** stop writers. If the switch stopped after taking its backup, inspect the VM and vault before acting.
From the same trusted directory on the VM use `python3 -m scripts.switch_storage rollback --vault-url https://<lab-vault>.vault.azure.net`
to see the plan. After approval repeat with `sudo` and `--confirm --exclusive-lab`. Verify the original metadata
and gateway reads. Rollback does not copy RustFS changes back to MinIO, delete either volume, rotate keys or
rewind OneLake's virtual Delta log. Verify that the active Delta files exist in the restored store and that SQL
returns the **original** execution ID. Do not clear attempt markers to repeat the switch. Deallocate the VMs
after the rehearsal.

## v2.2 rehearsal results

**Initial replay passed.** On the upgraded two-VM lab, both staging CSVs matched the local inputs. The unchanged
notebook committed five new Iceberg snapshots through Polaris. All five OneLake conversion logs matched the
new metadata filenames, with observed delays of 41 to 99 seconds. SQL returned 146 Bronze rows, one rejection,
144 clean Silver rows, six site summaries and seven proposals. Both Gold totals were 373 units. After restarting
RustFS, PostgreSQL and Polaris, all five snapshot IDs and metadata locations still matched the notebook receipt.
The six shortcuts kept their original connection and paths.

**Later conversion attempts failed.** All five logs later reported `SYSTEM` and `Latest Metadata: N/A`, even
though the gateway could still read the new Iceberg metadata and Parquet files. The cause was not established.

**Rollback restored storage, not the SQL view.** The original MinIO files, PostgreSQL registrations and
gateway reads matched the pre-switch execution. OneLake initially reported successful conversions for the
original metadata, but all five virtual Delta logs still referenced RustFS Parquet filenames. SQL metadata
refresh reported success for every table, yet the Gold query failed with error `24596` (missing file).
Later conversion attempts also reported `SYSTEM` on MinIO. This is not evidence of a RustFS-specific failure.

**Resuming the retained RustFS store and its matching Polaris database restored SQL reads.** Before any new
write or manual SQL refresh, the same Gold file that returned `404` on MinIO was readable again. All five
virtual Delta tables were still at version 2. Their `XTABLE_METADATA.sourceIdentifier` values matched the
RustFS snapshot IDs, not the older MinIO snapshots recorded in version 1. All six shortcuts retained the
same connection. This was a manual reattachment, not a second run of the empty-store switch command.

**One controlled update reached OneLake.** After the Gold replenishment conversion log reported `SYSTEM`,
a VM-side PyIceberg client used Polaris-vended credentials to rewrite the same seven rows in one new Iceberg
snapshot. OneLake published Delta version 3 about 15 seconds later. Its transaction removed the old file
reference and added the new one. Both files contained identical rows, and SQL returned 373 units. The other
four tables stayed at version 2. The file transition and snapshot ID prove freshness here, not the unchanged sum.

**A scoped reset and replay passed on RustFS.** `reset_demo.py --confirm`, run on the storage VM, passed its
preflight and had Polaris drop and purge all five tables. The Gold path held 11 objects, including the extra
snapshot above, and every fixed table path was empty afterwards. One run of the unchanged notebook then committed
five new snapshots. Its OneLake check passed for every table within 41 to 102 seconds. Each virtual Delta log's
latest transaction referenced the new snapshot ID, removed the purged file and added the new one. The SQL
endpoint first read a purged file (error `24703`); a metadata refresh fixed that. SQL then returned the expected
counts, the new execution ID in both Gold tables and 373 units in each. SQL reads need both VMs running, because
OneLake reads every file through the gateway.

Treat `latest_conversion_log.txt` as the result of the latest attempt, not the current table version.
Compare the source snapshot ID with the virtual Delta transaction, then read its active files. A failed
attempt can leave readable data behind, and a successful log alone did not prove the rollback took effect.

Keep the lab out of service if these checks disagree. Preserve the receipt and each `_delta_log/latest_conversion_log.txt`
before another attempt. Follow [Microsoft's conversion troubleshooting guidance](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables#understand-the-conversion-log-and-error-categories)
for persistent system errors. Do not edit the virtual Delta log or purge the restored tables to force a retry.

## Install through a trusted package mirror

The public lockfile records PyPI download URLs. If your network requires a mirror, changing the index alone does
not redirect `uv sync --locked`. Export the locked versions and hashes, install them from your trusted mirror,
then verify the environment against the original lockfile:

```powershell
# Skip this command if .venv already exists.
uv venv --python 3.11
New-Item -ItemType Directory -Force .cache
uv export --locked --group dev --no-emit-project --output-file .cache\locked-requirements.txt
uv pip sync --python .venv\Scripts\python.exe --default-index <trusted-mirror-url> --require-hashes --strict .cache\locked-requirements.txt
uv sync --locked --python 3.11 --group dev --offline
```

If the mirror uses a CA in your operating system's trust store, add `--native-tls` to `uv pip sync`. Do not
disable certificate verification. The mirror must provide the locked distributions and their matching hashes.

## Experimental dedicated lab

The helpers below have local tests and were used during a manually recovered Azure lab deployment, but have not been
verified as an unattended end-to-end deployment. They create a new resource group and Fabric workspace; they do not
reuse an existing group or workspace. The selected Fabric capacity is reused. No cloud calls are made by the default
plans. Creating VMs, Bastion, NAT, private networking, Key Vault and publishing an Environment can incur charges.

**Do not run a confirmed lab deployment yet.** The current-state workflow has not been independently established as
a reliable unattended deployment and retains the limitations described below.

Confirmed deployment also requires `--exclusive-lab`: you must control the new group, vault and workspace exclusively
during deployment and cleanup. Azure and Fabric do not atomically guard every create or cleanup operation, so another
administrator can race these checks. If exclusivity cannot be assured, do not run the confirmed commands.

Use a trusted local project directory, `.cache`, and SSH public-key file. Do not use network shares, device paths or
pipes, and do not allow another user to change these paths while a command runs. The helpers do not defend against
concurrent local path replacement.

For a new disposable lab, `--current-network-review` starts a base-only deployment and then checks the current
gateway attachments, effective NSG rules, and security-admin policy before the forwarder is configured. Review
the actual resource inventory before resuming. These checks do not prove resource history or prevent changes
between observations; VM-local access and later network-rule changes remain outside the checked boundary.
Do not use this mode to adopt an existing lab. The older signed-evidence workflow remains experimental.

On a disposable current-network-review lab, `--allow-existing-inbound-rules` explicitly skips the extra
Windows cross-check of other inbound allow rules; the scoped listener rule and Azure network checks remain.
Other Windows rules may permit additional traffic if the network boundary changes. After inspecting a
failed forwarder, `--retry-known-forwarder-failure` permits retry only for the specifically recognized
inbound-rule failure. Both flags apply to `resume` and still require `--confirm --exclusive-lab`.

Install and authenticate the Azure CLI, Bicep and `fab` CLI. For an existing Azure CLI session, use
`fab auth login --azure-cli`. Keep the intended Azure subscription explicit. The included Bastion Standard supports
a native SSH tunnel to the Linux VM and incurs additional charges. Create a
dedicated RSA key pair of at least 2048 bits and keep its private key protected. The PEM format also supports portal
SSH. For example, if the target does not already exist:

```powershell
New-Item -ItemType Directory -Force .cache
ssh-keygen -t rsa -b 3072 -m PEM -f .cache\minio-lab-rsa
```

Choose a passphrase when prompted. The example configuration points to the resulting public key; Bastion needs the
matching private key. The helper validates the public key, not the format of the private key. See the
[Bastion Linux SSH requirements](https://learn.microsoft.com/en-us/azure/bastion/bastion-connect-vm-ssh-linux).
Arrange a server certificate for the chosen S3 FQDN, its matching private key, and the trusted CA bundle. The
gateway must trust the same CA. Supply `polaris_fqdn` and a certificate for it as well. Use the same CA bundle
for both endpoints. RustFS runs from a digest-pinned image with the native `rc` client; no Go build is required.
Existing names such as `inventory-minio`, `minio_*` parameters and the two `minio-tls-*` vault entries identify
the original resources and endpoint certificate. They are retained to avoid replacing resources.

Copy `infra\lab.example.json` to `.cache\lab.json` and replace every placeholder. Generate `lab_id` with
`uv run python -c "import secrets; print(secrets.token_hex(16))"`. Supply the subscription ID, operator Entra
object ID, valid Azure region, VM administrator names, SSH **public** key path and S3 hostname. Keep this file and
the private key in the ignored `.cache` directory; never commit them.

```powershell
# Plan only; no Azure calls.
uv run python -m scripts.deploy_lab deploy --config .cache\lab.json

# Only after reviewing the deployment plan, approving the charges, and confirming exclusive control:
uv run python -m scripts.deploy_lab deploy --config .cache\lab.json --base-only --current-network-review --confirm --exclusive-lab

# Inspect the new group's resource inventory and policy before continuing:
az resource list --subscription <subscription-id> --resource-group <new-lab-resource-group> --output table
uv run python -m scripts.deploy_lab resume --config .cache\lab.json --current-network-review --confirm --exclusive-lab
```

The confirmed deployment needs no password prompt. On first use the helper generates a random 32-character Windows
administrator password and stores it DPAPI-encrypted in `.cache\gateway-password-<lab-id>.dpapi`, which only the
current Windows user on this machine can decrypt. A retry reuses it. The password reaches Azure through a short-lived
ARM parameters file in `.cache` that is deleted after the deployment call; it is never placed in the configuration,
process arguments or the lab state. Before a Bastion sign-in, copy it to the clipboard without printing it:

```powershell
uv run python -m scripts.deploy_lab gateway-password --config .cache\lab.json
```

Teardown removes the encrypted file only after Azure reports the resource group absent.
The helper records ownership and non-secret deployment outputs in an ignored file under `.cache`. Retain that file
until cleanup. A failed deployment may leave billable resources; inspect the record and Azure before continuing.

After deployment, place the server key in `.cache`, then validate and provision the RustFS root credentials and TLS
material. The CA bundle and server certificate contain public certificates only. The helper validates the certificate
chain, FQDN and key locally; it will not overwrite existing secrets.

### Private vault tunnel

The template disables public Key Vault access and creates a private endpoint and DNS link for the lab VNet. Fabric
Spark also needs an approved managed private endpoint to the vault. The operator must open a loopback SSH tunnel
before confirmed provisioning. This private-vault setup was used in the manually configured Azure lab.

Retrieve the Linux VM's public SSH host key through the authenticated Azure control plane:

```powershell
az vm run-command invoke --subscription <subscription-id> --resource-group <lab-resource-group> --name inventory-minio --command-id RunShellScript --scripts "cat /etc/ssh/ssh_host_ed25519_key.pub"
```

Verify the response and save one line in `.cache\minio-known-hosts` containing
`inventory-minio-<lab-id> ssh-ed25519 <public-key>`. Do not copy private keys or disable host-key checking.
In two separate terminals, keep the Bastion tunnel and SSH forward open:

```powershell
# Terminal 1: the VM resource ID must identify this dedicated lab.
az network bastion tunnel --subscription <subscription-id> --resource-group <lab-resource-group> --name inventory-bastion --target-resource-id <minio-vm-resource-id> --resource-port 22 --port 50022

# Terminal 2: the vault name and SSH user must match the lab deployment.
ssh -N -F none -o ExitOnForwardFailure=yes -o StrictHostKeyChecking=yes -o GlobalKnownHostsFile=none -o UserKnownHostsFile=.cache\minio-known-hosts -o HostKeyAlias=inventory-minio-<lab-id> -o IdentitiesOnly=yes -i .cache\minio-lab-rsa -p 50022 -L 127.0.0.1:18443:<vault-name>.vault.azure.net:443 <minio-admin>@127.0.0.1
```

The private key passphrase, if set, is entered at the SSH prompt. The helper verifies the vault's real TLS hostname
through the local tunnel and does not use HTTP proxies. Keep both terminals open through setup, then stop
those two tunnel commands. For an existing lab, [return to the cutover](#switch-an-existing-v21-lab) now.

### Fresh lab provisioning

Run these four plans in order. After reviewing each plan, append `--vault-tunnel-port 18443 --confirm --exclusive-lab`
to that command to apply it before moving to the next step. Generate the [synthetic seeds](../README.md) first.

```powershell
uv run python -m scripts.provision_rustfs --config .cache\lab.json --certificate .cache\server.crt --private-key .cache\server.key --ca-bundle .cache\ca.crt
uv run python -m scripts.provision_rustfs --config .cache\lab.json --polaris --certificate .cache\polaris.crt --private-key .cache\polaris.key --ca-bundle .cache\ca.crt
uv run python -m scripts.setup_rustfs --config .cache\lab.json --ca-bundle .cache\ca.crt --seeds data\generated\inventory
uv run python -m scripts.setup_rustfs --config .cache\lab.json --ca-bundle .cache\ca.crt --polaris
```

After a [TLS rotation](#renew-or-rotate-tls-certificates), pass `.cache\lab-ca-bundle-<lab-id>.pem` instead of
`.cache\ca.crt` wherever these commands take `--ca-bundle`.

The first two commands provision the vault. The third starts RustFS and applies the [policies](../infra/rustfs/).
The last starts PostgreSQL and Polaris and publishes `polaris-fabric-principal`.
If a setup attempt fails or its outcome is ambiguous, inspect the recorded state and lab before any recovery; do not
blindly retry. Do not grant the gateway or notebook storage administrator credentials.

Create the Fabric workspace on an existing, active capacity. Use a new workspace name and its capacity ID; the
helper imports the checked-in Environment and notebook definitions and binds the notebook locally.

```powershell
uv run python -m scripts.deploy_fabric deploy --config .cache\lab.json --workspace-name "Operations-Private Inventory Dev" --capacity-id <capacity-guid> --ca-bundle .cache\ca.crt
uv run python -m scripts.deploy_fabric deploy --config .cache\lab.json --workspace-name "Operations-Private Inventory Dev" --capacity-id <capacity-guid> --ca-bundle .cache\ca.crt --confirm --exclusive-lab --polaris-route-verified
```

After a TLS rotation, the current bundle is `.cache\lab-ca-bundle-<lab-id>.pem`, not `.cache\ca.crt`.

The helper records asynchronous operation IDs before polling, so known in-progress operations can be resumed with
the same command. If a request's outcome is unknown, or an item creation fails, it stops rather than creating a
duplicate; inspect Fabric and the private record before any manual recovery, even if the item is not yet visible.
For an asynchronous Environment publish, the helper normally accepts a target version only from the submission
response or the recorded operation's result. If that result is absent, invalid or uncorrelated, inspect the operation
and Environment before retrying. For a known pending publish whose operation record is unusable, you can rerun the
confirmed deploy command with `--adopt-published-environment`. This explicitly adopts the Environment's current
successful publish and target version, rather than proving they came from the recorded operation. The helper checks
the Environment identity, overall success, and any reported component states; it does not adopt a recorded failed
operation. Do not edit the ownership record to force recovery. Redeploying replaces the remote notebook definition,
including saved outputs, with the local source.

Approve the managed private endpoint under the Azure Private Link Service's **Private endpoint connections**.
Fabric's API may omit the endpoint's FQDN from its response; verify the requested S3 hostname in the Fabric portal
before running the notebook.

Separately, create a workspace managed private endpoint for the dedicated Key Vault, using the vault's Azure resource
ID and the `vault` subresource if prompted. After reviewing any charges, approve only that endpoint's request in the
vault's **Networking > Private endpoint connections**. Confirm that the Fabric endpoint is provisioned and approved.
The notebook uses the submitting user's identity to read `polaris-fabric-principal`, not an S3 writer secret.
See [Fabric managed private endpoints](https://learn.microsoft.com/en-us/fabric/security/security-managed-private-endpoints-create)
and [Spark secret access](https://learn.microsoft.com/en-us/fabric/data-engineering/spark-best-practices-security#accessing-azure-key-vault-akv-from-notebook).

Install and register the gateway on the Windows VM, and create the S3 shortcuts separately. Creating a gateway cluster
requires user-based authentication; the gateway recovery key must be kept secure. The deployment helper does not
install or register the gateway or accept its license. Do not run the notebook until all prerequisites and permissions
are verified. See [Add-DataGatewayCluster](https://learn.microsoft.com/en-us/powershell/module/datagateway/add-datagatewaycluster).

For cleanup, stop all jobs and writers, verify the workspace and group are dedicated, and back up anything needed.
**The helpers do not delete the workspace or resource group.** An administrator must inspect and delete the dedicated
Fabric workspace first, then the dedicated Azure resource group. Workspace deletion removes **all** its items and data;
group deletion removes **both VM disks**, storage data, the rollback copy and the lab vault. Do not delete the shared capacity, other
workspaces or backups. Key Vault soft-delete retention still applies.

The following commands inspect recorded operations and inventory or verify group absence; they do not perform
deletion. A manually deleted workspace cannot currently be reconciled automatically, so retain the ownership record
and inspect it before manual cleanup.

```powershell
uv run python -m scripts.deploy_fabric teardown --config .cache\lab.json
uv run python -m scripts.deploy_fabric teardown --config .cache\lab.json --confirm
uv run python -m scripts.deploy_lab teardown --config .cache\lab.json
uv run python -m scripts.deploy_lab teardown --config .cache\lab.json --confirm --exclusive-lab
```

## Seed data and create shortcuts

For fresh labs only, complete storage setup first. For a cutover, reuse the existing shortcuts.

Install a **standard** on-premises data gateway on the Windows VM and trust the S3 CA there. Verify the gateway
machine can list and read the bucket using the reader identity. Create an S3-compatible connection through that
gateway with the non-bucket URL `https://<s3-fqdn>:9000`, select the dedicated bucket, and use the reader
credentials. See [gateway-backed shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/create-on-premises-shortcut).
For the **v2.3 notebooks**, create `Files/staging` plus one **table shortcut** per Iceberg table, inside the
schemas `bronze`, `silver` and `gold` (the gateway reader has read-only access to `iceberg/`). The Spark notebook
writes the v2.2 table names; the Polars notebook writes the same names with a `_polars` suffix:

| Lakehouse path | S3 target |
| --- | --- |
| `Files/staging` | `/staging` |
| `Tables/bronze/br_inventory_stock` | `/iceberg/bronze/br_inventory_stock` |
| `Tables/silver/audit_inventory_rejected` | `/iceberg/silver/audit_inventory_rejected` |
| `Tables/silver/sl_inventory` | `/iceberg/silver/sl_inventory` |
| `Tables/gold/gd_agg_inventory_site` | `/iceberg/gold/gd_agg_inventory_site` |
| `Tables/gold/gd_fct_replenishment` | `/iceberg/gold/gd_fct_replenishment` |
| `Tables/bronze/br_inventory_stock_polars` | `/iceberg/bronze/br_inventory_stock_polars` |
| `Tables/silver/audit_inventory_rejected_polars` | `/iceberg/silver/audit_inventory_rejected_polars` |
| `Tables/silver/sl_inventory_polars` | `/iceberg/silver/sl_inventory_polars` |
| `Tables/gold/gd_agg_inventory_site_polars` | `/iceberg/gold/gd_agg_inventory_site_polars` |
| `Tables/gold/gd_fct_replenishment_polars` | `/iceberg/gold/gd_fct_replenishment_polars` |

OneLake virtualizes each Iceberg table shortcut as Delta. The notebooks read only `Files/staging` through OneLake;
their final, non-fatal section checks the engine's five shortcuts against its Polaris commits. See
[Use Iceberg tables with OneLake](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables).

Fabric rejects a table shortcut with `PathNotFound` while its schema folder or S3 target is missing. Create the
`bronze`, `silver` and `gold` schemas first and create `Files/staging`. Then, for each engine, run its notebook once
(its OneLake check reports `missing_shortcut`) and only then create that engine's five table shortcuts. The
shortcuts survive a reset and replay.

**Upgrading a v2.2 lab:** keep the six existing shortcuts. `deploy_fabric deploy` upgrades the Environment first:
it publishes the dbt packages and checks the published versions before it switches the Spark notebook, then it
creates the Polars notebook. If the published versions cannot be verified, the Spark notebook keeps its v2.2
definition and deploy stops. In the lab, Fabric's publish operation finished without a result
(`OperationHasNoResult`), so deploy stopped after a successful publish. If that happens, confirm in Fabric that the
Environment shows a successful publish, then rerun the same command with `--adopt-published-environment` (see
above). The first Spark run rebuilds the five v2.2 tables in place. After the first Polars run, add the five
`_polars` shortcuts.

## Bind and import the notebooks

`deploy_fabric deploy` binds and imports both notebooks in the lab. To bind them yourself, choose the template with
`--notebook spark` (the default), `polars` or `all`. The Spark notebook gets the Lakehouse and Environment
dependencies; the Polars notebook binds only the Lakehouse and never an Environment, so `--environment-id` is
required for `spark` and `all` and refused for `polars`. `--output` applies only when binding one notebook.

Obtain the IDs of your existing workspace, Lakehouse and Environment from Fabric. Put a **public CA certificate** in
a local file, not a private key. The following produces ignored local copies without changing the source templates:

```powershell
uv run python -m scripts.bind_notebook `
  --notebook all `
  --workspace-id <workspace-guid> `
  --lakehouse-id <lakehouse-guid> `
  --lakehouse-name inventory_lh_operations `
  --environment-id <environment-guid> `
  --vault-url https://<your-vault>.vault.azure.net/ `
  --polaris-uri https://<polaris-fqdn>:8181/api/catalog `
  --s3-endpoint https://<s3-fqdn>:9000 `
  --s3-region us-east-1 `
  --ca-bundle C:\path\to\public-ca.pem
```

Use the actual Lakehouse name, and pass `--bucket`, `--polaris-catalog` or `--polaris-secret-name` if you chose
different demo names. `--s3-endpoint` must be exactly `https://<host>:<port>`; `--s3-region` defaults to the lab's
RustFS signing region `us-east-1`. No S3 secret name is bound. By default the bound files are
`.cache\inventory_nb_000_medallion.ipynb` and `.cache\inventory_nb_000_medallion_polars.ipynb`. They contain
identifiers and the public certificate, but no credentials. Keep these copies private and out of Git. An optional
`--output` must name a direct child of the repository's real `.cache` directory; Git must be installed and report
that path as ignored and untracked. The binder refuses to bind if Git tracks **anything** in `.cache`, even a
missing or nested file, including a Windows directory alias. Remove such entries from the index before binding.
This conservative rule avoids relying on Git recognizing every Windows filename alias; it applies even if the
tracked entry is unrelated to the requested output. The binder writes nothing if any of its outputs already exists
and accepts only single-line literal string assignments in the parameter cell. Unset `GIT_INDEX_FILE`, `GIT_DIR`,
`GIT_WORK_TREE` and `GIT_COMMON_DIR` before binding. The binder rejects ordinary assignments or deletions of the
bound parameter names in other code cells, but this is not a sandbox: import bindings, pattern captures, dynamic
code and other indirect rebinding can still change them. Review the notebook and verify the actual target before
running. Cell source may be a string or a list of string fragments. It normalizes LF, CRLF and CR source line
endings for Fabric and requires Python syntax in every code cell except the allowed magic cells: the Spark
notebook's first-cell `%%configure` and its `%%spark` Scala cells, and the Polars notebook's single `%pip install`
line of exact pins. Format the source template, then rebind it; do not reformat the generated copy before
importing. The Git check is a point-in-time guard, not a guarantee: Git can still force-add ignored files or
tracking can change later. Never force-add the copy.

Import the bound notebooks into the workspace and verify the attached Lakehouse, and the Spark notebook's
Environment, before running.
Make changes locally and rebind before publishing them. Binding and import were used in the manually configured
Azure lab; repeat the checks for each new deployment.

Each v2.3 notebook runs its cells in order: it checks the two raw files, builds the dbt project (five models and
eight data tests), verifies the committed tables, publishes its dbt artifacts and OpenLineage events (to the Lakehouse,
and since v2.5 to S3 as well), and finally
checks its five OneLake table shortcuts (`onelake_interop`). A failed OneLake check does not fail the run; it means
OneLake interoperability was not shown for that run. Conversion can take several minutes after a commit, so
`ONELAKE_TIMEOUT_SECONDS` defaults to `600`. The check reads the five tables concurrently: in the lab, one Spark read
of a converted table shortcut took three to four minutes, almost all of it spent loading the virtual Delta log, and
reading the tables one after another took about 18 minutes. The deadline is checked between polling passes and never
interrupts a read, so the check can end after the deadline. In one lab run on fresh tables, the concurrent Spark check
took about four and a half minutes; whole Spark runs took 11 to 12 minutes, down from about 25. The Polars notebook
counts rows with a DataFusion query instead of Spark; in three lab runs all five tables passed 17 to 38 seconds after
their commits, and each run took about four minutes. After the run, the SQL analytics endpoint may list new
tables only after a metadata refresh (the endpoint's `refreshMetadata` API).

A rerun rebuilds the engine's five tables in place; no reset is needed between runs. `EXECUTION_ID` is written to
the tables and names the output folders, `Files/exports/dbt/<engine>/<execution-id>/` and
`Files/exports/openlineage/<engine>/<execution-id>.json`, and, since v2.5, the S3 prefix
`run-evidence/v1/engine=<engine>/run_date=<YYYY-MM-DD>/execution_id=<execution-id>/`. A run refuses to start when its
output folder already exists, so a retry needs a new `EXECUTION_ID`; leave it empty to generate one. S3 refuses to
overwrite an existing evidence object (`If-None-Match: *`), which is another reason a rerun needs a new ID.

The verification step re-reads the engine's five tables with a separate PyIceberg client through Polaris, using
vended credentials: the table location, the execution ID columns, the complete 144-pair Silver domain and the Gold
reconciliation. The Spark notebook also checks the schema, the table properties and each snapshot's `execution_id`
and `table_identifier`; on the fixture date, the Polars notebook also checks the fixture counts. A run that fails
verification still publishes its artifacts, then fails. A verified run prints a JSON receipt and, unless lineage
generation failed, returns it as the notebook's exit value. The receipt records the execution and job IDs, the
engine, the snapshot date, the source files, the row counts, the dbt invocation and node results, the published
outputs, the number of lineage events, `polaris_commits` (per table, the snapshot ID, row count and metadata location
that Polaris returned) and `onelake_interop`; the Spark receipt also records its JVM trust and catalog checks.

## v2.5: run evidence on S3

V2.5 notebooks also store each run's evidence on the private S3 storage. They read a second Key Vault secret,
`run-evidence-writer`, **before dbt starts**, so a v2.5 notebook fails at setup until this section has been applied.
Nothing here changes the notebook parameters, the shortcuts or the tables. See the
[architecture notes](architecture.md#v25-run-evidence-on-private-s3) for the design and its limits.

`scripts.setup_run_evidence` does the lab side, and is plan-only unless you pass `--confirm`:

1. Read-only checks: the signed-in account is in the lab's tenant and subscription, the resource group
   `rg-inventory-s3-<lab-id>` belongs to this lab and holds exactly one private Key Vault, and `inventory-minio` is
   running. The ordering guard also runs here, before any change. The script does not need the deployment's ownership
   record under `.cache`.
2. It creates or reuses the Entra app `inventory-run-evidence-writer-<lab8>` (v2 tokens), its service principal, the
   app role `inventory-lab-run-evidence` and its assignment to that service principal.
3. It writes `run-evidence-oidc` (non-secret issuer and client ID) and, when none is valid, a new 30-day client secret
   into `run-evidence-writer`. The secret goes from Graph straight into Key Vault; it is never printed or logged, and is
   removed again from the app if the Key Vault write fails. It renews a secret with less than seven days left, or on
   `--rotate-secret`, and then removes the app's older writer secrets.
4. On the storage VM it installs the v2.5 `rustfs_start.py` (the previous one is kept as
   `/var/lib/inventory-run-evidence/inventory-rustfs-start.py.before-v25`), creates the policy
   `inventory-lab-run-evidence` (put-only on `run-evidence/*`) and widens `inventory-lab-reader` to read `run-evidence/`.
   RustFS restarts only when its OpenID settings change, which briefly interrupts S3 and Polaris, so stop the notebooks
   first. It then sends a fake token to the STS endpoint and checks that RustFS rejects it for the expected reason,
   which shows the provider is live.

Every tenant or lab change is appended with its rollback to `.cache\v25-run-evidence\changes.log`.

**Prerequisites.** `az login` to the lab's tenant and subscription; the right to create app registrations; Key Vault
Secrets Officer on the lab vault; the storage VM running; and the Bastion tunnel to its SSH port from the
[private vault tunnel](#private-vault-tunnel) ("Terminal 1"). The script opens the vault forward itself and refreshes
the VM's host key through Run Command; it connects with strict host-key checking. The lab file is a `lab.json` with the
non-secret `subscription_id`, `lab_id`, `location`, `s3_fqdn` and `polaris_fqdn`.

```powershell
# Terminal 1: the Bastion tunnel, as in the private vault tunnel section.
az network bastion tunnel --subscription <subscription-id> --resource-group <lab-resource-group> --name inventory-bastion --target-resource-id <minio-vm-resource-id> --resource-port 22 --port 50022

# Terminal 2: review the plan, then repeat with --confirm.
uv run python -m scripts.setup_run_evidence apply --config .cache\lab.json --tenant-id <tenant-id> --bastion-port 50022 --ssh-key .cache\minio-lab-rsa --known-hosts .cache\minio-known-hosts
uv run python -m scripts.setup_run_evidence status --config .cache\lab.json --tenant-id <tenant-id> --bastion-port 50022 --ssh-key .cache\minio-lab-rsa --known-hosts .cache\minio-known-hosts
```

`--ssh-key` and `--known-hosts` default to `$INVENTORY_LAB_SSH_KEY` and `$INVENTORY_LAB_KNOWN_HOSTS`. If you already
have a vault forward open, pass `--vault-tunnel-port <port>` instead of the three Bastion options.

`status` is read-only. It lists the app, the vault secrets and the storage VM, and runs the same fake-token probe as
`apply`. It exits 1 when `run-evidence-oidc` exists but RustFS does not trust the Entra issuer (the probe answers
"untrusted issuer"), when the probe gives no recognizable reply, or when the provider is live although the secret is
absent. **Run `status` after the storage VM reboots.** RustFS reads the OpenID provider at start; if Entra cannot be
reached at that moment, RustFS still starts and reports healthy, and every STS call then fails with "untrusted
issuer". In one local experiment a RustFS container that had started without a reachable issuer was still rejecting
tokens about 155 seconds after the issuer came back, but that run's positive control did not pass, so it does not show
whether RustFS ever retries. Restart `inventory-rustfs.service` (or re-run `apply --confirm`, which restarts it only
when needed) once Entra is reachable. Without the tunnel options `status` cannot read the vault, so it reports the
probe without comparing it with the secret and exits 0.

Then redeploy both notebooks so they carry the publisher (`deploy_fabric deploy`, as above; it replaces the remote
notebook definition, including saved outputs) and run each once. Check the S3 prefix of a run for its four files and
`receipt.json`, for example with the `inventory-reader` identity, which can list and read `run-evidence/`; the writer
can do neither.

**Order on a fresh lab.** Run `setup_run_evidence` after `setup_rustfs` (including its `--polaris` step).
`provision_rustfs` and `setup_rustfs` require the vault to hold exactly their own secrets and no soft-deleted ones, so
they refuse once `run-evidence-writer` or `run-evidence-oidc` exist, or are soft-deleted. `teardown` therefore deletes
**and purges** both secrets, removes the app, removes the policy and restores the reader policy, and restarts RustFS
without OpenID. Run it before you re-provision the vault. It leaves the v2.5 start script in place; without the
`run-evidence-oidc` secret that script starts RustFS exactly as v2.4 did.

Deleting the app leaves a soft-deleted copy in Entra for 30 days. `teardown` tries to delete that copy permanently, but
the app itself is already gone by then, so a failure of that step only prints a warning (naming the object and the
`az rest --method DELETE https://graph.microsoft.com/v1.0/directory/deletedItems/<id>` command that finishes it), writes
it to `changes.log` and still exits 0. A soft-deleted copy does not block `apply`; re-run `teardown --confirm` to retry
the purge. If an app with the lab's name exists without the lab's tags, `apply` and `teardown` both refuse and leave it
alone; delete or rename it in Entra ID (App registrations) and run the command again.

```powershell
uv run python -m scripts.setup_run_evidence teardown --config .cache\lab.json --tenant-id <tenant-id> --bastion-port 50022 --ssh-key .cache\minio-lab-rsa --known-hosts .cache\minio-known-hosts --confirm
```

Credentials that were already issued stay valid for the duration they were issued for (the notebook asks for 15
minutes; RustFS accepts up to 12 hours from anyone holding a valid token), and a token that was already issued works
for up to about an hour, so removing the app does not stop a run that is in flight at once.

### v2.5 lab results

Observed on the two-VM lab with the pinned RustFS 1.1.0. The per-step change log with its rollbacks is kept locally in
`.cache\v25-evidence\changes.log` (and the setup script's own in `.cache\v25-run-evidence\changes.log`); neither is
committed.

- **Apply.** `setup_run_evidence apply --confirm` succeeded on its first run: the app, service principal and role
  assignment, the two Key Vault secrets, the two RustFS policies and the new start script, with one RustFS restart.
  `status` then reported the OpenID provider live.
- **After a cold reboot.** Both VMs were deallocated by another principal about 3.5 hours after they had been
  started (the lab resource group has no DevTest auto-shutdown schedule), and started again. `status` reported the
  provider live, so the boot-time discovery worked from a cold start. That is one observation; it does not show that
  RustFS retries a failed discovery.
- **From a Fabric notebook.** A temporary Python notebook read `run-evidence-writer` from Key Vault and got a v2 token
  (`iss` `https://login.microsoftonline.com/<tenant-id>/v2.0`, `aud` the app's client ID, `ver` 2.0, `roles`
  `["inventory-lab-run-evidence"]`). RustFS's STS over the private route returned credentials that lived 900 seconds.
  With them a PUT to the run's own prefix returned 200, the same key again 412, and a PUT to a sibling run prefix,
  `iceberg/` or `staging/` returned 403. GET, list and delete returned 403, and a token with a tampered signature
  was refused with "invalid signature". The temporary notebook and its scratch files were deleted.
- **Both real notebooks.** The v2.5 Polars and Spark notebooks ran to completion (the Spark run took about nine minutes).
  Each stored `dbt/manifest.json`, `dbt/run_results.json`, `dbt/catalog.json`, `openlineage/events.json` and
  `receipt.json`. Read as root on the storage VM, each receipt listed exactly the stored objects, every size and
  SHA-256 matched, and `status` was `succeeded`. `platform_job_id` was `null` because these jobs were started with
  `fab job run`, which supplied none. No receipt holds a token, secret or credential value; the Spark receipt only
  contains the Spark setting name `token-refresh-enabled` and the check `token_in_session_conf: false`.
- **Governance read.** On the storage VM, `governance.evidence.fetch` ran as the real `inventory-reader` (its secret read
  from Key Vault by the VM's identity, in memory only). For both engines it selected the latest ingestible run and,
  separately, a run by its explicit ID, and downloaded its three dbt files, each verified against the receipt. A PUT and
  a DELETE by the reader into `run-evidence/` were both refused with 403.
- **Catalog rebuilt and ingested from S3.** A second session rebuilt the catalog VM with `openmetadata_lab deploy`
  (`Standard_D4s_v5`, as in v2.4; the what-if created only the VM, NIC and NSG) and re-ran the governance tasks against
  the two real runs above:
  - `reader create` staged the S3 reader credential through the seal/unseal exchange. The file on the catalog VM was
    mode 600, root-only, and the one-time key folder was gone. The credential then worked: ingestion read S3 with it.
  - `register` found 10 tables, 2 raw files and 4 lineage edges. `dbt spark` and `dbt polars` each fetched the latest
    ingestible run from S3 as `inventory-reader`, verified the sizes and hashes against the receipt (the same values as
    in the root-side check above) and ingested it with no failures.
  - `glossary` linked 10 terms. `check` printed exactly the JSON shown in the [governance guide](governance.md#what-the-catalog-holds)
    (10 tables, 16 test cases, eight per engine, all `Success`, no problems), and `explain` matched the guide's sample
    output except that the dbt model path now reads `models/gold/...`, as written by the Linux notebook, instead of the
    Windows `models\gold\...` of the locally built artifacts.
  - The catalog UI was not opened in a browser; the checks above read the catalog through its API.
  - Cleanup then showed that `reader delete` left the catalog VM's `polaris-reader.json` (a dead credential, its
    principal already deleted) although it is documented to remove both reader files. That is fixed and covered by a
    test; the file was removed from the lab by re-running the fixed command.

**Not verified in the lab.** `teardown` of the run-evidence setup (including the permanent delete of the Entra app
through Microsoft Graph) was not run, and a corrupt receipt was only tested offline. Whether RustFS retries a failed
OpenID discovery is still unknown. The listing that finds the latest run grows with the number of runs under an
engine; nothing here bounds it.

**Adding a key to the storage VM.** The acceptance run needed a temporary SSH key for the vault tunnel, and the
`az vm user update` command that adds one (VMAccessForLinux 1.5.25) did more than append the key: it also added the line
`ChallengeResponseAuthentication no` to `/etc/ssh/sshd_config`, left that file with mode 600, and restarted `ssh`. If you
do this on a lab, remove that line and the extension afterwards. The run reverted it by deleting the extension, the key
and exactly that one line, and confirmed the `sshd_config` hash, the drop-in hashes, the single original authorized key
and the extension list (`MDE.Linux` only) against the values recorded beforehand.

## Reset Polaris v2 for another take

**Stop all notebook jobs, interactive Spark sessions and other writers first.** Run the helper from the storage VM so
its managed identity can read the Key Vault secrets and it can reach both private endpoints. The confirmed reset
uses the `inventory-s3-reset` secret for read-only S3 preflight and Polaris' separate storage identity for catalog
purge. It preserves v1 Delta data, `staging/`, and unknown objects.

```powershell
# Plan only: validates inputs locally and makes no Key Vault, Polaris or S3 calls.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --polaris-uri https://polaris.example.internal:8181/api/catalog --vault-url https://demo-vault.vault.azure.net

# After stopping all writers, explicitly confirm the fixed v2 catalog purge.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --polaris-uri https://polaris.example.internal:8181/api/catalog --vault-url https://demo-vault.vault.azure.net --confirm
```

The helper validates the fixed table paths and bucket state of all ten tables of both engines before requesting any
Polaris purge. A table that is not registered in Polaris is skipped, but objects left under its path stop the whole
reset before any purge, and the helper never drops a schema. It never accepts credentials on the command line or
prints secret values. Inspect the plan and the target environment before using `--confirm`.

## Renew or rotate TLS certificates

Four places trust the lab CA. RustFS and Polaris read the `polaris-ca-bundle` secret every time they start;
Polaris imports it into its Java trust store. The gateway machine trusts the CA in its LocalMachine Root store,
and the bound notebooks embed it. Operator-side tools that take `--ca-bundle` (`setup_rustfs`, `deploy_fabric`,
`bind_notebook`) need the current bundle file too. The two endpoints serve the certificates in the `minio-tls-*`
(RustFS) and `polaris-tls-*` secrets. `scripts.rotate_tls` changes them in an order in which every client trusts
the served certificates after each step, apart from the brief service restarts:

| Step | What changes | Interruption |
| --- | --- | --- |
| `new-ca` | Creates a 10-year RSA 3072 CA locally. Its key is DPAPI-encrypted in `.cache\lab-ca-<lab-id>.key.dpapi` | None |
| `trust` | The bundle becomes every still-valid CA plus the new CA; the gateway trusts the new CA | Service restarts |
| Rebind | `deploy_fabric deploy` with the trusted bundle updates both notebook definitions | None |
| `swap` | Issues 1-year server certificates from the new CA and writes them to Key Vault | Service restarts |
| `retire` | The bundle becomes the new CA only; the previous CAs leave the gateway's Root store | Service restarts |
| Rebind | `deploy_fabric deploy` with the CA-only bundle | None |

Each restart is brief, the Polaris JVM being the slowest; stop notebook runs and shortcut reads first. After every
restart the helper connects from the storage VM to both endpoints, checking the hostname, the chain against the
bundle that phase expects, and the exact certificate served. After `trust`, `swap` and `retire` it also reads RustFS
from the gateway machine through Windows trust. A **routine renewal** under an unchanged CA runs `swap` alone: the
bundle, gateway and notebook already trust the CA. `status` shows, without contacting Azure, the local CA's expiry
plus the server certificate expiry and the earliest CA expiry in the trusted bundle as recorded by the last `trust`,
`swap` or `retire`. `trust` prints both deadlines: swap before the served certificates expire, retire and rebind
before the oldest CA in the bundle expires.

Start both VMs and open the [private vault tunnel](#private-vault-tunnel). Each command prints its plan and makes no
Azure calls until `--confirm` is added:

```powershell
uv run python -m scripts.rotate_tls status --config .cache\lab.json
uv run python -m scripts.rotate_tls new-ca --config .cache\lab.json --confirm
uv run python -m scripts.rotate_tls trust --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab
# Rebind with the command that trust prints, for example:
uv run python -m scripts.deploy_fabric deploy --config .cache\lab.json --workspace-name "<workspace>" --capacity-id <capacity-id> --ca-bundle .cache\lab-ca-bundle-<lab-id>.pem --polaris-route-verified --confirm --exclusive-lab
uv run python -m scripts.rotate_tls swap --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab --notebooks-trust-ca
uv run python -m scripts.rotate_tls retire --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab
# Rebind again with the CA-only bundle that retire prints.
```

- Retire and rebind **before the oldest previous CA expires**. The notebook refuses to run while any CA in its
  bundle is outside its validity window, and the binders refuse such a bundle. `retire` prints the deadline.
- `swap --notebooks-trust-ca` attests that both notebooks were rebound after `trust`. The helper cannot read the
  notebook definitions. Routine renewals do not need the flag. The v2.2 flag `--notebook-trusts-ca` is refused.
- Each completed step leaves Key Vault consistent, so a VM restart between steps is safe. If `swap` fails after
  writing secrets, it puts back the previous key and certificate of every secret it wrote and says whether that
  worked; the failure is recorded and `retire` refuses to run. If the restore worked, Key Vault again holds a
  matching pair per endpoint: inspect the storage VM and rerun `swap`. If the restore failed, a restart may pair a
  new key with an old certificate and RustFS then fails to start, retrying every 30 seconds. Rerun `swap` at once
  (it works while RustFS is retrying), or restore the previous secret versions that Key Vault keeps.
- If the storage step cannot stop RustFS within 60 seconds it asks systemd to start it again and fails; inspect the
  VM before rerunning.
- Back up the CA certificate and its key file. Only the Windows user that created the key file can decrypt it.
  Only `new-ca` and `swap` need the key. If it is lost before `swap`, run `new-ca --replace` and `trust` again. If it
  is lost after `swap`, finish with `retire`; the next renewal is then a full rollover rather than `swap` alone. Use
  the current `.cache\lab-ca-bundle-<lab-id>.pem` wherever a VM-side tool asks for `--ca-bundle`.
- `retire` removes from the gateway's Root store only previous lab CAs: those recorded by `trust` and any CA named
  like the lab CA. It leaves other CAs in the bundle alone and lists any it found.
- Rotation does not change the Fabric connection, shortcuts or managed private endpoints; the forwarder passes TLS
  through. It requires the RustFS lab with Polaris and refuses to run while MinIO is the active store.

**A full CA rollover passed on the RustFS lab.** The steps above ran in order, each exiting successfully;
`retire` took under three minutes. Afterwards Key Vault, the gateway's Root store and the bound notebook held only
the new CA. Shortcut reads through the gateway returned both staging files byte for byte. A scoped reset and
notebook replay then committed all five tables (146, 1, 144, 6 and 7 rows; 373 units), passed the OneLake check
for every table within 39 to 83 seconds, and reconciled in SQL after a metadata refresh. Availability during the
restarts was not measured, and the expired-chain recovery below was tested offline only.

### Recovering an expired chain

If only the served certificates expired and the lab CA created by an earlier `new-ca` is still valid, run `swap`
alone, as in a routine renewal: it issues new certificates from that CA, and `new-ca` refuses while the CA exists.

If the CA itself has expired, or the served certificates expired and the lab has no usable CA key (as before its
first rotation), clients already fail and normal `trust` refuses because it cannot prove the servers present
verifiable certificates. Recover with an explicit flag, then finish quickly. Add `--replace` to `new-ca` if an earlier
`new-ca` CA exists, for example one that expired or whose key file is lost:

```powershell
uv run python -m scripts.rotate_tls new-ca --config .cache\lab.json --confirm
uv run python -m scripts.rotate_tls trust --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab --current-expired
# Rebind with the bundle that trust prints, then:
uv run python -m scripts.rotate_tls swap --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab --notebooks-trust-ca
uv run python -m scripts.rotate_tls retire --config .cache\lab.json --vault-tunnel-port 18443 --confirm --exclusive-lab
# Rebind again with the CA-only bundle that retire prints.
```

With `--current-expired`, `trust` updates the bundle and the gateway but skips the storage restart and the served
certificate checks, and prints a warning. It refuses the flag while the current certificates still verify. `swap`
and `retire` then verify the new certificates as usual.

## Costs and cleanup

VMs, disks, network services, Fabric capacity and Key Vault can incur charges. The experimental helpers operate
only on their recorded dedicated lab; inspect their plans and the live inventory before confirming cleanup. Do not
delete a shared capacity, workspace, bucket or key. Follow your organization's retention requirements and retain
any required backups.

V2.4 adds one more VM (`inventory-om`, about €0.19 per hour plus its disk) for the
[governance catalog](governance.md). It is separate from everything above: `scripts.openmetadata_lab teardown` deletes
only the resources that carry its own tag, and its `nsg-rule remove` and `reader delete` commands undo the temporary
NSG rule and the read-only Polaris principal. See [costs and cleanup](governance.md#costs-and-cleanup) for the order.

V2.5 adds no VM. Its Entra app registration and two Key Vault secrets have no direct charge, and the run evidence is a
few small files per run on the existing storage VM's disk. `setup_run_evidence teardown` removes the app, purges the
secrets and restores the reader policy (see [v2.5](#v25-run-evidence-on-s3)); the objects under `run-evidence/` stay
until you delete them with the storage administrator identity.

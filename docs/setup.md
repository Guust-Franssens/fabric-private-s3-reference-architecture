# Setup and replay

This is a manual starting point, not an unattended deployment recipe. The detailed commands below document the
rehearsed Delta v1 lab, which required manual setup and recovery. Polaris/Iceberg v2 passed its acceptance in a
separate two-VM Azure lab; these v1 commands are not a v2 deployment procedure.
See the [v2 development spec](polaris-v2-development-spec.md) for its
service contract and live acceptance requirements. The throwaway managed-private-endpoint test passed. The v2
Fabric helper requires `--polaris-route-verified` as well as `--confirm --exclusive-lab`. Use `polaris_fqdn` only
in a new v2 lab to enable a second private listener on `8181`. The lab certificate must cover both service hostnames.

The v2 deployment, provisioning, setup and reset commands require full option names. Omitting `--confirm`
shows a plan; abbreviations such as `--confir` are rejected before any service calls.

## v2.1: Key Vault-backed gateway reader

Keep MinIO, the Polaris writer and the existing shortcuts. The shared `AmazonS3Compatible` gateway connection
still uses **Basic** authentication. Its username is the fixed S3 access key ID `inventory-reader`. The password
is a reference to `inventory-s3-reader-secret-key`, a random **secret key only**, not a JSON credential pair.
Generate a different secret for each lab. A vault reference does not provision the account on the storage server.

**New labs:** the normal `scripts.setup_minio --seeds` step provisions this reader. Skip the upgrade below.

**Interrupted v2.0 setup:** finish recovery with the `v2.0.0` checkout and its original configuration and
ownership record. Its `--retry-inspected-setup` expects a JSON reader secret, whereas v2.1 expects a raw
password. Inspect any partial writes first. Do not rename secrets or clear state flags to force a retry.
Only upgrade after MinIO and Polaris setup are both complete.

**Existing v2.0 Polaris labs:** keep the old reader and its `inventory-s3-reader` JSON secret for rollback.
Do not repeat initial setup, reset the bucket or recreate the gateway. Use the existing lab configuration,
public CA and [private vault tunnel](#experimental-dedicated-lab). The Linux VM must have the `mc` client
installed by Polaris setup. Start with a local plan:

```powershell
uv run python -m scripts.setup_minio --config .cache\lab.json --ca-bundle .cache\ca.crt --upgrade-reader
# Only after checking the plan, starting the lab and opening the private vault tunnel:
uv run python -m scripts.setup_minio --config .cache\lab.json --ca-bundle .cache\ca.crt --upgrade-reader --vault-tunnel-port 18443 --confirm --exclusive-lab
```

The upgrade adds a new secret and user, verifies the existing read-only policy before attaching it and checks
the staging listing. It does not edit Fabric. If it stops after a write, inspect the vault, user and deployment
record before retrying. Do not clear the attempt marker or overwrite an existing key.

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

**Lab result:** the saved connection showed `inventory-reader`. Both staging CSVs matched the originals and
the five shortcuts returned the expected Parquet rows, including seven proposals totaling 373 units. Successful
vault reads coincided with the check, but aggregate metrics do not identify a specific secret or prove that
every read bypassed cache. The last Iceberg conversion logs still showed earlier failures from before the
connection change. This was a read check, not a new Iceberg commit or a test of secret rotation.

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
gateway must trust the same CA. The MinIO Community server is built from a pinned source commit; the archived
project is unmaintained and AGPL-licensed.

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

After deployment, place the server key in `.cache`, then validate and provision the MinIO root credentials and TLS
material. The CA bundle and server certificate contain public certificates only. The helper validates the certificate
chain, FQDN and key locally; it will not overwrite existing MinIO secrets.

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
through the local tunnel and does not use HTTP proxies. Keep both terminals open through MinIO setup, then stop
those two tunnel commands.

```powershell
uv run python -m scripts.provision_minio --config .cache\lab.json --certificate .cache\server.crt --private-key .cache\server.key --ca-bundle .cache\ca.crt
uv run python -m scripts.provision_minio --config .cache\lab.json --certificate .cache\server.crt --private-key .cache\server.key --ca-bundle .cache\ca.crt --vault-tunnel-port 18443 --confirm --exclusive-lab
```

If provisioning fails after a write, inspect the new lab vault before retrying. Once cloud-init and Key Vault role
propagation finish, generate the seed files using the [README](../README.md) commands. With both tunnel terminals
still open, plan and then optionally run the MinIO setup:

```powershell
uv run python -m scripts.setup_minio --config .cache\lab.json --ca-bundle .cache\ca.crt --seeds data\generated\inventory
uv run python -m scripts.setup_minio --config .cache\lab.json --ca-bundle .cache\ca.crt --seeds data\generated\inventory --vault-tunnel-port 18443 --confirm --exclusive-lab
```

The confirmed setup starts MinIO, creates separate scoped identities, uploads the synthetic CSVs and checks access.
If a setup attempt fails or its outcome is ambiguous, inspect the recorded state and lab before any recovery; do not
blindly retry. The manual setup below is an alternative, not an additional step.

Create the Fabric workspace on an existing, active capacity. Use a new workspace name and its capacity ID; the
helper imports the checked-in Environment and notebook definitions and binds the notebook locally.

```powershell
uv run python -m scripts.deploy_fabric deploy --config .cache\lab.json --workspace-name "Operations-Private Inventory Dev" --capacity-id <capacity-guid> --ca-bundle .cache\ca.crt
uv run python -m scripts.deploy_fabric deploy --config .cache\lab.json --workspace-name "Operations-Private Inventory Dev" --capacity-id <capacity-guid> --ca-bundle .cache\ca.crt --confirm --exclusive-lab
```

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
The notebook uses the submitting user's identity to read the writer secret, so grant that user permission to read it.
See [Fabric managed private endpoints](https://learn.microsoft.com/en-us/fabric/security/security-managed-private-endpoints-create)
and [Spark secret access](https://learn.microsoft.com/en-us/fabric/data-engineering/spark-best-practices-security#accessing-azure-key-vault-akv-from-notebook).

Install and register the gateway on the Windows VM, and create the S3 shortcuts separately. Creating a gateway cluster
requires user-based authentication; the gateway recovery key must be kept secure. The deployment helper does not
install or register the gateway or accept its license. Do not run the notebook until all prerequisites and permissions
are verified. See [Add-DataGatewayCluster](https://learn.microsoft.com/en-us/powershell/module/datagateway/add-datagatewaycluster).

For cleanup, stop all jobs and writers, verify the workspace and group are dedicated, and back up anything needed.
**The helpers do not delete the workspace or resource group.** An administrator must inspect and delete the dedicated
Fabric workspace first, then the dedicated Azure resource group. Workspace deletion removes **all** its items and data;
group deletion removes **both VM disks**, MinIO data and the lab vault. Do not delete the shared capacity, other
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

## Prerequisites

1. Create a dedicated test bucket and an S3-compatible HTTPS endpoint. For the lab, run MinIO on VM 2 and
   the on-premises data gateway plus a separate TCP forwarder on Windows VM 1. Configure private networking as
   described in [architecture](architecture.md).
2. Arrange a CA trusted by the gateway and notebook, and a server certificate matching the S3 hostname. Give the
   gateway access to MinIO and configure a Fabric managed private endpoint to the approved Private Link Service for
   writeback.
3. Use a reader identity for the gateway shortcuts. Use a different writer identity limited to the `bronze/`,
   `silver/` and `gold/` prefixes. Never grant the notebook write access to `staging/`.
4. Create a Fabric workspace on an active capacity and a **schema-enabled** Lakehouse. Create an Environment with
   Fabric runtime 2.0, `deltalake==1.6.3`, `pyarrow>=19` and `cryptography`, and publish it.
5. In Key Vault, store the writer credentials as one secret whose JSON object has exactly `access_key`,
   `secret_key`, `region` and `endpoint_url`. The URL must be the HTTPS hostname that resolves through the managed
   private endpoint. Ensure the notebook identity can read the secret and, if the vault is private, can reach it.
   Never paste actual credentials or private keys into the notebook, this repository or command history.

## Manual MinIO setup

These steps are an alternative to the experimental setup helper and are **not covered by its confirmation flags**.
Review and explicitly approve the resulting changes and charges before performing them. The policies have been
exercised against local Windows and Linux builds of the pinned MinIO source. The Azure VMs, Fabric and gateway
were also exercised together in the manually configured lab.

1. Connect to the Linux VM through Bastion and check that cloud-init completed successfully before starting the
   service. The provisioner stores its root username and password in the dedicated vault as `minio-root-user` and
   `minio-root-password`. Use those only for initial administration, never for the gateway or notebook.
2. Obtain an approved, compatible MinIO `mc` client; the bootstrap does not install it. Configure it to verify the
   server certificate using the trusted CA and connect to `https://<s3-fqdn>:9000`. The embedded console on port
   9001 is an object browser, not the user/policy administration interface in current MinIO Community builds.
   `mc` can save alias credentials in its config and its user-creation command accepts secrets as process
   arguments. Use a private, single-operator administration environment and approved secret handling; do not put
   credentials in shell history or the repository. If process-argument exposure is unacceptable, stop and use an
   approved administration method instead. Remove the temporary client configuration when finished.
3. Create the dedicated `fabric-inventory-demo` bucket without enabling versioning. Create separate random,
   non-root identities and attach the matching policy from [`infra\minio`](../infra/minio). These policies target
   the default bucket; if using another bucket, adjust all bucket ARNs in private copies before applying them.
   On the machine running `mc`, use [`mc admin policy create`](https://minio.community/community/minio-object-store/reference/minio-mc-admin/mc-admin-policy-create.html)
   for each file, create the users, then use [`mc admin policy attach`](https://minio.community/community/minio-object-store/reference/minio-mc-admin/mc-admin-policy-attach.html)
   for the corresponding user. Do not use MinIO's broad built-in `readwrite` policy. Verify these permissions
   against the actual connector and client:

   | Identity | Bucket permissions | Object permissions |
   | --- | --- | --- |
   | Gateway reader | `s3:GetBucketLocation`, `s3:ListBucket` | `s3:GetObject` on `staging/`, `bronze/`, `silver/`, `gold/` |
   | Notebook writer | `s3:GetBucketLocation`, `s3:ListBucket` for the three output prefixes | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` on `bronze/`, `silver/`, `gold/` only |
   | Reset operator | `s3:GetBucketVersioning`, `s3:ListBucket` for the three output prefixes | `s3:PutObject`, `s3:DeleteObject` on those prefixes only |

   On the experimental v2 branch, the gateway reader also has read-only `s3:GetObject` access to `iceberg/` for
   individual Iceberg table shortcuts. The reset role can list `iceberg/` only to check for orphan objects before
   catalog purge; it has no object read or write permissions there. The tagged `v1.0.0` policies remain unchanged.

   Allow bucket listing for the gateway's discovery, but do not grant it object writes. Restrict writer and reset
   listing with `s3:prefix` conditions, including each layer prefix and its descendants. Delta-rs needs delete
   permission for temporary files, but the notebook writer must not write or delete `staging/`. MinIO denies actions
   not explicitly granted; if the actual client needs an additional operation, investigate and grant only the
   needed action and prefix. Test both allowed and denied access on the dedicated bucket before proceeding. See
   [MinIO policy management](https://minio.community/community/minio-object-store/administration/identity-access-management/policy-based-access-control.html),
   [Delta-rs S3 permissions](https://delta-io.github.io/delta-rs/latest/integrations/object-storage/s3/) and
   [S3 shortcut authorization](https://learn.microsoft.com/en-us/fabric/onelake/create-s3-shortcut#authorization).
4. Using an authorized seed identity, upload the two generated CSV files to `staging/` and create zero-byte
   `bronze/`, `silver/` and `gold/` folder markers. Do not upload the manifest. Independently confirm the four
   paths and the two CSV filenames before creating shortcuts.
5. **v1 only:** in the dedicated vault, create the notebook writer secret named `inventory-s3-writer` through an
   approved secure input. Its value is a JSON object with exactly these four string fields:

   ```json
   {"access_key":"<writer-access-key>","secret_key":"<writer-secret-key>","region":"us-east-1","endpoint_url":"https://<s3-fqdn>:9000"}
   ```

   Use the configured MinIO signing region and hostname, not literal placeholders. The notebook's executing user
   must have permission to read this secret. Pass the reader credentials only to the gateway connection. Never
   display the secret in a notebook or put it in a command argument or tracked file.

   The v2 Polaris notebook does not read `inventory-s3-writer` or any other S3 key. It reads only the Polaris
   principal (`polaris-fabric-principal`) from Key Vault, takes the S3 endpoint and region as notebook parameters,
   and performs all table IO with short-lived credentials that Polaris vends through MinIO STS. It refuses to run
   when a table has no vended credentials. The writer secret can stay in the vault for v1 tooling; the v1 writer
   policy still has no `iceberg/` access.

## Seed data and create shortcuts

Run the local generation commands from the [README](../README.md) and complete either the helper or manual MinIO
setup above.

Install a **standard** on-premises data gateway on the Windows VM and trust the MinIO CA there. Verify the gateway
machine can list and read the bucket using the reader identity. Create an S3-compatible connection through that
gateway with the non-bucket URL `https://<s3-fqdn>:9000`, select the dedicated bucket, and use the reader
credentials. See [gateway-backed shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/create-on-premises-shortcut).
Create these read-only shortcuts within that bucket. For the **v1 Delta baseline**:

| Lakehouse path | S3 target |
| --- | --- |
| `Files/staging` | `/staging` |
| `Tables/bronze` | `/bronze` |
| `Tables/silver` | `/silver` |
| `Tables/gold` | `/gold` |

The layer shortcuts are **schema shortcuts** that discover Delta tables created under each target.
Microsoft documents [schema shortcuts](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-schemas#bring-multiple-tables-with-schema-shortcut)
and gateway-backed S3-compatible shortcuts separately; this combination was verified in the two-VM Azure lab.
Confirm that the layer schemas are empty before the first run. The explicit `Files/staging` name is a readability
exception for this demo.

For the **v2 Polaris/Iceberg notebook**, create `Files/staging` plus one **table shortcut** per Iceberg
table, inside the schemas `bronze`, `silver` and `gold` (the gateway reader has read-only access to `iceberg/`):

| Lakehouse path | S3 target |
| --- | --- |
| `Files/staging` | `/staging` |
| `Tables/bronze/br_inventory_stock` | `/iceberg/bronze/br_inventory_stock` |
| `Tables/silver/audit_inventory_rejected` | `/iceberg/silver/audit_inventory_rejected` |
| `Tables/silver/sl_inventory` | `/iceberg/silver/sl_inventory` |
| `Tables/gold/gd_agg_inventory_site` | `/iceberg/gold/gd_agg_inventory_site` |
| `Tables/gold/gd_fct_replenishment` | `/iceberg/gold/gd_fct_replenishment` |

OneLake virtualizes each Iceberg table shortcut as Delta. The notebook reads only `Files/staging` through OneLake;
its final, non-fatal section checks these five shortcuts against the Polaris commits. See
[Use Iceberg tables with OneLake](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables).

Fabric rejects a table shortcut with `PathNotFound` while its schema folder or S3 target is missing. Create the
`bronze`, `silver` and `gold` schemas first, create `Files/staging`, run the notebook once (its OneLake check then
reports `missing_shortcut`), and only then create the five table shortcuts. They survive a v2 reset and replay.

## Bind and import the notebook

Obtain the IDs of your existing workspace, Lakehouse and Environment from Fabric. Put a **public CA certificate** in
a local file, not a private key. The following produces an ignored local copy without changing the source template:

```powershell
uv run python -m scripts.bind_notebook `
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
MinIO signing region `us-east-1`. No S3 secret name is bound. By default
the bound file is `.cache\inventory_nb_000_medallion.ipynb`. It contains identifiers and the public certificate,
but no credentials. Keep this copy private and out of Git. An optional `--output` must name a direct child of the
repository's real `.cache` directory; Git must be installed and report that path as ignored and untracked. The binder
refuses to bind if Git tracks **anything** in `.cache`, even a missing or nested file, including a Windows directory
alias. Remove such entries from the index before binding. This conservative rule avoids relying on Git recognizing
every Windows filename alias; it applies even if the tracked entry is unrelated to the requested output. The binder
refuses to overwrite an existing output and accepts only single-line literal string assignments in the parameter
cell. Unset `GIT_INDEX_FILE`, `GIT_DIR`, `GIT_WORK_TREE` and `GIT_COMMON_DIR` before binding. The binder rejects
ordinary assignments or deletions of the four bound names in other code cells, but this is not a sandbox: import
bindings, pattern captures, dynamic code and other indirect rebinding can still change them. Review the notebook
and verify the actual target before running. Cell source may be a string or a list of string fragments. It normalizes
LF, CRLF and CR source line endings for Fabric and requires Python syntax in code cells. Format the source
template, then rebind it; do not reformat the generated copy before importing. The Git check is a point-in-time
guard, not a guarantee: Git can still force-add ignored files or tracking can change later. Never force-add the copy.

Import the bound notebook into the workspace and verify its attached Lakehouse and Environment before running.
Make changes locally and rebind before publishing them. Binding and import were used in the manually configured
Azure lab; repeat the checks for each new deployment.

For the v2 notebook, run the cells in order. It first asks Polaris that the `bronze`, `silver` and `gold`
namespaces contain no tables, commits the five Iceberg tables, records each Polaris snapshot ID and row count in
the receipt (`polaris_commits`), and finally checks the five OneLake table shortcuts (`onelake_interop`). A failed
OneLake check does not fail the run; it means v2 OneLake interoperability was not shown for that run. After the run,
the SQL analytics endpoint may list the tables only after a metadata refresh (the endpoint's `refreshMetadata` API).

For the v1 notebook, run the cells in order. Refresh the Lakehouse tree as the notebook creates the five Delta tables. Independently
inspect MinIO to verify that the Delta logs and Parquet files are really present in the corresponding bucket
prefixes. Normal runs refuse populated or partial output; changing an execution ID does not bypass this guard.

## Reset the v1 Delta baseline

This procedure applies to the tagged `v1.0.0` baseline. In the v2 branch, `scripts/reset_demo.py` is a
Polaris/Iceberg reset helper with a different interface and scope; do not run the v1 commands below from that branch.

**Stop all notebook jobs, interactive Spark sessions and other writers first.** The helper does not check Fabric
sessions, shortcut bindings or Lakehouse metadata for you. This is a single-operator demo, not a distributed lock.
Use it only on a dedicated, unversioned demo bucket. Its S3 identity needs bucket-versioning read permission,
scoped layer-prefix listing and the required delete/marker-write permissions.

Run the helper from a machine that can reach the private S3 endpoint, for example the MinIO VM. Credentials come
from the standard AWS environment/profile provider, not command-line arguments. A custom CA must be passed as a
public CA bundle; certificate verification is never disabled.

```powershell
# Plan only: validates inputs locally, makes no S3 calls.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --ca-bundle C:\path\to\public-ca.pem

# After stopping all writers, explicitly delete recognized generated output.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --ca-bundle C:\path\to\public-ca.pem --confirm
```

The confirmed reset lists only `bronze/`, `silver/` and `gold/`, validates all three before deletion, and removes
only recognized first-write files under the five demo table paths. Unknown objects, nonzero markers, incomplete
listings, versioned buckets or incomplete delete acknowledgements stop it. It leaves `staging/` untouched and
ensures three empty folder markers. A failure during deletion may leave a partially cleared demo; inspect it before
retrying.

Reset does not list or abort incomplete multipart uploads. Interrupted Delta writes can leave uploads that consume
space even after a successful retry. Inspect and, if necessary, abort uploads under the output prefixes separately
with a suitably privileged storage administrator.

After reset, refresh the Lakehouse and independently confirm that the three schema shortcuts expose no tables
before rerunning the notebook. The helper does not run the notebook, change shortcuts, start compute or verify
Fabric metadata.

## Reset Polaris v2 for another take

**Stop all notebook jobs, interactive Spark sessions and other writers first.** Run the helper from the MinIO VM so
its managed identity can read the Key Vault secrets and it can reach both private endpoints. The confirmed reset
uses the `inventory-s3-reset` secret for read-only S3 preflight and Polaris' separate storage identity for catalog
purge. It preserves v1 Delta data, `staging/`, and unknown objects.

```powershell
# Plan only: validates inputs locally and makes no Key Vault, Polaris or S3 calls.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --polaris-uri https://polaris.example.internal:8181/api/catalog --vault-url https://demo-vault.vault.azure.net

# After stopping all writers, explicitly confirm the fixed v2 catalog purge.
uv run python scripts\reset_demo.py --bucket fabric-inventory-demo --endpoint https://s3.example.internal:9000 --polaris-uri https://polaris.example.internal:8181/api/catalog --vault-url https://demo-vault.vault.azure.net --confirm
```

The helper validates the fixed table paths and bucket state before requesting Polaris purges. It never accepts
credentials on the command line or prints secret values. Inspect the plan and the target environment before using
`--confirm`.

## Costs and cleanup

VMs, disks, network services, Fabric capacity and Key Vault can incur charges. The experimental helpers operate
only on their recorded dedicated lab; inspect their plans and the live inventory before confirming cleanup. Do not
delete a shared capacity, workspace, bucket or key. Follow your organization's retention requirements and retain
any required backups.

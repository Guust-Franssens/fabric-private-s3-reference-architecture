# Setup and replay

This is a manual starting point, not a tested deployment recipe. The current public notebook and the proposed
two-VM lab still need a clean-environment end-to-end rehearsal.

## Prerequisites

1. Create a dedicated test bucket and an S3-compatible HTTPS endpoint. For the proposed lab, run MinIO on VM 2 and
   the on-premises data gateway plus a separate TCP forwarder on Windows VM 1. Configure private networking as
   described in [architecture](architecture.md).
2. Arrange a trusted public CA and a server certificate matching the S3 hostname. Give the gateway access to MinIO
   and configure a Fabric managed private endpoint to the approved Private Link Service for writeback.
3. Use a reader identity for the gateway shortcuts. Use a different writer identity limited to the `bronze/`,
   `silver/` and `gold/` prefixes. Never grant the notebook write access to `staging/`.
4. Create a Fabric workspace on an active capacity and a **schema-enabled** Lakehouse. Create an Environment with
   Fabric runtime 1.3, `deltalake==1.6.3`, `pyarrow>=19` and `cryptography`, and publish it.
5. In Key Vault, store the writer credentials as one secret whose JSON object has exactly `access_key`,
   `secret_key`, `region` and `endpoint_url`. The URL must be the HTTPS hostname that resolves through the managed
   private endpoint. Ensure the notebook identity can read the secret and, if the vault is private, can reach it.
   Never paste actual credentials or private keys into the notebook, this repository or command history.

## Seed data and create shortcuts

Run the local generation commands from the [README](../README.md). Upload only the two CSVs to `staging/` in the
dedicated S3 bucket. Create empty `bronze/`, `silver/` and `gold/` layer prefixes or zero-byte folder markers.

Create these read-only S3-compatible shortcuts using the gateway connection:

| Lakehouse path | S3 target |
| --- | --- |
| `Files/staging` | `/staging` |
| `Tables/bronze` | `/bronze` |
| `Tables/silver` | `/silver` |
| `Tables/gold` | `/gold` |

The layer shortcuts are **schema shortcuts**, so they can discover Delta tables created under each target. Confirm
that the layer schemas are empty before the first run. The explicit `Files/staging` name is a readability exception
for this demo.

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
  --ca-bundle C:\path\to\public-ca.pem
```

Use the actual Lakehouse name, and pass `--bucket` or `--secret-name` if you chose different demo names. By default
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
Make changes locally and rebind before publishing them. The import and binding flow has **not yet been verified from
a clean deployment**.

Run the cells in order. Refresh the Lakehouse tree as the notebook creates the five Delta tables. Independently
inspect MinIO to verify that the Delta logs and Parquet files are really present in the corresponding bucket
prefixes. Normal runs refuse populated or partial output; changing an execution ID does not bypass this guard.

## Reset for another take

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

After reset, refresh the Lakehouse and independently confirm that the three schema shortcuts expose no tables
before rerunning the notebook. The helper does not run the notebook, change shortcuts, start compute or verify
Fabric metadata.

## Costs and cleanup

VMs, disks, network services, Fabric capacity and Key Vault can incur charges. This repo currently supplies no
automated deployment or teardown. Stop/deallocate or remove only resources that you created for this demo; do not
delete a shared capacity, workspace, bucket or key. Follow your organization's retention requirements and retain
any required backups.

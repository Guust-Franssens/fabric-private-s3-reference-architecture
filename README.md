# Fabric private S3 medallion demo

Read private S3 data with a OneLake shortcut, process it with Fabric Spark, and write Bronze, Silver and Gold Delta
tables back to S3. The example uses synthetic inventory data and no custom wheel.

<p align="center">
  <a href="docs/architecture.png">
    <img src="docs/architecture.svg" alt="Fabric and private S3 architecture: OneLake reads MinIO through an on-premises data gateway, and a Spark notebook writes Delta tables back through a managed private endpoint and Private Link Service" width="100%">
  </a>
</p>

> **Status:** A dedicated two-VM Azure lab ran the notebook, reset the generated outputs and ran it again. All five
> Delta tables were independently read through the gateway-backed shortcuts. The deployment needed manual setup and
> recovery, so it is not a verified hands-off recipe. Both VMs run in Azure; this simulates, but does not prove,
> a physical on-premises deployment.
> Do not run a confirmed deployment yet; the current-state deployment checks are still under review.

## The two paths

The lab uses one Windows VM for the on-premises data gateway and a separate TCP forwarder, plus a second VM
for MinIO. The important distinction is **how each path reaches S3**:

1. **Read:** OneLake shortcut → on-premises data gateway → S3-compatible MinIO.
2. **Write:** Spark notebook → managed private endpoint → Private Link Service → Standard Load Balancer →
   TCP forwarder → MinIO.

The S3 shortcuts in this demo are read-only. Writeback uses the notebook's bounded, driver-side Delta-rs client;
it does **not** go through the shortcut or the gateway. The diagram above is editable in
[SVG](docs/architecture.svg), with a [high-resolution PNG](docs/architecture.png) and an
[Excalidraw schematic](docs/architecture.excalidraw); [architecture notes](docs/architecture.md) explain
the current and planned deployments, including the Direct Connect preview alternative.

## What to show

The dedicated `fabric-inventory-demo` bucket has four root prefixes:

```text
staging/    two synthetic inventory CSV files
bronze/     br_inventory_stock
silver/     sl_inventory, audit_inventory_rejected
gold/       gd_agg_inventory_site, gd_fct_replenishment
```

In the schema-enabled Lakehouse, `Files/staging` reads the CSVs and three schema shortcuts target `bronze/`,
`silver/` and `gold/`. The notebook creates the Delta tables in S3. Discovery through these gateway-backed
S3-compatible schema shortcuts was verified in the Azure lab.
For the supplied snapshot, expect 146 raw/Bronze rows, 144 clean Silver rows, one rejected row, one removed
duplicate, six site summaries and seven proposals totaling 373 units.

## Getting started

This is not a one-click deployment. Experimental helpers can plan and create a dedicated Azure lab and Fabric
workspace and configure MinIO, but gateway registration, endpoint approval and shortcuts still require manual setup.
For a new disposable lab, the experimental current-state workflow checks the network boundary without signed
audit evidence. It does not prove resource history or prevent changes between checks.
See [setup and replay](docs/setup.md) for prerequisites, confirmation gates and the scoped reset procedure.

To prepare the synthetic source files locally:

```powershell
uv sync --locked --python 3.11 --group dev
New-Item -ItemType Directory -Force data\generated
uv run python scripts\build_inventory_raw_dumps.py --source-json data\inventory\source_snapshot.json --output-dir data\generated\inventory
```

If your network requires a trusted package mirror, use the [mirror install steps](docs/setup.md#install-through-a-trusted-package-mirror)
to retain the public lockfile and verify package hashes.

The MinIO setup helper can upload the two generated CSV files to `staging/`; if uploading manually, omit the
local manifest. The output directory must not already exist. The local binder creates an ignored notebook copy
with your Lakehouse, Environment, Key Vault reference and public CA certificate:

```powershell
uv run python -m scripts.bind_notebook --help
```

It does not embed credentials or change Fabric. Publish the bound copy only after configuring the prerequisites.

## Boundaries

- Fabric processes the data and may cache it. This demo does not establish that data never leaves S3, or prove
  regulatory compliance.
- The two-VM lab was rehearsed with manual setup and recovery; this does not prove unattended deployment or
  connectivity to a physical on-premises server. Local tests do not replace an environment-specific rehearsal.
- Customer-managed keys and a Power BI report are not implemented as part of this demo.
- VM compute, disks, networking, Key Vault and Fabric capacity can incur charges. Stopping a VM does not remove every
  billable resource. Deployment requires `--confirm --exclusive-lab`; cleanup is manual.

## Local checks

```powershell
uv run ruff format --check .
uv run ruff check .
uv run pylint scripts tests
uv run pytest
```

The notebook tests use a small SQLite/CSV adapter with real local Delta-rs files. They are not a Spark, S3 or
network integration test. [MIT license](LICENSE).

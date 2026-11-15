# Fabric private S3 medallion demo

Read private S3 data with a OneLake shortcut, process it with Fabric Spark, and write Bronze, Silver and Gold Delta
tables back to S3. The example uses synthetic inventory data and no custom wheel.

> **Status:** The notebook is adapted from a working single-VM demonstration. The two-VM topology below is the
> proposed next lab, not yet deployed or verified. Infrastructure as code and a clean-room deployment are still to
> come. Both lab VMs run in Azure; this simulates, but does not prove, a physical on-premises deployment.

## The two paths

The planned lab uses one Windows VM for the on-premises data gateway and a separate TCP forwarder, plus a second VM
for MinIO. The important distinction is **how each path reaches S3**:

1. **Read:** OneLake shortcut → on-premises data gateway → S3-compatible MinIO.
2. **Write:** Spark notebook → managed private endpoint → Private Link Service → Standard Load Balancer →
   TCP forwarder → MinIO.

The S3 shortcuts in this demo are read-only. Writeback uses the notebook's bounded, driver-side Delta-rs client;
it does **not** go through the shortcut or the gateway. The diagram is editable in
[Excalidraw](docs/architecture.excalidraw); [architecture notes](docs/architecture.md) explain the current and
planned deployments, including the Direct Connect preview alternative.

![Proposed Fabric and private S3 architecture](docs/architecture.svg)

## What to show

The dedicated `fabric-inventory-demo` bucket has four root prefixes:

```text
staging/    two synthetic inventory CSV files
bronze/     br_inventory_stock
silver/     sl_inventory, audit_inventory_rejected
gold/       gd_agg_inventory_site, gd_fct_replenishment
```

In the schema-enabled Lakehouse, `Files/staging` reads the CSVs and three schema shortcuts point at `bronze/`,
`silver/` and `gold/`. The notebook creates the Delta tables in S3, where the schema shortcuts can discover them.
For the supplied snapshot, expect 146 raw/Bronze rows, 144 clean Silver rows, one rejected row, one removed
duplicate, six site summaries and seven proposals totaling 373 units.

## Getting started

This is not a one-click deployment. You need an existing Fabric capacity, a workspace, Azure networking and an
S3-compatible HTTPS endpoint. The planned VM lab, gateway, Private Link and Fabric items must currently be set up
manually. See [setup and replay](docs/setup.md) for the complete prerequisites and the scoped reset procedure.

To prepare the synthetic source files locally:

```powershell
uv sync --locked --python 3.11 --group dev
New-Item -ItemType Directory -Force data\generated
uv run python scripts\build_inventory_raw_dumps.py --source-json data\inventory\source_snapshot.json --output-dir data\generated\inventory
```

Upload only the two generated CSV files to `staging/`, not the local manifest. The output directory must not
already exist. The local binder creates an ignored notebook copy with your Lakehouse, Environment, Key Vault
reference and public CA certificate:

```powershell
uv run python -m scripts.bind_notebook --help
```

It does not embed credentials or change Fabric. Publish the bound copy only after configuring the prerequisites.

## Boundaries

- Fabric processes the data and may cache it. This demo does not establish that data never leaves S3, or prove
  regulatory compliance.
- The two-VM architecture, notebook binding and reset helper in this repository have **not** been verified together
  in a fresh Fabric deployment. The local tests do not replace that end-to-end check.
- Customer-managed keys and a Power BI report are not implemented as part of this demo.
- VM compute, disks, networking, Key Vault and Fabric capacity can incur charges. Stopping a VM does not remove every
  billable resource. Nothing in this repo automatically creates or starts cloud resources.

## Local checks

```powershell
uv run ruff format --check .
uv run ruff check .
uv run pylint scripts tests
uv run pytest
```

The notebook tests use a small SQLite/CSV adapter with real local Delta-rs files. They are not a Spark, S3 or
network integration test. [MIT license](LICENSE).

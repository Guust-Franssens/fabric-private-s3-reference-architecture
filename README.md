# Fabric private S3 medallion demo

This project contains the rehearsed Delta v1 baseline and v2, which uses Apache Polaris as an Iceberg REST catalog.
Both use synthetic inventory data, Fabric Spark and a private S3-compatible store.

<p align="center">
  <a href="docs/architecture.png">
    <img src="docs/architecture.svg" alt="V2 architecture: Fabric Spark writes Iceberg data to private MinIO and commits catalog metadata through Polaris; OneLake shortcuts read the storage path independently" width="100%">
  </a>
</p>

> **Status:** The tagged `v1.0.0` Delta baseline was rehearsed in a dedicated two-VM Azure lab, including reset,
> replay and independent reads of its five Delta tables. Polaris/Iceberg v2 passed the same acceptance in a
> dedicated two-VM Azure lab: the Fabric notebook committed all five Iceberg tables through Polaris using only
> Polaris-vended MinIO STS credentials; OneLake table shortcuts and the SQL analytics endpoint returned the same
> rows; and reset, replay and a Polaris restart preserved the expected results. Gateway, connection and shortcut
> setup remained manual. The two VMs run in Azure, which does not prove connectivity to a physical on-premises system.

## Version boundary and data paths

The `v1.0.0` tag preserves the Delta implementation. This branch contains v2; it does not switch between
Delta and Iceberg at runtime. The editable architecture diagrams show the v2 design.

V2 uses a Windows VM for the on-premises data gateway and a separate TCP forwarder, plus a Linux VM
running MinIO, Polaris and private PostgreSQL. The data and catalog paths are distinct:

1. **Write data:** Fabric Spark/PyIceberg → managed private endpoint → Private Link Service → load balancer →
   TCP forwarder → MinIO on port `9000`, using short-lived S3 credentials that Polaris vends through MinIO STS.
   The notebook holds no static S3 key and reads the raw CSVs through the `Files/staging` shortcut.
2. **Commit catalog metadata:** PyIceberg → Polaris REST Catalog on port `8181`; Polaris uses PostgreSQL on the
   private Linux service network. Setting `polaris_fqdn` routes `8181` through the same Private Link Service
   and TCP forwarder in a new, isolated v2 lab.
3. **Read through OneLake:** an Iceberg table shortcut reads the MinIO storage path independently. It does not
   consult Polaris or inherit Polaris authorization.

A disposable Fabric/Azure probe first verified private DNS and hostname-verified TLS to both ports through one
managed private endpoint; the two-VM v2 lab then used that route end to end. The v2 deployment helper requires
`--polaris-route-verified`, in addition to its `--confirm --exclusive-lab` cost and ownership gates.

The v1 Delta writer and its acceptance evidence remain in the `v1.0.0` tag. The v2 design and acceptance boundary
are described in the [development spec](docs/polaris-v2-development-spec.md). The diagram above is editable in
[SVG](docs/architecture.svg), with a [high-resolution PNG](docs/architecture.png) and an
[Excalidraw schematic](docs/architecture.excalidraw); [architecture notes](docs/architecture.md) distinguish
the v1 baseline from the v2 catalog path.

## What to show

The v1 Delta baseline uses the dedicated `fabric-inventory-demo` bucket and these root prefixes:

```text
staging/    two synthetic inventory CSV files
bronze/     br_inventory_stock
silver/     sl_inventory, audit_inventory_rejected
gold/       gd_agg_inventory_site, gd_fct_replenishment
```

In the schema-enabled Lakehouse, `Files/staging` reads the CSVs and three schema shortcuts target `bronze/`,
`silver/` and `gold/`. The notebook creates the Delta tables in S3. Discovery through these gateway-backed S3-compatible schema shortcuts was verified in the Azure lab.
For the supplied snapshot, expect 146 raw/Bronze rows, 144 clean Silver rows, one rejected row, one removed
duplicate, six site summaries and seven proposals totaling 373 units.

V2 keeps its Iceberg objects under the separate `iceberg/` prefix and retains the same five table names and business
results. The v1 Delta prefixes are not a v2 reset target.

**v2.1 reader setup:** use a stable `inventory-reader` access key ID and a password-only Key Vault secret for
the shared gateway connection. Follow the [upgrade and Fabric verification steps](docs/setup.md#v21-key-vault-backed-gateway-reader).
This does not change Polaris credentials or the notebook. The live reference check is separate from v2.0 acceptance.

## Getting started

This is not a one-click deployment. Helpers default to plan-only; billable deployment requires explicit confirmation
and exclusive control of the disposable lab. Gateway registration, endpoint approval and shortcuts require manual
setup. See [setup and replay](docs/setup.md) for prerequisites and confirmation gates, and review the v2 spec for
the Polaris setup, acceptance requirements and observed lab results.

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

- Fabric processes the data and may cache it. OneLake shortcuts read the Iceberg storage path independently and
  do not consult Polaris or inherit catalog authorization. This demo does not establish that data never leaves S3,
  or prove regulatory compliance.
- Both two-VM labs were rehearsed with manual setup and recovery. A physical on-premises deployment remains
  unverified. Local tests do not replace an environment-specific rehearsal.
- Fabric authenticates to Polaris with a Polaris client ID and secret held in Key Vault. Entra ID or Active
  Directory federation for Polaris is not implemented.
- OneLake shows a new Polaris commit after a conversion delay (37 to 87 seconds per table in the lab), so the
  notebook reads stage-to-stage only through Polaris.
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

The notebook tests use a small SQLite/CSV adapter with a real local PyIceberg SQL catalog and local data files.
They are not a Spark, Polaris REST, S3/STS or network integration test. [MIT license](LICENSE).

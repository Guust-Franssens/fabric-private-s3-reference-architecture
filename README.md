# Fabric private S3 medallion demo

One dbt project transforms synthetic inventory data in Microsoft Fabric, with either Spark or a Spark-free Python
notebook running Polars. Both write Apache Iceberg tables to private S3-compatible storage and commit them to
Apache Polaris. OneLake reads the same files through a separate gateway connection.

<p align="center">
  <a href="docs/architecture.png">
    <img src="docs/architecture.png" alt="Target architecture in three steps. Store: private S3 in a self-hosted private network holds the source CSVs, the Iceberg tables and the evidence from every run, with Apache Polaris as the Iceberg catalog and Trino as a fallback. Build and serve: Microsoft Fabric reads the data through read-only OneLake shortcuts, a notebook runs one dbt project on Spark or Polars and writes and commits through a managed private endpoint, and Power BI, an ontology and a data agent serve the results. Ask: Copilot or any AI chat reaches the data only through Fabric MCP, with the user's Entra permissions. Below, a self-hosted governance catalog holds lineage, data quality and a business glossary, next to a panel for your own encryption keys." width="100%">
  </a>
</p>

The drawing shows the target architecture. The lab builds the private storage, Polaris, the dbt notebooks, the
shortcuts, the governance catalog and the Power BI semantic model and report; AI chat through Fabric MCP, the ontology,
the data agent, customer-managed keys and the Trino fallback are not built. The
[architecture notes](docs/architecture.md#architecture-drawings) have three more drawings. Apache Polaris and the
Polaris logo are trademarks of the Apache Software Foundation.

> **v2.2 known limitations:** The existing Fabric notebook wrote all five tables to
> [RustFS 1.1.0](https://github.com/rustfs/rustfs/releases/tag/1.1.0) without changing the connection or
> shortcuts. Resuming RustFS restored SQL reads, and OneLake converted a new Gold snapshot. A full scoped
> reset and unchanged notebook replay on RustFS then passed through OneLake and SQL. Some later
> conversion checks reported `SYSTEM` errors. Rolling back to MinIO restored the files and catalog but
> left the virtual Delta tables pointing at RustFS files. A fresh RustFS deployment has not been run live.
> See the [rehearsal results](docs/setup.md#v22-rehearsal-results) before attempting a switch.

## Two engines, one dbt project

V2.3 runs the Bronze, Silver and Gold transformations as one [dbt](https://docs.getdbt.com/) project (`dbt/`).
Pick the notebook that fits your workload:

- **Spark** (`inventory_nb_000_medallion`, [dbt-spark](https://pypi.org/project/dbt-spark/)): the established
  adapter with the larger community; Spark scales to very large data.
- **Polars** (`inventory_nb_000_medallion_polars`, [dbt-polars](https://pypi.org/project/dbt-polars/)): a Fabric
  Python notebook without a Spark session. It suits small data, cost-sensitive runs, pure Python and simple
  on-premises deployments. The adapter is young (0.7.0).

Both engines produce the same results and publish dbt artifacts plus [OpenLineage](https://openlineage.io/) events
for every run, to the Lakehouse and, since v2.5, to the private S3 storage. Their lineage uses the same dataset names,
so the two graphs merge at the shared raw files. See the
[architecture notes](docs/architecture.md#v23-one-dbt-project-two-engines) for the differences, and
[lineage and data quality](docs/lineage.md) for the graphs and test results.

Each notebook carries the project as an embedded zip, so a run needs no upload step. After editing `dbt/` or
`lineage/inventory_lineage.py`, run `uv run python -m scripts.sync_dbt_payload` to regenerate both notebooks;
`--check` reports a stale notebook, and deploy refuses one.

## Data governance (v2.4)

V2.4 adds data governance as a supporting pillar: **lineage**, **data quality** and a **business glossary**, with the
metadata self-hosted next to RustFS and Polaris so it stays under your control. Fabric still does the compute. The
catalog runs inside the private network, next to the storage; in the lab that is a third VM. It is not an AI context
layer and not a replacement for Microsoft Purview. It answers questions such as "Why are we proposing 373 replenishment
units?" from the catalog alone: the meaning of the number, the rule behind it, where the data comes from and which
checks passed.

This lab implements the pillar with [OpenMetadata](https://open-metadata.org/) 2.1.2; any self-hosted catalog with
these capabilities fits the same place. OpenMetadata has no connector that discovers Iceberg tables in Polaris, so a
small registration script reads them from the private catalog with a read-only principal, and the dbt artifacts add
lineage and test results. [Data governance](docs/governance.md) has the discovery result, the steps, the glossary and
the failing-test demo. Marquez, the v2.3 lineage viewer, is no longer part of the demo; the OpenLineage export remains
as an open output.

## Run evidence on private S3 (v2.5)

V2.5 stores every run's evidence (the dbt artifacts, the OpenLineage events and a `receipt.json` with sizes and
SHA-256 hashes) on the private S3 storage, in one prefix per run:

```text
run-evidence/v1/engine=<spark|polars>/run_date=<YYYY-MM-DD>/execution_id=<id>/
    dbt/manifest.json, dbt/run_results.json, dbt/catalog.json, openlineage/events.json, receipt.json (last)
```

The notebooks still hold no static S3 key. Each run reads an Entra client credential from Key Vault, gets a token and
exchanges it at RustFS's own OpenID STS for put-only credentials on `run-evidence/` that last 15 minutes. The
governance catalog now fetches a run's evidence from S3 and verifies it against the receipt, instead of an operator
staging it by hand. If S3 publication fails, the run fails and keeps its Lakehouse copy. The design, what it protects
and what it does not (the 15-minute cap and write-once are client-side) are in the
[architecture notes](docs/architecture.md#v25-run-evidence-on-private-s3); the steps are in
[setup](docs/setup.md#v25-run-evidence-on-s3).

## Lineage to Power BI (v2.6)

V2.6 extends the lineage from the Gold tables to a Power BI **semantic model in Direct Lake mode** and a one-page
report, both in the Power BI service, and shows them in the same catalog. The demo moment: pick a measure in the report
(for example `Suggested Units`) and follow it in OpenMetadata, column by column, back to the source CSV column.

![The Suggested Units measure traced back to the raw CSV columns](docs/images/powerbi-column-trace.png)

Direct Lake reads the Gold tables through the same gateway-backed Iceberg shortcuts, with no gateway of its own. Three
of the six measures trace all the way to the raw columns; the others stop earlier because of what they compute (a
`count(*)`, a `COUNTROWS`, a ratio of two measures), and the report itself is one object-level hop.
[Lineage to Power BI](docs/powerbi-lineage.md) has the lab result measure by measure, the setup and rollback, and the
design decisions. The on-premises variant (Power BI Report Server) is research only: see
[Power BI Report Server](docs/powerbi-report-server.md).

## Version boundary and data paths

The tags preserve `v1.0.0` (Delta), `v2.0.0` (Iceberg and Polaris) and `v2.1.0` (stable reader with a Key Vault
reference). The [existing-lab runbook](docs/setup.md#switch-an-existing-v21-lab) applies only to a v2.0 lab
upgraded to v2.1, not a fresh v2.1 installation.
Checking out another version does not migrate data. There is no runtime storage-provider switch.

V2 uses a Windows VM for the on-premises data gateway and a separate TCP forwarder, plus a Linux VM
running RustFS, Polaris and private PostgreSQL. The data and catalog paths are distinct:

1. **Write data:** dbt-spark in Fabric Spark, or dbt-polars with PyIceberg in a Fabric Python notebook →
   managed private endpoint → Private Link Service → load balancer → TCP forwarder → RustFS on port `9000`, using
   short-lived S3 credentials that Polaris vends through RustFS STS. The notebooks hold no static S3 key and read
   the raw CSVs through the `Files/staging` shortcut. Each run's evidence goes to `run-evidence/` with separate,
   put-only credentials from RustFS's own STS (see [run evidence](#run-evidence-on-private-s3-v25)).
2. **Commit catalog metadata:** both engines commit through the Polaris REST Catalog on port `8181`; Polaris uses
   PostgreSQL on the private Linux service network. Setting `polaris_fqdn` routes `8181` through the same Private
   Link Service and TCP forwarder in a new, isolated v2 lab.
3. **Read through OneLake:** an Iceberg table shortcut reads the RustFS storage path independently. It does not
   consult Polaris or inherit Polaris authorization.

A disposable Fabric/Azure probe first verified private DNS and hostname-verified TLS to both ports through one
managed private endpoint; the two-VM v2 lab then used that route end to end. The v2 deployment helper requires
`--polaris-route-verified`, in addition to its `--confirm --exclusive-lab` cost and ownership gates.

The v1 Delta writer and its acceptance evidence remain in the `v1.0.0` tag. The original v2 design and MinIO
acceptance record remain in the [`v2.0.0` development spec](https://github.com/Guust-Franssens/fabric-private-s3-reference-architecture/blob/v2.0.0/docs/polaris-v2-development-spec.md). The drawing above is a
[high-resolution PNG](docs/architecture.png) of the editable [SVG](docs/architecture.svg);
[architecture notes](docs/architecture.md) add three more drawings and distinguish
the v1 baseline from the v2 catalog path.

## What to show

The dedicated `fabric-inventory-demo` bucket contains:

```text
staging/            two synthetic inventory CSV files
iceberg/bronze/     br_inventory_stock, br_inventory_stock_polars
iceberg/silver/     sl_inventory, audit_inventory_rejected, and their _polars twins
iceberg/gold/       gd_agg_inventory_site, gd_fct_replenishment, and their _polars twins
run-evidence/v1/    one prefix per run: dbt artifacts, OpenLineage events and receipt.json
```

One schema-enabled Lakehouse exposes `Files/staging` and ten individual Iceberg table shortcuts, five per engine.
For the supplied snapshot, each engine produces 146 raw/Bronze rows, 144 clean Silver rows, one rejected row, one
removed duplicate, six site summaries and seven proposals totaling 373 units. Each run also writes its dbt
artifacts and OpenLineage events under `Files/exports/` in the Lakehouse and under `run-evidence/` on S3.

**Reader:** keep `inventory-reader` and its [password-only Key Vault reference](docs/setup.md#v21-key-vault-backed-gateway-reader).
The same connection serves all eleven shortcuts. Both notebooks use a separate Polaris principal.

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

The RustFS setup helper uploads only the two generated CSV files to `staging/`, not the local manifest.
The output directory must not already exist. The local binder creates an ignored copy of each notebook
with your Lakehouse, Key Vault reference and public CA certificate; the Spark notebook also gets your
Environment. Choose the notebook with `--notebook spark` (the default), `polars` or `all`. The Polars notebook
binds only the Lakehouse, so `--environment-id` is required for `spark` and `all` and refused for `polars`.

```powershell
uv run python -m scripts.bind_notebook --help
```

It does not embed credentials or change Fabric. Publish the bound copy only after configuring the prerequisites.
The lab's private TLS certificates expire; [renew or rotate them](docs/setup.md#renew-or-rotate-tls-certificates)
with `scripts.rotate_tls`. Each step restarts both servers briefly; rebinding both notebooks between steps is
yours to do, and the tool takes your word for it (`--notebooks-trust-ca`).

## Boundaries

- Fabric processes the data and may cache it. OneLake shortcuts read the Iceberg storage path independently and
  do not consult Polaris or inherit catalog authorization. This demo does not establish that data never leaves S3,
  or prove regulatory compliance.
- Both previous two-VM labs were rehearsed with manual setup and recovery. A physical on-premises deployment remains
  unverified. Local tests do not replace an environment-specific rehearsal.
- The network is a single-instance lab design, not a production network: one forwarder that shares the gateway VM,
  open outbound access and no monitoring. [Networking](docs/networking.md) lists the limits the lab chose, the scaling
  numbers, what workspace outbound access protection would break and how to build an enterprise-grade version.
- Fabric authenticates to Polaris with a Polaris client ID and secret held in Key Vault. Entra ID or Active
  Directory federation for Polaris is not implemented.
- The run-evidence writer is a separate Entra app whose client secret (30 days) is also held in Key Vault. The 15-minute
  credential lifetime and the write-once `If-None-Match` header are chosen by the notebook; RustFS enforces neither,
  only the put-only scope. A holder of the secret can write, and overwrite, evidence objects, but not read, list or
  delete them. Bucket versioning is not enabled. Revocation does not recall credentials already issued.
- dbt-polars 0.7.0 writes every Iceberg field as optional, while the Spark tables keep required fields; the same
  data tests run on both. The Polars notebook was rehearsed on the demo's small synthetic data only.
- Each notebook re-reads its five committed tables with a separate PyIceberg client through Polaris, using vended
  credentials, rather than through its own engine. OneLake conversion is asynchronous, and a successful
  conversion log alone does not establish that the current Delta files are readable.
- The architecture drawings show the target design. Customer-managed keys, AI chat through Fabric MCP, the ontology,
  the data agent and a Trino fallback are not implemented as part of this demo. The Power BI report is a one-page proof
  of the lineage, not a reporting product.
- The OpenMetadata catalog (v2.4) documents the data and does not enforce access to it. It does not audit Fabric's
  own metadata or logging, and the Iceberg tables are registered by a script, not discovered automatically. See
  [data governance](docs/governance.md#boundaries).
- VM compute, disks, networking, Key Vault and Fabric capacity can incur charges. Stopping a VM does not remove every
  billable resource. Deployment requires `--confirm --exclusive-lab`; cleanup is manual.

## Local checks

```powershell
uv run ruff format --check .
uv run ruff check .
uv run pylint scripts tests lineage governance infra
uv run pytest
```

The `dbt-toolchain` CI job installs the runtime pins of both notebooks (dbt-spark, dbt-polars with its Iceberg
stack, and openlineage-dbt) in an isolated Python 3.12 environment on Linux and runs the tests marked `toolchain`:
dbt-polars builds of the fixture and of a second snapshot date, dbt-spark parses of both, and the OpenLineage
conversion with the real SQL parser. Locally these tests skip when the packages are missing; set
`INVENTORY_REQUIRE_TOOLCHAIN=1` to make a missing package fail instead.

The toolchain tests also compare the dbt project with lineage fixtures recorded from real notebook runs
(`tests/fixtures/lineage/<engine>/`), down to each model's compiled SQL. After changing a model, a macro or a dbt
pin, run both notebooks in a lab, download each run's `Files/exports/dbt/<engine>/<execution-id>/` folder and
refresh the fixtures with `python -m scripts.refresh_lineage_fixtures <spark|polars> <artifacts-dir>`.

The offline notebook tests use SQLite and a real PyIceberg SQL catalog with local files. The
[opt-in Docker check](docs/setup.md#local-rustfs-compatibility-check) exercises RustFS and Polaris over TLS.
It does not require Fabric capacity. [MIT license](LICENSE).

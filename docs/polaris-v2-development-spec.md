# Apache Polaris v2 development spec

> Historical record of the MinIO-based v2.0 design and lab results. For the current storage runtime and
> upgrade procedure, see [setup and replay](setup.md).

## Purpose

Replace the Delta writer in the next major version of the private S3 demo with Apache Iceberg tables managed by a
self-hosted Apache Polaris catalog. Preserve the existing Delta implementation as the `v1.0.0` baseline. Keep the
demo small, reproducible, and restricted to the existing two-VM Azure lab.

This handoff distinguishes the initial routing probe from the subsequent end-to-end lab results.

## Current repository state

- The annotated `v1.0.0` tag points to `113061203c8ce233893e177f5fe3ced4085682ae`, the Delta baseline.
- V2 is developed on branch `feat/apache-polaris`, based on that tagged commit.
- V2 passed its live acceptance in a dedicated two-VM Azure lab (Windows gateway/forwarder VM, Linux VM with
  MinIO, Polaris 1.9.1 and PostgreSQL). The observed results are recorded in sections 4 to 6 below.
- The gateway install and registration, the S3-compatible connection, the schema folders and the shortcuts were
  created manually in that lab; the helpers do not automate them.
- A clean locked dependency install succeeded using the approved Microsoft package mirror. Direct PyPI artifact
  downloads still fail TLS on this network.

## Keep the design small

- Keep the Windows gateway/forwarder VM and Linux MinIO VM. Do not add a VM or managed database.
- Keep the existing MinIO service and data in place. Add Polaris and PostgreSQL on the Linux VM; PostgreSQL is
  private to the Polaris container network and uses persistent storage.
- Do not add a Delta/Iceberg runtime switch. `v1.0.0` preserves Delta; `v2.0.0` uses Iceberg.
- Preserve the current synthetic data and Bronze, Silver, and Gold transformations. Change the table writer and
  catalog operations, not the business rules.
- Use PyIceberg against the Polaris Iceberg REST Catalog. Fabric writes data files directly to MinIO and commits
  table metadata through Polaris. The read-only shortcut/gateway path is not a write path.
- Prefer Polaris-managed temporary MinIO credentials if the MinIO STS integration passes an explicit test. Do not
  silently fall back to broad static credentials or claim Polaris authorizes a shortcut reader.
- Do not provision resources, start VMs, publish a release, or perform destructive resets during local
  implementation.

## Target connectivity

The existing notebook write path is Fabric managed private endpoint to Azure Private Link Service, load balancer,
Windows TCP forwarder, then MinIO on Linux at port `9000`. The gateway-backed OneLake shortcut is an independent
read path.

The intended v2 writer needs two private service connections:

1. Polaris REST API, hostname `polaris_fqdn`, TLS port `8181`, base URI ending in `/api/catalog`.
2. MinIO S3 API, hostname `s3_fqdn`, TLS port `9000`.

Without `polaris_fqdn`, the template routes only port `9000`. For a new, isolated v2 lab, setting `polaris_fqdn`
adds the `8181` load-balancer rule, probe, scoped NSG rules, and Windows TCP forwarder. Both services use the
same Private Link Service. Do not redeploy the v2 template into the live Delta lab.

Microsoft documents up to 20 `targetFQDNs` per managed private endpoint and shows arbitrary TCP ports through a
PLS-backed endpoint, including JDBC examples on ports 1433 and 1521. The probe below verified that Spark can resolve
and reach both hostnames through one MPE. The [managed private endpoint REST API](https://learn.microsoft.com/en-us/rest/api/fabric/core/managed-private-endpoints)
documents Create, Delete, Get and List operations, not Update. Use a new MPE for an isolated v2 lab. Do not delete and
recreate the live v1 S3 endpoint to change its FQDN list.

### Disposable connectivity experiment

Use a throwaway Azure resource group and Fabric workspace. Do not reuse the live lab's VM, load balancer, PLS,
NSGs, workspace or managed private endpoint.

1. In a separate Azure network, create a Standard internal load balancer with TCP rules and probes for `9000` and
   `8181`, a PLS on that frontend with its own NAT subnet, and one small Linux VM with two trivial TLS test listeners.
   Use test certificates for two test hostnames. Do not deploy MinIO, Polaris or secrets.
2. In a separate Fabric workspace on an active capacity, create one MPE to the test PLS with
   `targetFQDNs: [s3-test.example, polaris-test.example]`, then approve it.
3. From Spark, resolve both names and open TLS connections to each hostname on its port, validating the certificate
   hostname. Pass only if both names resolve privately and both TLS handshakes succeed.
4. Delete the MPE, workspace, Azure resource group and test network. Observe Microsoft's documented wait before
   recreating an MPE to the same resource.

**Result: passed in Sweden Central on Fabric F8.** One Fabric MPE targeted one Azure PLS in a disposable environment.
The Spark notebook job completed only after both hostnames resolved exclusively to private IPv4 addresses and each
reached its intended listener (`9000` or `8181`) with CA and hostname verification and the expected HTTP response.
The probe used a direct Linux backend. It did not exercise the Windows forwarder, MinIO, Polaris, or OneLake.
The disposable MPE, workspace, and Azure resource group were removed and their absence verified.

## Implementation sequence

### 1. Freeze the v2 service contract

Keep the identifiers consistent across infrastructure, setup scripts, notebook, reset, and documentation:

- MinIO remains on port `9000`; Polaris uses port `8181`; PostgreSQL is internal only.
- Polaris exposes its Iceberg REST Catalog at `/api/catalog`.
- Give v2 its own `iceberg/` bucket prefix so reset and replay cannot remove v1 Delta objects.
- Name namespaces by layer (`bronze`, `silver`, `gold`) and retain the five existing table names.
- Store PostgreSQL and Polaris bootstrap/authentication secrets in Key Vault. Fetch them through the existing VM
  managed identity. Never put secrets in Bicep parameters, Compose files, notebook source, command output, or Git.

### 2. Add the Polaris and PostgreSQL services

Add a pinned Polaris deployment and PostgreSQL persistence on the existing Linux VM. Keep MinIO managed by its
current systemd service. Use a private Docker Compose network, a persistent PostgreSQL volume, restart policies, and
health checks. Follow Polaris production configuration for OAuth and a durable JDBC metastore rather than copying
the public quickstart's in-memory or development-only defaults.

Extend first-boot and setup automation only as needed. Provisioning must remain plan-only unless the existing
explicit confirmation flags are supplied. Test service health, catalog/namespace/table creation, MinIO writes, STS
credential vending, and persistence after restarting Polaris and PostgreSQL. Pin versions and document why each
image or library version is selected.

### 3. Extend the private network path

The disposable experiment passed. Deploy the optional Polaris route only in a new, separately approved v2 lab.
The existing S3 listener remains on `9000`, and PostgreSQL stays unreachable from Fabric. The Fabric deployment
helper requires `--polaris-route-verified` as well as `--confirm --exclusive-lab`. Verify the real two-VM route
before running the medallion notebook.

### 4. Adapt and test the Fabric writer

Keep Spark SQL and the existing transformation cells. Replace the Delta-rs persistence/readback path with
PyIceberg catalog operations and PyArrow table writes. Retrieve only the Polaris principal from the existing Key
Vault pattern; hold it in memory and never display it. The notebook holds no static S3 key: the S3 endpoint and
region are notebook parameters (`S3_ENDPOINT`, `S3_REGION`), and every table write and read uses the short-lived
credentials that Polaris vends through MinIO STS. After each create or load, the notebook checks that the table
FileIO carries vended `s3.access-key-id`, `s3.secret-access-key` and `s3.session-token`, and refuses to continue
otherwise. Raw CSVs stay on the read-only `Files/staging` OneLake shortcut; reads between Bronze, Silver and Gold
go through Polaris. The before-run check asks Polaris that the `bronze`, `silver` and `gold` namespaces hold no
tables; it does not list S3. The receipt records each table's Polaris snapshot ID, row count and metadata location
(`polaris_commits`).

The local implementation writes two distinct snapshots per table, starting with one Gold table and extending the
same path to all five tables. Local tests verify exact schema, row content, snapshot history and stale-writer
failure behavior. This does not establish Fabric-to-Polaris connectivity or live Polaris behavior. After the
disposable route experiment and a separately approved live run, verify the same results through Fabric and an
independent Polaris-aware reader:

- 146 Bronze rows
- 144 Silver rows
- 1 rejected row and 1 duplicate removed
- 6 site summaries
- 7 replenishment proposals totaling 373 units

**Observed in the Azure lab:** Fabric runs `721aeb78` and `ca8eff5b` (the second after a reset) produced exactly
these counts through Polaris-vended STS credentials; the vended-credential check passed for every table. After a
Polaris container restart, Polaris still returned all five tables with the replay's metadata files. Dropping with
purge as the root principal needs `CATALOG_MANAGE_CONTENT` on the `catalog_admin` catalog role; Polaris refused
it otherwise (HTTP 403), so the bootstrap grants it.

### 5. Verify OneLake interoperability as a separate read path

Use an Iceberg **table shortcut** to the individual table directory, placed under the appropriate schema in the
schema-enabled Lakehouse. Do not assume the existing layer-level schema shortcuts work for Iceberg. Verify the
shortcut and SQL analytics endpoint after table creation and after the second commit, comparing actual rows with
the Polaris-aware reader. Use the existing `inventory-s3-reader` gateway identity; its v2 policy grants read-only
access to `iceberg/`, independently of Polaris's storage identity and authorization. The tagged v1 policy remains
unchanged. Record conversion latency and any unsupported table features.

The notebook's final section performs this check without failing the ETL. For each of the five table shortcuts it
polls `_delta_log/latest_conversion_log.txt` against one shared `ONELAKE_TIMEOUT_SECONDS` deadline (default 180)
until `Latest Metadata` names the metadata file of the snapshot Polaris committed, then compares the Delta view's
row count with the Polaris count. Each table reports `passed`, `timeout`, `conversion_failed`, `row_mismatch`,
`missing_shortcut` or `check_error` and the observed delay; the receipt carries the result as `onelake_interop`.
Microsoft documents only the failure layout of that log. The success format below comes from the live run.

**Observed in the Azure lab (run `ca8eff5b`, after reset and replay):** a successful log contains `Status: Succeeded`
and `Latest Metadata: <file>.metadata.json`, which the parser accepts. All five tables passed with matching row
counts; the delay from Polaris commit to OneLake showing that snapshot was 37 to 87 seconds, with tables converted
roughly 20 seconds apart. The converted Delta tables declare the `deletionVectors` reader feature, so older
`deltalake` Python readers refuse them even though no deletion vectors exist; Spark reads them normally.
Table shortcuts can only be created once their `iceberg/<layer>/<table>` folder exists, so create them after the
first commit (the first run then reports `missing_shortcut`). They survive a Polaris purge and pick up the replay.

Microsoft documents Iceberg V2 table virtualization to Delta metadata in OneLake and a conversion delay of 5 seconds
to 2 minutes. Treat the observed committed snapshot, not table discovery alone, as the acceptance check. A shortcut
reads the storage path independently; it does not consult Polaris or inherit Polaris permissions. Do not describe
this as catalog mirroring or native Polaris federation.

### 6. Make reset, replay, and documentation safe

Extend reset to target only the fixed v2 catalog tables and their `iceberg/` objects. Retrieve the `inventory-s3-reset`
credentials from Key Vault through the VM managed identity and use them only for bucket-versioning and orphan-object
preflight. The reset identity may list `iceberg/` but cannot read or mutate those objects. Polaris performs catalog
purge through its separate storage identity. Preserve `staging/`, all v1 Delta paths, and unknown objects. Require
explicit `--confirm` for deletion and show a useful plan by default. Exercise reset, replay, and persistence without
sharing a bucket prefix with v1.

**Observed in the Azure lab:** the confirmed reset cleared the five catalog entries and their fixed Iceberg
paths. The existing shortcuts survived, and the replay reproduced the counts in section 4. The SQL analytics
endpoint needed a metadata refresh before it listed all five tables. Its row counts matched, and the seven
replenishment proposals totaled 373 units.

Update README, setup instructions, and the editable architecture source to explain the version boundary, distinct
catalog and data paths, prerequisites, manual steps, verified results, and known limitations. Do not publish a
`v2.0.0` tag until the Fabric write and OneLake read acceptance checks pass. If either is unsupported, leave v2
experimental and document the limitation.

## Parallel work with subagents

The service contract and deployment gates are locked. Infrastructure and notebook workstreams have been integrated
into the current branch; keep their file ownership boundaries when making remaining fixes.

### Workstream A: infrastructure and Linux services

Own only:

- `infra/main.bicep`, `infra/minio-cloud-init.yaml`, `infra/lab.example.json`
- `infra/configure_gateway.ps1` and new Polaris Compose/startup files under `infra/`
- `infra/minio/*` policies and bootstrap code needed for the new prefix or STS setup
- `scripts/deploy_lab.py`, `scripts/setup_minio.py`, `scripts/provision_minio.py`
- Their directly related deployment, gateway, and MinIO bootstrap tests

Deliver a plan-only deployment path, pinned service setup, private routing changes, secret handling, and offline
tests. Do not edit the notebook, Fabric Environment, reset helper, README, or architecture documentation.

### Workstream B: PyIceberg notebook and local contracts

Own only:

- `fabric/notebooks/inventory_nb_000_medallion.ipynb`
- `fabric/environments/inventory_env_medallion/**`
- `pyproject.toml` and `uv.lock` only if a pinned local PyIceberg test dependency is needed
- `tests/inventory_medallion/**` and directly related notebook tests

Deliver the PyIceberg writer, strict readback/commit checks, unchanged business transformations, and focused tests.
Do not edit infrastructure, deployment scripts, reset code, README, or architecture documentation.

### Lead integration work

After both workstreams agree on the service contract, the lead owns:

- `scripts/deploy_fabric.py` and `scripts/reset_demo.py`
- Any integration tests for those scripts
- README, setup guide, architecture notes, and architecture diagram source
- Merging the isolated worktrees, resolving interfaces, running the full validation suite, and documenting gaps

Do not parallelize these integration files with either workstream. Once the final diff is ready, use one blind
independent review against the issue and diff only. Ask the reviewer to run controlled experiments, mutation-test
the new tests, and check that the change removed failures rather than moving them. Reproduce any finding before
changing code.

## Validation and release gates

Run the relevant existing tests and checks after integration:

```powershell
uv run ruff format --check .
uv run ruff check .
uv run pylint scripts tests
uv run pytest
bicep build --file infra\main.bicep
```

### Latest local verification

- Ruff, Pylint, Pytest and the MinIO Go helper tests passed. The main Bicep template compiled.
- The Compose JSON, Excalidraw schematic and architecture SVG parsed successfully. Polaris and PostgreSQL
  ran on the Linux lab VM, not in a local Docker environment.

The Spark probe established private DNS and TLS only. The dedicated two-VM lab subsequently demonstrated
the end-to-end results in sections 4 to 6. Neither test used a physical on-premises network.
Keep all billable actions behind the existing `--confirm --exclusive-lab` gate and obtain explicit approval before
running them.

## References

- [Issue #1](https://github.com/Guust-Franssens/fabric-private-s3-reference-architecture/issues/1)
- [Apache Polaris 1.9.1 production configuration](https://polaris.apache.org/releases/1.9.1/configuration/configuring-polaris-for-production/)
- [Apache Polaris S3-compatible storage](https://polaris.apache.org/guides/s3-compatible/)
- [OneLake Iceberg table virtualization](https://learn.microsoft.com/en-us/fabric/onelake/onelake-iceberg-tables)

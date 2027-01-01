# Self-hosted data governance (v2.4)

V2.4 adds data governance as a supporting pillar of the architecture. What matters is what it provides, and where the
metadata lives:

- **Lineage:** from the raw files through Bronze and Silver to Gold, for both engines and every run.
- **Data quality:** every dbt test with its latest result; a failing test raises a tracked incident.
- **Business glossary:** terms with owners and a domain, linked to the tables and columns they define.
- **Metadata in your control:** the catalog runs on your own infrastructure, next to Polaris and the storage. It holds
  definitions, lineage and test results, never the data.

Together they answer questions such as *"Why are we proposing 373 replenishment units?"* without reading the pipeline
code. In this lab the catalog is [OpenMetadata](https://open-metadata.org/) 2.1.2; any catalog that provides these
capabilities and can be self-hosted fits the same place in the architecture.

The [architecture drawings](architecture.md#architecture-drawings), which show the target architecture, place the
catalog inside your private network, next to the storage and Polaris; in the lab it is **VM 3** in the self-hosted
infrastructure. It reads Polaris with a read-only principal and ingests the run evidence (the dbt artifacts) that every
notebook run publishes.

The positioning, in short:

- **It is data governance.** Lineage, data quality, glossary terms, owners and domains. It is not an "AI context layer".
- **It is not a Microsoft Purview replacement.** Purview covers the Fabric estate; this layer documents the data that
  stays on your own infrastructure. The two can coexist.
- **Fabric still does the compute.** The cloud runs the transformations and the advanced analytics; the metadata stays
  with the data.
- **One catalog instead of two tools.** Marquez, which v2.3 used to show OpenLineage graphs, is dropped: one catalog
  covers lineage, data quality and the glossary, so there is one thing to host. The OpenLineage export is kept as an
  open-standard output for any other consumer (see [lineage and data quality](lineage.md)).

```mermaid
flowchart LR
    subgraph Fabric
        N["dbt notebooks<br/>(Spark or Polars)"]
    end
    subgraph Private["Self-hosted infrastructure, private network"]
        P["VM 2: Polaris REST catalog<br/>+ RustFS (Iceberg files)"]
        E["run-evidence/ on RustFS:<br/>dbt artifacts + receipt"]
        subgraph OM["VM 3: governance catalog (OpenMetadata in this lab, no public address)"]
            R["register: tables, raw files"]
            D["dbt ingestion: lineage, tests, results"]
            G["glossary, owners, domain"]
            UI["web UI on loopback"]
        end
    end
    N -- "Iceberg data and commits" --> P
    N -- "put-only run evidence" --> E
    P -- "read-only reader: table list and schemas" --> R
    E -- "read-only reader: fetch and verify" --> D
    R --> UI
    D --> UI
    G --> UI
    UI -. "Bastion tunnel" .-> Operator
```

## Can OpenMetadata discover the Iceberg tables from Polaris?

This was the first milestone, and the answer is **not directly**. A probe on the OpenMetadata VM showed that:

- **The private path works.** The VM resolves the Polaris and S3 names, trusts the lab's private CA, gets an OAuth token
  from Polaris and lists the `bronze`, `silver` and `gold` namespaces and all ten Iceberg v2 tables.
- **OpenMetadata 2.1.2 has no connector for it.** The ingestion image has 62 database service types and none is Iceberg,
  Iceberg REST or Polaris. An Iceberg connector existed up to OpenMetadata 1.9 and was removed in 2.0.

So the demo uses the first of the options below, and keeps the second as a documented, unverified alternative:

1. **Registration script (the default, built and tested).** `governance register` reads the table list and schemas from
   Polaris with a read-only principal and creates the matching entities in OpenMetadata through its REST API. It is
   idempotent. Discovery is therefore explicit, not automatic: run it again after the tables change.
2. **Trino (optional, not built here).** [Trino](https://trino.io/) can read the Iceberg tables through Polaris, and
   OpenMetadata has a Trino connector, so a Trino service would give real discovery. Trino also fits the continuity
   story of this architecture: a Trino cluster on your own infrastructure can query, and where required hold, the
   data if Fabric is unavailable. For a high-security customer it may hold the sensitive data anyway; for most customers
   it is only a recommended fallback for continuity and is not used day to day. Trino needs the Polaris realm
   header, OAuth2, vended credentials and a JVM truststore for the private CA. That is documented upstream for Polaris
   and RustFS, but it was **not built or verified in this lab**, so v2.4 does not ship a profile for it.

## What the catalog holds

After the tasks below ran, `governance check` reports (it exits with an error when anything is missing):

```json
{"task": "check", "tables": 10, "tests": {"per_engine": {"spark": 8, "polars": 8}, "statuses": {"Success": 16}}, "problems": []}
```

| Piece | Where it comes from |
|---|---|
| 10 Iceberg tables (five per engine) with their columns | `register`, from Polaris |
| The two raw CSV files, shared by both engines, as containers | `register` |
| Raw → Bronze → Silver → Gold lineage for both engines | `register` (raw → Bronze) and `dbt` (the rest). Table level for both engines; column level was followed for the Spark chain in v2.6 |
| 16 data quality test cases (eight per engine) with results | `dbt`, from `run_results.json` |
| Team `inventory-planning`, domain `Inventory` | `glossary` |
| Glossary `InventoryGlossary`: 10 terms linked to their columns and tables | `glossary` |

The dbt project carries no descriptions, so the governance layer owns the descriptions, owners and terms. The notebooks
and their payload did not change. The glossary definitions mirror the dbt SQL; a test fails if they drift.

![Lineage of the Spark engine, from the raw files to Gold](images/governance-lineage.png)

### Lineage continues to Power BI (v2.6)

Since v2.6 the lineage does not stop at Gold. A Power BI semantic model in Direct Lake mode and a one-page report sit
on the two Spark Gold tables, and the catalog's Power BI connector ingests them, so one measure in the report can be
followed in OpenMetadata back to a column of the raw CSV file:

![The Suggested Units measure traced back to the raw CSV columns](images/powerbi-column-trace.png)

The trace for the **Suggested Units** card (373) reads, right to left: metric `Suggested Units` ← model column
`gd_fct_replenishment.suggested_units` ← Gold `suggested_units` ← Silver and Bronze `on_hand_units` and
`target_stock_units` ← those two columns in both raw files. Open the metric, its *Lineage* tab, raise the upstream
depth in the gear to 8, choose *Layers* → *Column* and click the model column.

Be exact about what this shows. Three of the six measures (`Suggested Units`, `Proposed Units`, `At Risk Pairs`) reach
the raw columns. `Inventory Pairs` is `count(*)` in Gold, so its chain is table level below the Gold column.
`Replenishment Proposals` (`COUNTROWS`) and `At Risk Share` (a ratio of two measures) read no source column, so they
stop at the model. The report itself is one object-level hop (model → report). The
[Power BI lineage guide](powerbi-lineage.md) has the per-measure table, the walkthrough and the setup.

![The replenishment table with its owner, domain and description; its suggested_units column carries two glossary terms](images/governance-table.png)

![The glossary term "Suggested replenishment units": definition, owner, related terms and linked assets](images/governance-glossary-term.png)

## The demo question

`governance explain` answers *"Why are we proposing 373 replenishment units?"* from the catalog alone. This is its
output against the lab:

```text
Why are we proposing 373 replenishment units?  (engine: spark)

1. What the number means
- Proposed units (owner: Inventory Planning): The sum of the suggested units of a site's at-risk pairs. Across all sites it is the total number of replenishment units the demo proposes (373 for the supplied fixture).
- Suggested replenishment units (owner: Inventory Planning): Units to order for one at-risk pair: `greatest(target_stock_units - on_hand_units, 0)`, so never negative. It is a rule-based proposal from the demo data, not an order and not a forecast.
- At-risk pair (owner: Inventory Planning): A site and product pair whose on-hand units are below its reorder point. Every at-risk pair becomes exactly one proposal row in the replenishment fact table.
- Reorder point (owner: Inventory Planning): The stock level below which a site and product needs replenishment: `daily_demand_units * lead_time_days + safety_stock_units`. Computed in Gold (reorder_point_units); a pair is at risk when its on-hand units are below it.

2. Where it is calculated
inventory_lakehouse.inventory.gold.gd_fct_replenishment (owner: Inventory Planning, domain: Inventory)
Gold: one row per at-risk site and product pair with the suggested replenishment units. This is the table behind the proposed-units total. Written by dbt on Spark (Fabric notebook).

dbt model models/gold/gd_fct_replenishment.sql:
    {{ inventory_model_config() }}
    select snapshot_date_id, snapshot_date, site_id, product_id, on_hand_units,
           daily_demand_units * lead_time_days + safety_stock_units as reorder_point_units,
           target_stock_units, greatest(target_stock_units - on_hand_units, 0) as suggested_units,
           '{{ inventory_execution_id() }}' as execution_id,
           {{ timestamp_literal(modules.datetime.datetime.now(modules.pytz.utc).isoformat()) }} as written_at
    from {{ ref('sl_inventory') }}
    where on_hand_units < daily_demand_units * lead_time_days + safety_stock_units

3. Where the data comes from (downstream first)
gold.gd_fct_replenishment
  <- silver.sl_inventory
    <- bronze.br_inventory_stock
      <- inventory_object_storage.staging.inventory_stock_20260901_000000_001
      <- inventory_object_storage.staging.inventory_stock_20260901_000000_002

4. What was checked (latest dbt run)
- gold.gd_fct_replenishment.suggested_units: not_null_gd_fct_replenishment_suggested_units -> Success
- silver.sl_inventory.on_hand_units: not_null_sl_inventory_on_hand_units -> Success
- bronze.br_inventory_stock._source_file: not_null_br_inventory_stock__source_file -> Success
- bronze.br_inventory_stock: complete_inventory -> Success
- bronze.br_inventory_stock: fixture_totals -> Success

5. What this does not tell you
- OpenMetadata stores definitions, lineage and test results, not the data itself, so it cannot show the number.
- For the supplied fixture the dbt test fixture_totals reconciles the proposal count and the total units; for any other snapshot that test is disabled.
- Passing tests show the pipeline's checks passed. They do not show the rule is the right business decision: it is a simple reorder-point rule on demo data, not a forecast.
- The catalog documents and links the data; it does not enforce who can read it. Access stays with the storage.
```

The 373 comes from the data (the sum of the suggested units of the seven proposals, which the `fixture_totals` test asserts for the
supplied fixture), not from OpenMetadata. The catalog explains the meaning, the rule, the origin and the checks.
`--engine polars` explains the Polars twin and `--units` changes the number in the question.

## Data quality: a failing run, then recovery

A passing run is a weak demo, so `scripts/build_demo_artifacts.py --broken` creates a genuinely failing one. It
copies the fixture to a scratch folder, changes one quantity (the first row's `on_hand_units` in the first file, one of
the two exact duplicates, so it becomes a *conflicting* duplicate) and runs a real local `dbt build` with dbt-polars. Exactly
`complete_inventory` and `fixture_totals` fail and six tests pass. Nothing in the lab, the notebooks or the committed
fixture is changed; the failing run is a deliberate scratch fixture, not an incident that happened in the lab.

Ingesting that run gives the failing test cases a history. In the lab, the Polars `fixture_totals` test case went from
Success to Failed (`Got 1 result, configured to fail if != 0`) and, after a clean run was ingested, back to Success.
While the run was failing, OpenMetadata opened an incident for each failing test and assigned it. This is the Polars
Bronze table in that state: two failed test cases with their incidents, and the passing `not_null` test.

![Data quality of the Polars Bronze table during the failing run: two failed test cases with assigned incidents](images/governance-data-quality-failing.png)

One behaviour to know: OpenMetadata keys a test result by the dbt run's timestamp. Re-ingesting the *old* passing
artifacts after the failing run therefore did not recover the test cases. A new passing run (a new timestamp) did.
In practice, rerun the pipeline and ingest its artifacts.

## Run it

The lab is the one from [setup and replay](setup.md). Everything below is a plan until you add `--confirm`, and
`status`, `check` and `explain` are read-only. The commands add a new VM with its NIC and NSG, one temporary NSG rule on
the storage VM's NSG (it lets the OpenMetadata VM reach Polaris on `8181` and RustFS on `9000`), one read-only
Polaris principal and, since v2.5, a copy of the `inventory-reader` S3 credential on the new VM, and they start or
deallocate the storage VM. They do not touch Fabric capacity, the gateway VM, Key Vault or any other rule, and every
change has a matching rollback command (see [Costs and cleanup](#costs-and-cleanup)). The run evidence the catalog
ingests is written by the notebooks (see [setup](setup.md#v25-run-evidence-on-s3)), so the notebooks must have run
since that setup.

1. **Configure and deploy.** Copy `infra/openmetadata-lab.example.json` to `.cache/om/lab.json` (ignored by git), fill
   in the existing lab's non-secret identifiers and create an SSH key
   (`ssh-keygen -t rsa -b 4096 -f .cache/om/om-lab-rsa`). Then, in order:

   ```powershell
   az login
   uv run python -m scripts.openmetadata_lab status                      # read-only
   uv run python -m scripts.openmetadata_lab storage-vm start --confirm  # only if the storage VM is deallocated
   uv run python -m scripts.openmetadata_lab deploy --confirm            # VM, NIC and NSG; no public address
   uv run python -m scripts.openmetadata_lab nsg-rule add --confirm
   uv run python -m scripts.openmetadata_lab reader create --confirm     # read-only Polaris principal + S3 reader credential
   uv run python -m scripts.openmetadata_lab probe --confirm             # optional: repeats the discovery test
   ```

   The reader command also stages the `inventory-reader` S3 credential on VM 3 (`/etc/inventory-openmetadata/s3-reader.json`,
   root-only). The storage VM's managed identity reads the secret from Key Vault, seals it to a one-time key that VM 3
   made, and VM 3 decrypts it, so the secret never appears in a command line or log.

   The first start pulls several gigabytes of images and takes a while. The stack (OpenMetadata 2.1.2, MySQL,
   Elasticsearch and an ingestion container, every image pinned by digest) starts by itself at every boot. Only the web
   UI is published, and only on the VM's loopback address.

2. **Make sure the evidence is on S3.** Each notebook run stores its dbt artifacts (`manifest.json`,
   `run_results.json`, `catalog.json`), its OpenLineage events and a `receipt.json` under `run-evidence/` on the private
   storage, after the [v2.5 setup](setup.md#v25-run-evidence-on-s3). Run each notebook once if you have not. Without a
   lab run at hand you can still build artifacts locally in an environment with the CI `dbt-toolchain` packages and
   ingest them from a folder (see the `--artifacts-root` option in step 4):

   ```powershell
   <dbt-toolchain-python> -m scripts.build_demo_artifacts   # writes .cache/om/artifacts/dbt/{spark,polars}/
   ```

   The Polars artifacts come from a real local `dbt build` of the fixture. The Spark manifest comes from `dbt compile`
   (a local machine cannot run the Spark build) and is paired with the captured `run_results.json` of the lab's
   real Spark run; the script checks that their node IDs match.

3. **Open the Bastion tunnel** to the OpenMetadata VM and leave it running:

   ```powershell
   az network bastion tunnel --name <bastion> --resource-group <group> --target-resource-id <inventory-om-id> --resource-port 22 --port 22022
   ```

4. **Run the tasks.** Each copies the `governance/` package (and, for a local artifact folder, that folder) to the VM,
   runs it in the ingestion container and removes it again. The OpenMetadata admin password, the Polaris reader
   credential and the S3 reader credential are read on the VM and never leave it.

   ```powershell
   uv run python -m scripts.om_govern register --confirm
   uv run python -m scripts.om_govern dbt spark --confirm      # the latest ingestible run on S3
   uv run python -m scripts.om_govern dbt polars --confirm
   uv run python -m scripts.om_govern glossary --confirm
   uv run python -m scripts.om_govern check          # exit code 1 when something is missing
   uv run python -m scripts.om_govern explain
   ```

   `dbt <engine>` lists `run-evidence/v1/engine=<engine>/` with the reader identity and picks the newest
   **ingestible** run: one whose `receipt.json` lists both `dbt/manifest.json` and `dbt/run_results.json`. Newer runs
   that are not ingestible (typically a build that failed before dbt produced a manifest) are skipped and listed under
   `skipped_runs` in the output, with their status and the reason; if no run qualifies, the error names each skipped run
   and ends with "Pass --execution-id to name a run explicitly". The command then downloads the run's files, checks
   every size and SHA-256 against the receipt and only then ingests. A mismatch, a receipt that describes another run,
   a malformed receipt among the runs it examines, or an execution ID that appears under two run dates is refused.
   A failed run that did produce both files is ingested, and its `run_status` is shown at the top level of the output so
   it is not mistaken for a passing run. To ingest one specific run, add `--execution-id <id>`; that run keeps its
   precise error if it is not ingestible. To ingest a folder you staged yourself, as in v2.4, add
   `--artifacts-root <folder>` (for example `.cache/om/artifacts`); the folder and S3 paths are never mixed. Every task
   is idempotent: running it again updates and does not duplicate.

5. **Open the UI** by forwarding its port over the same tunnel, then browse to http://localhost:8585 and sign in as
   `admin@open-metadata.org`. The password is in `/etc/inventory-openmetadata/admin-password` on the VM; read it with
   `sudo cat`.

   ```powershell
   ssh -i .cache/om/om-lab-rsa -p 22022 -L 8585:127.0.0.1:8585 -N omadmin@127.0.0.1
   ```

## Boundaries

- **It documents the data; it does not protect it.** The catalog does not enforce who can read the tables. Access stays
  with RustFS, Polaris and the gateway identities.
- **Registration is a snapshot.** Without a connector, new or changed tables appear when you run `register` again.
- **The raw files are containers.** OpenMetadata logs a `Table ... not found` warning for `stock_001` and
  `stock_002` during the dbt ingestion. That is expected: the dbt sources are files, not tables.
- **Singular tests attach to one table.** `complete_inventory` and `fixture_totals` read several tables, but
  OpenMetadata attaches each to the first one (Bronze).
- **Fabric's own metadata was not audited.** There is no OneLake or Fabric Lakehouse connector in OpenMetadata
  2.1.2. Its Power BI connector is used from v2.6 (see [Lineage to Power BI](powerbi-lineage.md)): it ingests the
  semantic model, its measures and the report, and links them to the Gold tables. The lineage here is the dbt pipeline
  plus that Power BI scan, not Fabric's own lineage or logging. The scan needs outbound HTTPS from VM 3 to Microsoft
  Entra and the Power BI API, and a scanner secret on VM 3.
- **Evidence is read with a static reader key.** The catalog fetches evidence with `inventory-reader`, the gateway's
  read-only identity, now also allowed on `run-evidence/`. It cannot write. The evidence's integrity rests on the
  receipt's hashes, which detect corruption and a partial run, not an attacker who can rewrite a file and its receipt
  (see the [limits of the write path](architecture.md#v25-run-evidence-on-private-s3)). The S3 reader credential is a
  copy of the gateway's secret and stays on VM 3 until `reader delete`.
- **Lab-grade hosting.** One OpenMetadata node with a local admin password and no SSO, backups or high availability.
- **The failing run is a scratch fixture** (see above), and the Spark `run_results.json` is the captured result of a real lab
  run, not a new one.

## Costs and cleanup

The OpenMetadata VM (`Standard_D4s_v5`, Sweden Central) is roughly €0.19 per hour while it runs, plus a 64 GB disk.
The storage VM also has to run while OpenMetadata reads Polaris. Fabric capacity and Bastion, if you keep them, bill
separately. Check current prices before you leave the lab running.

```powershell
uv run python -m scripts.openmetadata_lab nsg-rule remove --confirm
uv run python -m scripts.openmetadata_lab reader delete --confirm   # the Polaris principal and both reader files on VM 3
uv run python -m scripts.openmetadata_lab teardown --confirm   # VM, NIC, NSG and OS disk, only if they carry the v2.4 tag
uv run python -m scripts.openmetadata_lab storage-vm stop --confirm   # deallocates the storage VM
```

Deleting the VM deletes the catalog with it; rebuild it with the tasks above. Do not delete resources of the original
lab (gateway VM, Key Vault, the shared network).

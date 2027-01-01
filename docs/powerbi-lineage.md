# Lineage to Power BI (v2.6)

This version extends the lineage from the Gold tables to a Power BI **semantic model in Direct Lake mode** and a
report, both in the Power BI service, and shows them in the self-hosted OpenMetadata catalog. The showcase is a column
trace: pick one measure in the report and follow it back to the source CSV column.

> **Status.** Built, deployed and checked in the lab. Direct Lake over the private S3 shortcuts **works**, the report
> renders in the Power BI service, and the column trace runs from a report measure back to the raw CSV column for three
> of the six measures. Three measures stop earlier, for reasons that are properties of the measures themselves; the
> [per-measure table](#what-the-lab-run-showed) says exactly where. Statements marked **[verified]** were seen in the
> lab run or read in the OpenMetadata 2.1.2 source.
>
> The on-premises variant (Power BI Report Server) is research only: see
> [`powerbi-report-server.md`](powerbi-report-server.md).

![The Suggested Units measure traced back through the model column, Gold, Silver and Bronze to the raw CSV columns](images/powerbi-column-trace.png)

*One measure, followed in OpenMetadata to the source: metric `Suggested Units`, model column
`gd_fct_replenishment.suggested_units`, Gold `suggested_units`, Silver and Bronze `on_hand_units` and
`target_stock_units`, and both raw CSV files. The highlighted rows are the column path.*

## What was built

| Piece | Where | Notes |
|---|---|---|
| Direct Lake semantic model `inventory_sm_replenishment` | `fabric/semantic-models/inventory_sm_replenishment.SemanticModel/` | TMDL. Two tables, the Spark Gold tables, with their exact Gold names and columns. Six measures. |
| Report `inventory_rpt_replenishment` | `fabric/reports/` | One page: four cards, a bar chart and a table over the two Gold tables (see [Report](#report)). |
| Scanner identity | `scripts/powerbi_identity.py` | Entra app, security group and three tenant settings. Plan by default. |
| Model and report deploy | `scripts/deploy_powerbi.py` | Deploy, refresh, DAX query, status, rollback. Plan by default. |
| Connector runner and column audit | `infra/powerbi_ingest.py`, `scripts/om_powerbi.py` | Runs the OpenMetadata `powerbi` connector in the ingestion container and walks the column lineage. |
| Tests | `tests/test_powerbi_*.py`, `tests/test_deploy_powerbi.py`, `tests/test_om_powerbi.py` | Pure logic and the REST/ssh call shapes. No tenant or lab access. |

## Design decisions and why

**Model tables and columns keep the exact Gold names.** **[verified]** in the OpenMetadata 2.1.2 source.

- The Power BI connector builds the table to data model edge from the scan's model table **name** only. It looks for
  `*.*.*.<model table>` and ignores the scan's `source[].schemaName`
  ([issue #39643](https://github.com/open-metadata/OpenMetadata/issues/39643)). The fix,
  [#39644](https://github.com/open-metadata/OpenMetadata/pull/39644), is on `main` and **not** in the 2.1.2 release.
- Column lineage for that edge resolves each model column name, case-insensitively, against the OpenMetadata table.
  A renamed column has no match and is silently dropped.
- So friendly names live only in the report (per-visual display names and titles). Display folders and descriptions in
  the model are fine.

**Only the Spark Gold tables are modelled.** The `_polars` twins have distinct names (`gd_*_polars`), so a name match
cannot hit the wrong table, but adding them would double the model without showing anything new.

**No relationship between the two tables.** They have different grains (one row per site and product, one row per
site). Each visual reads one table.

**The measures use table-qualified DAX** (`SUM(gd_fct_replenishment[suggested_units])`). **[verified]** The connector
builds a measure's column lineage only from table-qualified references, and only for visible measures, with both
*Include Data Models* and *Include Metrics* on.

**Source and target workspaces are independent.** The model reads its tables from
`https://onelake.dfs.fabric.microsoft.com/<source workspace>/<source lakehouse>`; the deploy config has
`source_workspace_id`, `source_lakehouse_id` and an optional `target_workspace_id` (default: the source workspace).
Moving the model and report to another workspace later is a config change; nothing live moves. Consequences if you
split them: the model's identity needs read access to the source lakehouse, the connector's `projectFilterPattern`
follows the **target** workspace, and the report's connection points at the model in the target workspace.

## The column chain, hop by hop

```text
source CSV column
  -> Bronze column           governance/register.py  (link_raw_to_bronze)        [verified]
  -> Silver column           OpenMetadata dbt ingestion, from the compiled SQL   [verified]
  -> Gold column             OpenMetadata dbt ingestion, from the compiled SQL   [verified]
  -> model column            Power BI connector, table -> data model edge        [verified]
  -> measure (Metric)        Power BI connector, data model -> metric edge       [verified]
  -> report (Dashboard)      Power BI connector, object level only               [verified limitation]
```

| Hop | What supplies it | Status |
|---|---|---|
| CSV column to Bronze column | `register.link_raw_to_bronze` emits column lineage (source "Manual"). | **[verified]** Seen in the lab run: each raw file's columns link to the Bronze column. |
| Bronze to Silver to Gold | OpenMetadata's dbt ingestion parses each model's compiled SQL as `create table ... as <SQL>`. | **[verified]** Column lineage exists out of the box. v2.4 only showed it at **table level**; the column edges were there all along. |
| Gold column to model column | Connector: `table.columns` of the scan, matched by name. | **[verified]** Works with the exact Gold names. |
| Model column to measure | Connector: one Metric per visible measure, edge from the model columns its DAX reads. | **[verified]** For measures whose DAX has a table-qualified column reference; see the [per-measure table](#what-the-lab-run-showed). |
| Model to report to pages | Connector: model to dashboard, report pages as charts. | **[verified]** object level only. Visuals are not modelled. |

### Offline experiment: will Bronze to Silver to Gold give column lineage?

Run before the lab, in a scratch environment with `openmetadata-ingestion==2.1.2.0`, calling the same `LineageParser`
the dbt processor calls, on the compiled SQL in `tests/fixtures/lineage/`. Dialect for our `CustomDatabase` service:
**ANSI**.

| Model | Parsed cleanly | Column pairs | Result |
|---|---|---|---|
| Spark `gd_fct_replenishment` | yes | 11 | Correct. `suggested_units` comes from `on_hand_units` and `target_stock_units`. |
| Spark `sl_inventory` | no (SqlGlot) | 23 | Column pairs still produced by the fallback parser, plus a spurious `0l` pseudo-column. |
| Spark `gd_agg_inventory_site` | no (SqlGlot) | 22 | Same, plus `*` and `0l` pseudo-columns. |
| Polars (all three models) | yes | 15, 11, 17 | Correct. |

Why the Spark parse fails: SqlGlot under ANSI rejects the Spark `0L` literal in
`coalesce(..., raise_error(...), 0L)`. The connector falls back to another parser, which produces the real column
pairs and a few names that do not exist (`0l`, `*`). OpenMetadata resolves each column name against the real table.

**Lab result.** The worry did not materialise for the columns we trace. In the lab, `Suggested Units`, `Proposed
Units` and `At Risk Pairs` all reach the raw CSV columns through the Spark Silver and Gold tables, so the
fallback parser's real pairs were enough. The extra `0l` and `*` names were not looked for in the catalog, so this
does not claim they are absent; it claims they did not break the three chains.

The conditional fallback module that this experiment planned for (push column edges through the OpenMetadata
lineage API when the dbt ingestion gives none) was **not needed** and is not built. The experiment used
`collate-sqllineage` 2.1.7 where the 2.1.2 pin is 2.1.11, which is why it could only predict, not settle, the result.

## Limits that stay true

- **The report hop is object level only:** model to report to pages (charts). Visuals are not entities, so the trace
  ends at the report, not at a chart element. The Suggested Units card is followed through its measure, not through
  the card.
- **Into the model, only table-level lineage is certain in the scan.** The scan has no `sourceColumn`; column lineage
  depends on name matching (above).
- **A measure needs table-qualified DAX.** `SUM([suggested_units])` or a hidden measure gives no column lineage.
  `COUNTROWS(table)` reads no column, and a ratio of two measures reads none directly, so neither traces to a source
  column (see the table below). Those are properties of the measures, not defects in the lineage.
- **A Gold column that is not a plain column stops the chain there.** `inventory_pairs` is `count(*)`, so it has no
  source column: the trace continues at table level only, to `sl_inventory`.
- **Direct Lake shortcut tables** match by table name in 2.1.2, so a renamed model table gets no lineage at all.
- **Scanner scope.** The admin scanner API is tenant-wide metadata, including DAX. The dedicated app has no Power BI
  API permission; the tenant settings that let it call the read-only admin APIs are scoped to a dedicated security
  group, the secret is short-lived, and the connector's `projectFilterPattern` limits what is ingested to the demo
  workspace.
- **Freshness.** Lineage comes from a scan, so a new model or report appears after the next ingestion run. Whether
  the Direct Lake model reframes by itself after a notebook run on these shortcut tables was **not tested**; if the
  numbers look stale after a run, refresh the model with `deploy_powerbi refresh --confirm`.

## Report

One page, built as PBIR in `fabric/reports/inventory_rpt_replenishment.Report/` with the `powerbi-report-cli`
workflow (planning, design, authoring). The approved spec is `fabric/reports/_brief/report-spec.md`. The report is
bound to the model by path in the repository and rewritten to a connection to the deployed model by
`scripts/deploy_powerbi.py`.

| Visual | Reads | Accent |
|---|---|---|
| Card | `gd_fct_replenishment[Suggested Units]` | blue |
| Card | `gd_agg_inventory_site[Proposed Units]` | green |
| Card | `gd_agg_inventory_site[At Risk Pairs]` | vermillion |
| Card | `gd_agg_inventory_site[At Risk Share]` | purple |
| Bar chart, highest first | `gd_agg_inventory_site[site_name]` by `[Proposed Units]` | green |
| Table, largest order first | six `gd_fct_replenishment` columns, ending at `suggested_units` | none |

- **Friendly names are in the report only:** per-visual projection display names (for example `suggested_units` shown
  as "Suggested order") and visual titles. The model keeps the Gold names, so column lineage holds.
- **No slicers and no cross-filtering.** The two tables have different grains and are deliberately not related, so
  every visual pair is set to `NoFilter` rather than letting a click filter only half the page.
- **Checked without Power BI Desktop:** `powerbi-report-author validate` reports 0 errors and 0 warnings, and
  `tests/test_powerbi_defs.py` pins every field a visual reads to a column or measure that exists in the model, pins
  that display names never collide with model names, and checks that the seven visuals fit the 1920 x 1080 page
  without overlap.
- **Rendered in the service, not in Desktop.** Power BI Desktop could not run here (the CLI found no
  `PBIDesktop.exe`, and a local TMDL model cannot load Direct Lake data in Desktop anyway), so the Desktop screenshot
  review is **blocked**. The review ran on the service host instead: `powerbi-report-author preview --host service`
  renders the local PBIR against the deployed model's live data. Every visual rendered with data and all four card
  values match the DAX results (`Suggested Units` 373, `Proposed Units` 373, `At Risk Pairs` 7, `At Risk Share` 4.9%).
  A capture taken while a visual is still loading shows it faint or empty; retake it rather than reading it as a fault.
  The filter pane is visible in the preview and is not part of the screenshot below.

![The report rendered in the Power BI service against the Direct Lake model](images/powerbi-report.png)

## Runbook

Everything writes nothing unless `--confirm` is given; every script prints its plan first and stops (exit code 2)
when it finds a same-named object it did not create. State and configuration live under `.cache\v26\` (git-ignored);
`om_powerbi` reads the governance VM's `lab.json` and `known_hosts` from `.cache\om\` (also git-ignored).

```powershell
# 1. Scanner identity: app, group, three tenant settings
uv run --no-sync python -m scripts.powerbi_identity plan
uv run --no-sync python -m scripts.powerbi_identity apply --confirm

# 2. Model and report. plan and deploy read the config (source/target workspace and lakehouse IDs);
#    refresh, query, status and rollback work from the recorded deploy state.
uv run --no-sync python -m scripts.deploy_powerbi plan --config .cache\v26\powerbi.json
uv run --no-sync python -m scripts.deploy_powerbi deploy --config .cache\v26\powerbi.json --confirm
uv run --no-sync python -m scripts.deploy_powerbi refresh --confirm
uv run --no-sync python -m scripts.deploy_powerbi query --dax "EVALUATE { [Suggested Units] }"

# 3. OpenMetadata (open the Bastion tunnel first, as for scripts.om_govern)
uv run --no-sync python -m scripts.om_powerbi secret --confirm
uv run --no-sync python -m scripts.om_powerbi ingest --workspace-name "<workspace>" --confirm
uv run --no-sync python -m scripts.om_powerbi trace --metric "Suggested Units"

# Roll back, newest first. deploy_powerbi and powerbi_identity remove only what their state files record;
# om_powerbi cleanup records nothing and instead deletes the service only after a live ownership check.
uv run --no-sync python -m scripts.om_powerbi cleanup --confirm
uv run --no-sync python -m scripts.deploy_powerbi rollback --confirm
uv run --no-sync python -m scripts.powerbi_identity rollback --confirm
```

How the scripts stay inside their own changes:

- **Ownership, not names.** Each created object carries an ownership marker in its description and its ID is recorded
  in the state file. Rollback deletes by recorded ID, and only after a live read proves the marker. A same-named object
  that is not ours stops the run. `om_powerbi cleanup` has no record: it deletes the OpenMetadata service only if its
  `connection.clientId` equals the scanner's client ID read from the VM's secret file. A failed cleanup keeps that file
  so the step can be retried; it is removed after a successful one.
- **A rollback is persisted step by step**, and once nothing is recorded any workspace can be the next target.
- **Tenant settings are merged, not replaced.** The settings API replaces the group list, so the script reads the
  current list, appends our group, writes it back and reads it again. Rollback removes only our group from the
  **current** list and stops with a drift report if anyone else changed the setting since (`--accept-drift` overrides
  after reading it).
- **No blind retry.** A `pending` marker is written before each create, and a 202 long-running operation is polled,
  never re-posted.
- **The secret is never stored locally.** `om_powerbi secret` creates a short-lived secret and streams it over ssh
  stdin into a root-only file on the VM; it never appears in a command line or log.
- **The write-capable admin API setting is not touched.** The group is added only to the three read-only settings
  (`AllowServicePrincipalsUseReadAdminAPIs`, `AdminApisIncludeDetailedMetadata`, `AdminApisIncludeExpressions`). The
  existing groups, which also hold the write admin API setting, are untouched.

## Lab check

The lab check was gated: it started only when the coordinator reported the lab free. The user approved writes 1–7
below. The VMs were started for the run and deallocated afterwards.

- **Catalog VM.** v2.5 had rebuilt the governance catalog VM; it was reused, not redeployed (write 5 was a no-op).
- **The tenant objects and Fabric items stay** (the demo is left ready). Rollback was not run on success; it remains
  the way out of a failed or abandoned run.
- **If Direct Lake had failed, the run would have stopped** with the exact error. The fallback was not pre-approved.
  It was not needed.

| # | Write | Approved | Applied | Rollback |
|---|---|---|---|---|
| 1 | Entra app `inventory-om-powerbi-scanner`, no API permissions, no admin consent | yes | yes | delete the app by recorded ID, after the marker check; its secrets go with it |
| 2 | Short-lived client secret (7 days), streamed to the VM | yes | yes | no separate step: the secret is deleted with the app (only its key ID and expiry are recorded); `om_powerbi cleanup` removes the VM file once the service is gone |
| 3 | Security group containing the app's service principal | yes | yes | delete the service principal and the group by recorded ID, after the marker check |
| 4 | Add that group to the three read-only settings | yes | yes | remove only our group from the current list, after a drift check |
| 5 | OpenMetadata VM, only if absent | yes (reuse expected) | no-op, reused | the existing lab teardown, only for a VM this run deployed |
| 6 | Fabric items `inventory_sm_replenishment` and `inventory_rpt_replenishment`; stop on a name collision | yes | yes | delete by recorded ID after the marker check |
| 7 | OpenMetadata service `inventory_powerbi` | yes | yes | delete that service only, after checking it is wired to our app |

The steps, in order: read-only state check (workspace, capacity, VM, egress from the VM to the Microsoft login and
Power BI endpoints, `msal` in the ingestion container, tenant settings, existing Gold edges in OpenMetadata) → deploy
→ Direct Lake go/no-go → identity → ingestion → column audit → screenshots. Verified live after the identity step: our
group was appended to the three read-only settings with the existing groups kept, and the write admin API setting was
left untouched.

### What the lab run showed

**Go/no-go: Direct Lake over these shortcuts passed.** **[verified]** The Gold tables are shortcuts in the lakehouse
that point at gateway-backed S3-compatible Iceberg tables, which OneLake presents as Delta
([Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview) documents Direct
Lake over shortcuts). The model refreshed, and DAX returned the values the docs already show for these tables
(`Suggested Units` 373, `Proposed Units` 373, `Replenishment Proposals` 7). The model is Direct Lake on OneLake (its
table partitions use the `AzureStorage.DataLake` expression), so there is no DirectQuery fallback in play and the
alternative of Direct Lake on the SQL analytics endpoint was not needed.

| Acceptance criterion | Result |
|---|---|
| 1. The model answers a DAX query in Direct Lake | **Passed.** |
| 2. Model columns show upstream column lineage to both Gold tables | **Passed.** `gd_fct_replenishment` columns (Suggested Units) and `gd_agg_inventory_site` columns (Proposed Units, At Risk Pairs) each carry column edges into the model. |
| 3. At least one measure (Metric) shows lineage from its model columns | **Passed.** Each traced measure has exactly one model-column edge carrying column lineage. |
| 4. Full chain from the CSV column, or the exact hop where it breaks | **Passed for three measures; the other three break as shown below.** |
| 5. Screenshots of the chosen measure's column lineage | Done (this page). |

The scan returned 1 of 1 workspaces, 20 records and 0 errors. Measure by measure, as `om_powerbi trace` reports it:

| Measure | DAX reads | Traces to the raw CSV column? | Where it stops |
|---|---|---|---|
| `Suggested Units` | `gd_fct_replenishment[suggested_units]` | **Yes** | Through Silver `on_hand_units` and `target_stock_units`, Bronze, and both raw files. |
| `Proposed Units` | `gd_agg_inventory_site[proposed_units]` | **Yes** | Through Silver `daily_demand_units`, `lead_time_days`, `on_hand_units`, `safety_stock_units`, `target_stock_units`. |
| `At Risk Pairs` | `gd_agg_inventory_site[at_risk_pairs]` | **Yes** | Through the same Silver columns except `target_stock_units`. |
| `Inventory Pairs` | `gd_agg_inventory_site[inventory_pairs]` | **No, table level from the Gold column down** | Gold `inventory_pairs` is `count(*)`, so it has no source column; the lineage continues at table level to `sl_inventory`. |
| `Replenishment Proposals` | `COUNTROWS(gd_fct_replenishment)` | **No, stops at the model** | The measure reads no column. The trace reports the data model's table-level edges from both Gold tables, which is the model's, not this measure's. |
| `At Risk Share` | `DIVIDE([At Risk Pairs], [Inventory Pairs])` | **No, stops at the model** | The measure reads only other measures, so the connector gives object-level metric to metric edges from the two and nothing at column level. |

What the lab run found that the design had not predicted:

- **`fab` fails intermittently on the local side.** `fab` 1.8.0 sometimes raises "AuthenticationFailed ... Azure CLI is
  not installed or not logged in" before any request is sent (2 of 12 probes). It broke the report create twice.
  `FabricCli._run_fab` now retries only that exact local error (5 attempts, growing pause); a service rejection comes
  back as an HTTP status and is never retried, so a retry cannot duplicate a create. The deploy's `pending` marker
  still protects the rest: after any failure, read live that the item does not exist before clearing it.
- **`dbServicePrefixes` goes under `sourceConfig.config.lineageInformation`** in 2.1.2, not beside
  `includeDataModels`. The first ingestion failed on that placement (the schemas forbid extra keys). The config is
  fixed and `tests/test_powerbi_ingest.py` pins the 2.1.2 field names so a misplaced key fails a test.
- **Two small UI facts for the demo.** The orange marker on the Gold, Silver and Bronze nodes is OpenMetadata's dbt
  badge, not a warning. The column layer is under *Layers* (Data Asset Level, Column) and the default upstream depth of 2
  must be raised to show the whole chain.

## Trace a number back to its source column

The demo moment: a number in the report, followed in OpenMetadata to the column of the raw CSV file it came from.
Every hop below was followed in the lab; the one place the column chain does not exist is called out.

1. **In the report**, pick the **Suggested Units** card (373). It reads the model measure `Suggested Units`,
   `SUM(gd_fct_replenishment[suggested_units])`.
2. **In OpenMetadata** open *Metrics* and then **Suggested Units** (service `inventory_powerbi`), tab *Lineage*. At the
   default data-asset level it shows the two Gold tables feeding the data model `inventory_sm_replenishment`, which
   feeds the metric.
3. **Switch to column level.** Open the gear (*Lineage Config*) and raise *Upstream Depth* to 8, then *Layers* →
   *Column*. Click the model column `gd_fct_replenishment.suggested_units`: the path from the metric back to the source
   is highlighted (the screenshot at the top of this page).
4. **Read the path from right to left.** Metric `Suggested Units` ← model column `gd_fct_replenishment.suggested_units`
   ← Gold `gd_fct_replenishment.suggested_units` ← Silver `sl_inventory.on_hand_units` and
   `sl_inventory.target_stock_units` ← Bronze `br_inventory_stock` (same names) ← the columns of both raw CSV files
   (`inventory_stock_20260901_000000_001` and `_002`).
5. **Or from the command line**, which prints the same walk and exits non-zero if any branch stops short:
   `python -m scripts.om_powerbi trace --metric "Suggested Units"`. `Proposed Units` and `At Risk Pairs` trace the same
   way (through more Silver columns); `Inventory Pairs`, `Replenishment Proposals` and `At Risk Share` stop earlier, as
   the [per-measure table](#what-the-lab-run-showed) shows.

The report itself is a single object-level hop. Open the dashboard `inventory_rpt_replenishment` and its lineage shows
the model feeding it:

![Object-level lineage from Silver to the two Gold tables, the Direct Lake model and the report](images/powerbi-report-lineage.png)

This is **object level**: table to model to report. The chain from a *column* ends at the measure; the report's visuals
are not separate lineage entities, so there is no column path from a chart to a source column, only from the measure a
chart reads.

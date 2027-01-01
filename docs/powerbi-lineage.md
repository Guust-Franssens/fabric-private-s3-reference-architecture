# Lineage to Power BI (v2.6)

This version extends the lineage from the Gold tables to a Power BI **semantic model in Direct Lake mode** and a
report, both in the Power BI service, and shows them in the self-hosted OpenMetadata catalog. The showcase is a column
trace: pick one measure in the report and follow it back to the source CSV column.

> **Status.** The semantic model, the report, the scripts, their tests and the offline lineage experiment are done.
> Nothing has run in the lab yet. Every statement below is tagged **[verified]** (read in the source or run offline),
> **[expected]** (follows from the source, not seen running) or **[unproven]** (needs the lab). The lab results
> replace the tags in [Lab acceptance](#lab-acceptance) when the lab check has run.
>
> The on-premises variant (Power BI Report Server) is research only: see
> [`powerbi-report-server.md`](powerbi-report-server.md).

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
  -> Bronze column           governance/register.py  (link_raw_to_bronze)        [expected]
  -> Silver column           OpenMetadata dbt ingestion, from the compiled SQL   [unproven]
  -> Gold column             OpenMetadata dbt ingestion, from the compiled SQL   [unproven]
  -> model column            Power BI connector, table -> data model edge        [expected]
  -> measure (Metric)        Power BI connector, data model -> metric edge       [expected]
  -> report (Dashboard)      Power BI connector, object level only               [verified limitation]
```

| Hop | What supplies it | Status |
|---|---|---|
| CSV column to Bronze column | `register.link_raw_to_bronze` already emits column lineage (source "Manual"). | **[expected]** Rendering in the UI has not been checked. |
| Bronze to Silver to Gold | OpenMetadata's dbt ingestion parses each model's compiled SQL as `create table ... as <SQL>`. | **[unproven]** See the offline experiment below. v2.4 only showed **table-level** lineage here. |
| Gold column to model column | Connector: `table.columns` of the scan, matched by name. | **[expected]** Needs the exact names. |
| Model column to measure | Connector: one Metric per visible measure, edge from the model columns its DAX reads. | **[expected]** |
| Model to report to pages | Connector: model to dashboard, report pages as charts. | **[verified]** object level only. Visuals are not modelled. |

### Offline experiment: will Bronze to Silver to Gold give column lineage?

Run in a scratch environment with `openmetadata-ingestion==2.1.2.0`, calling the same `LineageParser` the dbt
processor calls, on the compiled SQL in `tests/fixtures/lineage/`. Dialect for our `CustomDatabase` service: **ANSI**.

| Model | Parsed cleanly | Column pairs | Result |
|---|---|---|---|
| Spark `gd_fct_replenishment` | yes | 11 | Correct. `suggested_units` comes from `on_hand_units` and `target_stock_units`. |
| Spark `sl_inventory` | no (SqlGlot) | 23 | Column pairs still produced by the fallback parser, plus a spurious `0l` pseudo-column. |
| Spark `gd_agg_inventory_site` | no (SqlGlot) | 22 | Same, plus `*` and `0l` pseudo-columns. |
| Polars (all three models) | yes | 15, 11, 17 | Correct. |

Why the Spark parse fails: SqlGlot under ANSI rejects the Spark `0L` literal in
`coalesce(..., raise_error(...), 0L)`. The connector falls back to another parser, which produces the real column
pairs and a few names that do not exist (`0l`, `*`). OpenMetadata resolves each column name against the real table, so
those extras should be dropped. **[unproven]**

Caveats on this experiment, so nobody over-reads it:

- It used `collate-sqllineage` 2.1.7. The OpenMetadata 2.1.2 pin is 2.1.11, which the package mirror does not serve.
- It proves the parser output, not how OpenMetadata resolves and merges those edges with the existing table-level dbt
  edges. That needs the lab.
- If the lab shows no column edges between Bronze, Silver and Gold, the fallback is a small module that pushes the
  column edges through the OpenMetadata lineage API from the compiled SQL or from the OpenLineage column facets we
  already capture. About 150 lines plus tests; it would be built after v2.5 merges because it sits next to
  `governance/`.

## Limits that stay true

- **The report hop is object level only:** model to report to pages (charts). Visuals are not entities, so the trace
  ends at the report, not at a chart element.
- **Into the model, only table-level lineage is certain in the scan.** The scan has no `sourceColumn`; column lineage
  depends on name matching (above).
- **A measure needs table-qualified DAX.** `SUM([suggested_units])` or a hidden measure gives no column lineage.
- **Direct Lake shortcut tables** match by table name in 2.1.2, so a renamed model table gets no lineage at all.
- **Scanner scope.** The admin scanner API is tenant-wide metadata, including DAX. The dedicated app has no Power BI
  API permission; the tenant settings that let it call the read-only admin APIs are scoped to a dedicated security
  group, the secret is short-lived, and the connector's `projectFilterPattern` limits what is ingested to the demo
  workspace.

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
- **Not yet rendered.** The skill's Desktop screenshot review could not run here (`PBIDesktop.exe` was not found by
  the CLI, and a local TMDL model cannot load Direct Lake data in Desktop anyway). The first real render is the
  service preview in the lab phase, against the deployed model; fix anything it shows before the screenshots in the
  walkthrough are taken.

## Runbook

Everything writes nothing unless `--confirm` is given; every script prints its plan first and stops (exit code 2)
when it finds a same-named object it did not create. State and configuration live under `.cache\v26\` (git-ignored).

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

# Roll back, newest first (each removes only what our state file records)
uv run --no-sync python -m scripts.om_powerbi cleanup --confirm
uv run --no-sync python -m scripts.deploy_powerbi rollback --confirm
uv run --no-sync python -m scripts.powerbi_identity rollback --confirm
```

How the scripts stay inside their own changes:

- **Ownership, not names.** Each created object carries an ownership marker in its description and its ID is recorded
  in the state file. Rollback deletes by recorded ID, and only after a live read proves the marker. A same-named object
  that is not ours stops the run.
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

## Lab check plan

Gated. It starts only when the coordinator reports the lab free. The user approved writes 1–7 below; nothing runs
before that signal, and only read-only checks that start no VM are allowed until then.

- **Catalog VM.** v2.5 is rebuilding the governance catalog VM with the v2.4 setup and will deallocate all three lab
  VMs when it finishes. Expect that VM to exist: reuse it, do not deploy another, and start it and the storage and
  gateway VMs when the check begins. The lab baseline in this repository alone has no OpenMetadata VM, so the
  read-only state check confirms it is present before anything else.
- **After acceptance the tenant objects and Fabric items stay** (the demo is left ready). Rollback is not run on
  success; it remains the way out of a failed or abandoned run.
- **If Direct Lake fails, stop.** Report the exact error. The fallback below is *not* pre-approved.

| # | Write | Approved | Rollback |
|---|---|---|---|
| 1 | Entra app `inventory-om-powerbi-scanner`, no API permissions, no admin consent | yes | delete the app by recorded ID |
| 2 | Short-lived client secret, streamed to the VM | yes | delete the credential by key ID; remove the VM file |
| 3 | Security group containing the app's service principal | yes | delete the group by recorded ID |
| 4 | Add that group to the three read-only settings | yes | remove only our group from the current list, after a drift check |
| 5 | OpenMetadata VM, only if absent | yes (reuse expected) | the existing lab teardown, only for a VM this run deployed |
| 6 | Fabric items `inventory_sm_replenishment` and `inventory_rpt_replenishment`; stop on a name collision | yes | delete by recorded ID after the marker check |
| 7 | OpenMetadata service `inventory_powerbi` | yes | delete that service only, after checking it is wired to our app |

Steps: read-only state check (workspace, VM, egress from the VM to the Microsoft login and Power BI endpoints,
`msal` in the ingestion container, tenant settings, existing Gold edges in OpenMetadata) → identity → deploy → Direct
Lake go/no-go → ingestion → column audit → screenshots.

### Go/no-go: Direct Lake over these shortcuts

**[unproven]** The Gold tables are shortcuts in the lakehouse that point at gateway-backed S3-compatible Iceberg
tables, which OneLake presents as Delta. Microsoft documents Direct Lake over items whose OneLake storage resolves to
valid Delta tables "either natively or through shortcuts"
([Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview)); whether that
holds for these shortcuts is what the lab check decides. Also unknown: whether the model reframes by itself after a
notebook run on shortcut tables, or needs a refresh step.

If Direct Lake on OneLake fails, **stop and report the exact error**. The user has not pre-approved a fallback. The
candidate, to be proposed for approval rather than started, is Direct Lake on the SQL analytics endpoint (which already
reads these shortcuts, with DirectQuery fallback). The scan shape is the same for both, so the lineage is expected to
behave the same. "Not feasible" is a valid outcome.

### Lab acceptance

1. The model answers a DAX query in Direct Lake (or the exact error, with the run stopped before any fallback).
2. Model columns show upstream column lineage to both Gold tables.
3. At least one measure (Metric) shows lineage from its model columns.
4. The full chain source CSV column → Bronze → Silver → Gold → model column → measure, **or the exact hop where it
   breaks**. `om_powerbi trace` prints each hop and exits non-zero if any branch stops at a table-level-only hop or
   has no upstream, naming where.
5. One or two OpenMetadata screenshots of the column lineage of the chosen measure.

## Trace a number back to its source column

*Skeleton; the screenshots and the values are filled in from the lab run. If a hop is table-level only, this section
says so instead of implying column lineage.*

1. In the report, pick the **Suggested Units** card. It reads the model measure `Suggested Units`
   (`SUM(gd_fct_replenishment[suggested_units])`).
2. In OpenMetadata open the Power BI service `inventory_powerbi`, the data model `inventory_sm_replenishment` and its
   metric **Suggested Units**. The lineage tab shows the model column `suggested_units` feeding the metric.
3. Follow the model column to the Gold table `gd_fct_replenishment`, column `suggested_units`.
4. Follow the Gold column to Silver: it is computed from `on_hand_units` and `target_stock_units` of `sl_inventory`.
5. Follow those to Bronze `br_inventory_stock`, then to the CSV columns of the raw file.
6. Run the same walk from the command line:
   `python -m scripts.om_powerbi trace --metric "Suggested Units"`.

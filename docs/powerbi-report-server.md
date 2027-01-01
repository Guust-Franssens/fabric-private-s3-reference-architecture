# Power BI Report Server (on-premises): research note

Status: **research only, nothing is implemented.** The v2.6 deliverable covers the Power BI service (Fabric, Direct
Lake). This note records what is known about the on-premises alternative so a later version can pick it up.

Every claim is tagged **[verified]** (checked against the named source or run here), **[inferred]** (follows from
verified facts but not tested) or **[unverified]** (plausible, nobody checked).

## What the on-premises variant would be

On premises, the same Gold tables would be read through Trino: an optional fallback that reads the Iceberg tables
through Polaris and is not built in this repository (see `docs/governance.md`).
Power BI Report Server is the on-premises counterpart of the Power BI service for `.pbix` reports.

| Question | Answer |
|---|---|
| Can a Report Server report use Direct Lake? | **[inferred]** No. Direct Lake reads OneLake Delta tables through a Fabric capacity ([Direct Lake overview](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview)); Report Server has no Fabric capacity. Not tested. |
| What would the report use instead? | **[inferred]** An Import model over the Trino-served Gold tables. **[unverified]** which connector: ODBC with a Trino driver is the likely route, and nobody checked that Report Server can refresh against it. |
| Can Report Server refresh an Import report on a schedule? | **[verified]** Yes, with a scheduled refresh plan, after credentials are set for each data source of the report ([configure scheduled refresh](https://learn.microsoft.com/en-us/power-bi/report-server/configure-scheduled-refresh)). |
| Does the report need a gateway? | **[unverified]** Report Server refreshes from the server itself, so the service's on-premises data gateway is probably not involved; the server must reach Trino directly. |

## Lineage into the catalog

| Question | Answer |
|---|---|
| Does open-source OpenMetadata 2.1.2 ingest Report Server? | **[verified]** No. `ingestion/src/metadata/ingestion/source/dashboard/` contains `powerbi` and no Report Server source, in both `main` and the `2.1.2-release` tag (GitHub contents API, December 2026). |
| Is there anything Report Server related in the open-source tree? | **[verified]** Only the shell: a connection spec `powerBIReportServerConnection.json` (`hostPort`, `username`, `password`, `webPortalVirtualDirectory`), its test-connection JSON, the UI entries and an example workflow `ingestion/src/metadata/examples/workflows/powerbi_report_server.yaml`. The Python source class is not in the open-source repository. |
| Does Collate (the paid product) ship it? | **[verified]** Its documentation lists a *PowerBI Report Server* connector labelled PROD ([Collate docs](https://docs.getcollate.io/ai-2-0/connectors/dashboard/powerbireportserver)). The page shows dashboard and chart filters only (no data-model filter) and otherwise the generic dashboard agent text. **[unverified]** whether it creates data models or table lineage. |
| The hand-over said Collate's connector was BETA, dashboards only, no lineage (v1.9 docs). | **[unverified]** The v1.9 URL now redirects to the 2.1 dashboard index, so that statement could not be re-checked. The current page says PROD. Treat the older statement as stale. |

## A plausible route without Collate

A small custom ingestion, in the style of the existing `register` step (`governance/register.py`), that reads Report
Server and writes dashboards and lineage through the OpenMetadata Python SDK. Nothing below is built.

1. Read the catalog through the Report Server REST API v2.0. **[verified]** It exposes folders, reports, data
   sources, datasets and refresh plans ([REST API overview](https://learn.microsoft.com/en-us/power-bi/report-server/rest-api)),
   and the Power BI report operations include *Get Power BI Report Data Sources* and *Get Power BI Cache Refresh
   Plans* ([reference](https://learn.microsoft.com/en-us/rest/api/power-bi-report/power-bi-reports)).
2. For each Power BI report, create an OpenMetadata `Dashboard` under a dashboard service of type
   `CustomDashboard`. **[inferred]** from how `register` creates `CustomDatabase` and `CustomStorage` services.
3. Map each report data source (a Trino connection) to the Gold table it reads and add a table-level lineage edge
   table to dashboard. **[unverified]** The data source record may hold the query or only the connection; a `.pbix`
   stores the query (Power Query M) inside the file, which the REST API can download but does not parse.
4. Column-level lineage would need the `.pbix` data model (its `DataModelSchema`, a JSON document).
   **[unverified]** that it can be read without Power BI Desktop. The service connector avoids this problem because
   the scanner API returns table and column names for the model.

What this would **not** give: measures as Metric entities, or report pages as charts, unless the custom code also
parses the `.pbix`.

## Open questions, in the order they would block a build

1. Which driver lets Report Server refresh an Import model from Trino, and does it support the authentication the
   on-premises Trino uses? **[unverified]**
2. Does the REST API return enough of each data source to map it to a Gold table without parsing the file?
   **[unverified]**
3. Is a table-level edge enough for the on-premises story, or is column lineage required? This decides whether the
   `.pbix` must be parsed.

## Sources

- Direct Lake overview: https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview
- Report Server REST API: https://learn.microsoft.com/en-us/power-bi/report-server/rest-api
- Power BI Reports operations: https://learn.microsoft.com/en-us/rest/api/power-bi-report/power-bi-reports
- Scheduled refresh on Report Server: https://learn.microsoft.com/en-us/power-bi/report-server/configure-scheduled-refresh
- Collate connector page: https://docs.getcollate.io/ai-2-0/connectors/dashboard/powerbireportserver
- OpenMetadata source tree: https://github.com/open-metadata/OpenMetadata/tree/main/ingestion/src/metadata/ingestion/source/dashboard

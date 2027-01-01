# Lineage and data quality

Both notebooks run the same dbt project and publish the same evidence after every run, to the Lakehouse and to the
private S3 storage: the dbt artifacts and an OpenLineage export. V2.4 loads the artifacts into
[OpenMetadata](https://open-metadata.org/), the demo's single
self-hosted governance tool (see [data governance](governance.md)). The OpenLineage export is an open-standard output
that [Marquez](https://marquezproject.ai/) or any other OpenLineage consumer can read, and the dbt docs site shows the
graph without a catalog. The OpenMetadata screenshots on this page come from the Azure lab; the Marquez ones are from the
v2.3 lab. The lab's identifiers and host names are replaced.

## What each run publishes

`<engine>` is `spark` or `polars`, and `<execution-id>` is the run's `EXECUTION_ID`.

| Path in the Lakehouse | Contents |
|---|---|
| `Files/exports/dbt/<engine>/<execution-id>/manifest.json` | The compiled dbt project: models, sources, tests and their SQL. |
| `Files/exports/dbt/<engine>/<execution-id>/run_results.json` | The result of every model and test in the run's `dbt build`. |
| `Files/exports/dbt/<engine>/<execution-id>/catalog.json` | Column names and types from `dbt docs generate`; published only when that step succeeds, and the receipt records the outcome. |
| `Files/exports/openlineage/<engine>/<execution-id>.json` | A JSON array of OpenLineage run events built from those artifacts. |

Since v2.5 the same files, byte for byte, are also stored on the private S3 storage, under
`run-evidence/v1/engine=<engine>/run_date=<YYYY-MM-DD>/execution_id=<execution-id>/` as `dbt/manifest.json`,
`dbt/run_results.json`, `dbt/catalog.json` and `openlineage/events.json`. A `receipt.json` is written last. It lists
the size and SHA-256 of every file, so a reader can tell a complete, intact run from a partial one, and it records the
run's status, which is `failed` for a run whose build or verification failed. The governance catalog reads this copy.
The [architecture notes](architecture.md#v25-run-evidence-on-private-s3) describe the layout and the credentials.

## What the OpenLineage events contain

Each lab run produced 24 events: a `START` and a `COMPLETE` event for each of 12 jobs. The jobs are the five model
builds, one test job per model and the two singular tests (`complete_inventory` and `fixture_totals`). The job
namespace is `fabric-inventory-spark` or `fabric-inventory-polars`. openlineage-dbt names a job after the relation's
database, schema and dbt node. dbt-spark has no database, so the Spark names start at the schema
(`bronze.inventory.br_inventory_stock.build.run`), while dbt-polars adds its catalog
(`inventory.bronze.inventory.br_inventory_stock.build.run`).

Datasets are named the same way whichever engine writes them:

- An Iceberg table uses the Polaris catalog URL as its namespace and `inventory_v2.<schema>.<table>` as its name.
  The Polars tables end in `_polars`.
- A raw CSV file uses its OneLake location: the namespace `abfss://<workspace>@onelake.dfs.fabric.microsoft.com`
  and the name `<lakehouse>/Files/staging/<file>`. Both engines read the same two files, so their graphs join there.

The events also carry each table's schema from `catalog.json`, column lineage for `sl_inventory` and both gold tables,
and a `dataQualityAssertions` facet with the result of every dbt test on each table the test reads. An assertion records
the test's type (for example `not_null` or `singular`), its name, severity and result, so a singular test that reads
three tables appears on all three. If `dbt docs generate` fails, a schema lists only the columns documented in
`dbt/models/inventory.yml`. Only the Polars events describe the raw files' columns: Spark reads the files through
temporary views, which dbt docs does not catalog. openlineage-dbt 1.56.0 asserts that every column in `catalog.json`
has a type, so a catalog without one would stop the export: either notebook would then end with an OpenLineage error
after its tables are built and verified and its dbt artifacts are published. Both adapters typed every column in the
lab runs.

## OpenMetadata

[OpenMetadata](https://open-metadata.org/) is the demo's catalog. Its dbt connector reads a run's `manifest.json`,
`catalog.json` and `run_results.json`, adds lineage, descriptions and tags, and records every dbt test as a test case
with its latest result. The connector only enriches tables that already exist, and OpenMetadata 2.1.2 cannot discover
Iceberg tables from the private Polaris catalog, so `governance register` first creates the ten tables and the two raw
files from what Polaris reports. `governance dbt` then ingests each engine's artifacts, with `searchAcrossDatabases`
enabled because the Spark manifest has no database. [Data governance](governance.md) has the steps, the glossary, the
"why 373 units?" walkthrough and the failing-test demo.

The Spark graph, from the two raw files to both Gold tables and the rejected-rows audit table. Both engines read the
same two raw files, and the registered files are shared, so the Polars graph starts from the same two nodes:

![OpenMetadata lineage](images/governance-lineage.png)

The test cases of the Polars Bronze table, here during the deliberately failing run of the data quality demo:

![OpenMetadata data quality](images/governance-data-quality-failing.png)

Seen with OpenMetadata 2.1.2:

- A singular test is attached to one table, not to every table it reads.
- OpenMetadata's OpenLineage endpoint added only table-to-table edges and ignored the test results, so the dbt
  ingestion is the better route. The OpenLineage export is therefore an open output, not an input of this catalog.
- **The dbt ingestion also builds column lineage.** v2.4 only showed it at table level, but the edges between the
  Bronze, Silver and Gold columns were there all along: OpenMetadata parses each model's compiled SQL. The v2.6 lab run
  followed the Spark columns from both raw files to both Gold tables
  (see [Lineage to Power BI](powerbi-lineage.md)). The Polars chain was not followed at column level.
- **The lineage now continues to Power BI.** A semantic model and a report over the Gold tables are ingested with the
  Power BI connector, and a measure in the report can be followed back to the source CSV column.

## Marquez (optional)

Marquez was the OpenLineage viewer in v2.3. V2.4 dropped it from the demo, because OpenMetadata covers lineage, data
quality and the glossary in one tool. The export remains, so you can still try Marquez or another OpenLineage consumer.
Download the two OpenLineage files, start Marquez with Docker as its
[quickstart](https://github.com/MarquezProject/marquez#quickstart) describes (`./docker/up.sh` from the Marquez
repository), then post every event to its lineage API. Each file lists a run's `START` event before its `COMPLETE`
event, so the file order works:

```bash
for file in spark.json polars.json; do
  jq -c '.[]' "$file" | while read -r event; do
    curl -fsS -X POST http://localhost:5000/api/v1/lineage -H 'Content-Type: application/json' -d "$event"
  done
done
```

Open http://localhost:3000. The graph shows both raw files feeding the Spark and the Polars bronze jobs, followed by
silver (including the rejected-rows audit table) and gold:

![Marquez lineage graph of both engines](images/marquez-graph.png)

Column lineage from bronze through silver to both gold tables:

![Marquez column lineage](images/marquez-column-lineage.png)

The data quality assertions of a table, with their results:

![Marquez data quality assertions](images/marquez-data-quality.png)

## dbt docs

The dbt docs site needs no warehouse connection. Copy `dbt/task/docs/index.html` from an installed dbt-core (the
notebooks pin 1.12.8) next to a run's `manifest.json` and `catalog.json`, serve that folder, for example with
`python -m http.server`, and open "View Lineage Graph". Both engines run the same project, so the graph is the same for
both; only the relations behind the sources differ (`global_temp.stock_001` in Spark, `exports.staging.stock_001` in
Polars). The site shows test definitions, not their results; use OpenMetadata for those.

![dbt docs lineage graph](images/dbt-docs-dag.png)

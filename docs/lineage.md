# Lineage and data quality

Both notebooks run the same dbt project and publish the same evidence after every run: the dbt artifacts and an
OpenLineage export. You can open them in [Marquez](https://marquezproject.ai/) (OpenLineage),
[OpenMetadata](https://open-metadata.org/) or the dbt docs site. The screenshots on this page come from one Spark run
and one Polars run in the Azure lab, with the lab's identifiers and host names replaced.

## What each run publishes

`<engine>` is `spark` or `polars`, and `<execution-id>` is the run's `EXECUTION_ID`.

| Path in the Lakehouse | Contents |
|---|---|
| `Files/exports/dbt/<engine>/<execution-id>/manifest.json` | The compiled dbt project: models, sources, tests and their SQL. |
| `Files/exports/dbt/<engine>/<execution-id>/run_results.json` | The result of every model and test in the run's `dbt build`. |
| `Files/exports/dbt/<engine>/<execution-id>/catalog.json` | Column names and types from `dbt docs generate`; published only when that step succeeds, and the receipt records the outcome. |
| `Files/exports/openlineage/<engine>/<execution-id>.json` | A JSON array of OpenLineage run events built from those artifacts. |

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

## Marquez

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

## OpenMetadata

OpenMetadata's dbt connector reads a run's `manifest.json`, `catalog.json` and `run_results.json`. It adds lineage,
descriptions and tags, and records every dbt test as a test case with its latest result. The connector enriches tables
that already exist in OpenMetadata. The Polaris catalog is private in this design, so register each engine's five tables
and its two dbt sources first, for example through OpenMetadata's API with the columns from `catalog.json`. Then run
the dbt ingestion once per engine, with `searchAcrossDatabases` enabled because the Spark manifest has no database. The
Polars graph, from the two raw files to both gold tables:

![OpenMetadata lineage](images/openmetadata-lineage.png)

The test cases of the Polars bronze table, including both singular tests:

![OpenMetadata data quality](images/openmetadata-data-quality.png)

Differences from Marquez, seen with OpenMetadata 2.1.2:

- OpenMetadata names the raw files after each engine's dbt sources, so the two engines do not join at the raw files.
- A singular test is attached to one table, not to every table it reads.
- OpenMetadata's OpenLineage endpoint added only table-to-table edges and ignored the test results, so the dbt
  ingestion is the better route.

## dbt docs

The dbt docs site needs no warehouse connection. Copy `dbt/task/docs/index.html` from an installed dbt-core (the
notebooks pin 1.12.8) next to a run's `manifest.json` and `catalog.json`, serve that folder, for example with
`python -m http.server`, and open "View Lineage Graph". Both engines run the same project, so the graph is the same for
both; only the relations behind the sources differ (`global_temp.stock_001` in Spark, `exports.staging.stock_001` in
Polars). The site shows test definitions, not their results; use Marquez or OpenMetadata for those.

![dbt docs lineage graph](images/dbt-docs-dag.png)

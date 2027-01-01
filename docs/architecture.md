# Architecture

## Architecture drawings

Four drawings show the **target architecture**, the design to discuss with a customer. They show more than this lab
builds:

- **Built in the lab:** private S3 storage (RustFS; MinIO earlier) with the source CSVs, the Iceberg tables and the
  evidence from every run; Apache Polaris; one dbt project on Spark or Polars; Fabric writes and commits over the
  managed private endpoint; read-only OneLake shortcuts through the on-premises data gateway; the self-hosted
  governance catalog with lineage, data quality and a business glossary; and a Power BI Direct Lake semantic model and
  report, with their lineage in the catalog.
- **Target only, not built:** Copilot or any AI chat querying Fabric through Fabric MCP, the ontology, the data agent,
  your own encryption keys (customer-managed keys) and the Trino fallback.

Two parts of the target also simplify what Fabric offers today:

- **One MCP step across three item types.** The
  [Fabric IQ MCP server](https://learn.microsoft.com/en-us/fabric/iq/connectors/fabric-iq-mcp) finds and queries
  Power BI reports and semantic models only. Ontologies and published data agents each have their own MCP server, so
  no single server finds, ranks and picks across all three as the drawings show.
- **"Encrypts all Fabric items and cache."**
  [Customer-managed keys for workspaces](https://learn.microsoft.com/en-us/fabric/security/workspace-customer-managed-keys)
  cover a listed set of item types; semantic models, reports, ontologies and data agents are not on it, and a workspace
  that holds unlisted items cannot turn the keys on. Power BI has a separate
  [bring-your-own-key option](https://learn.microsoft.com/en-us/fabric/enterprise/powerbi/service-encryption-byok) for
  data imported into semantic models. Microsoft also lists data the workspace keys do not protect, such as Spark
  shuffle and cache data.

The drawings do not label the lab's VMs or show its load balancer, TCP forwarder and Private Link Service; the sections
below describe the lab itself. Each PNG is a 3200 × 1800 render of the editable SVG next to it. The SVG text was laid
out with Segoe UI, and GitHub shows an SVG with the viewer's fonts, so the Markdown shows the PNGs; after editing an
SVG, render its PNG again at twice its size.

### Overview

What goes where? Private S3 stores the data, Fabric builds and serves it, and AI chat asks through MCP, with the
governance catalog and your own keys below. [SVG](architecture.svg)

![Overview: private S3 and Polaris in a self-hosted private network, Fabric building and serving the data, and AI chat asking through Fabric MCP, with the governance catalog and your own encryption keys below](architecture.png)

### Who controls what

Who controls the data, the metadata, the keys and the identities, and which routes connect them to the part Microsoft
operates? [SVG](images/architecture-ownership.svg)

![Ownership: rows for data, metadata, keys and identities that you control, next to the Fabric services that Microsoft operates and what the AI chat can reach](images/architecture-ownership.png)

### Where an answer comes from

Where does one AI-chat answer, "Why replenish 373 units?", come from? It follows the answer through Fabric MCP, the
semantic model and the shortcuts back to the private S3 data; the build loop is faded.
[SVG](images/architecture-answer-trace.svg)

![Answer trace: a question in AI chat, answered through Fabric MCP and the inventory semantic model, traced back through the OneLake shortcuts to the private S3 data](images/architecture-answer-trace.png)

### How AI chat queries Fabric

How does AI chat choose what to query? The overview, with a close-up of Fabric MCP: find, rank, pick and query, with
the signed-in user's Entra permissions. [SVG](images/architecture-ai-chat.svg)

![AI chat through Fabric MCP: the overview, with a close-up of the find, rank, pick and query steps](images/architecture-ai-chat.png)

For presenting, the close-up alone is also available enlarged: [PNG](images/architecture-ai-chat-slide.png),
[SVG](images/architecture-ai-chat-slide.svg).

Apache Polaris and the Polaris logo are trademarks of the Apache Software Foundation.

## Rehearsed v1 baseline

The tagged `v1.0.0` rehearsal used two Azure VMs: a Windows VM for the on-premises data gateway and TCP forwarder,
and a Linux VM running MinIO. The notebook wrote Delta tables to MinIO through a Fabric managed private endpoint,
Azure Private Link Service and an internal load balancer. The lab was manually configured and recovered. This
demonstrates a private S3 path in Azure, not writeback to a physical on-premises server.

The v2 lab consists of:

- **VM 1:** Windows on-premises data gateway plus a separate TCP forwarder.
- **VM 2:** RustFS for Iceberg data, Polaris for the REST Catalog, and PostgreSQL on a private service network.
- **Fabric:** a schema-enabled Lakehouse, read-only Iceberg table shortcuts and a Spark/PyIceberg notebook.
- **Azure networking:** a Standard Load Balancer and Private Link Service. A new lab with `polaris_fqdn` uses the
  same private frontend and Windows forwarder for S3 on `9000` and Polaris on `8181`.
- **VM 3 (v2.4):** a self-hosted governance catalog for lineage, data quality and a business glossary (OpenMetadata
  in this lab); see [V2.4](#v24-self-hosted-data-governance).
- **Power BI (v2.6):** a Direct Lake semantic model and a one-page report over the Gold tables, in the same Fabric
  workspace, with their lineage ingested into the catalog; see [V2.6](#v26-lineage-to-power-bi).

V2.3 keeps these paths and adds a second notebook; see [one dbt project, two engines](#v23-one-dbt-project-two-engines).
V2.4 adds the governance pillar without changing any of them.

V1 ran, reset and replayed in the dedicated two-VM Azure lab. Its five Delta tables were independently read through
gateway-backed schema shortcuts after each run.

## V2: Iceberg and Polaris

V2 changes the writer and catalog, not the existing synthetic data or Bronze/Silver/Gold business
transformations. PyIceberg writes Iceberg data files to S3 over the private route and commits
table metadata through the Polaris Iceberg REST Catalog. Polaris uses PostgreSQL for persistent catalog state;
PostgreSQL must remain private to the Linux service network.

A disposable routing probe first verified
private DNS and TLS to both hostnames through one managed private endpoint. A dedicated two-VM v2 lab then ran the
notebook end to end over that route. The tagged Delta lab stays on the S3-only route.

The v2 flows are:

1. **Catalog and data writes:** Fabric reaches Polaris on TLS port `8181` and S3 on TLS port `9000` through
   the managed private endpoint, Private Link Service, load balancer and TCP forwarder. Table IO uses only the
   short-lived S3 credentials that Polaris vends through STS; the notebook refuses any static-key fallback.
2. **OneLake reads:** individual Iceberg table shortcuts read the storage path independently of Polaris.
   OneLake does not consult the catalog or inherit Polaris permissions. Do not describe this path as catalog
   federation or authorization through Polaris. The notebook's final, non-fatal check records whether each table
   shortcut shows the committed Polaris snapshot and row count.

In **v2.1**, `Files/staging` and the five Iceberg shortcuts share one gateway connection. Its S3 access key
ID is `inventory-reader`. Fabric uses a [Key Vault reference](setup.md#v21-key-vault-backed-gateway-reader)
for the secret access key. The reference uses delegated OAuth, so the authorizing identity must retain vault
access. This is separate from the notebook's Polaris client credentials and the temporary keys Polaris issues.

Keep v2 objects under the separate `iceberg/` prefix. Reset must not touch v1 Delta objects, staging files or
unknown objects. In the original MinIO lab, a Fabric run committed all five tables; the notebook's independent
Polaris readback confirmed contents and snapshots; OneLake table shortcuts and the SQL analytics endpoint returned
the same rows (146, 1, 144, 6 and 7, with 373 proposed units); and reset, replay and a Polaris restart preserved
the results. The SQL analytics endpoint listed the tables only after a metadata refresh. The Fabric deployment
helper still requires the explicit `--polaris-route-verified` attestation for each new lab.

## V2.2: RustFS on the same private endpoint

The [switch procedure](setup.md#switch-an-existing-v21-lab) preserves the VM names, DNS, ports, private
endpoints, TLS trust, Fabric principal and gateway reader. Only the S3 implementation and its provisioning
change. RustFS uses an empty persistent volume; it never mounts MinIO data. The synthetic inputs are reseeded.
Polaris runs against a verified copy of its stopped PostgreSQL volume. Only that copy loses the five old
registrations, without purging the underlying objects. The old volume and MinIO store stay paired for rollback.
OneLake maintains its virtual Delta log separately. Restoring the original pair does not restore that log.
In the [two-VM rehearsal](setup.md#v22-rehearsal-results), SQL still requested files from the newer store
after rollback, even though OneLake could read the restored Iceberg files directly.

Storage setup owns IAM, not the Polaris service. Only the gateway reader can read staging among the three
application users. The reset identity can inspect versioning and list Iceberg paths, not delete files.
Polaris uses a regular IAM user restricted to `iceberg/` for STS and catalog-managed file operations.

## V2.3: one dbt project, two engines

V2.3 replaces the notebook's Spark SQL transformations and PyIceberg writer with one [dbt](https://docs.getdbt.com/)
project in `dbt/`: five models and eight data tests. Two notebooks run the same project, commit through the same
Polaris catalog and use the same private network routes:

| | Spark notebook | Polars notebook |
| --- | --- | --- |
| Fabric item | `inventory_nb_000_medallion` (the v2.2 item) | `inventory_nb_000_medallion_polars` |
| Runtime | Fabric Spark with the `inventory_env_medallion` Environment | Fabric Python notebook (`python3.12`), no Spark session or Environment |
| dbt adapter | [dbt-spark](https://pypi.org/project/dbt-spark/) 1.11.1, `method: session` | [dbt-polars](https://pypi.org/project/dbt-polars/) 0.7.0 with PyIceberg's REST catalog |
| Tables | the v2.2 names in `bronze`, `silver` and `gold` | the same names with a `_polars` suffix, in the same schemas |

Both engines produce the same results on the first build and on every rebuild: 146 Bronze rows, one rejected row,
144 Silver rows, six site summaries and seven proposals totalling 373 units.

**Choosing an engine.** dbt-spark is the established adapter, with a larger community and a longer track record,
and Spark scales to very large data. dbt-polars runs in a single Python process: in the lab it ran in a 2-vCore
Python notebook without a Spark session. It suits small data, cost-sensitive runs and pure-Python or on-premises
deployments. It is a young adapter (0.7.0).

**Differences you can see:**

- The Spark tables keep v2.2's 77 required (NOT NULL) Iceberg fields through a guard in the models. dbt-polars
  0.7.0 writes every field as optional. The same data tests reject invalid rows on both engines.
- Spark reads the raw CSVs through the `Files/staging` shortcut into temporary views. The Python notebook first
  copies them to a local temporary folder. Both record the same `_source_file` value: the file's OneLake URI.
- Every run rebuilds all five tables of its engine in place. A Spark rebuild is one Iceberg replace commit: a new
  snapshot, with the same table UUID and location. Reset is a separate, table-scoped step that never drops a shared
  schema.

**protobuf on Fabric Spark Runtime 2.0.** dbt-core 1.12 needs protobuf 6, which the Environment installs with pip.
The runtime's own protobuf 5.29 (from conda) leaves its version-specific native module
`google/_upb/_message.cpython-313-x86_64-linux-gnu.so` in place, and Python loads it in preference to the new wheel's
`_message.abi3.so`. protobuf 6's Python code then cannot parse any dbt event. dbt-common reports that failure as
another event, which fails the same way, so the kernel recurses until the driver node runs out of memory. In the lab
the job failed with a dead Spark session after about three minutes and no Python traceback. Fabric imports protobuf
before the first notebook cell runs, so an environment variable set in a cell comes too late. The Spark notebook's
`%%configure` therefore sets `spark.yarn.appMasterEnv.PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION=python`, and the kernel
starts with protobuf's pure-Python implementation. The setup cell parses one dbt event before any other work and
stops with this explanation if protobuf still cannot. The Python notebook does not have this conflict.

**Lineage.** Each run publishes dbt's own artifacts and OpenLineage run events to the attached Lakehouse and, since
[v2.5](#v25-run-evidence-on-private-s3), to the private S3 storage as well:

```text
Files/exports/dbt/<engine>/<execution-id>/        manifest.json, run_results.json, catalog.json (best effort)
Files/exports/openlineage/<engine>/<execution-id>.json
```

`manifest.json` already contains the full graph, from the two source files to the Gold tables, and data catalogs
with a dbt connector can read it directly. However, dbt names datasets in its own terms: the Spark project reads
the raw files as temporary views, and the Polars project names them after a local catalog. The
[OpenLineage](https://openlineage.io/) events name every dataset by where it lives, so both engines, and lineage
from other tools, join on the same nodes:

| Dataset | Namespace | Name |
| --- | --- | --- |
| Iceberg table | the Polaris REST URL, `https://<polaris-fqdn>:8181/api/catalog` | `inventory_v2.<schema>.<table>` |
| Raw CSV file | `abfss://<workspace-id>@<onelake-host>`, where the host is the runtime's OneLake endpoint (`onelake.dfs.fabric.microsoft.com` in the lab) | `<lakehouse-id>/Files/staging/<file>` |

Each engine's jobs use their own namespace (`fabric-inventory-spark` and `fabric-inventory-polars`), and the Polars
tables carry their `_polars` suffix, so the two graphs meet only at the shared raw files.

The events come from `openlineage-dbt` 1.56.0, which converts the dbt artifacts. It names Spark datasets after a
server address (`thrift`, `odbc` or `http` connections), rejects `method: session` and cannot name dbt-polars
`local` sources. `lineage/inventory_lineage.py` subclasses its converter to supply both names; it does not patch the
installed package. Column-level lineage, which openlineage-dbt derives by parsing the compiled SQL, is kept where it
can be verified (in the lab artifacts: `sl_inventory` and both Gold tables). The module maps every column's origin
to one of the event's input datasets, omits a column whose origin it cannot resolve (for example a CTE behind
`select *`) and drops the whole facet if any origin is still not an input of the event.

**Credentials.** Both notebooks read the Polaris client ID and secret from Key Vault. In the lab, Fabric kept its
own `spark.redaction.regex` despite `%%configure`, and Spark records a session's modified settings with every SQL
execution. The Spark notebook therefore exchanges the secret for a short-lived OAuth token, loads the Polaris catalog
with it without running SQL, removes the token from the session configuration before any SQL runs and sets
`spark.sql.redaction.options.regex` as a backstop. The Polars profile reads the Polaris credential only from a
`DBT_ENV_SECRET_` environment variable, which dbt scrubs from its logs. Both notebooks refuse to write a dbt profile,
artifact, lineage file or receipt that contains the credential or a bearer token.

## V2.4: self-hosted data governance

V2.4 adds data governance as a supporting pillar: lineage, data quality and a business glossary, with the metadata
self-hosted next to the data so it stays under your control. The [drawings](#architecture-drawings) show the catalog
inside your private network; in the lab it is **VM 3** in the self-hosted infrastructure. It reads Polaris with a
read-only principal and ingests the run evidence (dbt artifacts) that each notebook run publishes. It is data
governance, not an AI context layer and not a Microsoft Purview replacement, and it changes neither the data paths nor
the notebooks. This lab runs [OpenMetadata](https://open-metadata.org/) 2.1.2; any self-hosted catalog with these
capabilities fits the same place.

- **VM 3.** `inventory-om` (Ubuntu 24.04, no public address) in the lab's virtual network runs OpenMetadata 2.1.2,
  MySQL, Elasticsearch and an ingestion container with Docker, every image pinned by digest. Only the web UI is
  published, and only on the VM's loopback address; operators reach it through Bastion.
- **Metadata path.** A read-only Polaris principal (one catalog role with five read privileges on the demo catalog) lists
  the tables over the private route, with OAuth2 and TLS against the lab's CA. Its vended credentials can read table
  metadata; a write is refused. One temporary rule on the storage VM's NSG lets only the OpenMetadata VM reach Polaris
  (`8181`) and RustFS (`9000`).
- **Discovery by script.** OpenMetadata 2.1.2 has no Iceberg, Iceberg REST or Polaris connector, so `governance register`
  creates the tables and the two raw files in the catalog. The dbt artifacts of each engine then add lineage, test
  results and the glossary links. In v2.4 the operator staged the artifacts over the private Bastion path; since
  [v2.5](#v25-run-evidence-on-private-s3) the ingestion fetches them from the private S3 storage.
- **Outside the data path.** OneLake shortcuts, the gateway, the notebooks and Fabric's own governance are unchanged
  and are not read by the catalog.
- **Hosting.** The catalog needs only Polaris, RustFS metadata reads and its own storage, so on premises it would run on a
  customer server next to Polaris instead of in the Azure lab. That has not been tested here.

The [data governance guide](governance.md) has the discovery result, the Trino option, the steps, the demo
walkthrough and the boundaries.

## V2.5: run evidence on private S3

Run evidence is what shows what a run did: the dbt artifacts, the OpenLineage events and a receipt. Until v2.4 it lived
only in the Lakehouse, which is OneLake storage managed by Fabric, and an operator had to move it to the catalog by
hand. V2.5 also stores every run's evidence on the private S3 storage, next to the tables it describes, and the
governance catalog reads it from there. The Lakehouse copy is unchanged.

**Layout.** One prefix per run, under a version prefix so the structure can change later without moving old runs:

```text
run-evidence/v1/engine=<spark|polars>/run_date=<YYYY-MM-DD>/execution_id=<execution-id>/
    dbt/manifest.json
    dbt/run_results.json
    dbt/catalog.json            only when dbt docs generate succeeded
    openlineage/events.json     only when the export succeeded; the same bytes as the Lakehouse copy
    receipt.json                written last
```

`engine` and `run_date` (the UTC date the run started) are the Hive-style partitions you would filter on; the
execution ID makes the prefix unique. `receipt.json` is written last and lists the `bytes` and `sha256` of every other
file, so a prefix without a receipt is an incomplete run and readers ignore it. It also carries `evidence_version`,
`engine`, `execution_id`, `run_date`, `started_at`, `published_at`, `snapshot_date`, `platform_job_id`, a `status`
(`succeeded` or `failed`) and the notebook's own sanitized receipt. A run that fails in dbt or verification still stores
whatever it published, with status `failed`, so the failure can be investigated and shown in the catalog.

**Write path, with no static S3 key in the notebook.** The notebooks still hold no S3 key. Each run does this:

```mermaid
sequenceDiagram
    participant N as Notebook (Spark or Polars)
    participant K as Key Vault
    participant E as Microsoft Entra ID
    participant S as RustFS on the storage VM
    N->>K: read run-evidence-writer (client credential)
    N->>E: client-credentials token for the run-evidence app (roles: inventory-lab-run-evidence)
    N->>S: AssumeRoleWithWebIdentity, private route :9000, session policy = this run's prefix
    S->>E: signing keys, discovered at startup (outbound only)
    S-->>N: credentials for 15 minutes, put-only on run-evidence/
    N->>S: PUT each file with If-None-Match *, receipt.json last
```

| Piece | What it is | What it can do |
| --- | --- | --- |
| Entra app `inventory-run-evidence-writer-<lab8>` | One app that is both the client and the resource (`<lab8>` is the first eight characters of the lab ID). v2 tokens, one app role `inventory-lab-run-evidence`, assigned to the app's own service principal. | Get a token whose audience is its own client ID. |
| Key Vault secret `run-evidence-writer` | The app's tenant ID, client ID and a 30-day client secret. The notebooks read it the way they read the Polaris credential. | Nothing without the app and RustFS. |
| Key Vault secret `run-evidence-oidc` | Non-secret: the Entra issuer and the app's client ID. The storage VM reads it when it starts RustFS. | Absent, RustFS starts exactly as in v2.4. |
| RustFS OpenID provider | `RUSTFS_IDENTITY_OPENID_CONFIG_URL`, `…_CLIENT_ID` and `…_ROLES_CLAIM=roles`. RustFS verifies the token's signature, issuer, audience and expiry and maps its `roles` to a RustFS policy of the same name. | Issue STS credentials for a valid token that carries the role. |
| RustFS policy `inventory-lab-run-evidence` | `s3:PutObject` on `run-evidence/*` and nothing else. The notebook narrows each session further to its own run prefix. | Create objects under the run prefix. No read, list or delete, and no access to `iceberg/` or `staging/`. |
| `inventory-reader` (unchanged key) | The gateway's read-only identity, which now may also read `run-evidence/`. | Governance fetches evidence with it. |

The first four rows are created by `scripts.setup_run_evidence` (see [setup](setup.md#v25-run-evidence-on-s3)); the
policy and the OpenID provider are the only RustFS changes.

**Why RustFS's own STS and not Polaris.** Polaris vends credentials only for the table paths it manages, and a
sibling `run-evidence/` prefix is not one of them; widening Polaris's own storage role would also have given a catalog
service write access to a prefix it does not own. RustFS can verify an Entra token itself, so the evidence writer is a
separate identity with a separate, put-only policy. The alternative of writing evidence as Iceberg tables through
Polaris would reuse the credentials Polaris vends and make the evidence queryable, but OpenMetadata's dbt ingestion
reads JSON files, and the evidence would share Polaris's failure domain.

**What this does and does not protect.** These points come from running the pinned RustFS 1.1.0 with a real Entra v2
token in a local container, and the write path and its denials were confirmed again from Fabric notebooks in the lab
(see the [lab results](setup.md#v25-lab-results)). They are repeated here so nobody relies on more than the design gives:

- The notebook holds an Entra client secret, in Key Vault like the Polaris one. Whoever has it can obtain put-only
  credentials; they cannot read, list or delete objects or touch `iceberg/` and `staging/`.
- The 15 minutes are asked for by the notebook (`DurationSeconds=900`). RustFS accepts any value from 900 seconds to
  12 hours from a valid token, so the lifetime is not a server-side limit. The scope of the policy is.
- Write-once is a client behaviour. The notebook sends `If-None-Match: *`, and RustFS answers `412` for an existing
  key, but the policy cannot require the header: a holder of valid credentials who omits it can overwrite an object.
  The receipt's hashes detect corruption and mix-ups, not a deliberate rewrite of both a file and its receipt. Bucket
  versioning would close that gap and is not enabled.
- Revocation lags. Deleting the app, its secret or its role stops new tokens (up to about an hour for the token already
  issued) and does not recall credentials already issued, which stay valid for the duration they were issued for.
- The token endpoint is public. Fabric reaches Entra over its normal outbound path, and the storage VM needs outbound
  access to Entra for discovery and signing keys (in the lab, through the NAT gateway). RustFS reads the discovery
  document when it starts and still starts healthy if Entra is unreachable then, after which STS calls fail with
  "untrusted issuer"; `setup_run_evidence status` detects this. An on-premises deployment needs
  the same reachability from RustFS, or a different OpenID provider it can reach.

**Failure behaviour.** If the Lakehouse publish succeeds and the S3 publish does not, the notebook run fails and keeps
the Lakehouse copy. The error names only HTTP statuses and S3 or Entra error codes; the client secret, the token and
the STS credentials are masked. A `412` means the execution ID was reused, and a retry needs a new one. If the build
or the verification fails, the evidence that was published is mirrored to S3 with status `failed`, and the original
error is raised unchanged.

**Read path.** `om_govern dbt <engine>` lists `run-evidence/v1/engine=<engine>/`, picks the newest run that has a
receipt, downloads its files, checks every size and hash against the receipt and only then hands the folder to the
existing dbt ingestion. A run without a receipt, a mismatch or a receipt that describes another run is refused. The
v2.4 folder-based path still works with `--artifacts-root`. See the [governance guide](governance.md#run-it).

## V2.6: lineage to Power BI

V2.6 extends the lineage past the Gold tables, to a Power BI **semantic model in Direct Lake mode** and a report, both in
the Power BI service, and shows them in the same catalog. Nothing about the write path changes. In the lab, Direct Lake
reads the Spark Gold tables through the Lakehouse's Iceberg shortcuts, so the model sits on the same gateway-backed
read route as the SQL analytics endpoint; it needs no gateway of its own.

```mermaid
flowchart LR
    subgraph Fabric["Microsoft Fabric workspace"]
        LH["Lakehouse:<br/>Gold table shortcuts"]
        SM["Direct Lake semantic model<br/>inventory_sm_replenishment"]
        RP["Report<br/>inventory_rpt_replenishment"]
    end
    subgraph OM["VM 3: governance catalog (OpenMetadata)"]
        PB["Power BI ingestion"]
        CAT["lineage: raw file column to measure"]
    end
    LH -- "Direct Lake (OneLake)" --> SM --> RP
    PB -- "read-only admin scanner API<br/>(outbound HTTPS, app identity)" --> SM
    PB --> CAT
```

- **What is ingested.** The connector reads the workspace through the Power BI admin scanner API and creates the model
  (as a data model), its measures (as metrics) and the report (as a dashboard), with table and column edges from the
  Gold tables already in the catalog.
- **Identity.** A dedicated Entra app with no Power BI API permission, in a dedicated security group that is added to
  the three read-only admin API tenant settings only. Its short-lived secret lives in a root-only file on VM 3.
- **Network.** VM 3 needs outbound HTTPS to Microsoft Entra and the Power BI API (in the lab, through the NAT gateway).
  It reads metadata only; it never queries the model or the tables.
- **Separate workspaces later.** The deploy config takes independent source (lakehouse) and target (model and report)
  workspaces, so the model and report can move to another workspace without changing the lakehouse.
- **Limits.** The report hop is object level; measures that read no column or only other measures stop at the model.
  See [Lineage to Power BI](powerbi-lineage.md) for the lab result measure by measure, and
  [Power BI Report Server](powerbi-report-server.md) for the on-premises variant, which is research only.

## V1 Delta read and write paths

**Read:** the v1 Lakehouse exposes `Files/staging` and the three layer schema shortcuts using an S3-compatible
connection through the on-premises data gateway. The gateway must be able to reach MinIO over HTTPS. The shortcut
connection uses a read-only identity.

**Write:** the v1 notebook processes the synthetic data with Spark and uses Delta-rs on the driver to write directly to
the S3 endpoint. Fabric resolves the S3 hostname through its managed private endpoint, then traffic passes through
Private Link Service, the load balancer and VM 1's TCP forwarder to VM 2. A separate S3 identity can write only
the demo output prefixes. The gateway does not forward these notebook writes.

The forwarder must pass TLS through without changing the S3 hostname or signed request. The certificate presented by
MinIO must match the hostname used by both clients. Install the public CA in the gateway's trust store and supply
it to the notebook; never copy a private key into the notebook. DNS, private endpoint approval, routing, firewall
rules and load-balancer health probes must all be checked in the actual deployment.

## From the Azure lab to on-premises infrastructure

The [ownership drawing](#who-controls-what) groups services by who runs them. In the lab, three Azure VMs stand in for
customer-managed servers.
An organization can host the data gateway, S3-compatible storage, Polaris, PostgreSQL and the governance catalog on
premises. In this
pattern, Private Link Service, the internal load balancer and its TCP forwarder stay in Azure. The forwarder
shares VM 1 with the gateway only in the lab.

To reach on-premises S3 and Polaris, the forwarder needs a private route such as a site-to-site VPN or
ExpressRoute, plus working DNS, firewalls, return routing and TLS. **That scenario has not been tested here.**
[Microsoft's Fabric networking guidance](https://learn.microsoft.com/en-us/fabric/security/connect-to-on-premise-sources-using-managed-private-endpoints)
describes the Private Link pattern for on-premises sources.

## Shortcut cache

The [OneLake shortcut cache](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts#caching) supports
S3-compatible and gateway-backed shortcuts. In **Workspace settings → OneLake**, an authorized user can turn caching
on or off and reset the cache. Reset affects cached shortcut files across the workspace, not just this demo.

Turning the shortcut cache off does not prevent Spark from processing data or prove that no copies exist elsewhere.
This project does not change the workspace cache setting automatically.

## Direct Connect alternative

[Private Link Service Direct Connect](https://learn.microsoft.com/en-us/azure/private-link/configure-private-link-service-direct-connect)
can target a privately routable static IP without the load balancer and forwarding VM. The on-premises data gateway
is still needed for the shortcut read path.

As of 14 November 2026, Microsoft documents Direct Connect as **public preview**, with limited regions, a static
destination IP, at least two IP configurations, same-region restrictions and ExpressRoute limitations. Sweden
Central is not in the published preview-region list. The documentation also lists a charge of **$0.675 USD per
hour per Direct Connect resource** from 15 October 2026, before other charges. Check current availability, limitations
and pricing before choosing it. This repo does not provision or validate that alternative.

## Experimental deployment

The [setup guide](setup.md) describes the Bicep and Python/`fab` helpers. They default to a local plan and require
`--confirm` for deployment or recovery checks. They reuse an explicitly selected Fabric capacity, while gateway
registration, Key Vault reference selection, private endpoint approval and shortcuts remain manual. The helpers do not delete
the workspace or resource group; inspect the dedicated lab before following the manual cleanup steps.

Repeat the notebook run, independent five-table read, scoped reset and replay in each new environment. The Azure lab
rehearsal does not establish that the same network path works against a physical on-premises system.

## References

- [OneLake shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/onelake-shortcuts)
- [S3-compatible shortcuts](https://learn.microsoft.com/en-us/fabric/onelake/create-s3-compatible-shortcut)
- [Private Link Service](https://learn.microsoft.com/en-us/azure/private-link/private-link-service-overview)

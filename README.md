# Blob to Gold

A runnable reference implementation of a file-driven lakehouse pipeline on Databricks:
files land in object storage, **Auto Loader** ingests them incrementally with
**data-quality expectations**, then **dbt** builds silver and gold.

It exists to answer a question that comes up whenever a team already runs Airflow and
dbt: *what actually changes if the transform layer moves to Databricks, and what stays
where it is?*

```
 EXISTING ORCHESTRATOR              DATABRICKS
 (unchanged)
 FTP ──┐                            │
       ├─► extract ─► object ───────┼─► Auto Loader ──► BRONZE  (Delta + expectations)
 API ──┘   (Python)   storage       │   (streaming            │
                      csv/json/zip  │    table)               ▼
                                    │                      SILVER  (dbt: incremental merge)
                                    │                         │
                                    │                         ▼
                                    │                       GOLD   (dbt: serving layer)
                                    │                         │
                                    │                         ├─► BI tools
                                    │                         └─► natural-language query
                                    │
                                    │   Unity Catalog spans all of it:
                                    │   lineage, discovery, access control
```

Extraction stays where it is. Everything from *landing* onward consolidates.

---

## Contents

- [What this repo demonstrates](#what-this-repo-demonstrates)
- [Migrating from Airflow + dbt](#migrating-from-airflow--dbt)
- [The two data-quality mechanisms](#the-two-data-quality-mechanisms)
- [The two lineage mechanisms](#the-two-lineage-mechanisms)
- [Repository layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Quickstart](#quickstart)
- [The three demos](#the-three-demos)
- [Optional: third-party data via Marketplace](#optional-third-party-data-via-marketplace)
- [Natural-language queries with Genie](#natural-language-queries-with-genie)
- [Adapting to your own data](#adapting-to-your-own-data)
- [Consider these things](#consider-these-things)
- [Cost attribution and auditability](#cost-attribution-and-auditability)
- [Cost](#cost)
- [Cleaning up](#cleaning-up)
- [What this is not](#what-this-is-not)
- [Legal Disclaimer](#legal-disclaimer)

---

## What this repo demonstrates

Three things are hard to believe without seeing them run. Each has a demo below.

1. **Auto Loader is genuinely incremental.** Land a second file and only that file is
   processed — no directory re-scan, no reprocessing.
2. **Expectations gate ingestion; dbt tests audit afterwards.** Different mechanisms,
   both included.
3. **Schema evolution needs no pipeline edit.** Add a column to a source file and it
   appears downstream.

---

## Migrating from Airflow + dbt

For a team already running Airflow and dbt, two decisions decide the migration: **how
the pipeline gets triggered**, and **what happens to the existing transformation jobs**.

### Triggering — pick one for the PoC

| | File-arrival trigger | Airflow triggers it |
|---|---|---|
| How | Databricks watches the ADLS landing path and fires when new files land | The existing extract DAG calls `DatabricksRunNowOperator` after it writes the files |
| Latency | Lowest — reacts the moment a file arrives | One more DAG hop |
| Airflow's role | Doesn't need to know the Databricks job exists | Stays the single scheduler for the whole flow |
| Best for | Criterion 3 (*blob → gold in minutes*) — the strongest demo | Teams that want one place to see and retry every run |
| Set in this repo | The `trigger:` block in [`resources/blob_to_gold.job.yml`](resources/blob_to_gold.job.yml) (already configured) | Remove that `trigger:` block and call the job from Airflow |

Both land in the same place; the choice is about *who owns the schedule*. Start with the
file-arrival trigger for the demo — it needs no Airflow change and shows the lowest
latency — then switch to `DatabricksRunNowOperator` if the customer wants Airflow to stay
the single pane of glass.

### Transformation jobs — what moves and how

| Existing job | On Databricks |
|---|---|
| **dbt models** | Lift and shift. Run the same dbt project on Databricks with the [dbt task](resources/blob_to_gold.job.yml) (this repo does exactly that). Genie Code can help convert legacy dbt/SQL idioms where they don't run as-is. |
| **Python transformation jobs** | Two paths: **(a)** re-write in PySpark and run as a job task, or **(b)** rebuild them as a Lakeflow Declarative Pipeline (LDP/SDP) — declarative, with built-in expectations and lineage, the same model as `bronze_ingest` here. |

Rule of thumb: **dbt moves as-is; hand-written Python is the real migration work.** Rebuild
the Python transforms as declarative pipelines where you want data-quality gates and
automatic lineage, and as PySpark job tasks where the logic is genuinely imperative.

---

## The two data-quality mechanisms

The most common source of confusion in a Databricks + dbt stack:

|  | Pipeline expectations | dbt tests |
|---|---|---|
| Declared in | The table definition (`CONSTRAINT … EXPECT`) | `schema.yml` (`not_null`, `unique`, …) |
| Runs | **During** the write, per row, before commit | **After** the model is built (`dbt test`) |
| Can it stop bad data? | Yes — `DROP ROW`, or `FAIL UPDATE` for atomic rollback | No — it reports the table is already wrong |
| Where results land | Pipeline UI *Data quality* tab + event log | dbt artifacts / `run_results.json` |
| Expression limits | Plain SQL only — no UDFs, no subqueries | Full SQL, can span tables |

Expectations **gate** ingestion. dbt tests **assert** business rules post-transform.
Use both: [`src/bronze_prices.sql`](src/bronze_prices.sql) and
[`dbt/models/schema.yml`](dbt/models/schema.yml).

---

## The two lineage mechanisms

The same "two mechanisms, know which one you actually need" question comes up for
lineage. This stack produces two graphs, and they cover different spans.

|  | Unity Catalog automatic lineage | dbt lineage (DAG / docs) |
|---|---|---|
| Built from | **Runtime** — the queries UC actually executed | **Static** — `ref()`/`source()` parsed from project code |
| Granularity | Table **and column** level | Model level (table-to-table) |
| Span | The whole platform: blob → bronze (pipeline), bronze → silver → gold (dbt), gold → dashboard/Genie/notebook/ad-hoc SQL | Only the dbt models: bronze sources → silver → gold |
| Setup | None — captured automatically on execution | `dbt docs generate` + `dbt docs serve`, or dbt Cloud |
| Where it lives | Catalog Explorer UI, `system.access.table_lineage` / `column_lineage`, REST API | Static `dbt docs` site / `manifest.json` |
| Sees non-dbt hops? | Yes — Auto Loader ingest and downstream BI are in the same graph | No — anything outside the dbt project is invisible |
| Available before a run? | No — a hop appears only after it has executed | Yes — it is derived from code, not execution |

**In this repo specifically:** UC lineage is the authoritative end-to-end picture —
it stitches the Auto Loader ingest (`blob → bronze`), the dbt transforms
(`bronze → silver → gold`) and any downstream dashboard or Genie query into one
graph, with no configuration and column-level detail. That is the point the PoC
is making: consolidating the transform layer onto Databricks means lineage stops
being something you assemble from per-tool artifacts.

### Is dbt lineage needed?

For the *runtime, cross-platform* picture — no. UC covers it, and covers strictly
more (the pipeline hop and downstream consumers that dbt cannot see, plus columns).

dbt lineage still earns its place at **authoring time**, where UC lineage cannot help
because nothing has run yet:

- Understanding and reviewing the transform DAG **in a PR**, before deploy.
- In-project documentation where model descriptions and tests live next to the SQL
  (`dbt docs`), useful for onboarding analysts working inside the dbt project.
- dbt-native tooling — `dbt ls --select +model+`, state-based selection, CI.

Rule of thumb: **dbt lineage for developing the transform layer; UC lineage for
operating, governing and auditing the whole thing.** They are complementary, not
redundant — but you do not need to stand up a dbt docs site to get end-to-end
lineage, and that surprises teams migrating from a dbt-only world.

---

## Repository layout

```
databricks.yml                  Bundle definition: variables, dev/prod targets
resources/
  bronze_ingest.pipeline.yml    Declarative pipeline (Auto Loader + expectations)
  blob_to_gold.job.yml          File-arrival trigger, pipeline task -> dbt task
  cost_attribution.dashboard.yml  AI/BI dashboard resource (parameterized)
src/
  bronze_prices.sql             Streaming tables reading the landing volume
  dashboards/
    cost_attribution.lvdash.json  Lakeview dashboard over system tables
dbt/
  dbt_project.yml               dbt project config
  packages.yml                  dbt_utils dependency
  macros/
    generate_schema_name.sql    Use custom schemas verbatim (see Consider these things)
  models/
    schema.yml                  Sources + dbt tests
    silver/
      silver_prices_unioned.sql     Incremental merge, unions both desks
      silver_usda_fundamentals.sql  Optional: Marketplace share
    gold/
      gold_desk_daily_summary.sql   Aggregated serving layer
      gold_agri_price_vs_usda.sql   Optional: first-party + third-party join
scripts/
  setup.sh                      Create catalog, schemas, landing volume
  generate_mock_data.py         Mock commodity price feeds, incl. bad rows
  upload_batch.sh               Land files ("the orchestrator just ran")
sql/
  cost_attribution.sql          10 verified system-table queries (cost + audit)
  query_tags.sql                How to tag ad-hoc SQL, with the syntax traps
genie/
  gold_desk_analytics.genie.json  Genie space over the gold layer (deployable)
  README.md                       How to create/iterate the Genie space
dashboards/
  README.md                     Databricks-maintained dashboards + required grants
```

---

## Prerequisites

| Requirement | Notes |
|---|---|
| Databricks workspace with Unity Catalog | Any cloud |
| Databricks CLI | `databricks --version`; authenticate with `databricks auth login` |
| A serverless or Pro **SQL warehouse** | Executes the dbt-generated SQL. `databricks warehouses list` |
| Permission to create a catalog | Or reuse an existing one via `--var` |
| Python 3.9+ | Only for the mock-data generator |

Both the pipeline and the dbt task use serverless compute, so there is no cluster
configuration.

---

## Quickstart

Everything is driven by one variable, `project`. Pass it once and the catalog,
pipeline and job names all follow:

| `--var="project=acme"` produces | |
|---|---|
| Catalog | `acme_lakehouse` |
| Pipeline | `acme-bronze-ingest` |
| Job | `acme-blob-to-gold` |

```bash
# Set these once per deployment
PROFILE=myprofile
PROJECT=acme
WAREHOUSE=<warehouse-id>          # databricks warehouses list --profile $PROFILE

# 0. Authenticate (once)
databricks auth login --host https://<your-workspace> --profile $PROFILE

# 1. Create catalog, schemas and the landing volume
./scripts/setup.sh $PROFILE $WAREHOUSE ${PROJECT}_lakehouse

# 2. Generate mock source files locally
python3 scripts/generate_mock_data.py --batches 3 --rows 500

# 3. Deploy
databricks bundle validate -t dev --profile $PROFILE \
  --var="project=$PROJECT" --var="warehouse_id=$WAREHOUSE"
databricks bundle deploy -t dev --profile $PROFILE \
  --var="project=$PROJECT" --var="warehouse_id=$WAREHOUSE"

# 4. Land the first batch, then run end to end
./scripts/upload_batch.sh $PROFILE ${PROJECT}_lakehouse
databricks bundle run blob_to_gold -t dev --profile $PROFILE \
  --var="project=$PROJECT" --var="warehouse_id=$WAREHOUSE"
```

To avoid repeating the variables, export them instead:

```bash
export BUNDLE_VAR_project=acme
export BUNDLE_VAR_warehouse_id=<warehouse-id>
```

Or set `variables.<name>.default` in `databricks.yml`.

**Deploying more than one project into the same workspace** works as long as each
uses a distinct `project` slug — resource names must be unique per workspace, and
the pipeline API rejects duplicates.

**Using an existing catalog** that does not follow the `<project>_lakehouse`
convention: pass `--var="catalog=<name>"` as well. `setup.sh` detects a catalog
that already exists and only creates the schemas and volume inside it, so it works
without `CREATE CATALOG` on the metastore.

### Verify it worked

```sql
SELECT desk, COUNT(*) FROM acme_lakehouse.silver.silver_prices_unioned GROUP BY desk;
SELECT * FROM acme_lakehouse.gold.gold_desk_daily_summary LIMIT 20;
```

---

## The three demos

### 1. Incremental ingestion

```bash
python3 scripts/generate_mock_data.py --batches 1 --rows 200 --seed 99
./scripts/upload_batch.sh $PROFILE ${PROJECT}_lakehouse
databricks bundle run bronze_ingest -t dev --profile $PROFILE \
  --var="project=$PROJECT" --var="warehouse_id=$WAREHOUSE"
```

Confirm only the new file was read:

```sql
SELECT regexp_extract(_source_file, '([^/]+)$', 1) AS file,
       COUNT(*) AS rows, MIN(_ingested_at) AS ingested
FROM <catalog>.bronze.bronze_agriculture_prices
GROUP BY 1 ORDER BY ingested;
```

Earlier files keep their original `_ingested_at`; only the new file has a new one.

### 2. Expectations catching bad data

The generator deliberately seeds four bad rows per file: a negative price, a null
delivery date, an implausible outlier and a zero volume.

Open the pipeline's **Data quality** tab, or query the event log:

```sql
SELECT explode(from_json(
         get_json_object(details, '$.flow_progress.data_quality.expectations'),
         'array<struct<name:string,passed_records:bigint,failed_records:bigint>>')) AS e
FROM event_log(TABLE(<catalog>.bronze.bronze_agriculture_prices))
WHERE get_json_object(details, '$.flow_progress.data_quality') IS NOT NULL;
```

`DROP ROW` constraints remove rows before they reach bronze; warn-only constraints
keep the row and record the violation:

```sql
SELECT COUNT(*) FROM <catalog>.bronze.bronze_agriculture_prices WHERE price <= 0;    -- 0
SELECT COUNT(*) FROM <catalog>.bronze.bronze_agriculture_prices WHERE price > 5000;  -- kept
```

For an atomic rollback instead, change `required_delivery` in
`src/bronze_prices.sql` to `ON VIOLATION FAIL UPDATE` and re-run.

### 3. Schema evolution

Add columns to a source CSV and re-land it. The pipeline logs:

```
Flow ... has encountered a schema change during execution and terminated.
A new update using the new schema will be automatically started.
```

The retry succeeds, the new columns exist, and historical rows are `NULL`.

> **Note:** `databricks bundle run` exits non-zero on the *first* update in this
> sequence even though the automatic retry succeeds. This is by design, not a
> flake: the schema change **terminates the running update** and Auto Loader
> **starts a brand-new update** with the evolved schema (the log line above).
> `bundle run` is monitoring that first update, so it returns its non-zero exit
> status and never watches the successor. Account for that in CI — e.g. treat a
> schema-evolution run as success if the *latest* pipeline update succeeded
> rather than trusting the command's exit code.

---

## Optional: third-party data via Marketplace

Two models join a public Delta Sharing dataset to the first-party feed, showing
governed third-party data with **no ingestion pipeline and no copy**.

1. In your workspace open **Marketplace** and get instant access to
   *USDA Long Term Agricultural Projection* (John Snow Labs, free).
2. Note the catalog name it creates.
3. If it differs from the default, set `USDA_CATALOG`.

Skip it with `dbt build --exclude tag:marketplace`, or delete
`silver_usda_fundamentals.sql` and `gold_agri_price_vs_usda.sql`.

---

## Natural-language queries with Genie

The gold layer is the serving surface — the last box in the diagram is
*natural-language query*, and that is a [Genie space](https://docs.databricks.com/genie/)
over the gold tables. A trader asks questions in plain English; Genie generates
and runs the SQL. This repo ships the space as a version-controlled, deployable
artifact rather than something you hand-build in the UI.

```
genie/
  gold_desk_analytics.genie.json   The space: tables, sample questions,
                                    certified SQL, and text instructions
  README.md                        Create / iterate / export commands
```

It points at `gold_desk_daily_summary` and `gold_agri_price_vs_usda`, and carries
sample questions ("Which desk traded the most notional last month?", "Are we
trading wheat above or below the USDA farm-price projection?"), certified example
queries, and a `text_instructions` block encoding the grain and business context
Genie needs — e.g. that `desk_to_usda_price_index` is an **index, not a currency
comparison** (the desk feed is EUR/lot, USDA is USD/bushel, deliberately not
reconciled), so Genie never reports it as an absolute price gap.

Create it (the JSON is parameterized on the `demo_lakehouse` catalog; remap if
yours differs):

```bash
databricks genie create-space --profile <profile> --json "{
  \"warehouse_id\": \"<warehouse-id>\",
  \"title\": \"Gold desk analytics\",
  \"parent_path\": \"/Workspace/Users/<you>/genie_spaces\",
  \"serialized_space\": $(cat genie/gold_desk_analytics.genie.json | jq -c '.' | jq -Rs '.')
}"
```

Full deploy, iterate, and export instructions — including editing the questions
and pushing updates back — are in [`genie/README.md`](genie/README.md).

> The gold tables must exist and be populated first (run the pipeline + `dbt
> build`). A space over empty or missing tables has nothing to answer.

---

## Adapting to your own data

### Variables you set

All naming and compute is driven by four bundle variables (defined in
`databricks.yml`). Pass them with `--var="name=value"` on `bundle deploy`/`run`,
export them as `BUNDLE_VAR_<name>`, or set `variables.<name>.default` in
`databricks.yml`.

| Variable | Required | Default | What it is / how to find it |
|---|---|---|---|
| `project` | No | `demo` | Short slug that prefixes the catalog and resource names (`<project>_lakehouse`, `<project>-bronze-ingest`, `<project>-blob-to-gold`). Lowercase, no spaces. |
| `warehouse_id` | **Yes** | *(none)* | Serverless/Pro SQL warehouse that runs the dbt-generated SQL. The dbt task cannot run without it. Get it from `databricks warehouses list --profile <profile>` (the `ID` column) or the warehouse's **Connection details** in the UI. |
| `catalog` | No | `${project}_lakehouse` | Unity Catalog catalog holding the landing/bronze/silver/gold schemas. Override only if you want a name that does not follow the `<project>_lakehouse` convention (e.g. an existing shared catalog). |
| `landing_schema` | No | `landing` | Schema that holds the landing volume (stands in for the object-storage landing zone). |

The **workspace host is not a variable** — it comes from your CLI profile
(`--profile <profile>`), so nothing is hardcoded. List profiles with
`databricks auth profiles`.

```bash
# Minimal: only warehouse_id is mandatory
databricks bundle deploy -t dev --profile <profile> \
  --var="project=acme" --var="warehouse_id=<warehouse-id>"

# Or export once, then omit the flags
export BUNDLE_VAR_project=acme
export BUNDLE_VAR_warehouse_id=<warehouse-id>
```

### Code you edit

| To change | Edit |
|---|---|
| Read real object storage instead of a volume | Point `read_files()` in `src/bronze_prices.sql` at an `abfss://`/`s3://` path covered by a UC external location |
| Your own file schema | `schemaHints` in `src/bronze_prices.sql`, then the silver model |
| Your own quality rules | `CONSTRAINT … EXPECT` clauses in `src/bronze_prices.sql` |
| Trigger from an existing orchestrator | Remove the `trigger:` block in `resources/blob_to_gold.job.yml` and call the job externally |

---

## Consider these things

Each of these cost real debugging time.

- **`STREAM` is mandatory.** `FROM STREAM read_files(...)` is incremental;
  `FROM read_files(...)` is a batch read that re-scans the whole path every run.
- **Default Storage workspaces reject `catalogs create`** via REST, which demands a
  `storage_root` then refuses the metastore's own root. `setup.sh` uses SQL DDL,
  which handles it.
- **File-arrival trigger values must exceed 60 seconds.** The API rejects lower.
- **Do not pass `--target` to the dbt task.** Databricks generates a `profiles.yml`
  with one target named `databricks_cluster`; `dbt build --target prod` exits 2.
- **dbt *appends* a custom schema to the target schema** by default, so a task with
  `schema: silver` plus a model with `schema='silver'` yields `silver_silver`.
  `macros/generate_schema_name.sql` overrides this.
- **Resolve the bronze source catalog from `target.database`**, not a hardcoded name —
  otherwise deploying to a differently-named catalog silently looks in the wrong place.
- **Third-party schemas are not internally consistent.** USDA labels the farm price
  `Farm price` for wheat/corn/barley but `Soybean price, farm` for soybean. A dbt
  `not_null` test caught it; `silver_usda_fundamentals.sql` normalises it.
- **`SET QUERY_TAGS` syntax is strict.** Single quotes only, one key per statement,
  and it fails when chained with a query in a single multi-statement API call.
- **Serverless DBUs are not attributed by resource tags alone** — that needs a
  serverless budget policy. Tags still land on the resource; they just do not
  reach `system.billing.usage.custom_tags` for serverless usage.
- **Billing data lags roughly an hour.** A tagged run will not show up in
  `system.billing.usage` immediately; `system.query.history` is much faster.

---

## Cost attribution and auditability

Two priorities usually arrive together: *who is spending what*, and *who touched
what*. Both are answerable from Unity Catalog system tables with no extra tooling
— but only if the workloads are tagged. This repo tags everything it creates.

### Two tagging mechanisms, for two kinds of workload

|  | Resource tags | Query tags |
|---|---|---|
| Set where | `tags:` on the job/pipeline in `resources/*.yml` | `SET QUERY_TAGS['k'] = 'v'` per session |
| Attributes | Scheduled pipelines and jobs | Ad-hoc SQL a human runs |
| Lands in | `system.billing.usage.custom_tags` | `system.query.history.query_tags` |
| Applied automatically? | Yes, on every deploy | No — the analyst must set them |

Both this repo's job and pipeline carry the same tag set, so one filter returns
the whole pipeline's spend:

```yaml
tags:
  project: ${var.project}
  pipeline: blob-to-gold
  layer: bronze              # or `orchestration` on the job
  environment: ${bundle.target}
  managed_by: databricks-asset-bundle
```

### Serverless — read this before relying on tags

Resource tags reliably attribute **classic** compute. For **serverless**, tags on
the job or pipeline do not attribute DBUs by themselves: you need a **serverless
budget policy**, whose tags flow into `custom_tags` automatically. Create one in
the account console, then set `budget_policy_id` in `resources/*.yml` (both files
have a commented placeholder).

Without a policy, serverless usage still appears in `system.billing.usage` and is
attributable by `job_id` / `dlt_pipeline_id` — you just cannot group it by your
own tag vocabulary.

### Tagging ad-hoc SQL

`SET QUERY_TAGS` is the only way to attribute a query someone types by hand:

```sql
SET QUERY_TAGS['team']    = 'agriculture-desk';
SET QUERY_TAGS['purpose'] = 'adhoc-exploration';
-- every query in this session now carries those tags
```

Exact syntax and the traps (single quotes only, one key per statement, does not
work chained in a multi-statement call) are in
[`sql/query_tags.sql`](sql/query_tags.sql).

**Do not rely on discipline alone.** Two structural approaches give coverage with
no user action: a **SQL warehouse per team** (warehouse id is always recorded), and
a **serverless budget policy per team**. Query tags then add finer detail on top.

Useful for free: dbt tags its own queries with `@@`-prefixed keys, so dbt traffic
is separable from human queries immediately.

### Ready-made queries

[`sql/cost_attribution.sql`](sql/cost_attribution.sql) — ten queries, all verified
against a live workspace:

| # | Question |
|---|---|
| 1 | Spend by project / layer / environment |
| 2 | Untagged spend — the governance gap; run this first |
| 3 | This pipeline's own cost by SKU |
| 4 | Who runs the expensive ad-hoc queries |
| 5 | Ad-hoc spend grouped by query tag |
| 6 | The 20 most expensive queries, with `statement_text` |
| 7 | Failed queries — a permissions/reliability signal |
| 8 | **Audit:** who accessed which table |
| 9 | **Audit:** who changed permissions |
| 10 | Did a pipeline silently stop? |

### Dashboards

See [`dashboards/`](dashboards/README.md) for the Databricks-maintained dashboards
that cover this — the Databricks Labs **Cost Observability** dashboard, the
official **System Tables** demo bundle (including warehouse cost attribution), and
the required system-table grants.

---

## Cost

Everything runs serverless. A full end-to-end run is a few cents; the SQL warehouse
dominates because it executes the dbt-generated SQL. Attribute spend with:

```sql
SELECT sku_name, SUM(usage_quantity) AS dbus
FROM system.billing.usage
WHERE usage_date >= current_date() - 7
  AND (usage_metadata.dlt_pipeline_id = '<pipeline-id>'
    OR usage_metadata.job_id = '<job-id>')
GROUP BY sku_name;
```

---

## Cleaning up

```bash
databricks bundle destroy -t dev --profile $PROFILE \
  --var="project=$PROJECT" --var="warehouse_id=$WAREHOUSE"
databricks catalogs delete ${PROJECT}_lakehouse --force --profile $PROFILE
```

`bundle destroy` removes the job and pipeline. The catalog, schemas, volume and
tables were created outside the bundle by `setup.sh`, so delete them separately.

---

## What this is not

This is not intended for production use. The code is provided for exploration and
educational purposes only.

It is the responsibility of the customer to review, adapt, and validate everything
here against their own data, requirements, and operational standards before any
real-world use.

---

## Legal Disclaimer

The code in this project is provided for exploration and educational purposes only
and is not formally supported by Databricks under any Service Level Agreements
(SLAs). It is provided AS-IS, without any warranties or guarantees of any kind.

Databricks does not provide SLAs on this material, and it should not be relied upon
for production workloads. Adapting this content to your own data and environment —
and ensuring its correctness, security, and fitness for purpose — is the sole
responsibility of the Databricks customer.

Please do not submit support tickets to Databricks for issues related to the use of
this project. Any issues raised on this repository will be reviewed as time allows,
but there are no formal SLAs for support.

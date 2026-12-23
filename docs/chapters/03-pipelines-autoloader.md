---
chapter: "Part 1 · Developing code (23%)"
---
# 3. Lakeflow Declarative Pipelines & Auto Loader

<span class="obj">1.4</span> Build production streaming pipelines with Lakeflow Pipelines and Auto Loader
<span class="obj">1.6</span> Choose between a streaming table and a materialized view based on latency, cost and refresh needs
<span class="obj">1.8</span> Choose between Spark Structured Streaming and Declarative Pipelines for scalable ETL

This is the most heavily tested chapter in Section 1. **Lakeflow Spark Declarative Pipelines** (the exam says "Lakeflow Pipelines"; formerly **Delta Live Tables**) let you declare *what* tables should contain, and the engine works out *how*: ordering, incremental processing, checkpoints, retries, compute and data quality. **Auto Loader** is how those pipelines (and plain Structured Streaming jobs) ingest files incrementally.

---

## 3.1 The declarative model

In an imperative job you write: read this, transform it, `MERGE` into that table, remember where you stopped. In a declarative pipeline you write **dataset definitions**:

```mermaid
flowchart LR
    F[(Cloud files<br/>/Volumes/.../landing)] -->|Auto Loader| B[orders_bronze<br/>STREAMING TABLE]
    B --> S[orders_silver<br/>STREAMING TABLE<br/>+ expectations]
    S --> G1[daily_revenue<br/>MATERIALIZED VIEW]
    C[customers_silver<br/>SCD2 via AUTO CDC] --> G1
    S --> V[[orders_enriched<br/>TEMPORARY VIEW]]
    V --> G2[top_customers<br/>MATERIALIZED VIEW]
```

The pipeline engine:

1. **Parses** every source file and builds the **dependency graph** (the DAG) from the references between datasets.
2. **Validates** schemas and references before touching data.
3. **Runs** each dataset in dependency order, in parallel where possible, on managed (usually serverless) compute.
4. **Tracks progress** with checkpoints for streaming tables and with incremental-refresh metadata for materialized views.
5. **Records everything** (row counts, expectation results, lineage, errors) in the **event log** (Chapter 12).

### The three dataset types

| Dataset | Python | SQL | What it is |
|---|---|---|---|
| **Streaming table** | `@dp.table` returning a *streaming* DataFrame, or `dp.create_streaming_table()` plus flows | `CREATE OR REFRESH STREAMING TABLE` | A Delta table fed by **append-only, incremental** flows. Each input row is processed **once**. |
| **Materialized view** | `@dp.materialized_view` (or `@dp.table` returning a *batch* DataFrame) | `CREATE OR REFRESH MATERIALIZED VIEW` | A Delta table whose contents always equal the query result as of the last refresh. Refreshed **incrementally when possible**, fully recomputed otherwise. |
| **Temporary view** | `@dp.temporary_view` | `CREATE TEMPORARY VIEW` | A named intermediate result used inside the pipeline. Not published. |

!!! info "Python API names"
    The current Python module is `from pyspark import pipelines as dp`. Older code uses `import dlt` with `@dlt.table`, `dlt.read()`, `dlt.read_stream()` and `dlt.apply_changes()`. The new API reads datasets with normal Spark calls: `spark.read.table("x")` and `spark.readStream.table("x")`. Both styles may appear on the exam, and they mean the same thing.

---

## 3.2 Auto Loader from the inside

Auto Loader is the `cloudFiles` streaming source. It finds **new files** in cloud storage and processes each **exactly once**, even across restarts.

<iframe class="anim-frame tall" src="../../assets/animations/autoloader.html" loading="lazy" title="Animation: Auto Loader"></iframe>
<p class="anim-print-note">Interactive animation in the online edition: "Auto Loader: discovery, exactly-once and schema evolution".</p>

### How it discovers files

| Mode | How it works | When to use |
|---|---|---|
| **Directory listing** (default) | Lists the input path each micro-batch and compares with what it has seen | Simple setup, moderate file counts |
| **File notification** (`cloudFiles.useNotifications = true`) | Subscribes to cloud storage events through a queue (SQS/SNS, Event Grid/Queue Storage, Pub/Sub) that Auto Loader can create for you | Very large directories with high file arrival rates. Listing millions of files gets slow. Needs cloud permissions to create queues. |
| **Managed file events** (`cloudFiles.useManagedFileEvents = true`) | Unity Catalog tracks file events for an **external location** once file events are enabled on it, and Auto Loader reads from that shared feed | Newer, recommended for external locations: notification-level performance without managing your own queues |

### How it guarantees exactly-once

Auto Loader stores the **paths of discovered files in a RocksDB key-value store inside the stream's checkpoint**. A file already in that store is never processed again, even if it's listed again or the stream restarts. That's why you must **never delete or share checkpoints casually**: delete the checkpoint and every file is new again.

!!! danger "Exam trap"
    If a source file is **overwritten in place** with new content, Auto Loader ignores it by default, because the path is already recorded. `cloudFiles.allowOverwrites = true` changes that, but it can produce duplicates. The better fix is for upstream systems to write new file names.

### Options you must know

| Option | Purpose |
|---|---|
| `cloudFiles.format` | `json`, `csv`, `parquet`, `avro`, `orc`, `xml`, `text`, `binaryFile` |
| `cloudFiles.schemaLocation` | Where the inferred schema and its history are stored. **Required** for schema inference outside pipelines. Pipelines manage it for you. |
| `cloudFiles.inferColumnTypes` | For JSON/CSV, infer real types instead of strings (default `false` in plain Auto Loader) |
| `cloudFiles.schemaHints` | Force types for some columns, for example `"amount DECIMAL(18,2), event_ts TIMESTAMP"` |
| `cloudFiles.schemaEvolutionMode` | `addNewColumns` · `rescue` · `failOnNewColumns` · `none` (see below) |
| `cloudFiles.maxFilesPerTrigger` / `cloudFiles.maxBytesPerTrigger` | Cap each micro-batch (default 1,000 files). Use for backfills and to smooth load. |
| `cloudFiles.includeExistingFiles` | Process files already present when the stream first starts (default `true`) |
| `cloudFiles.useNotifications` / `cloudFiles.useManagedFileEvents` | Discovery mode |
| `cloudFiles.backfillInterval` | Periodic full listing to catch files a notification missed |
| `cloudFiles.cleanSource` | Move or delete source files after they've been processed and retained for a while (newer runtimes) |
| `rescuedDataColumn` | Name of the rescued-data column (default `_rescued_data`) |

### Schema inference and evolution

On first start, Auto Loader samples files (by default up to 50 GB or 1,000 files), infers a schema and writes it to `schemaLocation/_schemas/0`. From then on:

| `schemaEvolutionMode` | A new column appears in the data → |
|---|---|
| **`addNewColumns`** (default when you don't give a schema) | The stream **fails** with an `UnknownFieldException`, after recording the new schema. When it **restarts**, it continues with the column added. In pipelines, and in jobs with retries, the restart is automatic. |
| **`rescue`** | The schema never changes. Unexpected columns go into `_rescued_data` as JSON. The stream doesn't fail. |
| **`failOnNewColumns`** | The stream fails and stays failed until you update the schema or remove the offending file. |
| **`none`** | The schema never changes, new columns are ignored, and nothing is rescued unless you set `rescuedDataColumn`. |

The **rescued data column** also catches values that don't fit the schema: a string in an integer column, a field whose name differs only by case, a malformed value. That means bad data is **kept, not silently dropped**, and you can route it to a quarantine table.

```python
# Plain Structured Streaming with Auto Loader (outside a pipeline)
bronze = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/Volumes/book/lab/chk/orders_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaHints", "amount DECIMAL(18,2)")
    .load("/Volumes/book/lab/landing/orders/")
    .select("*", "_metadata.file_path", "_metadata.file_modification_time"))

(bronze.writeStream
    .option("checkpointLocation", "/Volumes/book/lab/chk/orders_bronze")
    .trigger(availableNow=True)          # process everything new, then stop
    .toTable("book.lab.orders_bronze"))
```

!!! tip "`_metadata`"
    Every file source exposes a hidden `_metadata` struct: `file_path`, `file_name`, `file_size`, `file_modification_time`, `file_block_start` and more. Keep `file_path` in bronze. It's what lets you trace a bad row back to its file.

---

## 3.3 Writing a pipeline in Python

```python
# src/sales_pipeline/transformations/orders.py
from pyspark import pipelines as dp
from pyspark.sql import functions as F

landing = spark.conf.get("source_path")        # set in the pipeline's configuration

# BRONZE — streaming table fed by Auto Loader. Schema location is managed by the pipeline.
@dp.table(
    name="orders_bronze",
    comment="Raw orders exactly as received",
    table_properties={"pipelines.reset.allowed": "false"},   # protect raw history from full refresh
)
def orders_bronze():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .load(f"{landing}/orders")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path")))

# SILVER — streaming table with expectations (Chapter 11)
@dp.table(name="orders_silver", cluster_by=["order_date"])
@dp.expect_or_drop("valid_id", "order_id IS NOT NULL")
@dp.expect_or_fail("non_negative_amount", "amount >= 0")
@dp.expect("has_customer", "customer_id IS NOT NULL")      # warn: keep row, record metric
def orders_silver():
    return (spark.readStream.table("orders_bronze")
            .withWatermark("_ingested_at", "1 hour")
            .dropDuplicatesWithinWatermark(["order_id"])     # replayed files don't create duplicates
            .select("order_id", "customer_id",
                    F.to_date("order_ts").alias("order_date"),
                    F.col("amount").cast("decimal(18,2)").alias("amount")))

# GOLD — materialized view: always correct, refreshed incrementally when possible
@dp.materialized_view(name="daily_revenue")
def daily_revenue():
    return (spark.read.table("orders_silver")
            .groupBy("order_date")
            .agg(F.sum("amount").alias("revenue"),
                 F.countDistinct("customer_id").alias("buyers")))
```

!!! note "Reading inside a pipeline"
    `spark.readStream.table("orders_bronze")` reads the dataset **incrementally** (only new rows). `spark.read.table("orders_silver")` reads it as a **batch** (a full snapshot), which is what a materialized view wants. Unqualified names resolve to the pipeline's default catalog and schema.

### The same pipeline in SQL

```sql
CREATE OR REFRESH STREAMING TABLE orders_bronze
  COMMENT 'Raw orders exactly as received'
  TBLPROPERTIES ('pipelines.reset.allowed' = 'false')
AS SELECT *, current_timestamp() AS _ingested_at, _metadata.file_path AS _source_file
   FROM STREAM read_files('${source_path}/orders', format => 'json');

CREATE OR REFRESH STREAMING TABLE orders_silver (
  CONSTRAINT valid_id            EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_amount EXPECT (amount >= 0)          ON VIOLATION FAIL UPDATE,
  CONSTRAINT has_customer        EXPECT (customer_id IS NOT NULL)
)
CLUSTER BY (order_date)
AS SELECT order_id, customer_id, to_date(order_ts) AS order_date,
          CAST(amount AS DECIMAL(18,2)) AS amount
   FROM STREAM(orders_bronze);

CREATE OR REFRESH MATERIALIZED VIEW daily_revenue AS
SELECT order_date, SUM(amount) AS revenue, COUNT(DISTINCT customer_id) AS buyers
FROM orders_silver
GROUP BY order_date;
```

Key SQL points:

- `STREAM read_files(...)` and `STREAM(table)` mark a source as **streaming**. Without `STREAM`, a streaming table definition fails, because it needs a streaming source.
- `read_files` in a streaming context **is Auto Loader**.
- The legacy `LIVE.` prefix (`FROM LIVE.orders_bronze`) is no longer needed with Unity Catalog publishing. You may still see it in older questions.

### Flows: several sources into one table

A **flow** is a query that writes into a target. `@dp.table` creates a table and its flow together. To feed one streaming table from several sources, declare the table once and add **append flows**:

```python
dp.create_streaming_table("all_events")

@dp.append_flow(target="all_events", name="events_eu")
def events_eu():
    return spark.readStream.table("book.raw.events_eu")

@dp.append_flow(target="all_events", name="events_us")
def events_us():
    return spark.readStream.table("book.raw.events_us")
```

Each flow has its **own checkpoint**, so you can add a new region's flow later without reprocessing the others. A one-off backfill can be an append flow with `once=True`.

### Sinks

Pipelines can also write **outside** their managed tables, for example to Kafka, Event Hubs or an external Delta table, by declaring a **sink** and an append flow into it:

```python
dp.create_sink("alerts_kafka", "kafka",
               {"kafka.bootstrap.servers": "broker:9092", "topic": "order-alerts"})

@dp.append_flow(target="alerts_kafka")
def big_orders():
    return (spark.readStream.table("orders_silver")
            .filter("amount > 10000")
            .selectExpr("CAST(order_id AS STRING) AS key", "to_json(struct(*)) AS value"))
```

---

## 3.4 Running pipelines in production

| Setting | Options | What to know |
|---|---|---|
| **Pipeline mode** | **Triggered**: process what's available, then stop. **Continuous**: keep running and process data as it arrives. | Triggered + a schedule is cheaper for latency in minutes or hours. Continuous is for low latency and keeps compute running. |
| **Compute** | **Serverless** (recommended) or classic | Serverless enables incremental refresh of materialized views and removes cluster sizing. |
| **Update type** | **Refresh** (incremental) · **Full refresh** (truncate and recompute everything) · **Refresh selected tables** | A full refresh of a streaming table reprocesses **all source data still available**. If the source files have expired, data is lost. Protect bronze with `pipelines.reset.allowed = false`. |
| **Development vs production** | Development runs (for example from the pipeline editor) reuse compute and don't retry. Production runs retry failed flows and restart compute on recoverable errors. | Exam: "automatic retries on failure" → production mode. |
| **Publishing** | A default **catalog** and **schema**. Datasets may be published to other schemas with fully qualified names. | The pipeline owner (or run-as identity) needs privileges to create tables in those schemas. |
| **Scheduling** | A **pipeline task** in a Lakeflow Job, or a schedule on the pipeline itself | A job lets you put the pipeline between other tasks (Chapter 5). |

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> CREATED
    CREATED --> WAITING_FOR_RESOURCES
    WAITING_FOR_RESOURCES --> INITIALIZING
    INITIALIZING --> SETTING_UP_TABLES: graph built, schemas validated
    SETTING_UP_TABLES --> RUNNING
    RUNNING --> COMPLETED: triggered pipeline finished
    RUNNING --> FAILED
    RUNNING --> CANCELED
    RUNNING --> RUNNING: continuous mode
```

<iframe class="anim-frame" src="../../assets/animations/pipeline-modes.html" loading="lazy" title="Animation: Pipeline modes and refreshes"></iframe>
<div class="anim-print-note">Animation (online version): Triggered vs continuous, development vs production mode, validate, and why a full refresh can lose data.</div>

---

## 3.5 Streaming table or materialized view?

This is objective **1.6**, and the exam phrases it as a trade-off between **latency, cost and refresh behaviour**. Step through the animation first.

<iframe class="anim-frame tall" src="../../assets/animations/pipeline-refresh.html" loading="lazy" title="Animation: streaming tables and materialized views during refreshes"></iframe>
<p class="anim-print-note">Interactive animation in the online edition: "Streaming tables vs materialized views across refreshes".</p>

| | Streaming table | Materialized view |
|---|---|---|
| **Source requirement** | Append-only stream (files, Kafka, a Delta table that only gets appends) | Anything you can query in batch: joins, aggregations, tables with updates and deletes |
| **Processing guarantee** | Each input row processed **exactly once**. Old rows are never recomputed. | Result always **equals the query** over current source data as of the refresh |
| **When source rows are updated or deleted** | The stream **fails** by default. Use `skipChangeCommits` to ignore those commits (the change isn't reflected), or use AUTO CDC (Chapter 4). | Reflected automatically at the next refresh |
| **When you change the query logic** | Only **new** rows use the new logic. Old rows need a full refresh to be reprocessed. | The next refresh recomputes with the new logic |
| **Latency** | Lowest: seconds to minutes, continuous mode possible | Refresh-based: minutes to hours |
| **Cost per update** | Proportional to **new data** only | Incremental refresh when possible (serverless), otherwise a **full recompute** of the query |
| **Typical layer** | Bronze ingestion, silver cleansing, append-heavy event data | Gold aggregates, joins of dimensions and facts, anything that must stay correct as sources change |

!!! abstract "Internals: how a materialized view refreshes incrementally"
    On serverless, the engine analyses the MV's query and the changes in its sources since the last refresh. It uses **row tracking**, **change data feed** and **deletion vectors** on the source Delta tables to compute only what changed, then picks a strategy (row-based merge, partition overwrite, append-only, or complete recompute). The event log's `planning_information` events show which strategy each refresh used and, if it fell back to a full recompute, why. Non-deterministic functions such as `current_timestamp()` in the query force full recomputes.

### Streaming tables and materialized views outside pipelines

In Databricks SQL you can create them **standalone**. Databricks creates a managed pipeline behind the scenes:

```sql
CREATE OR REFRESH STREAMING TABLE book.lab.web_events_raw
  SCHEDULE EVERY 15 MINUTES
AS SELECT * FROM STREAM read_files('/Volumes/book/lab/landing/web/', format => 'json');

CREATE OR REFRESH MATERIALIZED VIEW book.lab.web_daily
  SCHEDULE CRON '0 0 * * * ?'          -- hourly, Quartz cron syntax
AS SELECT date(ts) AS d, count(*) AS events FROM book.lab.web_events_raw GROUP BY 1;

REFRESH MATERIALIZED VIEW book.lab.web_daily;   -- manual refresh
```

Newer releases can also refresh a table **when its sources change** instead of on a fixed schedule. Check the current SQL reference for the trigger syntax.

!!! question "How the exam asks this"
    - *"Ingest JSON files continuously with the lowest latency, each file processed once"* → **streaming table** with Auto Loader.
    - *"A gold table joins orders with a customer dimension that receives updates, and must always reflect current customer attributes"* → **materialized view**.
    - *"An aggregate table should cost as little as possible and only be up to date every morning"* → **materialized view**, triggered or scheduled daily.
    - *"A streaming table fails because its upstream Delta table received a DELETE for GDPR"* → read with **`skipChangeCommits`** (and handle the deletion downstream separately), or redesign with AUTO CDC or a materialized view.

---

## 3.6 Structured Streaming or Declarative Pipelines?

Objective **1.8**. Both run on the same Spark Structured Streaming engine. The difference is how much you manage yourself.

| You need… | Choose |
|---|---|
| Declarative definitions, automatic dependency ordering, managed checkpoints, built-in data quality expectations, AUTO CDC, lineage and an event log, with as little code as possible | **Declarative Pipelines** |
| Fine-grained control of the micro-batch: `foreachBatch` with custom `MERGE` logic, writes to several tables per batch, calls to external APIs | **Structured Streaming** (pipelines now support some of this with sinks, but full `foreachBatch` control is the Structured Streaming home ground) |
| Arbitrary stateful processing (`transformWithState`, `applyInPandasWithState`) or a custom source or sink | **Structured Streaming** |
| Existing, well-tested Structured Streaming code you don't want to rewrite | **Structured Streaming** |
| SQL-only team building ingestion and transformations | **Declarative Pipelines** (or standalone streaming tables and materialized views) |
| Very low latency with full control over triggers (including real-time mode) | **Structured Streaming** |
| Materialized views with automatic incremental refresh | **Declarative Pipelines** (or Databricks SQL) |

!!! danger "Exam trap"
    "Declarative Pipelines can't do streaming" is false. Streaming tables *are* streaming. And "Structured Streaming automatically enforces data quality rules" is false: expectations are a pipelines feature. In plain Structured Streaming you write the checks yourself.

---

## 3.7 Lab

!!! example "Lab (Free Edition)"
    1. Upload three small JSON files of orders to `/Volumes/book/lab/landing/orders/`.
    2. Create a pipeline (**Jobs & Pipelines → Create → ETL pipeline**), serverless, default catalog `book`, schema `lab`. Paste the Python code from §3.3 and set the configuration key `source_path` to `/Volumes/book/lab/landing`.
    3. Run it. Open the graph and check the row counts and expectation metrics.
    4. Add a fourth file with a **new column** `coupon_code`. Run again and watch the schema evolve.
    5. Add a file with `"amount": "abc"`. Find the value in `_rescued_data` in bronze.
    6. Click **Full refresh** on `orders_bronze`. It's refused because of `pipelines.reset.allowed = false`.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 3.1: A new column arrives in the landing folder" markdown>

<div class="sc-step" data-label="Problem" markdown>

An Auto Loader stream reads JSON orders into a bronze streaming table. The vendor starts sending a new field, `coupon_code`, without telling you. What happens with each schema evolution mode, and which one keeps the data and the pipeline running?

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>file</th><th>fields</th></tr></thead><tbody>
<tr><td>orders_0601.json</td><td>order_id, amount, ts</td></tr>
<tr><td>orders_0602.json</td><td>order_id, amount, ts</td></tr>
<tr class="row-new"><td>orders_0603.json</td><td>order_id, amount, ts, coupon_code</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
from pyspark import pipelines as dp

@dp.table(name="bronze_orders")
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # the default
            .load("/Volumes/raw/vendor/orders/"))
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. Auto Loader inferred the schema from the first files and stored it under the schema location: `order_id, amount, ts`.
2. `orders_0603.json` arrives with `coupon_code`. Auto Loader detects a column that isn't in the stored schema.
3. With **addNewColumns**, it adds `coupon_code` to the stored schema and **stops the stream** with an `UnknownFieldException`.
4. In a declarative pipeline the update **restarts automatically** and continues with the new schema. Older rows have `coupon_code = NULL`.

<p class="sc-cap"><strong>bronze_orders after the restart</strong></p>
<table><thead><tr><th>order_id</th><th>amount</th><th>coupon_code</th></tr></thead><tbody>
<tr><td>501</td><td>120.0</td><td>NULL</td></tr>
<tr><td>502</td><td>80.0</td><td>NULL</td></tr>
<tr class="row-new"><td>503</td><td>99.0</td><td>NEW10</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

How the four modes behave when `coupon_code` appears:

<table><thead><tr><th>mode</th><th>what happens</th></tr></thead><tbody>
<tr><td>addNewColumns (default)</td><td>stream stops once, schema gains the column, restart continues</td></tr>
<tr><td>rescue</td><td>schema never changes; coupon_code lands in _rescued_data as JSON; no failure</td></tr>
<tr><td>failOnNewColumns</td><td>stream fails and stays failed until you change the schema or the data</td></tr>
<tr><td>none</td><td>column ignored; nothing rescued unless rescuedDataColumn is set</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"The bronze table must never stop, and no data may be lost when columns change."* → **rescue** mode (or schema hints plus `_rescued_data`). *"A job using plain Structured Streaming fails on a new column and never recovers."* → it needs a restart policy (job retries); only declarative pipelines restart for you.

</div>

</div>

---

## Key takeaways

- Pipelines = datasets (streaming tables, materialized views, views) + flows. The engine builds the DAG and manages checkpoints, retries and compute.
- Auto Loader records processed file paths in **RocksDB in the checkpoint** → exactly-once. Discovery by directory listing, file notifications or managed file events.
- `addNewColumns` **fails the stream once, then continues after restart**. `rescue` never changes the schema and puts surprises in `_rescued_data`.
- Streaming table = append-only, process each row once, lowest latency. Materialized view = always correct, handles updates and joins, refreshes incrementally on serverless.
- Protect bronze from full refresh with `pipelines.reset.allowed = false`.
- Choose Structured Streaming when you need `foreachBatch`-level control, custom state or existing code. Choose pipelines for declarative, managed ETL with expectations and AUTO CDC.

---

## Practice questions

<div class="mcq" data-answer="B" markdown>
**Q3.1** An Auto Loader stream uses default schema evolution and no explicit schema. A new column `promo_code` appears in incoming JSON files. What happens?

- A. The new column is silently ignored and the stream continues
- B. The stream fails with an unknown-field error after updating the stored schema. When restarted, it continues with `promo_code` added.
- C. The new column's values go into `_rescued_data` and the schema never changes
- D. The stream keeps running and adds the column without interruption

??? success "Answer"
    **B.** `addNewColumns` is the default when no schema is provided. It deliberately stops the stream so downstream consumers notice, records the new schema in the schema location, and continues after a restart. Pipelines and jobs with retries restart automatically. Option C describes `rescue` mode.
</div>

<div class="mcq" data-answer="D" markdown>
**Q3.2** A gold table joins `orders_silver` with `customers_dim`, which receives updates when customers change segment. Reports must always show each order's current segment. Which dataset type fits best?

- A. A streaming table reading `orders_silver` as a stream and joining `customers_dim`
- B. A temporary view
- C. A streaming table with `skipChangeCommits` on `customers_dim`
- D. A materialized view

??? success "Answer"
    **D.** A materialized view recomputes (incrementally where possible) so the result always matches the current sources, including updated dimension rows. A streaming table processes each order once and wouldn't revisit old orders when a customer changes segment.
</div>

<div class="mcq" data-answer="A" markdown>
**Q3.3** A bronze streaming table ingests files from a landing zone where files are deleted after 14 days. An engineer accidentally triggers a full refresh of the pipeline. What prevents loss of older bronze data?

- A. Setting the table property `pipelines.reset.allowed = false` on the bronze table
- B. Running the pipeline in continuous mode
- C. Enabling change data feed on the bronze table
- D. Using `cloudFiles.includeExistingFiles = false`

??? success "Answer"
    **A.** A full refresh truncates a streaming table and reprocesses whatever source data still exists. Files older than 14 days would be gone. `pipelines.reset.allowed = false` excludes the table from full refreshes.
</div>

<div class="mcq" data-answer="C" markdown>
**Q3.4** How does Auto Loader avoid processing the same file twice after a stream restarts?

- A. It compares file modification times with the target table's latest timestamp
- B. It renames processed files with a `_processed` suffix
- C. It stores discovered file paths in a RocksDB store in the stream's checkpoint location
- D. It queries the target table's `_metadata.file_path` column before each batch

??? success "Answer"
    **C.** The checkpoint holds a scalable key-value store of every file path already discovered. That's what gives exactly-once ingestion across restarts, and it's why deleting the checkpoint causes reprocessing.
</div>

<div class="mcq" data-answer="B" markdown>
**Q3.5** A landing directory receives about 200,000 new files an hour and already holds tens of millions of files. Auto Loader micro-batches spend most of their time discovering files. What should the engineer change?

- A. Increase `cloudFiles.maxFilesPerTrigger` to 1,000,000
- B. Switch discovery to file notification mode or managed file events
- C. Switch the source format from JSON to text
- D. Run the stream with `trigger(availableNow=True)` every minute

??? success "Answer"
    **B.** Directory listing gets slower as the directory grows. Notifications (or Unity Catalog managed file events) deliver new file events directly, so discovery cost no longer depends on the total number of files.
</div>

<div class="mcq" data-answer="D" markdown>
**Q3.6** A team must write each micro-batch to two different Delta tables and call an external REST API for a subset of rows. Which approach fits best?

- A. A declarative pipeline with two materialized views
- B. A declarative pipeline with expectations that call the API
- C. A standalone streaming table in Databricks SQL
- D. Spark Structured Streaming with `foreachBatch`

??? success "Answer"
    **D.** `foreachBatch` gives you each micro-batch as a DataFrame so you can run arbitrary batch logic: several writes, MERGEs, external calls. That level of per-batch control is the main reason to pick Structured Streaming over pipelines.
</div>

<div class="mcq" data-answer="A" markdown>
**Q3.7** A streaming table reads `silver.events` with `spark.readStream.table(...)`. After a GDPR job runs `DELETE FROM silver.events WHERE user_id = 7`, the streaming table's next update fails. What's the simplest way to keep it running?

- A. Read the source with `.option("skipChangeCommits", "true")` so commits that update or delete rows are ignored, and handle the deletion in the streaming table separately
- B. Run `VACUUM silver.events` before the pipeline update
- C. Convert the source table to an external table
- D. Set `cloudFiles.allowOverwrites = true`

??? success "Answer"
    **A.** Streaming reads from Delta expect append-only sources and fail on commits that change existing data. `skipChangeCommits` ignores those commits. The deleted user's rows must then be deleted from the streaming table too, as its own GDPR step.
</div>

<div class="mcq" data-answer="C" markdown>
**Q3.8** In a pipeline SQL file, an engineer writes `CREATE OR REFRESH STREAMING TABLE s AS SELECT * FROM bronze_orders`. The update fails. Why?

- A. Streaming tables must be defined in Python
- B. `bronze_orders` must be referenced as `LIVE.bronze_orders`
- C. A streaming table needs a streaming source, so the query must read `STREAM(bronze_orders)`
- D. Streaming tables can't select all columns with `*`

??? success "Answer"
    **C.** Without `STREAM(...)` the source is read as a batch, which isn't allowed for a streaming table. Use `FROM STREAM(bronze_orders)` (or `STREAM read_files(...)` for files). If a batch read is what you want, define a materialized view instead.
</div>

<div class="mcq" data-answer="B" markdown>
**Q3.9** A pipeline needs to load events from three regional source tables into one `all_events` streaming table, and add a fourth region next month without reprocessing the first three. What should the engineer use?

- A. One `@dp.table` whose query unions all source tables
- B. `dp.create_streaming_table("all_events")` with one `@dp.append_flow` per region
- C. Three separate pipelines writing to the same table with `INSERT INTO`
- D. A materialized view that unions the three tables

??? success "Answer"
    **B.** Each append flow has its own checkpoint, so adding a flow only processes the new source. Changing a single union query would change the streaming query and can force reprocessing.
</div>

<div class="mcq" data-answer="A" markdown>
**Q3.10** Which reason best explains why a materialized view refresh fell back to a full recompute?

- A. The MV's query uses a non-deterministic function such as `current_timestamp()`
- B. The pipeline runs on serverless compute
- C. The source tables have deletion vectors enabled
- D. The MV has fewer than 1 million rows

??? success "Answer"
    **A.** Incremental refresh needs a deterministic query. Non-deterministic expressions force a complete recompute. Serverless compute and deletion vectors (plus row tracking and CDF) are what *enable* incremental refresh. Check `planning_information` in the event log to see the reason for each refresh.
</div>

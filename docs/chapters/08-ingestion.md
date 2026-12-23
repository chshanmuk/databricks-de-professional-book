---
chapter: "Part 2 · Data ingestion (12%)"
---
# 8. Ingesting Files, Streams and Database Changes

<span class="obj">2.1</span> Ingest many formats from message buses and cloud storage
<span class="obj">2.2</span> Configure incremental CDC pipelines into Delta or Iceberg targets
<span class="obj">2.3</span> Ingest CDC from relational databases with Lakeflow Connect

Section 2 is about getting data in **correctly, incrementally and with the least custom code**. The exam gives you a source (files, Kafka, a database, a SaaS app) and constraints (latency, volume, schema drift, operations effort), and asks for the best tool.

---

## 8.1 Ingesting files from cloud storage

### The four ways to load files

| Tool | How it tracks files | Style | Best for |
|---|---|---|---|
| **Auto Loader** (`cloudFiles`) | RocksDB in the stream checkpoint | Streaming (incl. `availableNow`) | Continuous or frequent arrival, millions of files, schema drift ([Ch 3](03-pipelines-autoloader.md)) |
| **Streaming table + `read_files`** (SQL) | Same as Auto Loader | Declarative SQL | SQL-first teams. It *is* Auto Loader underneath. |
| **`COPY INTO`** | File-load metadata in the target table | Idempotent batch SQL | Scheduled loads of thousands of files into one table |
| **`read_files` / `spark.read`** (batch) | None | Ad hoc batch | One-off loads, exploration, CTAS |

```sql
-- Declarative SQL ingestion (Auto Loader underneath)
CREATE OR REFRESH STREAMING TABLE bronze.orders AS
SELECT *, _metadata.file_path AS src_file
FROM STREAM read_files('/Volumes/main/landing/orders/', format => 'json',
                       schemaHints => 'amount DECIMAL(18,2)');

-- COPY INTO: re-running skips files already loaded
COPY INTO bronze.orders_copy
FROM '/Volumes/main/landing/orders/'
FILEFORMAT = JSON
FORMAT_OPTIONS ('multiLine' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
```

!!! danger "Exam trap: COPY INTO vs Auto Loader"
    Both are idempotent. COPY INTO is a **batch command** that keeps its file history in the target table's metadata. It suits a few thousand files per load and directories that don't grow forever. Auto Loader is a **stream** whose file index scales to millions of files and supports file notifications. *"Billions of files, continuous arrival, minimal latency"* → Auto Loader.

### Format-specific options

| Format | Key options | Watch out for |
|---|---|---|
| JSON | `multiLine`, `primitivesAsString`, schema hints | One JSON per line by default. Arrays at the top level need `multiLine`. |
| CSV | `header`, `sep`/`delimiter`, `quote`, `escape`, `multiLine`, `mode` (`PERMISSIVE`, `DROPMALFORMED`, `FAILFAST`) | Inference reads everything as strings unless types are inferred or hinted |
| Parquet / Avro / ORC | Schema comes from the file | Type conflicts across files: `mergeSchema` |
| XML | `rowTag` (native XML reader) | Nested elements become structs. Attributes get a prefix. |
| Text | Each line is one row in `value` | Fixed-width files: parse with `substring` |
| Binary file | `binaryFile` gives path, modification time, length, content | Images, PDFs (feed them to AI functions, [Ch 10](10-data-manipulation.md)) |

**Fixed-width files** (which you've handled at work) have no reader of their own: read them as `text` and slice.

```python
spec = [("cust_id", 1, 10), ("name", 11, 30), ("balance", 41, 12)]   # (name, start, length)
raw = (spark.readStream.format("cloudFiles")
         .option("cloudFiles.format", "text")
         .load("/Volumes/main/landing/fixed/"))
parsed = raw.select(*[F.trim(F.substring("value", s, l)).alias(n) for n, s, l in spec])
```

**File metadata** is free with every file source: `_metadata.file_path`, `file_name`, `file_size`, `file_modification_time`. Keep the path in bronze for lineage and reprocessing.

**Bad records**: Auto Loader and `read_files` put mismatched values in `_rescued_data`. CSV's `badRecordsPath` writes unparseable rows to a side location instead of failing.

---

## 8.2 Ingesting from message buses

### Kafka (and anything that speaks the Kafka protocol, such as Azure Event Hubs)

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "broker1:9092,broker2:9092")
       .option("subscribe", "orders")                     # or subscribePattern / assign
       .option("startingOffsets", "earliest")             # used ONLY when there is no checkpoint yet
       .option("maxOffsetsPerTrigger", 500000)            # rate limit
       .option("kafka.security.protocol", "SASL_SSL")
       .option("kafka.sasl.mechanism", "PLAIN")
       .option("kafka.sasl.jaas.config", dbutils.secrets.get("kafka", "jaas"))
       .load())

orders = (raw.select(F.col("key").cast("string").alias("k"),
                     F.from_json(F.col("value").cast("string"), order_schema).alias("v"),
                     "topic", "partition", "offset", "timestamp")
             .select("k", "v.*", "partition", "offset", "timestamp"))
```

- The Kafka source gives you `key`, `value` (binary), `topic`, `partition`, `offset`, `timestamp`, and optionally headers. Parse `value` yourself: `from_json`, `from_avro` (with a schema registry), or protobuf functions.
- **`startingOffsets` applies only to a brand-new query.** After that, the checkpoint decides. Changing it on a running query does nothing, which is a favourite trap.
- `failOnDataLoss=false` lets the query continue when offsets have been deleted by retention, at the cost of missing data. Use it consciously.
- Kafka parallelism: one Spark task per topic partition by default (`minPartitions` can split them further).
- Keep raw bytes plus Kafka metadata in bronze. Parse in silver, so you can re-parse when the schema changes.
- In SQL, `read_kafka()` lets a streaming table read Kafka directly:

```sql
CREATE OR REFRESH STREAMING TABLE bronze.orders_kafka AS
SELECT CAST(value AS STRING) AS payload, partition, offset, timestamp
FROM STREAM read_kafka(bootstrapServers => 'broker1:9092', subscribe => 'orders',
                       startingOffsets => 'earliest');
```

### Other buses

| Source | Format name | Notes |
|---|---|---|
| Amazon Kinesis | `kinesis` | `streamName`, `region`, `initialPosition` (`latest`, `trim_horizon`, `at_timestamp`) |
| Azure Event Hubs | `kafka` (Kafka endpoint) | Port 9093, SASL_SSL with the connection string |
| Google Pub/Sub | `pubsub` | Subscription-based, at-least-once: dedup downstream |

All of them work with the same downstream patterns: watermarks, dedup, `foreachBatch`, and pipelines.

!!! question "How the exam asks"
    *"Ingest a Kafka topic into bronze so downstream teams can re-parse if the JSON schema changes."* → land `value` as string or binary plus offsets in a streaming table, and parse in silver. *"A new query should start from the earliest available offsets."* → `startingOffsets=earliest` on its **first** run.

---

## 8.3 Choosing an ingestion path

```mermaid
flowchart TD
  A{Where is the data?} -->|Files in cloud storage / volumes| F{Arrival pattern?}
  F -->|Continuous or huge numbers of files| AL[Auto Loader / streaming table with read_files]
  F -->|Periodic, thousands of files, SQL batch| CI[COPY INTO]
  F -->|One-off| RF[read_files / CTAS]
  A -->|Message bus| MB[Structured Streaming or a pipeline:<br/>kafka / kinesis / pubsub / read_kafka]
  A -->|Operational database| DB{Need CDC with minimal ops?}
  DB -->|Yes, a supported source| LC[Lakeflow Connect database connector]
  DB -->|Query only, no copy| FED[Lakehouse Federation, Ch 9]
  DB -->|CDC tool already exists| CDC[Land change feed → AUTO CDC]
  A -->|SaaS app: Salesforce, Workday, ServiceNow…| SAAS[Lakeflow Connect SaaS connector]
  A -->|Another Databricks or Delta platform| SH[OpenSharing, Ch 9]
```

<iframe class="anim-frame tall" src="../../assets/animations/ingest-paths.html" loading="lazy" title="Animation: Choosing an ingestion path"></iframe>
<div class="anim-print-note">Animation (online version): Auto Loader, COPY INTO, Kafka, Lakeflow Connect and Zerobus side by side, with the question that picks each one.</div>

---

## 8.4 Incremental CDC into Delta or Iceberg

The pattern that's tested:

```mermaid
flowchart LR
  SRC[(Source DB)] -->|Debezium / DMS / GoldenGate / Lakeflow Connect| L[Change feed<br/>Kafka topic or files]
  L -->|Auto Loader or Kafka source| BR[bronze_changes<br/>append-only, raw]
  BR -->|AUTO CDC · keys · sequence_by| SV[silver table<br/>SCD1 or SCD2]
  SV -->|Change Data Feed| DS[downstream incremental consumers]
  SV -.->|UniForm / managed Iceberg| ICE[Iceberg readers:<br/>Trino, Snowflake, Spark, …]
```

Design choices:

1. **Land the raw change rows append-only** in bronze. Never apply changes straight from the bus without a replayable copy.
2. **Apply** with AUTO CDC (in a pipeline, [Ch 4](04-auto-cdc-scd.md)) or `MERGE` in `foreachBatch` (outside pipelines). Always order by a sequence column, never by arrival.
3. **Expose changes downstream** with Change Data Feed on the silver table ([§13.7](13-delta-optimization.md#137-change-data-feed)), so the next layer is incremental too.

### Iceberg targets

Databricks supports Apache Iceberg in three ways that matter for ingestion:

| Option | What it is | Writes | When to use |
|---|---|---|---|
| **Managed Iceberg table** in Unity Catalog | `CREATE TABLE … USING ICEBERG`. UC is the Iceberg catalog. | Databricks (including `MERGE`) and external engines through the Iceberg REST catalog | You want native Iceberg tables that other engines read and write |
| **Delta with UniForm (Iceberg)** | A Delta table that also writes Iceberg metadata | Databricks writes Delta. Others read it as Iceberg. | Keep Delta features (CDF, pipelines, AUTO CDC) and still serve Iceberg readers |
| **Foreign Iceberg** via catalog federation | Iceberg tables governed by another catalog (e.g. Glue) | Read in Databricks | Query without copying ([Ch 9](09-sharing-federation.md)) |

```sql
-- Managed Iceberg target, upserted by a batch or foreachBatch CDC job
CREATE TABLE main.crm.customers_ice (customer_id BIGINT, city STRING, lsn BIGINT) USING ICEBERG;

MERGE INTO main.crm.customers_ice t
USING latest_changes s ON t.customer_id = s.customer_id
WHEN MATCHED AND s.op = 'DELETE' AND s.lsn > t.lsn THEN DELETE
WHEN MATCHED AND s.lsn > t.lsn THEN UPDATE SET *
WHEN NOT MATCHED AND s.op <> 'DELETE' THEN INSERT *;

-- Or: keep a Delta silver table and publish Iceberg metadata for other engines
ALTER TABLE main.crm.customers SET TBLPROPERTIES (
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg');
```

!!! danger "Exam trap"
    "External engines need to read the CDC target as Iceberg, and the team wants to keep using AUTO CDC and Change Data Feed." → keep the table in **Delta and enable UniForm**. Converting to a different format isn't needed, and copying data into a second table is wasteful.

---

## 8.5 Lakeflow Connect: database CDC

**Lakeflow Connect** provides managed connectors. You configure a source, and Databricks runs the ingestion into streaming tables in Unity Catalog, incrementally, with schema evolution, monitoring and optional SCD Type 2 history.

### Two families of connectors

| Family | Examples | Architecture |
|---|---|---|
| **SaaS connectors** | Salesforce, Workday, ServiceNow, Google Analytics, SharePoint | A single serverless **ingestion pipeline** calls the app's APIs incrementally |
| **Database connectors** | SQL Server and other relational databases | An **ingestion gateway** plus an **ingestion pipeline** (below) |

### How a database connector works

```mermaid
flowchart LR
  subgraph Source
    DB[(SQL Server<br/>change tracking / CDC enabled)]
  end
  subgraph Databricks
    GW[Ingestion gateway<br/>classic compute, runs continuously<br/>reads snapshots + changes]
    ST[(Staging volume<br/>in Unity Catalog)]
    IP[Ingestion pipeline<br/>serverless, triggered or scheduled]
    T1[(streaming table: dbo.customers)]
    T2[(streaming table: dbo.orders)]
  end
  DB -- UC connection --> GW --> ST --> IP --> T1 & T2
```

- The **gateway** runs close to the database (it needs network access to it), does the initial **snapshot** and then continuously captures changes. That avoids missing changes before the database's change retention expires.
- The **ingestion pipeline** applies the staged changes to one **streaming table per source table**. You choose **SCD Type 1 or Type 2** per table.
- Credentials live in a **Unity Catalog connection** (`CREATE CONNECTION`), so they're governed, not copied into code.
- The source must have its change mechanism switched on (for SQL Server: **change tracking** for tables with primary keys, or **CDC**) and a user with the right permissions.
- The destination tables are normal UC streaming tables: query them, govern them, read their CDF.

!!! abstract "Internals: why a separate gateway?"
    Reading a transaction log is continuous, stateful and close to the source network. Applying changes into Delta is bursty and runs best on serverless. Splitting them lets the gateway keep up with the log 24/7 while the expensive merge work runs only on schedule.

### Lakeflow Connect vs the alternatives

| Need | Best choice |
|---|---|
| CDC from a supported database or SaaS app, least operations | **Lakeflow Connect** |
| Source already publishes a Debezium/DMS change feed | Land it, then **AUTO CDC** |
| Query the live database occasionally without copying | **Lakehouse Federation** |
| One-off bulk extract | JDBC read or federation + CTAS |

!!! question "How the exam asks"
    *"Ingest 200 SQL Server tables incrementally with deletes and history, minimal custom code, credentials governed in UC."* → Lakeflow Connect SQL Server connector (gateway + ingestion pipeline, SCD2 where needed). *"Why does the connector need compute that runs continuously?"* → the gateway must capture changes before the source's change retention removes them.

---

## 8.6 Lab

1. Land the same 1,000 small JSON files with Auto Loader, `COPY INTO` and a streaming table with `read_files`. Re-run each and confirm no duplicates.
2. Parse a fixed-width text file with `substring` and keep `_metadata.file_path`.
3. Run a local Kafka (or Event Hubs) topic into bronze. Change `startingOffsets` after the first run and observe that nothing changes.
4. Free Edition users can't run a gateway, so read the Lakeflow Connect setup screens instead and write down each object it creates (connection, gateway, staging volume, pipeline, tables).

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 8.1: Picking the ingestion path for four sources" markdown>

<div class="sc-step" data-label="Problem" markdown>

A retailer has four new sources. For each, choose the ingestion tool the exam expects, and the one reason that decides it.

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>source</th><th>shape</th></tr></thead><tbody>
<tr><td>A. Partner drops CSV files hourly in S3</td><td>millions of files over time, schema drifts</td></tr>
<tr><td>B. Clickstream on Kafka</td><td>50k events/sec, must land in under a minute</td></tr>
<tr><td>C. Orders table in a SQL Server OLTP database</td><td>needs inserts, updates and deletes</td></tr>
<tr><td>D. A one-off backfill of 2,000 Parquet files</td><td>loaded once, re-runs must not duplicate</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
# A: Auto Loader with file notifications
spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv") \
     .option("cloudFiles.useManagedFileEvents", "true").load("s3://partner/drop/")

# B: Kafka source in a streaming table
spark.readStream.format("kafka") \
     .option("kafka.bootstrap.servers", brokers).option("subscribe", "clicks") \
     .option("startingOffsets", "latest").load()
```

```sql
-- D: idempotent one-off load
COPY INTO bronze.history FROM '/Volumes/raw/backfill/' FILEFORMAT = PARQUET;
```

C uses a **Lakeflow Connect** SQL Server connector (gateway + ingestion pipeline), set up in the UI or a bundle, not code.

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **A** has an endless stream of new files and changing columns. Auto Loader tracks every file it has seen in its checkpoint (RocksDB), and file events avoid listing a huge folder.
2. **B** is a message bus. Structured Streaming reads it directly and stores offsets in the checkpoint. The `value` column is binary, so you parse it with `from_json` or `from_avro`.
3. **C** needs change data capture from a database's log. Lakeflow Connect's managed connector reads the CDC stream and applies inserts, updates and deletes for you.
4. **D** is a few thousand files, loaded once. `COPY INTO` skips files it already loaded, so a re-run is safe, and there's no stream to manage.

<table><thead><tr><th>source</th><th>tool</th><th>deciding reason</th></tr></thead><tbody>
<tr><td>A</td><td>Auto Loader</td><td>many files, schema evolution</td></tr>
<tr><td>B</td><td>Kafka + Structured Streaming</td><td>message bus, low latency</td></tr>
<tr><td>C</td><td>Lakeflow Connect</td><td>database CDC, managed</td></tr>
<tr><td>D</td><td>COPY INTO</td><td>small, one-off, idempotent</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

The deciding question is the **shape of the source**: files, a bus, a database, or a one-off batch. Volume and latency only matter after that.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Millions of files arrive per day and directory listing is slow."* → file notification mode (managed file events), not a bigger cluster. *"The CSV has rows that fail to parse"* → `_rescued_data` keeps them instead of dropping them.

</div>

</div>

---

## Key takeaways

- Files: **Auto Loader** (streaming, scales, schema drift) or **COPY INTO** (idempotent batch SQL) or `read_files` (SQL, Auto Loader underneath in streaming tables).
- Kafka: parse `value` yourself, keep raw plus offsets in bronze. `startingOffsets` only matters on the first run. Rate-limit with `maxOffsetsPerTrigger`.
- CDC: land change rows append-only → AUTO CDC / MERGE ordered by sequence → CDF downstream.
- Iceberg: **managed Iceberg** tables, or **Delta + UniForm** to keep Delta features while serving Iceberg readers.
- Lakeflow Connect database connectors = **gateway** (continuous change capture) + **serverless ingestion pipeline** (streaming tables, SCD1/2), with credentials in a **UC connection**.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q8.1** A landing folder receives about 2 million small files a day, continuously. The schema occasionally gains new fields. Which ingestion method fits best?

- A. A scheduled `COPY INTO` every five minutes
- B. Auto Loader (or a streaming table with `read_files`) with file notifications or file events, and schema evolution
- C. A batch `spark.read.json` over the folder each hour with `mode("overwrite")`
- D. Lakehouse Federation

??? success "Answer"
    **B.** Auto Loader's file index and event-based discovery scale to millions of files, and it handles schema evolution. COPY INTO is aimed at smaller, periodic loads. Option C reprocesses everything every hour.
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q8.2** An engineer changes `startingOffsets` from `latest` to `earliest` on a Kafka stream that has been running for a month, then restarts it. What happens?

- A. The stream reprocesses the topic from the earliest offsets
- B. The stream fails because the option changed
- C. Only new partitions start from earliest, and existing partitions are reset
- D. Nothing changes: the stream resumes from the offsets stored in its checkpoint

??? success "Answer"
    **D.** `startingOffsets` applies only when a query starts with no checkpoint. To reprocess you'd need a new checkpoint (and to accept or handle the duplicates).
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q8.3** A team must ingest 150 tables from an on-premises SQL Server incrementally, including deletes, with SCD Type 2 history for some tables and minimal custom code. Which approach fits best?

- A. A Lakeflow Connect SQL Server connector, with an ingestion gateway and an ingestion pipeline
- B. A Lakehouse Federation foreign catalog queried by nightly CTAS jobs
- C. A JDBC read of each table every hour with `overwrite`
- D. Auto Loader on a folder of nightly CSV exports

??? success "Answer"
    **A.** Lakeflow Connect captures changes continuously through the gateway and applies them as SCD1 or SCD2 streaming tables. Federation and JDBC overwrites don't capture deletes incrementally or keep history.
</div>

<div class="mcq" data-answer="C" data-section="2" markdown>
**Q8.4** In a Lakeflow Connect database connector, what is the job of the ingestion gateway?

- A. It converts the destination tables to Iceberg
- B. It serves queries from BI tools
- C. It connects to the source database, takes the initial snapshot and continuously captures changes into a staging location
- D. It replaces the Unity Catalog connection that stores the credentials

??? success "Answer"
    **C.** The gateway runs continuously near the source and stages snapshots and changes. The ingestion pipeline then applies them to streaming tables. Credentials stay in the UC connection.
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q8.5** A silver customer table is built with AUTO CDC. Analysts using an external Iceberg-compatible engine must read it, and the data team wants to keep using AUTO CDC and Change Data Feed. What should they do?

- A. Rebuild the table as a managed Iceberg table and drop AUTO CDC
- B. Keep the Delta table and enable UniForm with Iceberg
- C. Export the table to Parquet files every hour
- D. Share the table with OpenSharing to the same workspace

??? success "Answer"
    **B.** UniForm writes Iceberg metadata alongside Delta, so Iceberg readers can query the table while all Delta features keep working.
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q8.6** A Kafka topic carries JSON messages whose schema changes every few weeks. Downstream teams sometimes need to re-parse history with the new schema. What is the best bronze design?

- A. Parse with `from_json` in bronze and drop unparseable messages
- B. Store only the parsed fields to save space
- C. Write the messages to CSV files in a volume
- D. Store the raw `value` (as string or binary) together with topic, partition, offset and timestamp in an append-only bronze table, and parse in silver

??? success "Answer"
    **D.** Keeping the raw payload makes bronze replayable: silver can be rebuilt with a new parser at any time. Parsing and dropping in bronze loses data for good.
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q8.7** A daily job runs `COPY INTO bronze.sales FROM '/Volumes/raw/sales/'`. It's accidentally run twice on the same day. What happens?

- A. Files already loaded are skipped, so no duplicates are created
- B. All files are loaded again, creating duplicates
- C. The second run fails
- D. The table is overwritten with only the newest files

??? success "Answer"
    **A.** COPY INTO records which files it has loaded and skips them on later runs, unless you force reloading with `COPY_OPTIONS ('force' = 'true')`.
</div>

<div class="mcq" data-answer="C" data-section="2" markdown>
**Q8.8** A mainframe drops fixed-width text files where columns are identified by position. How should they be ingested incrementally?

- A. Use `cloudFiles.format = "csv"` with `sep = " "`
- B. Use COPY INTO with `FILEFORMAT = PARQUET`
- C. Read them with Auto Loader as `text` and extract columns with `substring` by position
- D. Use `binaryFile` and decode the bytes in a UDF

??? success "Answer"
    **C.** There's no fixed-width reader. Read each line as text and slice it by position (and trim). Space-separated CSV breaks as soon as a value contains spaces or the padding varies.
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q8.9** A SQL-only team wants declarative, incremental ingestion of JSON files into a governed table, with automatic schema inference, without writing Python. What should they use?

- A. `spark.readStream.format("cloudFiles")` in a notebook
- B. `CREATE OR REFRESH STREAMING TABLE … AS SELECT * FROM STREAM read_files(...)`
- C. A scheduled `INSERT INTO … SELECT * FROM json.\`path\``
- D. `CREATE VIEW` over the folder

??? success "Answer"
    **B.** A streaming table over `read_files` uses Auto Loader underneath, so it's incremental, tracks files exactly once and infers the schema, all in SQL. Option C reloads every file on each run.
</div>

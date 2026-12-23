---
chapter: "Part 0 · Foundations"
---
# 0. Spark & Delta internals refresher

The Professional exam rarely asks "what is a stage?" directly. It asks scenario questions you can only answer if you know what's happening underneath: why a job spills, why two writers conflict, why time travel suddenly fails, why a query reads 10,000 files. This chapter builds that picture once, so every later chapter can lean on it.

**You'll learn:** how Spark turns code into tasks, where shuffles come from, how the Delta transaction log gives you ACID and time travel, how Unity Catalog organises everything, and which compute types exist.

---

## 0.1 How Spark runs your code

### The cast

```mermaid
flowchart LR
    subgraph Driver["Driver (one per application)"]
        P[Your code] --> C[Catalyst optimizer]
        C --> S[DAG scheduler<br/>splits into stages]
        S --> T[Task scheduler]
    end
    T -->|tasks| E1[Executor 1<br/>cores + memory + disk cache]
    T -->|tasks| E2[Executor 2]
    T -->|tasks| E3[Executor 3]
    E1 <-->|shuffle files| E2
    E2 <-->|shuffle files| E3
```

- The **driver** holds your SparkSession, plans the query and hands out tasks. A `collect()` or `toPandas()` brings data back to the driver. That's the classic cause of **driver out-of-memory** errors.
- **Executors** are JVM processes on worker nodes. Each runs one task per core at a time.
- A **task** processes one **partition**, which is a chunk of data.

### Lazy evaluation and actions

Transformations (`select`, `filter`, `join`, `groupBy`) only build a plan. Nothing runs until an **action** (`count`, `write`, `collect`, `display`, `save`). One action becomes one or more **jobs**. Each job is split into **stages** at shuffle boundaries, and each stage runs one task per partition.

### Narrow and wide transformations

| Narrow (no shuffle) | Wide (shuffle) |
|---|---|
| `select`, `filter`, `withColumn`, `union`, `map` | `groupBy().agg()`, `join` (non-broadcast), `distinct`, `orderBy`, `repartition`, window functions with `partitionBy` |
| Each output partition depends on one input partition | Each output partition needs rows from many input partitions |
| Pipelined inside one stage | Ends a stage: map tasks write **shuffle files** to local disk, reduce tasks fetch them over the network |

**Shuffles are the expensive part of almost every slow job.** They cost disk writes, network transfer and serialization. Chapter 14 is mostly about spotting and shrinking them.

```mermaid
flowchart LR
    subgraph Stage1["Stage 1 · narrow, pipelined"]
        R[Read files] --> F[filter] --> W[withColumn]
    end
    W -->|shuffle write<br/>hash by key| X{{exchange}}
    X -->|shuffle read| A
    subgraph Stage2["Stage 2"]
        A[aggregate by key] --> O[write]
    end
```

### Catalyst, AQE and Photon

1. **Catalyst** turns your DataFrame or SQL into a logical plan, optimizes it (predicate pushdown, column pruning, constant folding, join reordering), then picks a physical plan (for example broadcast hash join or sort-merge join).
2. **Adaptive Query Execution (AQE)** re-plans *at runtime*, between stages, using real shuffle statistics. It can:
    - coalesce many small shuffle partitions into fewer, bigger ones,
    - switch a sort-merge join to a broadcast join once it sees one side is small,
    - split skewed partitions so one huge key doesn't hold up the stage.
   AQE is on by default on Databricks.
3. **Photon** is Databricks' vectorized C++ engine. It runs supported operators much faster than the JVM. It's on by default for SQL warehouses and serverless, and optional for classic clusters.

!!! danger "Exam trap"
    "Increase `spark.sql.shuffle.partitions` to 2,000" is rarely the best answer on modern Databricks. AQE already coalesces partitions, and serverless doesn't let you set most Spark configs at all. Look for answers that remove the shuffle (broadcast, better layout) or fix the data (skew, small files).

### Memory, spill and partitions

Each executor's memory is split between **execution** (joins, aggregations, sorts) and **storage** (cached data). When execution needs more than it has, Spark **spills** to local disk. That's slow but not fatal. Spill shows up in the Spark UI and in query profiles. It usually means partitions are too big, or one key is skewed.

Rules of thumb you'll use later:

- Aim for partitions of roughly **100–200 MB** after a shuffle.
- One task per core per wave. 8 cores × 4 executors = 32 tasks at a time.
- A stage where one task takes 10× longer than the median is **skew**.

<iframe class="anim-frame" src="../../assets/animations/spark-execution.html" loading="lazy" title="Animation: How Spark runs a query"></iframe>
<div class="anim-print-note">Animation (online version): A query becoming a job, stages and tasks, a shuffle between stages, and a collect() that overloads the driver.</div>

---

## 0.2 Delta Lake internals

A Delta table is a directory of **Parquet data files** plus a **transaction log** in `_delta_log/`. The log is an ordered series of JSON commit files (`00000.json`, `00001.json`, …). Each one lists **actions**:

| Action | Meaning |
|---|---|
| `protocol` | Minimum reader/writer versions, or the **table features** a client needs (for example `deletionVectors`, `liquid`, `variantType`) |
| `metaData` | Schema, partition columns, table properties |
| `add` | A data file joins the table, with its size, partition values and **column statistics** (min, max, null count) |
| `remove` | A data file leaves the table (it becomes a tombstone) |
| `commitInfo` | Who did what: operation, parameters, user, timestamp |
| `txn` | Application transaction id and version, used for idempotent streaming writes |

Step through the animation before reading on.

<iframe class="anim-frame" src="../../assets/animations/delta-log.html" loading="lazy" title="Animation: the Delta transaction log"></iframe>
<p class="anim-print-note">Interactive animation in the online edition: "The Delta transaction log, commit by commit".</p>

### What the log gives you

- **Atomicity.** A commit is a single file creation. Either `00005.json` exists and every file in it is visible, or it doesn't and none are.
- **Isolation through optimistic concurrency.** Writers don't lock. Each reads a snapshot, writes new files, then tries to create the next commit. If another writer got there first, Delta checks whether the two transactions touched the same data. Two blind appends never conflict. Two operations rewriting the same files do, and one fails with a `ConcurrentModificationException` (or a more specific subclass like `ConcurrentAppendException` or `ConcurrentDeleteReadException`).
- **Time travel.** Because removed files stay on disk until VACUUM, you can read old versions: `SELECT * FROM t VERSION AS OF 12` or `TIMESTAMP AS OF '2026-12-01'`. `DESCRIBE HISTORY t` lists the versions. `RESTORE TABLE t TO VERSION AS OF 12` rolls back.
- **Data skipping.** The min/max statistics in each `add` let the reader skip files that can't match a filter. By default Delta collects stats on the **first 32 columns** (`delta.dataSkippingNumIndexedCols`), or on the columns you list in `delta.dataSkippingStatsColumns`.

### Retention settings to remember

| Setting | Default | Controls |
|---|---|---|
| `delta.deletedFileRetentionDuration` | 7 days | How long removed data files are kept before VACUUM may delete them, and so how far back time travel works |
| `delta.logRetentionDuration` | 30 days | How long log entries are kept |
| VACUUM safety check | 168 hours | VACUUM refuses a shorter retention unless you disable `spark.databricks.delta.retentionDurationCheck.enabled`, which is dangerous because running readers and streams may still need those files |

!!! danger "Exam trap"
    `DELETE FROM t WHERE user_id = 42` does **not** remove the data from storage. The old files are still there for time travel, and with deletion vectors the rows are still physically inside the original file. To truly erase data you need DELETE, then (with deletion vectors) `REORG TABLE t APPLY (PURGE)`, then **VACUUM** after the retention period. Chapter 15 covers this in full.

### Copy-on-write and merge-on-read

- **Copy-on-write:** UPDATE, DELETE and MERGE rewrite every file that contains an affected row. Reads stay simple. Writes can be expensive: changing one row in a 1 GB file rewrites the whole gigabyte.
- **Merge-on-read with deletion vectors:** the write records *which rows* are gone in a small bitmap file. Readers apply the bitmap. Writes become cheap, and maintenance (OPTIMIZE, Predictive Optimization) rewrites the files later. Deletion vectors are on by default for new tables on recent runtimes.

### Table features and compatibility

Newer capabilities are switched on per table as **table features** in the protocol. Once a feature is on, old readers that don't understand it can't read the table. That matters when an external engine reads your Delta files. Some features can be dropped later with `ALTER TABLE … DROP FEATURE`. **UniForm** (`delta.universalFormat.enabledFormats = 'iceberg'`) writes Iceberg metadata alongside Delta, so Iceberg clients can read the same files.

---

## 0.3 Unity Catalog in one picture

```mermaid
flowchart TB
    M[Metastore<br/>one per region per account] --> C1[Catalog: prod]
    M --> C2[Catalog: dev]
    M --> X[Metastore-level securables:<br/>storage credentials, external locations,<br/>connections, shares, recipients]
    C1 --> S1[Schema: sales]
    C1 --> S2[Schema: finance]
    S1 --> T[Tables<br/>managed / external / foreign]
    S1 --> V[Views · materialized views ·<br/>streaming tables · metric views]
    S1 --> VO[Volumes<br/>managed / external]
    S1 --> F[Functions]
    S1 --> MD[Models]
```

- **Three-level names:** `catalog.schema.object`, for example `prod.sales.orders`.
- **Managed tables** live in storage Unity Catalog controls. Unity Catalog handles their files, lifecycle and optimization, and dropping one deletes its data (after a short recovery window, see `UNDROP`). **External tables** point at a path you manage, and dropping them leaves the files alone. Databricks recommends managed tables. Chapter 13 explains why.
- **Volumes** hold non-tabular files (CSV drops, wheels, images) under `/Volumes/catalog/schema/volume/…`, governed like tables.
- **Storage credentials** wrap a cloud identity (IAM role, managed identity). **External locations** pair a credential with a path. These two are how Unity Catalog reaches your cloud storage.
- Permissions are granted on securables and **inherit downwards**. Chapter 16 covers inheritance in detail.

---

## 0.4 Compute you'll meet on the exam

| Compute | What it is | Typical use | Exam-relevant facts |
|---|---|---|---|
| **Serverless compute for notebooks and jobs** | Databricks-managed, starts in seconds, autoscales | Most new ETL | No init scripts, no JARs, limited Spark configs. Dependencies come from an **environment** (environment version + pip packages). Has a **performance mode** choice for jobs. |
| **Serverless pipelines** | Managed compute for Lakeflow Pipelines | Declarative pipelines | Enables incremental refresh of materialized views; you don't size clusters |
| **Classic job compute** | A cluster created for one job run and terminated after | Workloads needing JARs, init scripts, GPUs, special configs | Cheaper per DBU than all-purpose |
| **Classic all-purpose compute** | Long-running interactive cluster | Development | The most expensive DBU rate; don't run production jobs on it |
| **SQL warehouses** (serverless, pro, classic) | Compute for SQL | Dashboards, BI, SQL tasks, alerts | Photon always on; serverless recommended |

**Access modes** on classic clusters:

- **Standard** (formerly "shared"): many users, with full Unity Catalog isolation. Some low-level APIs (RDDs, some JVM access) are restricted. Libraries and init scripts must be on the metastore **allowlist**.
- **Dedicated** (formerly "single user"): one user or group. Full API access.

---

## 0.5 The medallion architecture

```mermaid
flowchart LR
    SRC[(Sources:<br/>files, Kafka,<br/>databases, SaaS)] -->|Auto Loader,<br/>Lakeflow Connect| B[Bronze<br/>raw, append-only,<br/>full history]
    B -->|clean, dedupe,<br/>expectations, CDC| S[Silver<br/>conformed entities,<br/>SCD tables]
    S -->|aggregate, model| G[Gold<br/>facts, dimensions,<br/>metric views]
    G --> BI[BI · ML · sharing]
```

- **Bronze** keeps the source data as it arrived, plus metadata like `_metadata.file_path` and ingestion time, so you can always replay.
- **Silver** enforces types, removes duplicates, applies CDC and quality rules.
- **Gold** shapes data for consumers: star schemas, aggregates, metric views.

The exam assumes this vocabulary everywhere.

<iframe class="anim-frame" src="../../assets/animations/medallion.html" loading="lazy" title="Animation: Rows moving through bronze, silver and gold"></iframe>
<div class="anim-print-note">Animation (online version): Sample rows landing in bronze, being cleaned and deduplicated into silver with bad rows quarantined, and aggregated into gold.</div>

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 0.1: Two nightly MERGE jobs collide" markdown>

<div class="sc-step" data-label="Problem" markdown>

Two jobs update `silver.orders` every night at 02:00. The India job merges Indian orders and the EU job merges EU orders. About once a week the EU job fails with `ConcurrentAppendException` (on other nights `ConcurrentDeleteReadException`). A colleague wants to add three retries and move on. What's really happening, and what's the proper fix?

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>silver.orders (no partitioning, files mix both regions)</strong></p>
<table><thead><tr><th>order_id</th><th>region</th><th>status</th><th>file</th></tr></thead><tbody>
<tr><td>1001</td><td>IN</td><td>shipped</td><td>part-07</td></tr>
<tr><td>1002</td><td>EU</td><td>packed</td><td>part-07</td></tr>
<tr><td>1003</td><td>IN</td><td>paid</td><td>part-08</td></tr>
<tr><td>1004</td><td>EU</td><td>paid</td><td>part-09</td></tr>
</tbody></table>

Each data file holds rows from both regions, because the table was never laid out by region.

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
-- India job
MERGE INTO silver.orders t
USING updates_in s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- EU job: same statement with updates_eu
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. Both jobs read **version 41** of the table at 02:00.
2. The India job rewrites `part-07` (order 1001 changed) and commits **version 42**.
3. The EU job also needs to rewrite `part-07` (order 1002 changed). When it tries to commit version 42, Delta sees that version 42 already exists.
4. Delta checks for a logical conflict. The EU job read `part-07`, which the India job has just removed, and its condition `t.order_id = s.order_id` could match rows in the files the India job just added. Either one is a conflict, so the EU job fails.

<table><thead><tr><th>version</th><th>writer</th><th>files removed</th><th>files added</th><th>result</th></tr></thead><tbody>
<tr class="row-new"><td>42</td><td>India MERGE</td><td>part-07</td><td>part-21</td><td>committed</td></tr>
<tr class="row-gone"><td>42 (attempt)</td><td>EU MERGE</td><td>part-07</td><td>part-22</td><td>conflict: fails</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Retries would make the job pass most nights, but the two jobs still fight over the same files and one of them repeats all its work. The real fixes:

- **Make the transactions provably disjoint.** Put the region in the merge condition (`ON t.order_id = s.order_id AND t.region = 'EU'`) and lay the table out by region (liquid clustering on `region`), so the two jobs touch different files and Delta can see they don't overlap.
- **Use row-level concurrency.** On a table with deletion vectors and no partitioning (liquid clustering is fine), recent runtimes check conflicts at the **row** level, so two MERGEs that change different rows in the same file can both commit.
- **Or run them in sequence** as two tasks in one job, if they don't need to run in parallel.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Two jobs only INSERT into the same table at the same time. One fails. Why?"* Trick question: **blind appends never conflict** with each other. Look for something else, like a schema change in one of them. And remember: Delta has no table locks, so "lock the table" is never the answer.

</div>

</div>

---

## Practice questions

<div class="mcq" data-answer="C" markdown>
**Q0.1** A notebook runs `df = spark.read.table("sales").filter("region = 'EU'")` and then `df.groupBy("country").count().show()`. How many shuffles does Spark perform?

- A. None, because `show()` only returns 20 rows
- B. Two: one for the filter and one for the aggregation
- C. One, for the `groupBy` aggregation
- D. One, for reading the table

??? success "Answer"
    **C.** `filter` is narrow and pipelines with the read. `groupBy().count()` is wide and needs one shuffle (with a partial aggregation before it). `show()` limits output but doesn't remove the shuffle.
</div>

<div class="mcq" data-answer="B" markdown>
**Q0.2** Two jobs write to the same Delta table at the same time. Job 1 appends new rows. Job 2 runs `DELETE FROM t WHERE event_date < '2026-01-01'`. What happens?

- A. Both always fail, because Delta takes a table lock
- B. Both usually succeed, because Delta resolves them with optimistic concurrency and the delete doesn't read the files the append adds
- C. Job 2 always fails, because a DELETE can't run alongside writes
- D. Both succeed, but the table ends up corrupted until OPTIMIZE runs

??? success "Answer"
    **B.** Delta has no table locks. Each writer commits optimistically. An append adds new files, and a delete whose predicate doesn't touch those files has no logical conflict, so the later committer retries and succeeds. A conflict happens when both transactions read or rewrite the same data, for example two MERGEs on the same partition.
</div>

<div class="mcq" data-answer="D" markdown>
**Q0.3** A query with `VERSION AS OF 40` worked last week and now fails with a file-not-found error. The table is updated hourly. What's the most likely cause?

- A. The transaction log was corrupted by a concurrent writer
- B. Deletion vectors were enabled on the table
- C. The table was converted to a managed table
- D. VACUUM removed data files that version 40 still referenced, because they were older than the retention period

??? success "Answer"
    **D.** Time travel needs the old data files. VACUUM deletes files that were removed more than `delta.deletedFileRetentionDuration` (7 days by default) ago. Predictive Optimization can run VACUUM automatically on managed tables, so this can happen without anyone running it by hand.
</div>

<div class="mcq" data-answer="A" markdown>
**Q0.4** A job calls `df.toPandas()` on a 40 GB DataFrame and fails. Where does it fail, and why?

- A. On the driver, with out-of-memory, because `toPandas()` collects all rows to the driver
- B. On the executors, because Pandas runs on executors
- C. During the shuffle, because `toPandas()` repartitions the data
- D. It doesn't fail on serverless, because serverless autoscales the driver indefinitely

??? success "Answer"
    **A.** `toPandas()`, like `collect()`, brings every row to the driver process. A large result exhausts driver memory. Keep the work distributed, or use a Pandas UDF or `applyInPandas` (Chapter 2) if you need Pandas logic.
</div>

<div class="mcq" data-answer="C" markdown>
**Q0.5** Which statement about Delta data skipping is correct?

- A. It works on any column, because Delta indexes every column by default
- B. It needs a Bloom filter index to be created first
- C. It uses min/max statistics stored in the transaction log, collected by default on the first 32 columns
- D. It only works on partition columns

??? success "Answer"
    **C.** Each `add` action carries per-file min, max and null counts. By default they're collected for the first 32 columns, which you can change with `delta.dataSkippingNumIndexedCols` or `delta.dataSkippingStatsColumns`. A filter on a column without stats can't skip files.
</div>

<div class="mcq" data-answer="B" markdown>
**Q0.6** A team drops an **external** table in Unity Catalog. What happens to the data files?

- A. They're deleted immediately
- B. They stay at the external location. Only the table definition is removed.
- C. They're moved to the metastore's managed storage
- D. They're kept for 7 days and then deleted automatically

??? success "Answer"
    **B.** Unity Catalog doesn't own external table data, so dropping the table only removes metadata. Dropping a **managed** table deletes its data (you can `UNDROP` it within the recovery window).
</div>

<div class="mcq" data-answer="D" markdown>
**Q0.7** A data engineer needs to install a JAR library and run an init script for a nightly job. Which compute should the job use?

- A. Serverless compute for jobs
- B. A serverless SQL warehouse
- C. An all-purpose cluster shared with the analytics team
- D. Classic job compute

??? success "Answer"
    **D.** Serverless doesn't support init scripts or JAR libraries, and SQL warehouses run SQL only. An all-purpose cluster would work but costs more and isn't meant for production jobs. Classic job compute is created for the run, supports init scripts and JARs, and is billed at the cheaper jobs rate.
</div>

<div class="mcq" data-answer="A" markdown>
**Q0.8** Which feature changes the physical plan *while a query is running*, using statistics from completed stages?

- A. Adaptive Query Execution
- B. The Catalyst rule-based optimizer
- C. Photon
- D. Delta data skipping

??? success "Answer"
    **A.** AQE re-optimizes between stages using actual shuffle sizes: it coalesces partitions, converts joins to broadcast joins and splits skewed partitions. Catalyst plans before execution. Photon is the execution engine. Data skipping prunes files at scan time.
</div>

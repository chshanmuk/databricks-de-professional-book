---
chapter: "Part 5 · Cost & performance (15%)"
---
# 13. Delta Lake Optimization

<span class="obj">5.1</span> Explain how managed tables, Predictive Optimization and liquid clustering cut maintenance work
<span class="obj">5.2</span> Pick a Delta optimization (deletion vectors, liquid clustering, `CLUSTER BY AUTO`) for an access pattern
<span class="obj">5.3</span> Explain how the Delta (disk) cache speeds up repeated reads
<span class="obj">5.4</span> Use Change Data Feed to expose row-level changes for incremental processing
<span class="obj">5.6</span> Compare liquid clustering with partitioning and Z-order
<span class="obj">9.1</span> (layout side) File sizing and compaction

Section 5 is 15% of the exam, and half of it is this chapter. Most questions describe an **access pattern** ("frequent point deletes", "filters on customer and date", "unknown future queries", "repeated dashboard reads") and ask for the **best feature**. Your one real optimisation at work (OPTIMIZE + ZORDER for small files) is a good starting point. The modern answers are mostly liquid clustering and Predictive Optimization.

Read [§0.2 Delta internals](00-foundations.md) first if the transaction log isn't fresh in your mind.

---

## 13.1 Managed tables and Predictive Optimization

### Managed vs external tables

| | Managed (UC) | External |
|---|---|---|
| Data location | Chosen and managed by Unity Catalog (the catalog's or schema's managed storage) | A path you specify (an external location) |
| `DROP TABLE` | Data deleted (recoverable with `UNDROP` for a period) | Only metadata dropped. Files stay. |
| Predictive Optimization | **Yes** | No |
| Automatic features (liquid `AUTO`, automatic statistics, many performance defaults) | **Yes** | Limited |
| Use when | Default for everything Databricks reads and writes | Data must stay at a specific path, or other systems write the files directly |

### Predictive Optimization

**Predictive Optimization** runs table maintenance for **UC managed tables** automatically, on serverless compute, when it predicts a benefit:

- **OPTIMIZE**: compaction, plus incremental liquid clustering
- **VACUUM**: removing files no longer referenced
- **ANALYZE**: keeping statistics fresh for the optimizer and data skipping

```sql
ALTER CATALOG main ENABLE PREDICTIVE OPTIMIZATION;     -- or at schema level; INHERIT / DISABLE also exist
DESCRIBE CATALOG EXTENDED main;                        -- shows the effective setting

SELECT * FROM system.storage.predictive_optimization_operations_history
WHERE table_name = 'orders' ORDER BY start_time DESC;  -- what ran, and what it cost
```

!!! question "How the exam asks"
    *"Remove the need for scheduled OPTIMIZE and VACUUM jobs across hundreds of tables."* → **UC managed tables + Predictive Optimization**. If the tables are external, the answer usually involves converting them to managed tables first.

---

## 13.2 Liquid clustering

**Liquid clustering** organises data files by up to **four clustering keys** so that queries filtering on those keys skip most files. It replaces both partitioning and Z-order for almost all new tables.

```sql
CREATE TABLE main.sales.orders (
  order_id BIGINT, customer_id BIGINT, order_date DATE, amount DECIMAL(18,2))
CLUSTER BY (customer_id, order_date);

ALTER TABLE main.sales.events CLUSTER BY (event_type, event_date);   -- add to, or change on, an existing table
ALTER TABLE main.sales.events CLUSTER BY NONE;                       -- remove

OPTIMIZE main.sales.orders;         -- incremental: clusters only data that isn't clustered yet
OPTIMIZE main.sales.orders FULL;    -- reclusters everything (e.g. after changing keys)
```

```python
(df.write.clusterBy("customer_id", "order_date").saveAsTable("main.sales.orders"))
# pipelines: @dp.table(cluster_by=["customer_id", "order_date"])
```

Why it beats the older approaches:

- **Incremental.** OPTIMIZE only clusters new or unclustered files instead of rewriting the table.
- **Flexible.** Changing keys is a metadata operation. Nothing is rewritten until later OPTIMIZE runs (or `OPTIMIZE FULL`).
- **Skew-tolerant.** File sizes stay balanced, unlike partitions where one huge value dominates.
- **Fewer write conflicts.** Combined with deletion vectors it enables **row-level concurrency**: concurrent `UPDATE`/`DELETE`/`MERGE` on different rows of the same files no longer conflict.

Choosing keys: the columns most used in **filters** (and join keys), ideally 1–4. Each must have **statistics** collected, which by default covers the first 32 columns. High cardinality is fine.

!!! danger "Exam traps"
    - Liquid clustering **can't be combined** with `PARTITIONED BY` or `ZORDER BY` on the same table.
    - Changing clustering keys **doesn't** immediately rewrite data. Use `OPTIMIZE FULL` if you need the new layout everywhere now.
    - Clustering keys must be columns with statistics. Move a column into the first 32 or set `delta.dataSkippingStatsColumns`.

---

## 13.3 Deletion vectors

Without deletion vectors, deleting one row from a 1 GB file means **rewriting** that whole file (copy-on-write). With **deletion vectors (DVs)**, Delta writes a small **bitmap** marking the deleted rows. Readers skip those rows, and the Parquet file stays untouched (merge-on-read).

```sql
ALTER TABLE main.crm.customers SET TBLPROPERTIES ('delta.enableDeletionVectors' = true);
-- enabled by default on new tables in recent runtimes

DELETE FROM main.crm.customers WHERE customer_id = 42;   -- writes a DV, not a new data file
UPDATE … / MERGE …                                       -- old row marked in a DV + new row written

REORG TABLE main.crm.customers APPLY (PURGE);            -- rewrite files to physically drop DV-marked rows
VACUUM main.crm.customers;                               -- then remove the old files after retention
```

| | Copy-on-write (no DVs) | Deletion vectors |
|---|---|---|
| Write cost of a small DELETE/UPDATE/MERGE | High: rewrite whole files | Low: small bitmap + new rows |
| Read cost | Normal | Slightly higher until compaction applies the DVs |
| Physical removal | Old files removed by VACUUM | Only after files are rewritten (OPTIMIZE, `REORG … APPLY (PURGE)`, auto compaction) **and then** VACUUM |
| Best for | Append-mostly tables | Frequent point updates and deletes, MERGE-heavy CDC, GDPR deletes |

!!! danger "Exam trap: GDPR with deletion vectors"
    After a `DELETE`, the row's bytes are **still in the original Parquet file**, just masked. To actually erase it you must **rewrite** the files (`REORG TABLE … APPLY (PURGE)` or OPTIMIZE) **and** `VACUUM` once the retention period has passed ([§15.5](15-security.md#155-purging-retention-and-the-right-to-erasure)).

<iframe class="anim-frame" src="../../assets/animations/deletion-vectors.html" loading="lazy" title="Animation: Deletion vectors"></iframe>
<div class="anim-print-note">Animation (online version): A delete rewriting a whole file without deletion vectors, compared with a small bitmap with them, and later compaction.</div>

---

## 13.4 Partitioning, Z-order and liquid clustering

Step through how each layout affects data skipping, and what it costs to maintain:

<iframe class="anim-frame" src="../../assets/animations/clustering.html" title="Partitioning vs Z-order vs liquid clustering animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): partitioning, Z-order and liquid clustering compared on the same table: files read for a query, and maintenance cost.</div>

| | Hive-style partitioning | Z-order | Liquid clustering |
|---|---|---|---|
| How | One folder per value of the partition column | `OPTIMIZE … ZORDER BY (cols)` co-locates values inside files | `CLUSTER BY (cols)`, maintained incrementally |
| Skips data by | Partition pruning (folders) | File min/max statistics | File min/max statistics (better clustered) |
| Good columns | **Low cardinality**, used in nearly every filter (date for very large tables) | Up to a few high-cardinality filter columns | 1–4 filter columns, any cardinality |
| Maintenance | None for the layout, but small files accumulate | Full rewrite each time you re-run ZORDER | Incremental OPTIMIZE (automatic with Predictive Optimization) |
| Change the layout | Rewrite the whole table | Re-run with new columns (rewrite) | `ALTER TABLE … CLUSTER BY` (metadata only) |
| Skew | Bad: one partition can be huge, others tiny | OK | Handles it |
| Concurrency | Partition-level conflicts | File-level | **Row-level** with DVs |
| Recommendation | Only for very large tables with an obvious low-cardinality column, or for compatibility | Legacy | **Default for new tables** |

**Rules of thumb that still appear:**

- Don't partition tables under about **1 TB**, and aim for at least about **1 GB per partition**. Over-partitioning by high-cardinality columns (user ID, timestamp) creates millions of tiny files and slow metadata operations.
- Z-order effectiveness drops with each extra column. Z-ordering on a column you never filter by is wasted work.
- Data skipping relies on **statistics**, so filters on columns without stats (beyond the first 32 by default) can't skip anything.

!!! question "How the exam asks"
    - *"Queries filter on `customer_id` (high cardinality) and sometimes `region`. The table is 3 TB and keeps growing."* → liquid clustering on `(customer_id, region)`.
    - *"The team partitioned by `user_id` and now has millions of small files."* → wrong partition column. Re-create with liquid clustering.
    - *"Access patterns change every quarter."* → liquid clustering (or `CLUSTER BY AUTO`). Keys can change without a rewrite.

---

## 13.5 CLUSTER BY AUTO

With **automatic liquid clustering**, Databricks picks the clustering keys for you from the table's **observed query workload** (the predicates queries actually use), and can change them later when the workload changes and the benefit outweighs the cost.

```sql
CREATE TABLE main.sales.clicks (…) CLUSTER BY AUTO;
ALTER TABLE main.sales.orders CLUSTER BY AUTO;     -- switch an existing table
```

- Requires **UC managed tables with Predictive Optimization** enabled, which does the key selection and the clustering.
- Ideal when you **don't know** the access pattern yet, or it changes, or there are too many tables to tune by hand.
- You can still set keys explicitly when you know better (`CLUSTER BY (cols)`).

### Choosing an optimization for an access pattern

| Access pattern | Best choice |
|---|---|
| Filters on known columns (any cardinality) | Liquid clustering on those columns |
| Unknown or changing filters, many tables | `CLUSTER BY AUTO` + Predictive Optimization |
| Frequent small `UPDATE`/`DELETE`/`MERGE` | Deletion vectors (+ liquid for row-level concurrency) |
| Many concurrent writers to the same table | Liquid + deletion vectors (row-level concurrency) |
| Many small files from streaming or frequent appends | Optimized writes + auto compaction, or Predictive Optimization |
| Same data read again and again by queries | Disk cache (automatic on suitable compute, §13.6) |
| Downstream needs only the changed rows | Change Data Feed (§13.7) |

---

## 13.6 The disk cache

The **disk cache** (previously the Delta cache or DBIO cache) keeps copies of remote Parquet/Delta data files on the **local SSDs of the compute nodes**, in a fast decompressed format. Repeated reads of the same data then skip the cloud storage round trip.

```mermaid
flowchart LR
  Q1[Query 1] --> W[Worker]
  W -- cache miss --> S3[(Cloud object storage)]
  S3 --> W
  W -- writes copy --> SSD[(Local SSD cache)]
  Q2[Query 2, same data] --> W2[Worker]
  W2 -- cache hit --> SSD
```

| | Disk cache | Spark cache (`df.cache()` / `persist()`) |
|---|---|---|
| Activation | **Automatic** on SSD-backed instance types, SQL warehouses and serverless | Manual, in code |
| What's cached | Remote **files** (any query that reads them benefits) | One specific **DataFrame's** computed result |
| Stored in | Local SSD | Executor memory (and disk) |
| Staleness | **Always consistent**: files are immutable, and new versions read new files | Can be **stale** if the underlying table changes |
| Use for | Repeated scans of the same tables (dashboards, iterative analysis) | Reusing an expensive intermediate result within one job |

Control it with `spark.databricks.io.cache.enabled` (true by default on supported instance types). Databricks SQL also has a **query result cache**, which returns the identical result for an identical query when the data hasn't changed.

!!! danger "Exam trap"
    *"Dashboards repeatedly read the same Delta tables. How do you speed this up without risking stale data?"* → the **disk cache** (automatic, always consistent). Spark `cache()` is manual, memory-hungry and can go stale.

---

## 13.7 Change Data Feed

**Change Data Feed (CDF)** records **row-level changes** (inserts, updates, deletes) for each table version. Consumers can then process only what changed, instead of re-reading or diffing whole tables.

```sql
ALTER TABLE silver.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
-- or for all new tables in a session:
-- SET spark.databricks.delta.properties.defaults.enableChangeDataFeed = true;

SELECT * FROM table_changes('silver.customers', 12);           -- from version 12 (inclusive)
SELECT * FROM table_changes('silver.customers', 12, 15);       -- versions 12..15
SELECT * FROM table_changes('silver.customers', '2026-12-01 00:00:00');   -- from a timestamp
```

```python
changes = (spark.readStream
           .option("readChangeFeed", "true")
           .option("startingVersion", 12)          # or startingTimestamp; omit to start from the latest
           .table("silver.customers"))
```

Extra columns in the feed:

| Column | Values |
|---|---|
| `_change_type` | `insert`, `update_preimage` (row before), `update_postimage` (row after), `delete` |
| `_commit_version` | Table version of the change |
| `_commit_timestamp` | Commit time |

A typical incremental gold pattern, propagating only the changed customers:

```python
def upsert_gold(batch_df, batch_id):
    latest = (batch_df.where("_change_type != 'update_preimage'")
              .withColumn("rn", F.row_number().over(
                  Window.partitionBy("customer_id").orderBy(F.desc("_commit_version"))))
              .where("rn = 1"))
    (DeltaTable.forName(spark, "gold.customer_summary").alias("t")
       .merge(latest.alias("s"), "t.customer_id = s.customer_id")
       .whenMatchedDelete("s._change_type = 'delete'")
       .whenMatchedUpdateAll("s._change_type != 'delete'")
       .whenNotMatchedInsertAll("s._change_type != 'delete'")
       .execute())

changes.writeStream.foreachBatch(upsert_gold).option("checkpointLocation", chk).start()
```

Facts to remember:

- CDF captures changes **only after it's enabled**. Earlier versions aren't available.
- Change records follow the table's **retention**: VACUUM removes old change files like old data files. CDF isn't a permanent audit log.
- Storage overhead is small. Inserts and full-file deletes are derived from the log. Explicit change files (in `_change_data`) are written mainly for updates and partial deletes.
- **Schema changes** (column renames or drops with column mapping) can block reading CDF across that version range.
- CDF vs plain streaming: a plain stream on a table **fails on updates/deletes**, while a CDF stream **delivers** them as change rows.
- AUTO CDC targets and Lakeflow Connect destinations can have CDF enabled, so the next layer is incremental too ([Ch 4](04-auto-cdc-scd.md), [Ch 8](08-ingestion.md)).

!!! question "How the exam asks"
    *"A gold aggregate must be updated incrementally from a silver table that receives updates and deletes."* → enable **CDF** on silver and process `table_changes` / `readChangeFeed` (or use a materialized view, which may refresh incrementally using the same change tracking). *"Which change type holds the old value of an updated row?"* → `update_preimage`.

<iframe class="anim-frame" src="../../assets/animations/change-data-feed.html" loading="lazy" title="Animation: Change Data Feed"></iframe>
<div class="anim-print-note">Animation (online version): An insert, update and delete producing insert, preimage, postimage and delete rows in the change feed.</div>

---

## 13.8 File sizing, compaction and VACUUM

Small files are the classic Delta performance problem (you've already fixed this at work).

| Feature | What it does | Set with |
|---|---|---|
| **Optimized writes** | Shuffles data before writing so each partition produces fewer, larger files | `delta.autoOptimize.optimizeWrite = true` (on by default for many operations and managed tables) |
| **Auto compaction** | After a write, compacts small files in the partitions just written | `delta.autoOptimize.autoCompact = true` |
| **OPTIMIZE** | Bin-packs small files into target-sized ones (and clusters, for liquid tables) | Manual or scheduled, or Predictive Optimization |
| **Target file size** | Desired file size for OPTIMIZE and rewrites | `delta.targetFileSize`. `delta.tuneFileSizesForRewrites` picks smaller files for MERGE-heavy tables. |
| **VACUUM** | Deletes data files no longer referenced by versions within the retention window | `VACUUM t [RETAIN n HOURS] [DRY RUN]` |

Retention facts:

| Setting | Default | Controls |
|---|---|---|
| `delta.deletedFileRetentionDuration` | 7 days | How long removed files stay before VACUUM can delete them, which is how far back time travel works |
| `delta.logRetentionDuration` | 30 days | How long transaction log history is kept |

- `VACUUM … RETAIN 0 HOURS` is blocked by a safety check (`spark.databricks.delta.retentionDurationCheck.enabled`). Disabling the check can break running readers and streams that still need older files.
- After VACUUM, time travel to versions whose files were removed **fails**.
- VACUUM doesn't touch the transaction log. Log clean-up happens automatically at checkpoints according to the log retention.

<iframe class="anim-frame" src="../../assets/animations/vacuum-timetravel.html" loading="lazy" title="Animation: VACUUM and time travel"></iframe>
<div class="anim-print-note">Animation (online version): Versions over time, tombstoned files, VACUUM removing them after 7 days, and time travel failing afterwards.</div>

---

## 13.9 Lab

1. Create two copies of a 50-million-row table: one partitioned by `customer_id % 1000` (bad on purpose), one with `CLUSTER BY (customer_id)`. Run `DESCRIBE DETAIL` (look at `numFiles`), then compare a point query's profile: **files pruned** and **bytes read**.
2. Enable deletion vectors, delete 10 rows, and look at `DESCRIBE HISTORY` (no rewritten files). Then `REORG … APPLY (PURGE)` and look again.
3. Enable CDF, run an `UPDATE` and a `DELETE`, and query `table_changes`. Find the pre-image and post-image rows.
4. Run the same aggregation twice on a cluster with SSD instances and compare the second run's scan time (disk cache hit).

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 13.1: Point lookups that read the whole table" markdown>

<div class="sc-step" data-label="Problem" markdown>

`silver.events` is 4 TB, partitioned by `event_date`. Support engineers run `WHERE user_id = 'U-77'` all day, and each query scans almost every file. You also need to keep 7 days of time travel for audits. What do you change?

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>metric</th><th>before</th></tr></thead><tbody>
<tr><td>files</td><td>310,000 (many under 10 MB)</td></tr>
<tr><td>files read for one user_id</td><td>305,000</td></tr>
<tr><td>query time</td><td>4 min</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
-- Replace partitioning with liquid clustering on the lookup key + date
CREATE OR REPLACE TABLE silver.events_v2
CLUSTER BY (user_id, event_date)
AS SELECT * FROM silver.events;

OPTIMIZE silver.events_v2;            -- clusters existing data
-- later writes cluster incrementally; Predictive Optimization runs OPTIMIZE for you
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **Why it was slow:** each file holds many users, so the min/max statistics for `user_id` in every file cover almost the whole range. Data skipping can't rule files out.
2. **Small files** from daily partitions made it worse: 310k files means a lot of metadata and task overhead.
3. **Liquid clustering** reorganizes rows so each file holds a narrow range of `user_id`. Now the statistics are tight and the query skips most files.
4. **Changing the table:** liquid clustering can't be added to a partitioned table in place, so you rebuild it with CTAS (or deep clone and re-cluster).

<table><thead><tr><th>metric</th><th>after</th></tr></thead><tbody>
<tr class="row-new"><td>files</td><td>~32,000 (about 128 MB to 1 GB each)</td></tr>
<tr class="row-new"><td>files read for one user_id</td><td>~40</td></tr>
<tr class="row-new"><td>query time</td><td>6 s</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Lookups now read a few dozen files. Keep `delta.deletedFileRetentionDuration` at its default 7 days (or more) so the audit's time travel still works after VACUUM removes the files that OPTIMIZE replaced.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Someone ran `VACUUM ... RETAIN 0 HOURS` to save space"* → time travel to older versions now fails and concurrent readers can break. *"The clustering keys need to change next quarter"* → with liquid clustering you just `ALTER TABLE ... CLUSTER BY (...)`; no rewrite of old data is required.

</div>

</div>

---

## Key takeaways

- **Managed tables + Predictive Optimization** = automatic OPTIMIZE, VACUUM and ANALYZE. External tables don't get it.
- **Liquid clustering**: `CLUSTER BY` up to 4 keys, incremental OPTIMIZE, keys changeable without a rewrite (`OPTIMIZE FULL` to recluster now). Not combinable with partitioning or Z-order.
- **CLUSTER BY AUTO**: keys chosen from the query workload. Needs Predictive Optimization.
- **Deletion vectors**: cheap deletes and updates (merge-on-read). Physical erasure needs a rewrite + VACUUM.
- Partition only huge tables on low-cardinality columns. Z-order is legacy. Liquid is the default.
- **Disk cache**: automatic, SSD, consistent. Spark cache: manual, can go stale.
- **CDF**: `_change_type` with pre and post images, `table_changes` / `readChangeFeed`. Only from enablement onwards, and subject to retention.
- Small files: optimized writes, auto compaction, OPTIMIZE. VACUUM default 7 days, log 30 days.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q13.1** A 4 TB table is queried mostly by `customer_id` and sometimes by `order_date`. New data arrives every hour, and the team wants minimal maintenance. Which layout fits best?

- A. Partition by `customer_id`
- B. Liquid clustering on `(customer_id, order_date)`, with Predictive Optimization on a managed table
- C. Partition by `order_date` and Z-order by `customer_id` nightly
- D. No layout. Rely on the disk cache.

??? success "Answer"
    **B.** Liquid clustering handles high-cardinality keys, clusters new data incrementally, and Predictive Optimization runs it automatically. Partitioning by `customer_id` would create millions of tiny partitions. Nightly Z-order means repeated full rewrites.
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q13.2** An engineer runs `ALTER TABLE events CLUSTER BY (event_type)` on a liquid-clustered table that was clustered by `user_id`. What happens to the existing data files?

- A. They're rewritten immediately by the ALTER command
- B. The table becomes unreadable until OPTIMIZE runs
- C. The command fails because clustering keys can't change
- D. Nothing straight away. New writes and later OPTIMIZE runs use the new key, and `OPTIMIZE FULL` reclusters all existing data.

??? success "Answer"
    **D.** Changing liquid clustering keys is a metadata operation. That flexibility is one of liquid clustering's main advantages over partitioning.
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q13.3** A MERGE-heavy CDC table receives thousands of small updates and deletes per hour, and each MERGE rewrites many large files. What reduces the write cost most?

- A. Enable deletion vectors
- B. Disable statistics collection
- C. Partition by the primary key
- D. Increase `delta.logRetentionDuration`

??? success "Answer"
    **A.** Deletion vectors mark changed rows in small bitmaps instead of rewriting whole files, which turns copy-on-write into merge-on-read for small changes.
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q13.4** After `DELETE FROM customers WHERE customer_id = 42` on a table with deletion vectors, a compliance officer asks whether the customer's data has been physically removed. What is correct?

- A. Yes, a DELETE always removes the data physically
- B. Yes, once the transaction commits
- C. No. The row is only masked by a deletion vector until files are rewritten (`REORG TABLE … APPLY (PURGE)` or OPTIMIZE), and the old files are then removed by VACUUM after the retention period
- D. No, and it can never be removed from a Delta table

??? success "Answer"
    **C.** Physical erasure needs a rewrite of the affected files and then VACUUM. Plan for both in a right-to-erasure process.
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q13.5** A data platform has 600 managed tables whose query patterns are unknown and change often. The team doesn't want to choose clustering keys by hand. What should they use?

- A. Partitioning by ingestion date on every table
- B. `CLUSTER BY AUTO` with Predictive Optimization enabled
- C. Nightly `OPTIMIZE … ZORDER BY` all columns
- D. Spark `cache()` on frequently used tables

??? success "Answer"
    **B.** Automatic liquid clustering picks and adjusts keys from the observed workload. It needs Predictive Optimization on UC managed tables.
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q13.6** A team calls `df.cache()` on a Delta table at the start of a long-running notebook. Later, another job updates the table, and the notebook keeps showing old values. Which feature speeds up repeated reads without this staleness problem?

- A. `persist(StorageLevel.DISK_ONLY)`
- B. Broadcasting the table
- C. Increasing `spark.sql.shuffle.partitions`
- D. The disk cache, which caches remote files on local SSDs and always reflects the current table version

??? success "Answer"
    **D.** The disk cache works at file level. Delta files are immutable, so new versions mean new files and reads are always consistent. Spark caching stores a snapshot of a DataFrame that can go stale.
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q13.7** A silver table with Change Data Feed enabled has a row updated. Which change rows appear in `table_changes` for that commit?

- A. An `update_preimage` row with the old values and an `update_postimage` row with the new values
- B. A single `update` row with the new values
- C. A `delete` row followed by an `insert` row
- D. Nothing, because updates aren't captured

??? success "Answer"
    **A.** CDF records both images of an updated row, so consumers can see what changed.
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q13.8** A team enables Change Data Feed on an existing table today and tries to read changes from version 0. What happens?

- A. All historical changes are reconstructed from the transaction log
- B. Changes from version 0 are returned without pre-images
- C. Reading fails or returns nothing for versions before CDF was enabled, because changes are only captured from enablement onwards
- D. The table is rewritten to backfill the change feed

??? success "Answer"
    **C.** CDF only records changes made after it's enabled. Start reading from the version at which it was turned on (or later).
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q13.9** Which statement about liquid clustering is correct?

- A. It can be combined with `PARTITIONED BY` for the best results
- B. OPTIMIZE on a liquid-clustered table clusters incrementally, mainly the data that isn't clustered yet
- C. It only works on low-cardinality columns
- D. It requires running `ZORDER BY` after each write

??? success "Answer"
    **B.** Incremental clustering is the core benefit. Liquid clustering can't be combined with partitioning or Z-order, and it handles high cardinality well.
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q13.10** A team must eliminate scheduled OPTIMIZE and VACUUM jobs for 300 external tables. What is the most complete solution?

- A. Enable Predictive Optimization on the external tables
- B. Set `delta.autoOptimize.autoCompact` on each table
- C. Run VACUUM with `RETAIN 0 HOURS` once
- D. Convert them to UC managed tables and enable Predictive Optimization

??? success "Answer"
    **D.** Predictive Optimization applies to UC managed tables only. Auto compaction helps with small files but doesn't vacuum or maintain statistics.
</div>

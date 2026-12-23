---
chapter: "Part 5 · Cost & performance (15%)"
---
# 14. Query Profiles and Spark Tuning

<span class="obj">5.5</span> Use query profiles to find bottlenecks: data skipping, join strategy, shuffles

This chapter is written for someone who has tuned queries mostly by fixing the **layout** (OPTIMIZE + ZORDER) and the **cluster**, and knows joins, shuffles and skew only in theory. By the end you should be able to look at a query profile or the Spark UI, name the bottleneck, and pick the fix. That is exactly how the exam asks: a symptom ("one task runs for 40 minutes, the rest finish in seconds") and four fixes.

The method, in one line: **read the profile → find where the time goes → classify it (scan, shuffle, join, skew, spill, driver) → apply the matching fix.**

---

## 14.1 How a query actually runs

```mermaid
flowchart LR
  A[SQL / DataFrame code] --> B[Logical plan]
  B --> C[Catalyst optimizer<br/>pushdown, pruning, reordering]
  C --> D[Physical plan<br/>join strategy, exchanges]
  D --> E[Job]
  E --> F[Stage 1<br/>scan + filter + partial agg]
  F -- shuffle --> G[Stage 2<br/>join / final agg]
  F --> T1[task]:::t & T2[task]:::t & T3[task]:::t
  classDef t fill:transparent
```

| Term | Meaning | Why it matters for tuning |
|---|---|---|
| **Action** | Something that needs a result (`count`, `write`, `display`) | Triggers a **job** |
| **Narrow transformation** | Each output partition needs one input partition (`filter`, `select`, `withColumn`) | Runs inside one stage, no data movement |
| **Wide transformation** | Output needs data from many input partitions (`groupBy`, `join`, `distinct`, `orderBy`, `repartition`) | Creates a **shuffle** = a stage boundary |
| **Stage** | Set of tasks that run without a shuffle | Stage boundaries are where data is written and sent over the network |
| **Task** | One unit of work on one partition, on one core | The slowest task decides when the stage ends |
| **Shuffle (Exchange)** | Repartitioning data by key across the cluster | Usually the most expensive operation: disk write + network + disk read |

Two consequences you'll use all the time:

1. **The stage is as slow as its slowest task.** Average task time doesn't matter if one task is 50× slower (skew).
2. **Every shuffle costs**, so fewer and smaller shuffles is usually the biggest win. Filtering early and broadcasting small tables both reduce shuffle volume.

---

## 14.2 Where to look: query profile, Spark UI, EXPLAIN

| Tool | Where | Best for |
|---|---|---|
| **Query profile** | Query history (SQL warehouses, serverless, notebooks on serverless) → a query → *See query profile* | SQL and serverless: operator tree with time, rows, bytes, files pruned, spill. The exam's main tool. |
| **Spark UI** | Classic compute → cluster → Spark UI (Jobs, Stages, SQL/DataFrame, Storage, Executors) | Task-level detail: min/median/max per stage, shuffle read/write, spill, GC |
| **EXPLAIN** | `EXPLAIN FORMATTED <query>` or `df.explain("formatted")` | Seeing the chosen join strategy and pushed filters **before** running |
| **System tables** | `system.query.history` | Finding the expensive queries across a workspace ([§12.1](12-monitoring.md)) |

### Reading a query profile

The profile shows the physical plan as a tree of operators (scan, filter, join, aggregate, exchange, sort, write). For each operator look at:

- **Time spent** (and % of total). Start with the most expensive operator.
- **Rows** in and out. A join that outputs far more rows than either input suggests a missing join condition or duplicate keys (row explosion).
- **Scan metrics**: *files read vs files pruned*, *bytes read*, *partitions read*. Good data skipping means most files pruned.
- **Spill** (memory and disk). Any spill means a task's data didn't fit in memory.
- **Exchange** metrics: shuffle bytes written and read.
- Top-level summary: total time split into *compilation*, *waiting for compute/queue*, *execution*, plus *bytes read from cache* (disk cache hits, [§13.6](13-delta-optimization.md#136-the-disk-cache)) and *Photon* share of task time.

!!! question "How the exam asks"
    The question usually quotes one or two metrics from a profile: "the scan operator reads 4,800 of 5,000 files for a query filtering on `customer_id`", or "the sort operator shows 300 GB spilled". You must map that metric to a cause and a fix. The rest of this chapter is that mapping.

### Reading the Spark UI stage page

On a slow stage, open **Summary Metrics for completed tasks**:

| Metric | Healthy | Problem |
|---|---|---|
| Duration min / median / max | Max within a small multiple of median | **Max ≫ median → skew** |
| Shuffle read size | Similar across tasks | One task reads far more → skew |
| Spill (memory) / Spill (disk) | 0 | Non-zero → partitions too big for memory |
| GC time | Small fraction of task time | High → memory pressure, too much data per task, or huge objects |
| Input size | Even | Uneven → skewed or badly sized input files |

The **Executors** tab shows failed tasks, GC time and memory per executor. The **SQL/DataFrame** tab shows the same plan as the profile, with metrics per operator.

### Reading EXPLAIN output

```sql
EXPLAIN FORMATTED
SELECT c.region, SUM(o.amount)
FROM orders o JOIN customers c ON o.customer_id = c.customer_id
WHERE o.order_date >= '2026-12-01'
GROUP BY c.region;
```

What to look for in the output:

- `AdaptiveSparkPlan isFinalPlan=false`: AQE is on. The final plan can differ at runtime (look in the profile or UI for `isFinalPlan=true`).
- `BroadcastHashJoin` / `SortMergeJoin` / `ShuffledHashJoin` / `BroadcastNestedLoopJoin` / `CartesianProduct`: the join strategy.
- `Exchange hashpartitioning(customer_id, 200)`: a shuffle, with the partition count.
- `PushedFilters: [IsNotNull(order_date), GreaterThanOrEqual(order_date, …)]` and `PartitionFilters`: filters pushed to the scan, so skipping is possible.
- `PhotonScan`, `PhotonBroadcastHashJoin` …: operators running in Photon. A `ColumnarToRow` transition in the middle shows where Photon stopped.

---

## 14.3 Data skipping: read less

The cheapest bytes are the ones you never read. Delta skips data in four ways:

| Mechanism | How | Needs |
|---|---|---|
| **Partition pruning** | Skip whole partition folders | A filter on the partition column |
| **File skipping with statistics** | Delta keeps min/max/null count per file for the first 32 columns. Files whose range can't match are skipped. | Filter on a column with stats; data **clustered** on it (liquid or Z-order), otherwise every file's range covers everything |
| **Dynamic file pruning** | For a join with a selective filter on the small side, prunes files of the big side at runtime | A selective dimension filter, Photon / DBR |
| **Predicate pushdown** | Parquet row-group statistics skip blocks inside files | Simple predicates the reader understands |

### What defeats skipping

```sql
-- ✗ function on the column: min/max of order_ts can't be compared to a string date
WHERE date_format(order_ts, 'yyyy-MM-dd') = '2026-12-01'
-- ✓ rewrite as a range on the raw column
WHERE order_ts >= '2026-12-01' AND order_ts < '2026-12-02'

-- ✗ casting the column
WHERE CAST(customer_id AS STRING) = '42'
-- ✓ compare with the right type
WHERE customer_id = 42

-- ✗ filter column has no statistics (e.g. column 57 of a wide table)
-- ✓ cluster by it (makes stats required) or set delta.dataSkippingStatsColumns
```

Other reasons a scan reads too much: the table isn't clustered on the filter column (every file covers the full range), lots of **small files** (metadata and open overhead, [§13.8](13-delta-optimization.md)), and `SELECT *` on wide tables (columnar formats only read the columns you ask for).

!!! danger "Exam trap"
    *"The profile shows almost no files pruned, although the query filters on `event_date`, and the table is Z-ordered on `event_date`."* Look for a **function or cast around `event_date`** in the WHERE clause, or a filter on a different column than the clustering key. Rewriting the predicate is the fix, not a bigger cluster.

---

## 14.4 Join strategies

Step through the strategies and what skew does to them:

<iframe class="anim-frame tall" src="../../assets/animations/joins.html" title="Shuffle, broadcast and skew animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): sort-merge join with a shuffle, a skewed partition, AQE splitting it, a broadcast hash join, and AQE coalescing.</div>

| Strategy | How it works | Chosen when | Costs |
|---|---|---|---|
| **Broadcast hash join (BHJ)** | Small side collected and sent to every executor; big side joined in place | Small side under `spark.sql.autoBroadcastJoinThreshold` (10 MB default for static planning; AQE uses runtime sizes) or a `BROADCAST` hint | **No shuffle** of the big side. Small side must fit in driver and executor memory. |
| **Sort-merge join (SMJ)** | Both sides shuffled by key, sorted, merged | Default for two large sides with an equi-join | Two shuffles + sorts. Sensitive to skew. Spills gracefully. |
| **Shuffled hash join (SHJ)** | Both sides shuffled; hash table built on the smaller side per partition | `SHUFFLE_HASH` hint, or AQE/Photon picks it when one side's partitions are small enough | Avoids the sort. Hash table per partition must fit in memory. |
| **Broadcast nested loop join** | Small side broadcast, every pair compared | **Non-equi** join (`<`, `BETWEEN`, `LIKE`) with a small side | Can be very slow |
| **Cartesian product** | Every row × every row | Cross join, or non-equi join with no small side | Usually a bug |

Hints:

```sql
SELECT /*+ BROADCAST(c) */ …  FROM orders o JOIN customers c ON …;   -- also BROADCASTJOIN, MAPJOIN
SELECT /*+ MERGE(o, c) */ …                                           -- force sort-merge
SELECT /*+ SHUFFLE_HASH(c) */ …
SELECT /*+ SHUFFLE_REPLICATE_NL(c) */ …
```

```python
from pyspark.sql.functions import broadcast
orders.join(broadcast(customers), "customer_id")
```

Join fixes that come up:

- **Small dimension + big fact** → broadcast. Check the plan actually shows `BroadcastHashJoin`.
- **Broadcast fails with OOM** or "size exceeds" → the side isn't small (after filtering, it may still be large). Remove the hint, or filter or select fewer columns before broadcasting.
- **Row explosion** (output rows ≫ inputs) → duplicate keys on both sides or a missing condition. Deduplicate first.
- **Non-equi join is slow** → add an equality condition if possible (e.g. bucket ranges into a key, then filter).
- **NULL keys**: they never match an equi-join but still get shuffled to one partition, which can look like skew. Filter them out before the join if you don't need them.

---

## 14.5 Adaptive Query Execution (AQE)

AQE (`spark.sql.adaptive.enabled`, **on by default**) re-optimizes the plan **at runtime** at each shuffle boundary, using the real sizes of the shuffled data.

| AQE feature | What it does | Key setting |
|---|---|---|
| **Coalesce shuffle partitions** | Merges many small post-shuffle partitions into fewer right-sized ones | `spark.sql.adaptive.coalescePartitions.enabled`, target `spark.sql.adaptive.advisoryPartitionSizeInBytes` |
| **Switch join strategy** | Converts a sort-merge join to a broadcast join when a side turns out small after filtering | `spark.sql.adaptive.autoBroadcastJoinThreshold` |
| **Skew join handling** | Splits skewed partitions into smaller tasks, replicating the matching other side | `spark.sql.adaptive.skewJoin.enabled`; a partition is skewed if it's larger than `skewedPartitionFactor` × median **and** above `skewedPartitionThresholdInBytes` |

On Databricks, **auto-optimized shuffle** (`spark.sql.shuffle.partitions = auto`) goes further and picks the initial partition count too. On serverless and SQL warehouses, most of these are managed for you, and the exam then expects you to fix the **query or layout**, not configs.

!!! danger "Exam trap"
    AQE can only adapt **at shuffle boundaries** and only handles skew in **joins** (sort-merge and shuffled hash), not every skewed operation. Skew in a `groupBy` with a non-decomposable aggregate, or in a window function, may still need salting or a different approach.

<iframe class="anim-frame" src="../../assets/animations/aqe.html" loading="lazy" title="Animation: Adaptive Query Execution"></iframe>
<div class="anim-print-note">Animation (online version): AQE coalescing small shuffle partitions, switching to a broadcast join, and splitting a skewed partition.</div>

---

## 14.6 Skew: detect and fix

**Detect**: in the Spark UI, a stage where **max task duration and shuffle read are far above the median**; the job sits at "199 of 200 tasks done". In a profile, a join or aggregate operator whose time is dominated by a few tasks, often with spill.

**Find the hot keys:**

```sql
SELECT customer_id, COUNT(*) AS n
FROM orders GROUP BY customer_id ORDER BY n DESC LIMIT 20;
```

**Fix, in the order you'd try them:**

1. **Broadcast** the other side if it's small. No shuffle, no skew.
2. Make sure **AQE skew join** is on (it is by default) and check whether it fired (`skew=true` on the join in the final plan).
3. **Filter** what you don't need: NULL keys, test accounts, default values like `-1` or `'UNKNOWN'` that collect millions of rows.
4. **Salting**: spread the hot key over N sub-keys, and replicate the other side N times.

```python
from pyspark.sql import functions as F
N = 16
orders_s = orders.withColumn("salt", (F.rand() * N).cast("int"))
customers_s = customers.crossJoin(spark.range(N).withColumnRenamed("id", "salt"))
joined = orders_s.join(customers_s, ["customer_id", "salt"]).drop("salt")
```

For skewed **aggregations**, use two-phase aggregation: aggregate by `(key, salt)` first, then by `key`.

```python
partial = orders.withColumn("salt", (F.rand()*N).cast("int")) \
                .groupBy("customer_id", "salt").agg(F.sum("amount").alias("s"))
total = partial.groupBy("customer_id").agg(F.sum("s").alias("amount"))
```

!!! tip "Skew vs not enough parallelism"
    If **all** tasks are slow and evenly sized, it isn't skew. You have too few partitions, too little compute, or too much data per task. More partitions or a bigger cluster helps there. More partitions **doesn't** fix skew: the hot key still hashes to one partition.

---

## 14.7 Shuffle partitions and spill

**Spill** happens when a task's data for a sort, aggregation or join doesn't fit in its share of executor memory, so Spark writes it to local disk and reads it back. Some spill is survivable; a lot of it multiplies task time.

| Cause of spill | Fix |
|---|---|
| Too few shuffle partitions → each one huge | More partitions (`spark.sql.shuffle.partitions`, or `auto` / AQE coalescing with a smaller advisory size) |
| Skew → one partition huge | §14.6 |
| Wide rows / many columns carried through the shuffle | Select only needed columns before the join or aggregation |
| `explode` multiplying rows before a shuffle | Filter or aggregate before exploding |
| Workers too small for the workload | Memory-optimized instance types, or serverless with high memory ([§5.7](05-lakeflow-jobs.md)) |

Sizing rule of thumb: aim for shuffle partitions of roughly **100–200 MB** each, and at least as many partitions as cores (preferably a small multiple). The default of **200** is too many for small data (tiny tasks, overhead) and too few for terabytes (huge tasks, spill). AQE coalescing fixes the "too many" case automatically; the "too few" case needs a higher starting number or `auto`.

`repartition(n)` vs `coalesce(n)`:

| | `repartition(n)` / `repartition(col)` | `coalesce(n)` |
|---|---|---|
| Shuffle | Yes (full) | No |
| Can increase partitions | Yes | No, only reduce |
| Balance | Even | Can be uneven, and reduces parallelism of the upstream stage too |
| Use | Before a heavy operation that needs more or key-based partitions | Reducing output files at the end of a job |

<iframe class="anim-frame" src="../../assets/animations/spill.html" loading="lazy" title="Animation: Spill"></iframe>
<div class="anim-print-note">Animation (online version): A task's partition outgrowing its memory, spilling to disk, how it shows in the Spark UI, and the fixes.</div>

---

## 14.8 Photon, UDFs and the driver

**Photon** is Databricks' vectorized C++ engine. It speeds up scans, joins, aggregations and Delta writes (especially MERGE) on SQL warehouses, serverless and Photon-enabled clusters. No code change. Operators Photon doesn't support fall back to Spark's JVM engine; in a profile this shows as a lower Photon share of task time, and in EXPLAIN as a row/columnar transition. **Python UDFs** and some complex functions are common reasons for fallback.

| Symptom | Likely cause | Fix |
|---|---|---|
| Stage with a Python UDF is very slow; low Photon share | Row-at-a-time Python UDF: serialization between JVM and Python | Use a built-in function; otherwise a **pandas UDF** (Arrow, vectorized); or a SQL UDF ([Ch 2](02-udfs.md)) |
| Driver OOM, "result too large" | `collect()` / `toPandas()` on big data, or a huge broadcast | Write results to a table; `limit` before collecting; don't broadcast big tables |
| Many seconds before any task starts | Listing millions of small files, or a huge plan (hundreds of unions, deep loops) | Compact files; avoid building plans in loops; checkpoint very long lineages |
| Queries wait in queue (SQL warehouse) | Warehouse at capacity | Increase max clusters (scaling) for concurrency; bigger size for heavier single queries |
| Same query fast the second time | Disk cache or result cache | Expected ([§13.6](13-delta-optimization.md#136-the-disk-cache)) |

---

## 14.9 Symptom → cause → fix

The table to memorise:

| Symptom (profile / UI) | Cause | Fix |
|---|---|---|
| Scan reads most files despite a selective filter | No clustering on the filter column; function or cast on the column; column has no stats | Liquid clustering on the column; rewrite the predicate; stats columns |
| Thousands of tiny files read, long listing time | Small files | OPTIMIZE, auto compaction, Predictive Optimization |
| One task ≫ median, large shuffle read on it | **Skew** | Broadcast; AQE skew join; filter hot or NULL keys; salting |
| All tasks slow and even, with spill | Partitions too big, or too little memory | More shuffle partitions / `auto`; prune columns; larger or memory-optimized workers |
| Huge number of tiny tasks, overhead dominates | Too many shuffle partitions for the data size | AQE coalescing (default) / fewer partitions |
| SortMergeJoin with a small table on one side | Size estimate too high, or above threshold | `BROADCAST` hint / AQE broadcast conversion / filter first |
| Join output rows ≫ input rows | Duplicate keys / missing join condition | Deduplicate, fix the condition |
| BroadcastNestedLoopJoin or CartesianProduct | Non-equi or missing join condition | Add an equality condition |
| High GC time | Memory pressure, too much data per task | More partitions, less data per row, bigger workers |
| Python UDF stage slow | Row-wise Python | Built-ins, pandas UDF, SQL UDF |
| Long queue time on SQL warehouse | Concurrency limit | More clusters (scale out) |

---

## 14.10 Lab

1. Create `orders` (100 M rows) with 20% of rows on `customer_id = 1`, and a 50k-row `customers` table.
2. Disable broadcast (`SET spark.sql.autoBroadcastJoinThreshold = -1`) and AQE skew join, run the join, and open the Spark UI stage: note the max vs median task time.
3. Turn skew join back on and re-run. Find `skew=true` in the final plan.
4. Re-enable broadcast and compare the plan (`BroadcastHashJoin`, no Exchange on orders).
5. Run a query with `WHERE date_format(order_ts,'yyyy-MM-dd') = …` on a table clustered by `order_ts`, then the range version. Compare **files pruned** in the profile.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 14.1: 199 tasks finish in seconds, one runs for 40 minutes" markdown>

<div class="sc-step" data-label="Problem" markdown>

A job joins `orders` (2 billion rows) with `customers` (30 million rows) on `customer_id`. The join stage has 200 tasks. 199 finish in about 20 seconds; one runs for 40 minutes and sometimes fails with out-of-memory. Find the cause and the fix.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>orders per customer_id</strong></p>
<table><thead><tr><th>customer_id</th><th>orders</th></tr></thead><tbody>
<tr class="row-chg"><td>NULL (guest checkout)</td><td>610 million</td></tr>
<tr><td>C-1001</td><td>4,200</td></tr>
<tr><td>C-1002</td><td>3,900</td></tr>
<tr><td>… 30M others</td><td>~45 each</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
-- Diagnose: how skewed is the key?
SELECT customer_id, count(*) AS n
FROM orders GROUP BY customer_id ORDER BY n DESC LIMIT 5;
```

```python
# Fix 1: NULL keys can never match in an inner join, so drop them first
o = spark.table("orders").where("customer_id IS NOT NULL")
o.join(spark.table("customers"), "customer_id")

# Fix 2 (for a left join that must keep guest orders): join the non-NULL part,
# then union the NULL part back with empty customer columns
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **Spark UI → Stages:** the join stage shows a max task duration of 40 min against a median of 20 s. That gap means skew.
2. **Task metrics:** the slow task's shuffle read is about 70 GB; the median is 300 MB. It also shows large spill.
3. **Query profile:** the operator is a SortMergeJoin on `customer_id`. All NULL keys hash to the same partition, so one task gets 610 million rows.
4. **AQE skew join** may split that partition, but each split still carries rows that can never match, so it's wasted work.
5. **Filter NULLs first:** the big partition disappears and the stage finishes in under a minute.

<table><thead><tr><th>metric</th><th>before</th><th>after</th></tr></thead><tbody>
<tr><td>max task time</td><td>40 min</td><td>35 s</td></tr>
<tr><td>max shuffle read per task</td><td>70 GB</td><td>450 MB</td></tr>
<tr><td>spill</td><td>52 GB</td><td>0</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Skew is a data problem first. Find the hot key, then remove it (NULLs), handle it separately, or spread it (AQE skew join, salting). A broadcast join also avoids it when the smaller side fits in memory, but 30 million customers usually don't.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Add more workers"* → doesn't help: the one big partition still lands on one task. *"`spark.sql.shuffle.partitions` = 2000"* → doesn't help either: all rows with the same key still hash to the same partition.

</div>

</div>

---

## Key takeaways

- A stage is as slow as its **slowest task**; a shuffle is a stage boundary and the most expensive step.
- Start from the **query profile**: most expensive operator → files pruned, spill, shuffle bytes, rows.
- Skipping needs stats + clustering + predicates on the **raw column**.
- Joins: **broadcast** small sides (no shuffle); sort-merge for two big sides; nested loop / cartesian mean a non-equi or missing condition.
- **AQE** (on by default): coalesces partitions, converts to broadcast, splits skewed join partitions, at shuffle boundaries.
- **Skew** = max ≫ median. Broadcast, AQE, filter hot keys, salt. More partitions don't fix skew.
- **Spill** = partitions too big for memory → more partitions, fewer columns, more memory.
- Photon is automatic; Python UDFs and `collect()` are classic slowdowns.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q14.1** In the Spark UI, a stage has 200 tasks. The median task takes 20 seconds and reads 300 MB of shuffle data. One task takes 38 minutes and reads 70 GB. What is the most likely cause?

- A. Too few shuffle partitions
- B. Insufficient driver memory
- C. Data skew on the join or grouping key
- D. Small files in the source table

??? success "Answer"
    **C.** One task far above the median in both time and shuffle read is the signature of skew. Too few partitions would make **all** tasks large.
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q14.2** A query joins a 2 TB fact table with a 15 MB dimension table that is filtered down to 2 MB. The plan shows a SortMergeJoin with two Exchanges. What change removes the shuffle of the fact table?

- A. Use a broadcast hint on the dimension table, or let AQE convert the join to a broadcast hash join
- B. Increase `spark.sql.shuffle.partitions` to 2000
- C. Repartition the fact table by the join key before the join
- D. Cache the fact table

??? success "Answer"
    **A.** A broadcast hash join copies the small side to every executor and joins the big side in place, with no shuffle of it.
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q14.3** The query profile for `SELECT … WHERE to_date(event_ts) = '2026-12-01'` shows 9,950 of 10,000 files read. The table is liquid-clustered by `event_ts`. What is the best fix?

- A. Enable Photon
- B. Change the clustering key to `event_date`
- C. Run OPTIMIZE FULL
- D. Rewrite the filter as `event_ts >= '2026-12-01' AND event_ts < '2026-12-02'`

??? success "Answer"
    **D.** Wrapping the column in a function stops file statistics from being used. A range on the raw column lets min/max skipping work.
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q14.4** All tasks in an aggregation stage take similar time, and each shows several GB of spill to disk. The data is evenly distributed. Which change most directly addresses the spill?

- A. Salting the grouping key
- B. Increasing the number of shuffle partitions (or using auto-optimized shuffle) so each partition is smaller
- C. Adding a broadcast hint
- D. Calling `coalesce(10)` before the aggregation

??? success "Answer"
    **B.** Even, uniformly large partitions that spill mean each one is too big for memory. Salting is for skew, and `coalesce` would make partitions bigger.
</div>

<div class="mcq" data-answer="A,C" data-section="5" markdown>
**Q14.5** Which TWO are features of Adaptive Query Execution? (Choose two.)

- A. Coalescing small shuffle partitions after a shuffle
- B. Rewriting Python UDFs into native code
- C. Splitting skewed partitions in sort-merge joins
- D. Automatically creating liquid clustering keys

??? success "Answer"
    **A and C.** AQE also converts joins to broadcast at runtime. It doesn't rewrite UDFs or manage table layout.
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q14.6** A join plan shows `BroadcastNestedLoopJoin`, and the query is extremely slow. The join condition is `o.order_ts BETWEEN p.start_ts AND p.end_ts`. Why?

- A. AQE is disabled
- B. The tables lack statistics
- C. There's no equality condition, so Spark can't use a hash or sort-merge join and compares every pair
- D. The broadcast threshold is too low

??? success "Answer"
    **C.** Non-equi joins fall back to nested loop or cartesian strategies. Adding an equality condition (e.g. on a date bucket) lets Spark use an efficient join.
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q14.7** After a join, the output has 4 billion rows, while the inputs have 50 million and 2 million rows. What should the engineer check first?

- A. Whether Photon is enabled
- B. Whether the join keys are duplicated on both sides, or a join condition is missing
- C. The number of shuffle partitions
- D. Whether the disk cache is enabled

??? success "Answer"
    **B.** Row explosion comes from many-to-many matches or a missing condition. No performance setting fixes a wrong join.
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q14.8** A team adds `.repartition(2000)` before a join to fix a stage where one task processes a single customer with 30% of all rows. Why doesn't this help?

- A. `repartition` doesn't trigger a shuffle
- B. 2000 partitions exceed the maximum allowed
- C. `repartition` disables AQE
- D. All rows of the hot key still hash to the same partition, so one task still gets them all

??? success "Answer"
    **D.** Skew is about one key, not the partition count. Broadcasting, AQE skew handling or salting is needed.
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q14.9** A notebook stage that applies a row-at-a-time Python UDF to 500 million rows is the slowest part of the job, and the profile shows a low Photon share. What is the best first improvement?

- A. Replace the UDF with built-in functions where possible, or with a vectorized pandas UDF
- B. Increase the broadcast threshold
- C. Enable deletion vectors
- D. Increase the driver size

??? success "Answer"
    **A.** Python UDFs serialize rows between the JVM and Python and block Photon. Built-ins run natively; pandas UDFs process Arrow batches.
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q14.10** In a query profile, which metric best tells you whether data skipping worked for a scan?

- A. Rows output by the final aggregate
- B. Shuffle bytes written
- C. Files (or bytes) pruned versus files read on the scan operator
- D. Compilation time

??? success "Answer"
    **C.** Data skipping shows directly as files and bytes pruned on the scan.
</div>

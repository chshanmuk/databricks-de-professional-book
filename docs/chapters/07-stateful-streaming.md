---
chapter: "Part 1 · Developing code (23%)"
---
# 7. Stateful Structured Streaming

<span class="obj">1.12</span> Apply stateful streaming: watermarks, output modes, `foreachBatch`, checkpoints

You've used Kafka and Structured Streaming before and know the basics. This chapter goes to the depth the Professional exam expects: **what's inside state and checkpoints, exactly when a watermark lets a window go, which output mode works with which sink, and how to make `foreachBatch` exactly-once.**

---

## 7.1 The micro-batch model in one picture

```mermaid
sequenceDiagram
  participant S as Source (Kafka / Delta / Auto Loader)
  participant D as Driver
  participant C as Checkpoint
  participant St as State store (per partition)
  participant K as Sink
  D->>S: what's new since the last offsets?
  D->>C: write offsets/N  (planned batch: the write-ahead log)
  D->>St: run batch N, read and update state (version N)
  D->>K: write results of batch N
  D->>C: write commits/N  (batch N finished)
  Note over D,C: Crash before commits/N → batch N is replayed with the same offsets
```

Every micro-batch: plan offsets → **log them** → process (reading and writing state) → write to the sink → **mark committed**. Recovery replays the last planned but uncommitted batch with exactly the same offsets. Exactly-once results need **replayable sources** (Kafka, Delta, files) plus **idempotent sinks** (Delta, or `foreachBatch` written to be idempotent).

### Triggers

| Trigger | Behaviour | Use for |
|---|---|---|
| default (unspecified) | Next micro-batch starts as soon as the previous one ends | Low latency on an always-on stream |
| `processingTime="1 minute"` | One micro-batch per interval | Steady latency at controlled cost |
| `availableNow=True` | Process everything available (in several batches, respecting rate limits), then **stop** | Incremental batch: scheduled jobs, file arrival triggers, tests |
| `once=True` | Single batch, then stop | **Deprecated**: use `availableNow` |
| real-time mode | Continuous low-latency processing on Databricks | Sub-second operational use cases |

**Rate limits** cap how much one micro-batch takes: `maxFilesPerTrigger` / `maxBytesPerTrigger` (files, Delta, Auto Loader) and `maxOffsetsPerTrigger` (Kafka). They protect a stream that restarts after a long outage from one gigantic first batch.

!!! danger "Exam trap: `once` vs `availableNow`"
    `trigger(once=True)` processes **everything in one batch**, ignoring rate limits, which can blow up memory after a backlog. `availableNow=True` processes the same data in **several right-sized batches**, then stops. Choose `availableNow`.

---

## 7.2 Stateless vs stateful

| Stateless (no memory between batches) | Stateful (needs memory between batches) |
|---|---|
| `select`, `filter`, `withColumn`, `explode` | Aggregations: `groupBy().count()`, windows |
| Stream-static joins | Stream-stream joins |
| `foreachBatch` logic itself | `dropDuplicates`, `dropDuplicatesWithinWatermark` |
| | `transformWithState` / `applyInPandasWithState` (arbitrary state) |

Stateful operators keep **state** per key in a **state store**, versioned per micro-batch and checkpointed. Unbounded state means growing memory and checkpoints, slower batches and eventually failure. **Watermarks are how state gets cleaned up.**

---

## 7.3 Windows and watermarks

```python
from pyspark.sql import functions as F

counts = (spark.readStream.table("bronze.clicks")
          .withWatermark("event_ts", "10 minutes")                       # 1. declare lateness tolerance
          .groupBy(F.window("event_ts", "10 minutes"), "page")           # 2. event-time window
          .count())
```

Window types:

| Window | Code | Shape |
|---|---|---|
| Tumbling | `window("ts", "10 minutes")` | Fixed, non-overlapping |
| Sliding | `window("ts", "10 minutes", "5 minutes")` | Overlapping: each event lands in 2 windows here |
| Session | `session_window("ts", "5 minutes")` | Per key, closes after 5 min of inactivity |

**How the watermark works**:

- At the end of each micro-batch: `watermark = max(event_ts seen so far) − delay`.
- It's used in the **next** batch.
- Records **newer** than the watermark are always processed. Records **older** than it *may* be dropped. The guarantee runs one way only.
- A window is **final** when `watermark ≥ window end`. Its state can then be removed, and in append mode its row is emitted.

Step through it:

<iframe class="anim-frame tall" src="../../assets/animations/watermark.html" title="Watermark and output mode animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): a 10-minute watermark moving across tumbling windows, a window finalised in append mode, and a too-late event dropped.</div>

!!! abstract "Internals: multiple watermarks"
    When a query combines streams that each have a watermark (unions or joins), Spark keeps one per input and uses the **minimum** as the global watermark by default (`spark.sql.streaming.multipleWatermarkPolicy = min`). The slowest stream holds everyone back but loses no data. `max` moves faster and drops more from the slower stream.

---

## 7.4 Output modes

| Mode | Writes each batch | Allowed with | State cleanup |
|---|---|---|---|
| **Append** (default) | Only rows that are **final** and will never change | Stateless queries. Aggregations **only with a watermark**. | Yes, as the watermark passes |
| **Update** | Only rows that **changed** in this batch | Aggregations, with or without a watermark | Yes, with a watermark |
| **Complete** | The **entire** result table | Aggregations only | Never: state holds every group forever |

Sink support matters:

- **Delta sink**: append and complete. No update mode, because Delta can't upsert by itself. To upsert changed aggregates, use **update mode + `foreachBatch` + `MERGE`** (§7.6).
- **Kafka sink**: append and update (each output row becomes a message).
- **Console and memory sinks**: debugging only.

!!! question "How the exam asks"
    *"A windowed aggregation writes to Delta in append mode and nothing ever appears."* → no watermark, so windows never become final. Spark actually rejects append mode with aggregations and no watermark. Or the watermark delay is so long that nothing has finished yet. *"A dashboard needs the latest counts every minute, upserted into a Delta table."* → update mode with `foreachBatch` + `MERGE`.

---

## 7.5 Joins and deduplication in streams

### Stream-static joins

```python
orders = spark.readStream.table("silver.orders")
stores = spark.read.table("silver.stores")          # static, re-read for each micro-batch
enriched = orders.join(stores, "store_id", "left")
```

Stateless. The static Delta table is re-read for each micro-batch, so dimension updates are picked up for **new** stream rows (old rows aren't revisited). Only `inner` and `left outer` (stream on the left) are supported.

### Stream-stream joins

```python
imps   = spark.readStream.table("bronze.impressions").withWatermark("imp_ts", "2 hours")
clicks = spark.readStream.table("bronze.clicks").withWatermark("click_ts", "3 hours")

joined = imps.join(clicks, F.expr("""
    clicks.ad_id = imps.ad_id AND
    click_ts BETWEEN imp_ts AND imp_ts + INTERVAL 1 HOUR"""), "leftOuter")
```

- Both sides are buffered in state, waiting for matches.
- For state to be cleaned up you need **watermarks on both sides and a time-range condition**. Without them, an inner join keeps state forever.
- **Outer joins** *require* watermarks and the time condition. The unmatched (NULL) rows are emitted only once the watermark shows no match can arrive any more, so expect a delay.

### Deduplication

| Method | Dedup key | State kept until |
|---|---|---|
| `dropDuplicates(["id"])` without a watermark | `id` | **Forever** (unbounded) |
| `withWatermark(...).dropDuplicates(["id", "event_ts"])` | `id` + event time | The watermark passes that event time |
| `withWatermark(...).dropDuplicatesWithinWatermark(["id"])` | `id` only | The watermark passes the first occurrence's time + delay |

`dropDuplicatesWithinWatermark` is the usual answer for *"the same event can be replayed with slightly different timestamps within an hour"*. The event-time column doesn't need to be part of the key.

<iframe class="anim-frame tall" src="../../assets/animations/stream-join-state.html" loading="lazy" title="Animation: A stream-stream join and its state"></iframe>
<div class="anim-print-note">Animation (online version): Impressions and clicks buffered in the state store, matched within a time bound, and evicted by the watermark.</div>

---

## 7.6 `foreachBatch`: the escape hatch

`foreachBatch` gives you each micro-batch as a normal batch DataFrame, plus its `batch_id`. Inside it you can use anything batch Spark can do: `MERGE`, writes to several tables, JDBC, APIs.

```python
def write_batch(df, batch_id):
    df.persist()                                               # used twice below
    # 1. upsert aggregates (update mode semantics)
    (DeltaTable.forName(spark, "gold.page_counts").alias("t")
        .merge(df.alias("s"), "t.window = s.window AND t.page = s.page")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    # 2. also append an audit copy, idempotently
    (df.withColumn("batch_id", F.lit(batch_id))
       .write.format("delta").mode("append")
       .option("txnAppId", "page_counts_audit")                 # stable ID for this writer
       .option("txnVersion", batch_id)                          # Delta skips it if already written
       .saveAsTable("gold.page_counts_audit"))
    df.unpersist()

(counts.writeStream
       .outputMode("update")
       .foreachBatch(write_batch)
       .option("checkpointLocation", "/Volumes/main/gold/chk/page_counts")
       .trigger(processingTime="1 minute")
       .start())
```

Facts to remember:

- `foreachBatch` is **at-least-once**: a failed batch is replayed with the same `batch_id`. Make every write idempotent: `MERGE` is naturally idempotent for upserts, and appends use `txnAppId` + `txnVersion`.
- Inside the function, use the batch DataFrame's own session (`df.sparkSession`) when the code lives in a module.
- `persist()` the DataFrame if you write it more than once. Otherwise the micro-batch is recomputed for each write.
- `foreachBatch` doesn't work in continuous/real-time processing, and it can't be a pipeline flow. In declarative pipelines, use **sinks** or **AUTO CDC** instead.
- `foreach` (without "Batch") is a per-row writer. It's rarely the right answer.

---

## 7.7 Checkpoints

```text
/Volumes/main/gold/chk/page_counts/
├── metadata          ← query id (stable across restarts)
├── offsets/0,1,2…    ← planned batches (the write-ahead log)
├── commits/0,1,2…    ← finished batches
├── sources/0/…       ← source-specific info (e.g. file lists for file sources)
└── state/0/<partition>/…  ← state store files per operator and shuffle partition
```

Rules:

1. **One checkpoint per query.** Two queries sharing a checkpoint corrupt each other.
2. A checkpoint belongs to its **query logic**. Some changes are safe across a restart. Others need a **new checkpoint**, which means reprocessing or a planned cut-over.

| Change between restarts | Safe? |
|---|---|
| Trigger interval, rate limits, adding a filter or projection | Yes |
| Changing the sink path or table | Usually OK for Delta. Think about duplicates. |
| Changing grouping keys, aggregations, the join type, or the state schema | **No**: incompatible state. Use a new checkpoint. |
| Changing the number of shuffle partitions | **No**: fixed by the checkpoint for stateful queries |
| Changing Kafka topics subscribed | Limited: new topics start according to `startingOffsets` |

3. **Deleting a checkpoint** restarts the query from scratch: from `startingOffsets` for Kafka, or all existing files for Auto Loader. That means duplicates unless the sink is idempotent.
4. Keep checkpoints on durable storage (a UC volume or external location), never on the driver's local disk.

### State store

- The default store keeps state in executor JVM memory, so large state causes GC pressure.
- **RocksDB state store** keeps state in native memory and on local disk, so it scales to far larger state. It's the recommended choice for large state:

```python
spark.conf.set("spark.sql.streaming.stateStore.providerClass",
               "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
spark.conf.set("spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled", "true")
```

- **Changelog checkpointing** uploads only the changes for each batch instead of full snapshots, which cuts micro-batch latency for big state.
- **Inspect state** with the state reader: `spark.read.format("statestore").load(checkpoint_path)` and `format("state-metadata")`. That's handy when debugging "why does my state keep growing?"

### Arbitrary stateful processing

For logic that windows and joins can't express (sessionisation with custom rules, alerts after N failures, per-device timeouts), use **`transformWithState`** (Python: `transformWithStateInPandas`). It replaces the older `mapGroupsWithState` / `applyInPandasWithState`. You write a `StatefulProcessor` with typed state variables (`ValueState`, `ListState`, `MapState`), **TTL** for automatic expiry, and **timers** for timeouts.

<iframe class="anim-frame" src="../../assets/animations/checkpoint-restart.html" loading="lazy" title="Animation: What a checkpoint does after a crash"></iframe>
<div class="anim-print-note">Animation (online version): Offsets, commits and state written per batch, a crash mid-batch, and an exactly-once restart into a Delta sink.</div>

---

## 7.8 Monitoring a stream

- `query.lastProgress` / `query.recentProgress` show input rows per second, processing rows per second, batch duration, **state rows and memory**, and the watermark.
- If processing rate stays below input rate, the stream is **falling behind**. Scale up, raise parallelism, reduce state, or rate-limit and catch up.
- `StreamingQueryListener` pushes progress events to your own metrics system.
- Jobs can alert on **streaming backlog** health rules (seconds, bytes, records or files behind) ([Ch 5](05-lakeflow-jobs.md), [Ch 12](12-monitoring.md)).

---

## 7.9 How the exam asks this

!!! question "How the exam asks"
    - *"State keeps growing until the stream fails."* → missing watermark, or dedup/join without a watermark and time bounds. Add watermarks and consider RocksDB.
    - *"Which output mode writes only finalised windows?"* → append (with a watermark).
    - *"Upsert streaming aggregates into Delta."* → update mode + `foreachBatch` + `MERGE`.
    - *"Make a `foreachBatch` append exactly-once."* → `txnAppId` + `txnVersion=batch_id`.
    - *"A scheduled job should process all new data then stop, in manageable batches."* → `trigger(availableNow=True)`.
    - *"Changed the aggregation keys and the stream fails to restart."* → incompatible state. Use a new checkpoint.
    - *"Late events up to 2 hours must count; older ones may be ignored."* → `withWatermark(ts, "2 hours")`.

---

## 7.10 Lab

1. Write events with random 0–15 minute lateness into a Delta table in a loop.
2. Run a 5-minute tumbling count with a 10-minute watermark in append mode into Delta, plus the same query in update mode through `foreachBatch` + `MERGE`. Compare when rows appear.
3. Read `query.lastProgress["eventTime"]["watermark"]` after each batch and match it to the rule `max − delay`.
4. Change the grouping key and restart with the same checkpoint. Read the error, then restart with a new checkpoint.
5. Use `format("statestore")` to inspect the state rows.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 7.1: Duplicate payment events from a retrying producer" markdown>

<div class="sc-step" data-label="Problem" markdown>

A payments service sends events to Kafka. When it times out, it resends the same `payment_id`, sometimes minutes later and with a new `event_ts`. Downstream totals are inflated. You need each payment counted once, without the streaming state growing forever.

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>payment_id</th><th>amount</th><th>event_ts</th><th>arrives in batch</th></tr></thead><tbody>
<tr><td>P1</td><td>500</td><td>10:00:05</td><td>1</td></tr>
<tr><td>P2</td><td>120</td><td>10:00:09</td><td>1</td></tr>
<tr class="row-gone"><td>P1</td><td>500</td><td>10:03:40</td><td>3</td></tr>
<tr><td>P3</td><td>75</td><td>10:05:00</td><td>4</td></tr>
<tr class="row-chg"><td>P1</td><td>500</td><td>11:30:00</td><td>9</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
deduped = (spark.readStream.table("bronze.payments")
    .withWatermark("event_ts", "30 minutes")
    .dropDuplicatesWithinWatermark(["payment_id"]))

(deduped.writeStream
    .option("checkpointLocation", "/Volumes/chk/payments_dedup")
    .toTable("silver.payments"))
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **Batch 1:** P1 and P2 are new. Spark writes them and stores `P1` and `P2` in the state store, each with an expiry of its event time plus 30 minutes.
2. **Batch 3:** P1 arrives again with `event_ts` 10:03:40. Its key is still in state, so the row is **dropped**. This works even though the timestamp differs, because only `payment_id` is the key.
3. **Batch 4:** P3 is new and written. The watermark moves to about 09:35 (max event time 10:05 minus 30 minutes), so nothing expires yet.
4. Later batches push the watermark past 10:30, so P1's state entry is **evicted**. State stays small.
5. **Batch 9:** a resend of P1 at 11:30 is 90 minutes after the original, outside the window, so it's treated as new.

<p class="sc-cap"><strong>state store after batch 4</strong></p>
<table><thead><tr><th>key in state</th><th>expires when watermark passes</th></tr></thead><tbody>
<tr><td>P1</td><td>10:30:05</td></tr>
<tr><td>P2</td><td>10:30:09</td></tr>
<tr><td>P3</td><td>10:35:00</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Resends within 30 minutes are removed and state is bounded. Choose the watermark from how late duplicates can realistically arrive. If you need a guarantee across any time span, also MERGE into silver on `payment_id` (`foreachBatch` or AUTO CDC), which costs more but never forgets.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"`dropDuplicates(["payment_id", "event_ts"])` with a watermark doesn't remove the resends."* → resends have a different `event_ts`, so they aren't duplicates under that key. *"`dropDuplicates(["payment_id"])` with no watermark"* → correct output, but state grows forever.

</div>

</div>

---

## Key takeaways

- Micro-batch: offsets logged → processed → sink → committed. Replay plus an idempotent sink gives exactly-once.
- Watermark = max event time − delay, applied from the next batch. Windows finalise when the watermark passes their end.
- Append needs a watermark for aggregations. Update writes changed rows (to Delta via `foreachBatch` + `MERGE`). Complete rewrites everything and never drops state.
- Stream-stream joins need watermarks **and** a time range for state cleanup. Outer joins emit unmatched rows late.
- `dropDuplicatesWithinWatermark` dedups by key without the time column.
- One checkpoint per query. Changing state-affecting logic means a new checkpoint. RocksDB plus changelog checkpointing handles large state.
- `availableNow` replaces `once`.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q7.1** A query computes 15-minute window counts with `withWatermark("ts", "30 minutes")` and writes to Delta in append mode. When is the 10:00–10:15 window written to the table?

- A. At the end of the first micro-batch that contains a 10:00–10:15 event
- B. At 10:15 by the cluster's clock
- C. In a micro-batch after the watermark (max event time seen − 30 minutes) reaches 10:15
- D. Only when the query is stopped

??? success "Answer"
    **C.** In append mode a window is emitted once it's final, which happens when the watermark passes the window's end, so after an event at or later than 10:45 has been seen. Processing time (B) doesn't matter: watermarks follow event time.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q7.2** A streaming aggregation must keep a Delta table of current counts per product, updated every minute. Which design is correct?

- A. Output mode `update` with `foreachBatch` running a `MERGE` into the Delta table
- B. Output mode `update` writing directly with `format("delta")`
- C. Output mode `complete` with `foreachBatch` appending each batch
- D. Output mode `append` without a watermark

??? success "Answer"
    **A.** The Delta sink doesn't support update mode directly. `foreachBatch` + `MERGE` upserts only the changed rows. C would append the full result every minute, creating duplicates. D is rejected by Spark.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q7.3** A `foreachBatch` function appends each micro-batch to an audit table. After a failure and restart, some batches appear twice. What is the best fix?

- A. Switch the trigger to `availableNow`
- B. Use a new checkpoint location after each failure
- C. Call `df.distinct()` before writing
- D. Write with `.option("txnAppId", "<stable id>").option("txnVersion", batch_id)`

??? success "Answer"
    **D.** A failed batch is replayed with the same `batch_id`. Delta's idempotent-write options skip a `(txnAppId, txnVersion)` that's already been committed. `distinct()` only dedups within a batch. A new checkpoint makes the duplication worse.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q7.4** Events can be resent by the producer up to one hour later, with a new `ingest_ts` but the same `event_id`. The team wants to drop the duplicates while keeping state bounded. Which code fits?

- A. `.dropDuplicates(["event_id"])`
- B. `.withWatermark("event_ts", "1 hour").dropDuplicatesWithinWatermark(["event_id"])`
- C. `.withWatermark("ingest_ts", "1 hour").dropDuplicates(["event_id", "ingest_ts"])`
- D. `.distinct()`

??? success "Answer"
    **B.** It dedups on `event_id` alone and bounds state with the watermark. A keeps state forever. C includes `ingest_ts` in the key, and that differs between the copies, so the duplicates survive.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q7.5** A stream-stream inner join between impressions and clicks has run for weeks, and batches keep getting slower as state grows. Both streams have watermarks. What is most likely missing?

- A. A `trigger(processingTime=...)`
- B. The RocksDB state store
- C. An event-time range condition in the join, such as `click_ts BETWEEN imp_ts AND imp_ts + INTERVAL 1 HOUR`
- D. Complete output mode

??? success "Answer"
    **C.** Watermarks alone aren't enough. Spark also needs a time-range condition to know when buffered rows can never match again. RocksDB helps state fit, but it doesn't make state stop growing.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q7.6** A job scheduled every hour reads new files with Auto Loader. After a two-day outage, the first run tries to process all the backlog in one batch and fails with out-of-memory errors. Which change helps most?

- A. Use `trigger(availableNow=True)` with `cloudFiles.maxFilesPerTrigger` or `maxBytesPerTrigger`
- B. Use `trigger(once=True)`
- C. Switch to complete output mode
- D. Delete the checkpoint and restart

??? success "Answer"
    **A.** `availableNow` respects rate limits and splits the backlog into several batches before stopping. `once` processes everything in one batch, which is exactly the problem. Deleting the checkpoint reprocesses all files ever seen.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q7.7** An engineer changes a streaming query's `groupBy("store_id")` to `groupBy("store_id", "region")` and restarts it with the same checkpoint. What happens?

- A. The new key takes effect and old state is migrated automatically
- B. The new key applies only to new data, and old state is kept
- C. The query restarts from the earliest offsets
- D. The restart fails or misbehaves because the existing state isn't compatible with the new aggregation. A new checkpoint is needed.

??? success "Answer"
    **D.** The state schema depends on the grouping keys. Changes that affect state aren't allowed with an existing checkpoint. Plan a cut-over with a new checkpoint (and a backfill if needed).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q7.8** Which statement about watermarks is correct?

- A. Records older than the watermark are always dropped immediately
- B. Records newer than the watermark are guaranteed to be processed. Older records may be dropped.
- C. The watermark is based on the processing time of the cluster
- D. A watermark is needed for every streaming query

??? success "Answer"
    **B.** The guarantee is one-directional. Data within the threshold is never dropped, while older data is dropped once its state has been cleaned up, which may not be immediate. Watermarks use event time and are needed only for stateful operations you want bounded.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q7.9** Two streaming queries were accidentally given the same `checkpointLocation`. What is the most likely result?

- A. Spark automatically separates their metadata by query name
- B. The second query refuses to start but nothing else happens
- C. The queries interfere with each other's offsets and commits, causing failures, skipped data or duplicates
- D. Both queries run correctly because Delta handles concurrency

??? success "Answer"
    **C.** A checkpoint holds one query's offsets, commits and state. Every query needs its own unique checkpoint location.
</div>

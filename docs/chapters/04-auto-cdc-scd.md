---
chapter: "Part 1 · Developing code (23%)"
---
# 4. Change Data Capture with AUTO CDC (SCD Type 1 and Type 2)

<span class="obj">1.7</span> Implement CDC with the AUTO CDC APIs, including SCD Type 1 and Type 2
<span class="obj">2.2</span> Configure incremental CDC pipelines into Delta targets (the pipeline side; the ingestion side is in [Chapter 8](08-ingestion.md))

Change data capture (CDC) means a source tells you *what changed* (inserts, updates, deletes) instead of handing you the whole table again. Turning that stream of changes into a correct table sounds easy. It's harder than it looks, because changes arrive **late, out of order, duplicated, and sometimes as deletes for rows you haven't seen yet**. AUTO CDC (formerly `APPLY CHANGES`) is the declarative-pipelines feature that handles all of that for you.

---

## 4.1 What a change feed looks like

Most CDC tools (Debezium, Lakeflow Connect, GoldenGate, DMS, Fivetran) produce rows like this:

| customer_id | name | city | op | event_ts | lsn |
|---|---|---|---|---|---|
| 7 | Asha | Pune | INSERT | 10:00:00 | 101 |
| 7 | Asha | Hyderabad | UPDATE | 10:05:00 | 102 |
| 9 | Ravi | Delhi | INSERT | 10:06:00 | 103 |
| 9 | null | null | DELETE | 10:09:00 | 104 |

Every feed has three things you must identify:

1. **The key**: what identifies a row in the target (`customer_id`).
2. **The operation**: insert, update, delete, sometimes truncate (`op`).
3. **An ordering column**: something that increases with each change to the same key (`event_ts`, a log sequence number, a version). This is the single most important column, and the exam knows it.

```mermaid
flowchart LR
  DB[(Source DB<br/>transaction log)] -->|CDC tool| K[[Kafka / files / Lakeflow Connect]]
  K --> B[bronze_cdc<br/>append-only change rows]
  B -->|AUTO CDC| S1[silver_customers<br/>SCD Type 1: current state]
  B -->|AUTO CDC| S2[silver_customers_hist<br/>SCD Type 2: full history]
```

!!! abstract "Internals: why the order column matters so much"
    Files and Kafka partitions don't preserve global order. Change 102 can land in an earlier micro-batch than 101. If you just apply rows in arrival order, the final city is "Pune", which is wrong. Only a monotonically increasing sequence per key lets the engine decide that 102 beats 101, whatever order they arrived in.

---

## 4.2 The hard way: MERGE inside `foreachBatch`

You should still know the manual pattern. The exam uses it as a distractor, and it's how you do CDC outside a pipeline.

```python
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def upsert_batch(batch_df, batch_id):
    # 1. Keep only the latest change per key *within this micro-batch*
    w = Window.partitionBy("customer_id").orderBy(F.col("lsn").desc())
    latest = (batch_df.withColumn("rn", F.row_number().over(w))
                      .filter("rn = 1").drop("rn"))

    tgt = DeltaTable.forName(batch_df.sparkSession, "main.crm.customers")
    (tgt.alias("t")
        .merge(latest.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedDelete(condition="s.op = 'DELETE' AND s.lsn > t.lsn")
        .whenMatchedUpdate(condition="s.op <> 'DELETE' AND s.lsn > t.lsn",
                           set={"name": "s.name", "city": "s.city", "lsn": "s.lsn"})
        .whenNotMatchedInsert(condition="s.op <> 'DELETE'",
                              values={"customer_id": "s.customer_id", "name": "s.name",
                                      "city": "s.city", "lsn": "s.lsn"})
        .execute())

(spark.readStream.table("main.crm.customers_cdc")
      .writeStream.foreachBatch(upsert_batch)
      .option("checkpointLocation", "/Volumes/main/crm/chk/customers")
      .trigger(availableNow=True)
      .start())
```

Look at how much you had to get right:

- **Dedupe inside the batch.** MERGE fails with *"multiple source rows matched the same target row"* if one key appears twice in a batch.
- **Guard every clause with `s.lsn > t.lsn`** so a late, older change can't overwrite a newer one.
- **Deletes are lossy.** Once you delete row 9, you no longer know its last `lsn`. If an old UPDATE for 9 shows up afterwards, `whenNotMatchedInsert` brings the row back to life. Fixing that needs tombstones, which means more code.
- **SCD Type 2** by hand needs a staged union trick (close the old row, insert the new one) and is famously error-prone.

!!! danger "Exam trap"
    "Duplicate keys in a micro-batch cause MERGE to fail" and "MERGE without a sequence guard lets late data overwrite newer data" are both real failure modes. When an answer offers AUTO CDC with `sequence_by`, it's usually the intended fix.

---

## 4.3 AUTO CDC in a pipeline

AUTO CDC does everything above declaratively: per-key ordering, deduplication, deletes with tombstones, out-of-order data, and SCD Type 2 history.

=== "Python"

    ```python
    from pyspark import pipelines as dp
    from pyspark.sql.functions import col, expr

    @dp.view
    def customers_cdc_clean():
        return (spark.readStream.table("bronze.customers_cdc")
                     .filter(col("customer_id").isNotNull()))

    dp.create_streaming_table("silver_customers")          # 1. declare the target

    dp.create_auto_cdc_flow(                               # 2. declare the flow into it
        target="silver_customers",
        source="customers_cdc_clean",
        keys=["customer_id"],
        sequence_by=col("lsn"),
        apply_as_deletes=expr("op = 'DELETE'"),
        except_column_list=["op", "lsn", "_rescued_data"],
        stored_as_scd_type=1,
    )
    ```

=== "SQL"

    ```sql
    CREATE OR REFRESH STREAMING TABLE silver_customers;

    CREATE FLOW customers_cdc_flow AS AUTO CDC INTO silver_customers
    FROM STREAM(bronze.customers_cdc)
    KEYS (customer_id)
    APPLY AS DELETE WHEN op = 'DELETE'
    SEQUENCE BY lsn
    COLUMNS * EXCEPT (op, lsn, _rescued_data)
    STORED AS SCD TYPE 1;
    ```

Key facts:

- The **target must be a streaming table you declare first** (`create_streaming_table` / `CREATE STREAMING TABLE`). AUTO CDC is a *flow into* it, not a dataset of its own.
- The **source must be a stream** (`readStream`, `STREAM(...)`). The data in it is append-only change rows.
- The old names still work: `dp.apply_changes()` / `dlt.apply_changes()` and `APPLY CHANGES INTO` behave the same. New code and the current exam say AUTO CDC.

### The parameters you must know

| Parameter | What it does | Exam angle |
|---|---|---|
| `keys` | Columns that identify a target row | Required |
| `sequence_by` | Ordering column, or `struct(a, b)` to break ties | Required. Handles out-of-order data. Must be sortable and increase per key. |
| `apply_as_deletes` | Expression that marks a row as a delete | Without it, a DELETE row is treated as an upsert |
| `apply_as_truncates` | Expression that truncates the whole target | **SCD Type 1 only** |
| `column_list` / `except_column_list` | Which source columns land in the target | Drop `op`, sequence and metadata columns |
| `ignore_null_updates` | A NULL in an update keeps the existing value | For feeds that send only changed columns |
| `stored_as_scd_type` | `1` (default) or `2` | |
| `track_history_column_list` / `track_history_except_column_list` | SCD2: only changes to these columns open a new version | Stops noisy columns (like `last_login`) from exploding history |
| `once` | Run the flow once (for backfills) | Rarely tested |
| `name` | Flow name, needed when several flows write one target | Multi-source CDC |

!!! tip "Tie-breaking"
    If two changes for one key can share a timestamp, sequence by a struct: `sequence_by=struct("event_ts", "lsn")`. The struct compares field by field, so `lsn` breaks ties.

---

## 4.4 SCD Type 1: current state only

SCD Type 1 keeps one row per key with the latest values. History is overwritten.

Watch the animation step through out-of-order events, a delete, and a late update that must **not** resurrect the deleted row.

<iframe class="anim-frame tall" src="../../assets/animations/auto-cdc.html" title="AUTO CDC SCD1 and SCD2 animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): AUTO CDC applying out-of-order changes as SCD Type 1 and SCD Type 2.</div>

What happens to deletes:

1. A row matching `apply_as_deletes` removes the key from the visible target.
2. The engine keeps a **tombstone** (key + sequence) in hidden state, so a late change with a *lower* sequence is ignored instead of bringing the row back.
3. Tombstones are cleaned up after a retention period (two days by default, set with the pipeline configuration `pipelines.cdc.tombstoneGCThresholdInSeconds`). A change that arrives later than that may re-insert the row, so keep the period longer than your worst lateness.

**Partial updates.** Some feeds send only the columns that changed, with the rest NULL. Use `ignore_null_updates=True` so the NULLs don't wipe existing values. A genuine "set this to NULL" can't then be expressed. That's the trade-off, and the exam likes it.

**Truncates.** Some sources emit a TRUNCATE event. `apply_as_truncates=expr("op = 'TRUNCATE'")` empties the target. It isn't supported for SCD Type 2, because truncating history makes no sense.

---

## 4.5 SCD Type 2: full history

SCD Type 2 keeps every version of a row, with validity columns that AUTO CDC adds and manages:

| customer_id | name | city | `__START_AT` | `__END_AT` |
|---|---|---|---|---|
| 7 | Asha | Pune | 101 | 102 |
| 7 | Asha | Hyderabad | 102 | null |
| 9 | Ravi | Delhi | 103 | 104 |

- `__START_AT` and `__END_AT` have the **same type as `sequence_by`** (here the LSN; with a timestamp they'd be timestamps).
- The **current** row for a key has `__END_AT IS NULL`.
- A **delete** closes the current row (sets `__END_AT`) without inserting a new one. History is kept.
- A **late, out-of-order change** is slotted into the right place in history. Neighbouring versions are re-closed, so the timeline stays consistent.

```python
dp.create_streaming_table("silver_customers_hist")

dp.create_auto_cdc_flow(
    target="silver_customers_hist",
    source="customers_cdc_clean",
    keys=["customer_id"],
    sequence_by=col("event_ts"),
    apply_as_deletes=expr("op = 'DELETE'"),
    except_column_list=["op", "lsn"],
    stored_as_scd_type=2,
    track_history_column_list=["city", "segment"],   # name typo fixes don't open versions
)
```

With `track_history_column_list`, a change to a column outside the list **updates the current version in place** and doesn't create a new one.

Querying it:

```sql
-- current state
SELECT * FROM silver_customers_hist WHERE __END_AT IS NULL;

-- as of a point in time (sequence_by is a timestamp here)
SELECT * FROM silver_customers_hist
WHERE __START_AT <= TIMESTAMP'2026-06-30 23:59:59'
  AND (__END_AT > TIMESTAMP'2026-06-30 23:59:59' OR __END_AT IS NULL);
```

!!! danger "Exam trap: SCD2 point-in-time is not Delta time travel"
    `VERSION AS OF` shows the table as it was *stored* at a commit. SCD2 validity columns show what was *true in the business* at a time, even for changes that arrived late. Questions about "as the business saw it on date X" want the `__START_AT`/`__END_AT` filter.

<a id="auto-cdc-playground"></a>

<iframe class="anim-frame play" src="../../assets/animations/scd2-playground.html" loading="lazy" title="Interactive: AUTO CDC playground: SCD Type 1 vs Type 2"></iframe>
<div class="anim-print-note">Interactive playground (online version): An interactive playground where you send change events, including late ones, and watch SCD1 and SCD2 targets update.</div>

---

## 4.6 CDC from snapshots

Some sources can't give you a change feed, only a full extract every day. `create_auto_cdc_from_snapshot_flow` (formerly `apply_changes_from_snapshot`) compares consecutive snapshots and works out the inserts, updates and deletes for you.

```python
dp.create_streaming_table("silver_products")

dp.create_auto_cdc_from_snapshot_flow(
    target="silver_products",
    source="bronze.products_snapshot",     # a table that is overwritten with each new snapshot
    keys=["product_id"],
    stored_as_scd_type=2,
)
```

For snapshots stored as separate files or versions, `source` can be a Python function that returns the next `(dataframe, snapshot_version)` pair, or `None` when there are no more. Use this when the source has **no reliable change feed**. It's more expensive, because each snapshot is compared in full.

---

## 4.7 Reading an AUTO CDC target downstream

An AUTO CDC target is **not append-only**: rows get updated and deleted. That affects whoever reads it next.

| Downstream reader | Works? | Fix |
|---|---|---|
| Materialized view | Yes | Recomputes, incrementally where possible |
| Streaming table reading it with `readStream` | Fails on the first update or delete | Use a materialized view, or read with `skipChangeCommits` and accept that changes are ignored |
| Another consumer needing row-level changes | Yes | Enable **Change Data Feed** on the target and read `table_changes` / `readChangeFeed` ([§13.7](13-delta-optimization.md#137-change-data-feed)) |

!!! abstract "Internals: what's really stored"
    For SCD Type 1, AUTO CDC keeps hidden internal state (including tombstones) next to the target. You query the target by name and see only the clean result. Don't read or write the internal backing table directly, and don't write to an AUTO CDC target from outside the pipeline: it would break the engine's assumptions.

---

## 4.8 Multiple sources into one target

Several systems can feed one SCD table, for example two regional CRMs. Write one AUTO CDC flow per source into the same target, each with its own `name`. They must agree on keys and on what `sequence_by` means.

```python
dp.create_streaming_table("silver_customers")
for region in ["emea", "apac"]:
    dp.create_auto_cdc_flow(
        name=f"cdc_{region}",
        target="silver_customers",
        source=f"customers_cdc_{region}",
        keys=["customer_id"],
        sequence_by=col("event_ts"),
        stored_as_scd_type=1,
    )
```

---

## 4.9 How the exam asks this

!!! question "How the exam asks"
    - *"Records arrive out of order. Which parameter ensures the latest change wins?"* → `sequence_by`.
    - *"Keep full history, but don't create versions when only `last_seen` changes."* → SCD Type 2 with `track_history_except_column_list=["last_seen"]` (or a list that excludes it).
    - *"The source sends only changed columns, others NULL."* → `ignore_null_updates`.
    - *"Which is supported only for SCD Type 1?"* → `apply_as_truncates`.
    - *"A downstream streaming table reading the SCD1 target fails after updates."* → use a materialized view, CDF, or `skipChangeCommits`.
    - *"Source provides daily full extracts only."* → AUTO CDC from snapshot.
    - *"How do you find the current row in an SCD2 target?"* → `__END_AT IS NULL`.

---

## 4.10 Lab

1. In a pipeline, create `bronze.customers_cdc` from a small JSON folder with the four rows in §4.1, plus a late row `(7, Asha, Chennai, UPDATE, 10:02:00, 100)`.
2. Build an SCD1 and an SCD2 target from it. Check that city for 7 is **Hyderabad** in SCD1 (the late row lost), and that SCD2 has three versions for 7 in the right order.
3. Add `(9, Ravi, Mumbai, UPDATE, 10:07:00, 103.5)` *after* the delete arrives. Confirm it doesn't come back in SCD1.
4. Add a materialized view `gold_city_counts` over the SCD1 table, then try the same as a streaming table and read the error.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 4.1: A late correction in an SCD Type 2 dimension" markdown>

<div class="sc-step" data-label="Problem" markdown>

Customer 1 moved from Vizag to Hyderabad (sequence 3) and later to Goa (sequence 4). Then the source system sends a correction it had delayed: at sequence 2.5 the customer lived in Chennai. With a hand-written MERGE this would corrupt history. What does AUTO CDC do?

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>customers_cdc arriving in this order</strong></p>
<table><thead><tr><th>seq</th><th>id</th><th>city</th><th>op</th></tr></thead><tbody>
<tr><td>1</td><td>1</td><td>Vizag</td><td>UPSERT</td></tr>
<tr><td>3</td><td>1</td><td>Hyderabad</td><td>UPSERT</td></tr>
<tr><td>4</td><td>1</td><td>Goa</td><td>UPSERT</td></tr>
<tr class="row-new"><td>2.5</td><td>1</td><td>Chennai</td><td>UPSERT</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
from pyspark import pipelines as dp

dp.create_streaming_table("dim_customer")

dp.create_auto_cdc_flow(
    target="dim_customer",
    source="customers_cdc",
    keys=["id"],
    sequence_by="seq",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op", "seq"],
    stored_as_scd_type=2,
)
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

Before the late event:

<table><thead><tr><th>id</th><th>city</th><th>__START_AT</th><th>__END_AT</th></tr></thead><tbody>
<tr><td>1</td><td>Vizag</td><td>1</td><td>3</td></tr>
<tr><td>1</td><td>Hyderabad</td><td>3</td><td>4</td></tr>
<tr><td>1</td><td>Goa</td><td>4</td><td>NULL</td></tr>
</tbody></table>

The event with `seq = 2.5` arrives in a later micro-batch. AUTO CDC orders changes **by `sequence_by`, not by arrival**, so it slots Chennai between Vizag and Hyderabad:

<table><thead><tr><th>id</th><th>city</th><th>__START_AT</th><th>__END_AT</th></tr></thead><tbody>
<tr class="row-chg"><td>1</td><td>Vizag</td><td>1</td><td>2.5</td></tr>
<tr class="row-new"><td>1</td><td>Chennai</td><td>2.5</td><td>3</td></tr>
<tr><td>1</td><td>Hyderabad</td><td>3</td><td>4</td></tr>
<tr><td>1</td><td>Goa</td><td>4</td><td>NULL</td></tr>
</tbody></table>

Try it yourself in the [AUTO CDC playground](#auto-cdc-playground): press **Example: late event**.

</div>

<div class="sc-step" data-label="Result" markdown>

History stays correct without any extra code. With `stored_as_scd_type=1`, the same late event is simply ignored, because a newer value (Goa, seq 4) already won.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Rows with the same key and the same sequence value"* → AUTO CDC can't order them; the sequence column must be unique per key change. *"Track history only when the address changes, not when `last_login` changes"* → `track_history_column_list=["city"]` (or `track_history_except_column_list`).

</div>

</div>

---

## Key takeaways

- A CDC feed needs **keys, an operation and an ordering column**. `sequence_by` is what makes out-of-order data safe.
- Declare the target with `create_streaming_table`, then `create_auto_cdc_flow` into it (SQL: `CREATE FLOW … AS AUTO CDC INTO`).
- SCD1 keeps current state, with tombstones for deletes. SCD2 adds `__START_AT`/`__END_AT`, and the current row has `__END_AT IS NULL`.
- `apply_as_truncates` is SCD1 only. `track_history_*` is SCD2 only. `ignore_null_updates` is for partial updates.
- No change feed? Use **AUTO CDC from snapshot**.
- AUTO CDC targets aren't append-only. Read them with materialized views or CDF, not plain streaming.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q4.1** A CDC feed from Kafka sometimes delivers an UPDATE for a key before the INSERT that created it. An engineer uses AUTO CDC. Which setting makes sure the final row reflects the most recent change?

- A. `ignore_null_updates=True`
- B. Running the pipeline in triggered mode instead of continuous mode
- C. `sequence_by` on a column that increases with each change to a key
- D. `track_history_column_list` on all columns

??? success "Answer"
    **C.** AUTO CDC orders changes per key by `sequence_by`, whatever their arrival order. Pipeline mode doesn't affect ordering. `ignore_null_updates` handles partial updates, and `track_history_*` only applies to SCD2.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q4.2** A team needs a customer table that keeps every change to `address` and `tier`, but not to `last_login_ts`, which changes several times a day. What should they configure?

- A. `stored_as_scd_type=2` with `track_history_except_column_list=["last_login_ts"]`
- B. `stored_as_scd_type=1` with `except_column_list=["last_login_ts"]`
- C. `stored_as_scd_type=2` with `ignore_null_updates=True`
- D. Two AUTO CDC flows, one SCD1 and one SCD2, writing to the same target

??? success "Answer"
    **A.** SCD Type 2 keeps history. Excluding `last_login_ts` from history tracking means changes to it update the current version in place instead of opening a new one. Option B drops the column entirely and keeps no history. Option D is invalid: flows into one target must use the same SCD type.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q4.3** Which AUTO CDC option is supported only for SCD Type 1 targets?

- A. `apply_as_deletes`
- B. `sequence_by`
- C. `except_column_list`
- D. `apply_as_truncates`

??? success "Answer"
    **D.** Truncating a history table would destroy the history SCD2 exists to keep, so truncates are SCD1 only. Deletes work for both: in SCD2 they close the current row.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q4.4** In an SCD Type 2 table created by AUTO CDC with `sequence_by=col("updated_at")` (a timestamp), how do you select only the current version of each row?

- A. `WHERE __START_AT = (SELECT max(__START_AT) FROM t)`
- B. `WHERE __END_AT IS NULL`
- C. `WHERE _change_type = 'update_postimage'`
- D. `SELECT * FROM t VERSION AS OF (SELECT max(version) FROM (DESCRIBE HISTORY t))`

??? success "Answer"
    **B.** The open (current) version of each key has no end. Option A returns only the rows changed at the latest instant across the whole table. Option C is Change Data Feed vocabulary, and option D is Delta time travel. Neither gives you SCD2 current rows.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q4.5** A source system sends CDC updates that contain only the changed columns. All unchanged columns are NULL. With default settings, what happens in an SCD1 AUTO CDC target, and what fixes it?

- A. Updates are rejected. Fix with `apply_as_deletes`.
- B. Nothing goes wrong. AUTO CDC ignores NULLs by default.
- C. Unchanged columns are overwritten with NULL. Fix with `ignore_null_updates=True`.
- D. The pipeline fails on the NULLs. Fix with an expectation that drops NULL rows.

??? success "Answer"
    **C.** By default an update writes every selected column, NULLs included. `ignore_null_updates=True` keeps the existing value wherever the update has NULL. The cost is that you can no longer deliberately set a column to NULL.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q4.6** A gold streaming table reads an SCD Type 1 AUTO CDC target with `spark.readStream.table(...)`. It fails soon after deployment. What is the most likely cause?

- A. The AUTO CDC target receives updates and deletes, and a streaming read expects an append-only source
- B. Streaming tables cannot read from other streaming tables
- C. The AUTO CDC target must be read with `cloudFiles`
- D. The gold table needs `stored_as_scd_type=2`

??? success "Answer"
    **A.** Streaming reads fail when the source table has commits that update or delete rows. Use a materialized view, read the target's Change Data Feed, or set `skipChangeCommits` if ignoring changes is acceptable. Option B is false: streaming tables read other append-only streaming tables all the time.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q4.7** A vendor drops a complete product extract into cloud storage every night. There is no change feed. The team wants SCD Type 2 history in a pipeline with the least custom code. What should they use?

- A. Auto Loader into a streaming table with `MERGE` in a `foreachBatch`
- B. AUTO CDC from snapshot (`create_auto_cdc_from_snapshot_flow`)
- C. `create_auto_cdc_flow` with `sequence_by=current_timestamp()`
- D. A materialized view with `SELECT DISTINCT *`

??? success "Answer"
    **B.** The snapshot variant compares each snapshot with the previous one and generates the inserts, updates and deletes, including SCD2 history. Option C is wrong because `current_timestamp()` isn't a real ordering of changes, and a full extract isn't a change feed.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q4.8** A customer is deleted (sequence 500). Thirty minutes later, a delayed UPDATE for the same customer with sequence 480 arrives. What does an SCD Type 1 AUTO CDC target show?

- A. The customer reappears with the sequence-480 values
- B. The pipeline fails with a sequencing error
- C. The customer reappears only if `ignore_null_updates` is set
- D. The customer stays deleted, because a tombstone records that sequence 500 deleted the key

??? success "Answer"
    **D.** AUTO CDC keeps tombstones for deleted keys (two days by default), so older changes are ignored. A hand-written MERGE without tombstones would resurrect the row (option A). That's exactly why AUTO CDC is preferred.
</div>

<div class="mcq" data-answer="A,C" data-section="1" markdown>
**Q4.9** *(Choose two.)* Which statements about AUTO CDC are correct?

- A. The target must be declared as a streaming table before the flow is defined
- B. The source can be a batch read of a Delta table
- C. `sequence_by` can be a struct of columns to break ties
- D. `__START_AT` and `__END_AT` are always timestamps

??? success "Answer"
    **A and C.** The source must be a streaming read (B is wrong). The validity columns take the data type of `sequence_by`, which can be a number like an LSN, so D is wrong.
</div>

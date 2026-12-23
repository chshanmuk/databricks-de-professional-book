from sclib import *

# ---------------- Chapter 7 ----------------
s71 = scenario("Scenario 7.1: Duplicate payment events from a retrying producer", [
("Problem", """
A payments service sends events to Kafka. When it times out, it resends the same `payment_id`, sometimes minutes later and with a new `event_ts`. Downstream totals are inflated. You need each payment counted once, without the streaming state growing forever.
"""),
("Data", tbl(["payment_id", "amount", "event_ts", "arrives in batch"],
 [["P1", "500", "10:00:05", "1"], ["P2", "120", "10:00:09", "1"], ["P1", "500", "10:03:40", "3"], ["P3", "75", "10:05:00", "4"], ["P1", "500", "11:30:00", "9"]],
 ["", "", "gone", "", "chg"])),
("Code", code("python", """
deduped = (spark.readStream.table("bronze.payments")
    .withWatermark("event_ts", "30 minutes")
    .dropDuplicatesWithinWatermark(["payment_id"]))

(deduped.writeStream
    .option("checkpointLocation", "/Volumes/chk/payments_dedup")
    .toTable("silver.payments"))
""")),
("Run, step by step", """
1. **Batch 1:** P1 and P2 are new. Spark writes them and stores `P1` and `P2` in the state store, each with an expiry of its event time plus 30 minutes.
2. **Batch 3:** P1 arrives again with `event_ts` 10:03:40. Its key is still in state, so the row is **dropped**. This works even though the timestamp differs, because only `payment_id` is the key.
3. **Batch 4:** P3 is new and written. The watermark moves to about 09:35 (max event time 10:05 minus 30 minutes), so nothing expires yet.
4. Later batches push the watermark past 10:30, so P1's state entry is **evicted**. State stays small.
5. **Batch 9:** a resend of P1 at 11:30 is 90 minutes after the original, outside the window, so it's treated as new.

""" + tbl(["key in state", "expires when watermark passes"], [["P1", "10:30:05"], ["P2", "10:30:09"], ["P3", "10:35:00"]], caption="state store after batch 4")),
("Result", """
Resends within 30 minutes are removed and state is bounded. Choose the watermark from how late duplicates can realistically arrive. If you need a guarantee across any time span, also MERGE into silver on `payment_id` (`foreachBatch` or AUTO CDC), which costs more but never forgets.
"""),
("Exam twist", """
*"`dropDuplicates([\"payment_id\", \"event_ts\"])` with a watermark doesn't remove the resends."* → resends have a different `event_ts`, so they aren't duplicates under that key. *"`dropDuplicates([\"payment_id\"])` with no watermark"* → correct output, but state grows forever.
"""),
])

# ---------------- Chapter 8 ----------------
s81 = scenario("Scenario 8.1: Picking the ingestion path for four sources", [
("Problem", """
A retailer has four new sources. For each, choose the ingestion tool the exam expects, and the one reason that decides it.
"""),
("Data", tbl(["source", "shape"], [
 ["A. Partner drops CSV files hourly in S3", "millions of files over time, schema drifts"],
 ["B. Clickstream on Kafka", "50k events/sec, must land in under a minute"],
 ["C. Orders table in a SQL Server OLTP database", "needs inserts, updates and deletes"],
 ["D. A one-off backfill of 2,000 Parquet files", "loaded once, re-runs must not duplicate"]])),
("Code", code("python", """
# A: Auto Loader with file notifications
spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv") \\
     .option("cloudFiles.useManagedFileEvents", "true").load("s3://partner/drop/")

# B: Kafka source in a streaming table
spark.readStream.format("kafka") \\
     .option("kafka.bootstrap.servers", brokers).option("subscribe", "clicks") \\
     .option("startingOffsets", "latest").load()
""") + "\n\n" + code("sql", """
-- D: idempotent one-off load
COPY INTO bronze.history FROM '/Volumes/raw/backfill/' FILEFORMAT = PARQUET;
""") + "\n\nC uses a **Lakeflow Connect** SQL Server connector (gateway + ingestion pipeline), set up in the UI or a bundle, not code."),
("Run, step by step", """
1. **A** has an endless stream of new files and changing columns. Auto Loader tracks every file it has seen in its checkpoint (RocksDB), and file events avoid listing a huge folder.
2. **B** is a message bus. Structured Streaming reads it directly and stores offsets in the checkpoint. The `value` column is binary, so you parse it with `from_json` or `from_avro`.
3. **C** needs change data capture from a database's log. Lakeflow Connect's managed connector reads the CDC stream and applies inserts, updates and deletes for you.
4. **D** is a few thousand files, loaded once. `COPY INTO` skips files it already loaded, so a re-run is safe, and there's no stream to manage.

""" + tbl(["source", "tool", "deciding reason"], [["A", "Auto Loader", "many files, schema evolution"], ["B", "Kafka + Structured Streaming", "message bus, low latency"], ["C", "Lakeflow Connect", "database CDC, managed"], ["D", "COPY INTO", "small, one-off, idempotent"]])),
("Result", """
The deciding question is the **shape of the source**: files, a bus, a database, or a one-off batch. Volume and latency only matter after that.
"""),
("Exam twist", """
*"Millions of files arrive per day and directory listing is slow."* → file notification mode (managed file events), not a bigger cluster. *"The CSV has rows that fail to parse"* → `_rescued_data` keeps them instead of dropping them.
"""),
])

# ---------------- Chapter 9 ----------------
s91 = scenario("Scenario 9.1: Sharing live sales data with two partners", [
("Problem", """
You must share `gold.daily_sales` with two partners. Partner 1 also uses Databricks with Unity Catalog and wants to stream changes into its own pipelines. Partner 2 uses pandas and Power BI, with no Databricks. Neither may see other tables, and you don't want to copy data.
"""),
("Data", tbl(["recipient", "platform", "needs"], [["Partner 1", "Databricks + UC (another cloud)", "streaming reads, table history"], ["Partner 2", "pandas, Power BI", "a daily read"]])),
("Code", code("sql", """
CREATE SHARE sales_share;
ALTER SHARE sales_share ADD TABLE gold.daily_sales WITH HISTORY;

-- Partner 1: Databricks-to-Databricks, identified by its metastore
CREATE RECIPIENT partner1 USING ID 'aws:eu-west-1:<metastore-uuid>';
-- Partner 2: open sharing, gets a credential file via an activation link
CREATE RECIPIENT partner2;

GRANT SELECT ON SHARE sales_share TO RECIPIENT partner1;
GRANT SELECT ON SHARE sales_share TO RECIPIENT partner2;
""")),
("Run, step by step", """
1. The share is a read-only list of objects. `WITH HISTORY` shares the table's history too, which enables time travel and streaming reads for the recipient.
2. **Partner 1** sees the share as a provider in its metastore and runs `CREATE CATALOG sales FROM SHARE provider.sales_share`. It can now `spark.readStream.table("sales.default.daily_sales")`. No data is copied.
3. **Partner 2** opens the activation link once and downloads a credential file. With the `delta-sharing` Python connector or Power BI's connector, it reads the table over HTTPS.
4. Revoking access is one statement: `REVOKE SELECT ON SHARE sales_share FROM RECIPIENT partner2`.
"""),
("Result", """
Both partners read the live table without copies or ETL. Databricks-to-Databricks gives Partner 1 streaming and governance in its own UC; open sharing reaches tools without Databricks. Cross-cloud reads do incur egress, which you can reduce for heavy readers with replicas or by sharing a smaller aggregate.
"""),
("Exam twist", """
*"Share a table with a partner but hide the `margin` column and EU rows."* → share a **view** (or a partition subset), not the table. *"Two companies must join their customer lists without either seeing the other's raw data."* → a **Clean Room**, not a share.
"""),
])

# ---------------- Chapter 10 ----------------
s101 = scenario("Scenario 10.1: Keep only the latest record per customer", [
("Problem", """
A bronze table receives full customer records several times a day. Silver must keep one row per customer: the latest by `updated_at`. If two records tie, prefer the one from the CRM source.
"""),
("Data", tbl(["customer_id", "city", "source", "updated_at"], [
 ["C1", "Vizag", "web", "2026-12-20 09:00"], ["C1", "Hyderabad", "crm", "2026-12-22 18:00"], ["C2", "Pune", "web", "2026-12-21 10:00"], ["C2", "Goa", "crm", "2026-12-21 10:00"], ["C2", "Chennai", "web", "2026-12-21 10:00"]],
 caption="bronze.customers")),
("Code", code("sql", """
CREATE OR REPLACE TABLE silver.customers AS
SELECT *
FROM bronze.customers
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY customer_id
  ORDER BY updated_at DESC,
           CASE source WHEN 'crm' THEN 0 ELSE 1 END
) = 1;
""")),
("Run, step by step", """
1. `PARTITION BY customer_id` splits the rows into one window per customer.
2. `ORDER BY updated_at DESC` puts the newest first. For C2 three rows tie at 10:00, so the second sort key puts `crm` first.
3. `ROW_NUMBER()` numbers 1, 2, 3… with no ties, and `QUALIFY` keeps only row 1, without a subquery.

""" + tbl(["customer_id", "city", "source", "rn"], [["C1", "Hyderabad", "crm", "1"], ["C1", "Vizag", "web", "2"], ["C2", "Goa", "crm", "1"], ["C2", "Pune", "web", "2"], ["C2", "Chennai", "web", "3"]], ["new", "gone", "new", "gone", "gone"]) + """

Change the function and frame yourself in the [window function playground](#window-playground).
"""),
("Result", """
Silver has exactly one row per customer: C1 in Hyderabad, C2 in Goa. Without the tie-breaker, C2's result would change from run to run, because `ROW_NUMBER` picks any of the tied rows.
"""),
("Exam twist", """
*"`RANK()` instead of `ROW_NUMBER()` returns duplicates."* → ties all get rank 1. *"Do this incrementally as new data streams in"* → not with a window over the whole table; use `foreachBatch` + MERGE or AUTO CDC with `sequence_by`.
"""),
])

# ---------------- Chapter 11 ----------------
s111 = scenario("Scenario 11.1: Three rules, three different actions", [
("Problem", """
An orders pipeline has three rules. A missing `order_id` makes the row useless. A negative `amount` must never reach silver, but you must be able to review those rows. A missing `email` is acceptable but should be counted. Which expectation action fits each, and where do the bad rows go?
"""),
("Data", tbl(["order_id", "amount", "email"], [["O1", "120", "a@x.com"], [None, "40", "b@x.com"], ["O3", "-15", "c@x.com"], ["O4", "60", None]], ["", "gone", "chg", ""], caption="bronze_orders")),
("Code", code("python", """
from pyspark import pipelines as dp

rules = {"valid_id": "order_id IS NOT NULL", "positive_amount": "amount >= 0"}

@dp.table
@dp.expect("has_email", "email IS NOT NULL")          # warn: keep and count
@dp.expect_all_or_drop(rules)                          # drop if any rule fails
def silver_orders():
    return spark.readStream.table("bronze_orders")

@dp.table
def quarantine_orders():
    return (spark.readStream.table("bronze_orders")
            .where("NOT ((order_id IS NOT NULL) AND (amount >= 0))"))
""")),
("Run, step by step", """
1. **O1** passes every rule and goes to silver.
2. The row with NULL `order_id` fails `valid_id`: dropped from silver, landed in quarantine.
3. **O3** has `amount = -15`: dropped from silver, landed in quarantine for review.
4. **O4** has no email: `has_email` fails, but `expect` only records it, so the row goes to silver.
5. The event log records passed and failed counts per expectation, for each update.

""" + tbl(["table", "rows"], [["silver_orders", "O1, O4"], ["quarantine_orders", "NULL-id row, O3"], ["event log", "has_email: 1 failed; valid_id: 1 failed; positive_amount: 1 failed"]])),
("Result", """
Clean rows flow on, bad rows are kept for review, and every failure is counted. If a rule failing means the whole batch is wrong (for example a wrong currency in a finance feed), use `expect_or_fail` instead: the update stops and nothing from that batch is written.
"""),
("Exam twist", """
*"A rule like `amount >= 0` and a row where amount is NULL"* → the expression is NULL, which counts as a **failure**, so the row is dropped. Write `amount IS NULL OR amount >= 0` if NULLs should pass. The same NULL also makes the quarantine filter NULL, so that row would vanish from both tables; wrap the condition in `coalesce(..., false)` to keep it.
"""),
])

# ---------------- Chapter 12 ----------------
s121 = scenario("Scenario 12.1: A job's cost doubled this week", [
("Problem", """
Finance asks why the `orders_etl` job cost twice as much this week. Nobody changed its code. Find the cause with system tables.
"""),
("Data", tbl(["usage_date", "runs", "dbus"], [["Dec 14", "1", "40"], ["Dec 15", "1", "42"], ["Dec 16", "2", "81"], ["Dec 17", "2", "83"], ["Dec 18", "3", "118"]], ["", "", "chg", "chg", "chg"], caption="what the queries below return")),
("Code", code("sql", """
-- 1. DBUs per day for the job
SELECT usage_date,
       count(DISTINCT usage_metadata.job_run_id) AS runs,
       sum(usage_quantity) AS dbus
FROM system.billing.usage
WHERE usage_metadata.job_id = '123456'
  AND usage_date >= current_date() - 10
GROUP BY usage_date ORDER BY usage_date;

-- 2. How was each run started?
SELECT run_id, trigger_type, result_state, period_start_time
FROM system.lakeflow.job_run_timeline
WHERE job_id = '123456' AND period_start_time >= current_date() - 10
ORDER BY period_start_time;
""")),
("Run, step by step", """
1. Query 1 shows cost per run is steady (about 40 DBUs). The number of **runs** went up, not the cost of each.
2. Query 2 shows the extra runs have `trigger_type = FILE_ARRIVAL`. Before Dec 16 every run was `PERIODIC` (the schedule).
3. `system.access.audit` filtered on `service_name = 'jobs'` and `action_name = 'update'` shows who added a file arrival trigger on Dec 16. The partner now drops files several times a day.
"""),
("Result", """
The job runs more often, not more expensively. Fix it by deciding what the business needs: keep only the schedule, or keep file arrival with a minimum time between triggers, or make the job cheaper per run (serverless, incremental reads). For ongoing control, an **SQL alert** on query 1 fires when daily DBUs go above a threshold.
"""),
("Exam twist", """
*"Show cost in money, not DBUs."* → join `billing.list_prices` on `sku_name` and the time range. *"Find which **team** spends most on serverless"* → budget policy tags in `custom_tags`. *"Who changed the job?"* → `access.audit`.
"""),
])

# ---------------- Chapter 13 ----------------
s131 = scenario("Scenario 13.1: Point lookups that read the whole table", [
("Problem", """
`silver.events` is 4 TB, partitioned by `event_date`. Support engineers run `WHERE user_id = 'U-77'` all day, and each query scans almost every file. You also need to keep 7 days of time travel for audits. What do you change?
"""),
("Data", tbl(["metric", "before"], [["files", "310,000 (many under 10 MB)"], ["files read for one user_id", "305,000"], ["query time", "4 min"]])),
("Code", code("sql", """
-- Replace partitioning with liquid clustering on the lookup key + date
CREATE OR REPLACE TABLE silver.events_v2
CLUSTER BY (user_id, event_date)
AS SELECT * FROM silver.events;

OPTIMIZE silver.events_v2;            -- clusters existing data
-- later writes cluster incrementally; Predictive Optimization runs OPTIMIZE for you
""")),
("Run, step by step", """
1. **Why it was slow:** each file holds many users, so the min/max statistics for `user_id` in every file cover almost the whole range. Data skipping can't rule files out.
2. **Small files** from daily partitions made it worse: 310k files means a lot of metadata and task overhead.
3. **Liquid clustering** reorganizes rows so each file holds a narrow range of `user_id`. Now the statistics are tight and the query skips most files.
4. **Changing the table:** liquid clustering can't be added to a partitioned table in place, so you rebuild it with CTAS (or deep clone and re-cluster).

""" + tbl(["metric", "after"], [["files", "~32,000 (about 128 MB to 1 GB each)"], ["files read for one user_id", "~40"], ["query time", "6 s"]], ["new", "new", "new"])),
("Result", """
Lookups now read a few dozen files. Keep `delta.deletedFileRetentionDuration` at its default 7 days (or more) so the audit's time travel still works after VACUUM removes the files that OPTIMIZE replaced.
"""),
("Exam twist", """
*"Someone ran `VACUUM ... RETAIN 0 HOURS` to save space"* → time travel to older versions now fails and concurrent readers can break. *"The clustering keys need to change next quarter"* → with liquid clustering you just `ALTER TABLE ... CLUSTER BY (...)`; no rewrite of old data is required.
"""),
])

save("07", [s71]); save("08", [s81]); save("09", [s91]); save("10", [s101]); save("11", [s111]); save("12", [s121]); save("13", [s131])

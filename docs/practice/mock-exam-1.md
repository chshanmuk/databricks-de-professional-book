---
chapter: "Practice"
---
# Mock exam 1

60 questions, 120 minutes, weighted like the real exam (14 from section 1, 9 from section 5, and so on). Press **Start** to hide the answers and start the timer. Pick an answer for each question, then press **Submit** to see your score per section. Answers and explanations open after you submit.

!!! tip "How to use this mock"
    Take it in one sitting, with no notes, after you've finished the chapters. Aim for **80% or more**: the real exam's questions are a little harder to parse than these. For every miss, read the explanation and re-read the chapter section it names, then take [Mock exam 2](mock-exam-2.md) a few days later.

<div class="mock-exam" data-minutes="120" markdown>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q1.** A streaming aggregation uses a 10-minute tumbling window with `withWatermark('ts', '15 minutes')` in **append** mode. When is a window's result written?

- A. After every micro-batch, updated each time
- B. Only when the stream stops
- C. Immediately when the first event of the window arrives
- D. Once, after the watermark passes the window's end

??? success "Answer"
    **D.** Append mode emits a window once it's final, when the watermark passes its end (Ch 7 §7.3–7.4).
</div>

<div class="mcq" data-answer="D" data-section="6" markdown>
**Q2.** Emails must be replaced by stable tokens so analysts can count distinct customers and join tables, but can't recover the email. Which approach fits?

- A. Drop the email column
- B. Base64-encode the email
- C. Plain `sha2(email, 256)`
- D. Keyed hashing: `sha2(concat(email, secret_pepper), 256)` with the pepper in a secret scope

??? success "Answer"
    **D.** A secret pepper prevents dictionary attacks on hashes while keeping tokens stable (Ch 15 §15.3).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q3.** A serverless job processes a very large dataset and repeatedly fails with out-of-memory errors in one task. Which serverless setting addresses this?

- A. High memory for the serverless environment
- B. More retries
- C. Photon disabled
- D. Performance-optimized mode off (standard mode)

??? success "Answer"
    **A.** Serverless high-memory mode gives tasks more memory (Ch 5 §5.7).
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q4.** Which statement about the disk cache is correct?

- A. It stores query results for identical queries only
- B. It must be enabled in code with `df.cache()`
- C. It is only available on external tables
- D. It caches remote data files on local SSDs automatically and stays consistent with the table

??? success "Answer"
    **D.** The disk cache is file-level, automatic on suitable compute and always consistent (Ch 13 §13.6).
</div>

<div class="mcq" data-answer="A" data-section="7" markdown>
**Q5.** How do you add a searchable description and a `domain = sales` label to a table?

- A. `COMMENT ON TABLE … IS '…'` and `ALTER TABLE … SET TAGS ('domain' = 'sales')`
- B. A README file in the volume
- C. `ALTER TABLE … SET TBLPROPERTIES ('comment' = …)` only
- D. `OPTIMIZE … ZORDER BY (domain)`

??? success "Answer"
    **A.** Comments and tags are the discoverability metadata in UC (Ch 16 §16.1).
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q6.** A streaming read from a Delta table fails right after an engineer ran an UPDATE on that table. Why?

- A. Streaming doesn't support Delta
- B. Delta streaming sources expect append-only commits; an UPDATE is a non-append change
- C. UPDATE locks the table permanently
- D. The checkpoint expired

??? success "Answer"
    **B.** Use skipChangeCommits or read the change feed (Ch 17 §17.4).
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q7.** Which source shows how many rows each expectation dropped in a pipeline update?

- A. `system.billing.usage`
- B. The pipeline event log (`flow_progress` events with data quality metrics)
- C. The Spark UI
- D. The cluster event log

??? success "Answer"
    **B.** Expectation metrics are recorded in the event log's flow_progress details (Ch 12 §12.3).
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q8.** An operational PostgreSQL database must be replicated into Unity Catalog with ongoing CDC and minimal custom code. Which feature fits?

- A. OpenSharing
- B. A JDBC `spark.read` in a nightly job
- C. Lakehouse Federation
- D. Lakeflow Connect database connector (ingestion gateway + ingestion pipeline)

??? success "Answer"
    **D.** Lakeflow Connect captures database changes into managed tables (Ch 8 §8.5).
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q9.** A team wants shared transformation code used by notebooks, a declarative pipeline and pytest, all deployed with a bundle. Where should the logic live?

- A. Inside each notebook, copied where needed
- B. In a workspace file outside the bundle that every job references by absolute path
- C. In an importable Python package under the bundle's `src/` folder, built into a wheel or imported from the deployed files
- D. In a SQL UDF only

??? success "Answer"
    **C.** A package in `src/` is importable everywhere and testable locally (Ch 1 §1.2–1.3).
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q10.** Analysts need to query tables in a Snowflake account from Databricks SQL, governed by Unity Catalog, without copying data. What is required?

- A. An external location
- B. A Lakeflow Connect pipeline
- C. Exporting Snowflake tables to Parquet
- D. A UC connection with credentials and a foreign catalog created from it

??? success "Answer"
    **D.** Lakehouse Federation = connection + foreign catalog, governed with UC privileges (Ch 9 §9.4).
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q11.** JSON payloads with changing structures must be stored and queried efficiently, with fields extracted at query time. Which type fits best?

- A. A fixed STRUCT updated on every schema change
- B. VARIANT, queried with `payload:field` paths and casts
- C. BINARY
- D. STRING with `get_json_object`

??? success "Answer"
    **B.** VARIANT stores semi-structured data in an efficient binary form and supports path extraction (Ch 10 §10.4).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q12.** Which pytest pattern is best for unit testing a transform `add_tax(df)`?

- A. Build a small input DataFrame, call `add_tax`, and compare with an expected DataFrame using `assertDataFrameEqual`
- B. Print the output and inspect it manually
- C. Run the whole job against production tables and compare row counts
- D. Test only in a notebook with `display()`

??? success "Answer"
    **A.** Pure transforms + small DataFrames + comparison helpers = fast, reliable unit tests (Ch 6).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q13.** A job must run its `notify` task only if the `validate` task sets the task value `status` to `"FAILED"`. How should this be built?

- A. An If/else condition task comparing `{{tasks.validate.values.status}}` to FAILED, with `notify` on the true branch
- B. Run if: All done on `notify`
- C. A For each task over the statuses
- D. A `dbutils.notebook.exit` in `validate`

??? success "Answer"
    **A.** Condition tasks branch on task values or parameters (Ch 5 §5.5).
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q14.** A script must poll a job run until it finishes and then read its result state. Which call fits?

- A. `GET /api/2.2/clusters/get`
- B. `GET /api/2.2/jobs/runs/get?run_id=…` (or `w.jobs.get_run` / `databricks jobs get-run`)
- C. `DESCRIBE HISTORY`
- D. `system.billing.usage`

??? success "Answer"
    **B.** runs/get returns life-cycle and result state; the SDK also has wait helpers (Ch 12 §12.2).
</div>

<div class="mcq" data-answer="D" data-section="9" markdown>
**Q15.** A gold aggregate is read hundreds of times a day; sources change hourly, including updates. What fits?

- A. A temporary view
- B. A standard view
- C. A streaming table
- D. A materialized view refreshed on a schedule

??? success "Answer"
    **D.** MVs store results and refresh (incrementally where possible) (Ch 19 §19.3).
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q16.** A 5-task job fails at task 3 after tasks 1–2 ran for 2 hours. You've fixed the notebook. What re-runs the least work?

- A. Clone the job
- B. Wait for the next scheduled run
- C. Repair run (re-runs task 3 and its dependents)
- D. Run now

??? success "Answer"
    **C.** Repair keeps successful tasks and re-runs failed and dependent ones with current code (Ch 17 §17.5).
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q17.** `SUM(amount) OVER (PARTITION BY customer ORDER BY order_date)` gives unexpected totals when several orders share the same date. Why?

- A. SUM can't be used as a window function
- B. Window functions ignore duplicates
- C. PARTITION BY must come after ORDER BY
- D. With ORDER BY and no frame, the default frame is RANGE UNBOUNDED PRECEDING to CURRENT ROW, so rows with equal dates are summed together

??? success "Answer"
    **D.** The default RANGE frame includes peers. Use ROWS BETWEEN … for a row-by-row running total (Ch 10 §10.1).
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q18.** A query filters `WHERE year(order_ts) = 2026` on a table clustered by `order_ts`, and the profile shows nearly all files read. What is the fix?

- A. Re-cluster by `year`
- B. Enable the disk cache
- C. Rewrite as `order_ts >= '2026-01-01' AND order_ts < '2027-01-01'`
- D. Increase cluster size

??? success "Answer"
    **C.** Functions on the column defeat statistics-based skipping (Ch 14 §14.3).
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q19.** Which query returns customers who have **no** orders, correctly even if `orders.customer_id` contains NULLs?

- A. A LEFT ANTI JOIN from customers to orders on customer_id
- B. An INNER JOIN with `WHERE orders.customer_id IS NULL`
- C. `WHERE customer_id NOT IN (SELECT customer_id FROM orders)`
- D. A CROSS JOIN

??? success "Answer"
    **A.** NOT IN returns no rows if the subquery contains a NULL; anti joins don't have that problem (Ch 10 §10.2).
</div>

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q20.** After deleting a customer from a table with deletion vectors, what must happen before the data is physically gone?

- A. Disable CDF
- B. `REORG TABLE … APPLY (PURGE)` (or a rewrite by OPTIMIZE), then VACUUM after the retention period
- C. A second DELETE
- D. Nothing else

??? success "Answer"
    **B.** DV-masked rows stay in files until rewritten and vacuumed (Ch 15 §15.5).
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q21.** Two companies want to compute an overlap of their customers without either seeing the other's raw data. What fits best?

- A. Delta Sharing both tables to each other
- B. A Databricks Clean Room with approved notebooks
- C. A shared SQL warehouse
- D. Lakehouse Federation

??? success "Answer"
    **B.** Clean Rooms run approved code on both parties' data without exposing raw rows (Ch 9 §9.2).
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q22.** A team wants a notification when a governed table's daily row count falls below 80% of its 7-day average. What fits best?

- A. A cluster policy
- B. A SQL alert on a query that computes the ratio, with a threshold and a schedule
- C. An OpenSharing recipient
- D. Job email notifications on failure

??? success "Answer"
    **B.** SQL alerts evaluate a query on a schedule and notify on threshold conditions (Ch 12 §12.4).
</div>

<div class="mcq" data-answer="A" data-section="4" markdown>
**Q23.** Finance wants daily DBU cost per job for the last 30 days. Which tables are joined?

- A. `system.billing.usage` with `system.billing.list_prices`, using `usage_metadata.job_id`
- B. `system.access.audit` with `system.query.history`
- C. `information_schema.tables`
- D. `system.compute.clusters` only

??? success "Answer"
    **A.** Usage records plus list prices give cost; job IDs are in usage metadata (Ch 12 §12.1).
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q24.** An aggregation stage shows even task times but heavy spill to disk on every task. What is the most direct fix?

- A. More (smaller) shuffle partitions, or auto-optimized shuffle
- B. `coalesce(1)` before the aggregation
- C. A broadcast hint
- D. Salting

??? success "Answer"
    **A.** Uniform spill means partitions are too large for memory (Ch 14 §14.7).
</div>

<div class="mcq" data-answer="C" data-section="6" markdown>
**Q25.** A streaming pipeline must ensure free-text comments in silver contain no phone numbers or emails. What fits best?

- A. Mask at query time on bronze
- B. Monthly manual review
- C. Mask with regex (and `ai_mask` for harder entities) in the streaming silver transformation, plus an expectation that fails on remaining patterns
- D. Tell analysts not to read the column

??? success "Answer"
    **C.** Masking in the pipeline keeps raw PII out of silver; bronze stays restricted (Ch 15 §15.4).
</div>

<div class="mcq" data-answer="B" data-section="9" markdown>
**Q26.** Dashboards compute 'conversion rate' differently and re-aggregate daily ratios into wrong monthly numbers. What fixes this at the source?

- A. A wider gold table
- B. A UC metric view defining the measure, queried with `MEASURE()`
- C. A materialized view at daily grain
- D. More dashboards

??? success "Answer"
    **B.** Metric views compute ratios correctly at any grain from one definition (Ch 19 §19.4).
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q27.** Which authentication is preferred for deploying bundles from GitHub Actions?

- A. A shared admin account
- B. A developer's PAT in repo secrets
- C. Workload identity federation (GitHub OIDC) for a service principal
- D. Username and password

??? success "Answer"
    **C.** Federation avoids long-lived secrets (Ch 18 §18.2).
</div>

<div class="mcq" data-answer="C" data-section="7" markdown>
**Q28.** Which statement explains how to give a group read access to all current and future tables in `mkt.gold`?

- A. `GRANT SELECT` on each table
- B. `GRANT MODIFY` on the schema
- C. `GRANT USE CATALOG` on `mkt`, and `USE SCHEMA` plus `SELECT` on `mkt.gold`
- D. `GRANT BROWSE` on `mkt`

??? success "Answer"
    **C.** Schema-level SELECT is inherited by future tables (Ch 16 §16.2).
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q29.** A partner that does **not** use Databricks must read a curated table, with access revocable at any time. What should be used?

- A. Clean Rooms
- B. Databricks-to-Open OpenSharing with a token-based recipient
- C. Databricks-to-Databricks OpenSharing
- D. Export CSV files to an email attachment

??? success "Answer"
    **B.** D2O sharing works with any client through a credential file and can be revoked (Ch 9 §9.1).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q30.** A serverless job task fails with `ModuleNotFoundError: requests_oauthlib`. The job uses a serverless environment. What is the right fix?

- A. Install the library on a classic cluster and attach it
- B. Add the package (pinned) to the task's serverless environment dependencies
- C. Restart the serverless compute
- D. Add an init script that runs pip install

??? success "Answer"
    **B.** Serverless compute takes dependencies from its environment specification; init scripts aren't supported there (Ch 1 §1.5–1.6).
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q31.** In the Spark UI a join stage's median task takes 15 s, but one task takes 30 minutes with 50× the shuffle read. Which fix targets the cause?

- A. Use a bigger driver
- B. Disable AQE
- C. Increase `spark.sql.shuffle.partitions`
- D. Handle the skew: broadcast the small side if possible, rely on AQE skew join, or salt the hot key

??? success "Answer"
    **D.** One giant task = skew. More partitions don't split a single hot key (Ch 14 §14.6).
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q32.** A job's runs have become slower. Run details show long **queue duration** but normal execution time. What is the likely cause?

- A. Data skew
- B. Runs are waiting, e.g. for concurrency limits or available capacity, before starting
- C. Missing statistics
- D. The code got slower

??? success "Answer"
    **B.** Queue time is waiting before setup and execution (Ch 12 §12.5).
</div>

<div class="mcq" data-answer="B" data-section="9" markdown>
**Q33.** Which constraints does Delta enforce on writes?

- A. PRIMARY KEY and FOREIGN KEY
- B. NOT NULL and CHECK
- C. UNIQUE
- D. All of the above

??? success "Answer"
    **B.** PK/FK are informational (optionally RELY); NOT NULL and CHECK are enforced (Ch 19 §19.2).
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q34.** A table receives many small MERGEs, each rewriting large files. Which feature reduces write amplification most?

- A. A bigger driver
- B. Disabling statistics
- C. Deletion vectors
- D. Partitioning by the merge key

??? success "Answer"
    **C.** DVs mark changed rows instead of rewriting files (Ch 13 §13.3).
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q35.** Files of several formats (CSV, JSON, Parquet) land in a volume every few minutes. The team wants exactly-once incremental ingestion that scales to millions of files. What fits best?

- A. `COPY INTO` run every minute over the full folder without tracking
- B. A Python loop that lists the folder and reads new files
- C. `spark.read` of the whole folder every hour
- D. Auto Loader (`cloudFiles`) with a format per source and file notification or file events mode

??? success "Answer"
    **D.** Auto Loader tracks processed files and scales with notifications or file events (Ch 8 §8.1).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q36.** An SCD Type 2 target created with AUTO CDC must not create new history rows when only `last_login` changes. What should be set?

- A. `track_history_except_column_list = ["last_login"]`
- B. `ignore_null_updates = True`
- C. `stored_as_scd_type = 1`
- D. A filter on `last_login` in the source view

??? success "Answer"
    **A.** Track history only on the columns that matter; changes to excluded columns update in place (Ch 4 §4.5).
</div>

<div class="mcq" data-answer="A" data-section="7" markdown>
**Q37.** A group has `SELECT` on schema `hr.core` and an admin revokes `SELECT` on table `hr.core.bonus` from it. What happens?

- A. Nothing changes, because access is inherited from the schema grant
- B. The command fails
- C. The group loses access to the whole schema
- D. The group loses access to `bonus`

??? success "Answer"
    **A.** No deny; REVOKE only removes grants made at that level (Ch 16 §16.2).
</div>

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q38.** Analysts in the `eu_analysts` group must see only rows where `region = 'EU'` in `sales.orders`, while querying the table directly. What fits?

- A. A column mask on `region`
- B. A row filter function attached with `ALTER TABLE … SET ROW FILTER`
- C. Revoke SELECT on the table
- D. A separate copy of the table for EU

??? success "Answer"
    **B.** Row filters apply at query time to the table itself (Ch 15 §15.2).
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q39.** Which statement about `CLUSTER BY AUTO` is correct?

- A. It requires UC managed tables with Predictive Optimization, which chooses keys from the query workload
- B. It's the same as partitioning by every column
- C. It needs ZORDER to run after each write
- D. It works on external tables

??? success "Answer"
    **A.** Automatic clustering relies on Predictive Optimization (Ch 13 §13.5).
</div>

<div class="mcq" data-answer="C" data-section="6" markdown>
**Q40.** Columns tagged `pii = phone` exist in hundreds of tables and new ones are added often. Mask them for all except `support` with minimal ongoing work.

- A. Ask table owners to add masks
- B. A view per table
- C. ABAC column mask policy on the catalog matching the governed tag
- D. A nightly job that hashes phones

??? success "Answer"
    **C.** A catalog-level ABAC policy covers current and future tagged columns (Ch 15 §15.2).
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q41.** A Kafka topic must be ingested into a streaming table in a declarative pipeline using SQL only. Which function is used?

- A. `read_statestore`
- B. `read_files`
- C. `table_changes`
- D. `read_kafka`

??? success "Answer"
    **D.** `read_kafka` reads Kafka from SQL in streaming tables (Ch 8 §8.2).
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q42.** Two developers deploying the same bundle to dev keep overwriting each other's jobs. What fixes this?

- A. PAT authentication
- B. `bundle destroy` before deploy
- C. `mode: development` on the dev target
- D. Separate Git repos

??? success "Answer"
    **C.** Development mode prefixes names and paths per user (Ch 18 §18.1).
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q43.** A pipeline must drop rows where `amount` is negative but keep the pipeline running and record how many were dropped. Which expectation fits?

- A. A CHECK constraint on the target
- B. `@dp.expect_or_fail`
- C. `@dp.expect_or_drop("non_negative", "amount >= 0")`
- D. `@dp.expect` only

??? success "Answer"
    **C.** expect_or_drop removes violating rows and records metrics in the event log (Ch 11).
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q44.** Invalid records must go to a separate quarantine table for review, while valid ones continue. What is the recommended pattern?

- A. `expect_or_fail` on the main table
- B. Delete invalid rows after the load
- C. Two tables reading the same source: valid rows with the rules, and a quarantine table with `NOT (rules)` (NULL-safe)
- D. A CHECK constraint

??? success "Answer"
    **C.** Quarantine is built by splitting on the combined rule, taking care with NULLs (Ch 11).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q45.** A dashboard needs hourly aggregates over a source that receives updates and deletes. Results must always reflect the current source. Which dataset type fits?

- A. Append-only Delta table written by foreachBatch
- B. Materialized view
- C. Streaming table
- D. Temporary view in the dashboard

??? success "Answer"
    **B.** MVs recompute (incrementally where possible) and handle updates and deletes; streaming tables expect append-only input (Ch 3 §3.5).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q46.** Which UDF type processes data in Arrow batches and is usually the fastest Python option for numeric transformations?

- A. A UC SQL function that calls `ai_query`
- B. A Scala UDF called through SQL
- C. A row-at-a-time Python UDF
- D. A pandas UDF (vectorized)

??? success "Answer"
    **D.** Pandas UDFs operate on Arrow batches, avoiding per-row serialization (Ch 2).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q47.** A `foreachBatch` sink writes each micro-batch to two Delta tables. After a failure and restart, how do you avoid duplicate writes?

- A. Delete the checkpoint before restart
- B. Use output mode complete
- C. Use `trigger(once=True)`
- D. Set `txnAppId` and `txnVersion` (the batch ID) on each Delta write

??? success "Answer"
    **D.** Idempotent writes in foreachBatch use txnAppId/txnVersion so Delta skips already-committed batches (Ch 7 §7.6).
</div>

<div class="mcq" data-answer="C" data-section="4" markdown>
**Q48.** An alert must decide whether a job continues to its publish task. How can alerts take part in a job?

- A. Set the alert as the job's run-as identity
- B. Alerts can't be used in jobs
- C. Add the SQL alert as a job task and branch on its result with an If/else task
- D. Put the alert in a cluster init script

??? success "Answer"
    **C.** Alerts can run as job tasks, and their outcome can drive branching (Ch 12 §12.4).
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q49.** A job created in the UI must be managed by a bundle without creating a duplicate. What do you run?

- A. `bundle deploy` with the copied JSON
- B. `bundle summary`
- C. `bundle destroy`
- D. `bundle generate job` then `bundle deployment bind`, then deploy

??? success "Answer"
    **D.** Generate + bind links the YAML to the existing job (Ch 18 §18.3).
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q50.** Downstream jobs need only rows changed in `silver.accounts` since their last run, including deletes. Which feature exposes this?

- A. The disk cache
- B. Change Data Feed (`readChangeFeed` / `table_changes`)
- C. Time travel with `VERSION AS OF` on every version
- D. Predictive Optimization

??? success "Answer"
    **B.** CDF exposes inserts, update pre/post images and deletes per version (Ch 13 §13.7).
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q51.** Keep only the latest row per `device_id` in Databricks SQL with the least code. What is the best option?

- A. `QUALIFY ROW_NUMBER() OVER (PARTITION BY device_id ORDER BY ts DESC) = 1`
- B. `GROUP BY device_id` with `FIRST(ts)`
- C. A self-join on max timestamp
- D. `DISTINCT device_id`

??? success "Answer"
    **A.** QUALIFY filters on window results directly (Ch 10 §10.1).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q52.** With `dp.create_auto_cdc_flow`, which parameter makes late-arriving events with an older sequence value not overwrite newer data?

- A. `sequence_by`
- B. `keys`
- C. `apply_as_deletes`
- D. `except_column_list`

??? success "Answer"
    **A.** AUTO CDC orders changes by `sequence_by`, so out-of-order events resolve correctly (Ch 4 §4.3).
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q53.** A 5 TB table is filtered mostly by `account_id` and sometimes by `event_date`. Which layout fits best for a new table?

- A. Liquid clustering on `(account_id, event_date)`
- B. Partition by `account_id`
- C. Partition by `event_date` and nightly ZORDER by every column
- D. No layout

??? success "Answer"
    **A.** Liquid clustering handles high-cardinality keys and is maintained incrementally (Ch 13 §13.2, §13.4).
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q54.** A job on a job cluster failed overnight. You need its driver log, but the cluster is gone. What should have been in place?

- A. Cluster log delivery to a UC volume
- B. Autoscaling
- C. Photon
- D. The disk cache

??? success "Answer"
    **A.** Log delivery keeps logs after compute terminates (Ch 17 §17.3).
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q55.** Auto Loader ingests JSON with `cloudFiles.schemaEvolutionMode = addNewColumns`. A new field appears in the files. What happens?

- A. The field goes to `_rescued_data` forever
- B. The stream silently drops the new field
- C. The stream fails once, the schema location records the new column, and the stream succeeds after restart
- D. The stream rewrites all previous data with the new column

??? success "Answer"
    **C.** addNewColumns stops the stream on a new column, updates the stored schema, and continues on restart (Ch 3 §3.3).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q56.** A UC SQL function `finance.fx.to_eur(amount, ccy)` must be usable by analysts in any workspace attached to the metastore. Which privileges do analysts need?

- A. `MODIFY` on the schema
- B. `EXECUTE` on the function, plus `USE CATALOG` and `USE SCHEMA`
- C. Workspace admin
- D. `SELECT` on the function

??? success "Answer"
    **B.** Functions are UC securables called with EXECUTE, reached through USE CATALOG and USE SCHEMA (Ch 2, Ch 15).
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q57.** 300 managed tables need OPTIMIZE, VACUUM and statistics maintenance without scheduled jobs. What fits?

- A. A nightly job running OPTIMIZE on all tables
- B. Auto compaction alone
- C. Predictive Optimization enabled on the catalog
- D. Converting to external tables

??? success "Answer"
    **C.** Predictive Optimization handles maintenance for UC managed tables (Ch 13 §13.1).
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q58.** A pipeline must classify support tickets with a model served on a Model Serving endpoint, inside SQL. Which function is used?

- A. `http_request` to OpenAI
- B. `ai_query('endpoint', prompt)`
- C. `read_files`
- D. `ai_mask`

??? success "Answer"
    **B.** `ai_query` calls a serving endpoint (or foundation model) from SQL (Ch 10 §10.5).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q59.** A For each task processes 40 regions. Each iteration is heavy and the source system allows at most 5 parallel connections. What should be configured?

- A. Retries with a 5-minute interval
- B. `concurrency: 5` on the For each task
- C. A job-level max concurrent runs of 5
- D. 40 separate tasks

??? success "Answer"
    **B.** For each concurrency limits how many iterations run in parallel (Ch 5 §5.6).
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q60.** A CDC feed of inserts, updates and deletes must be applied to a Delta table that external engines read as Iceberg. Which option meets this with the least work?

- A. Write Parquet files and register them manually in an Iceberg catalog
- B. AUTO CDC into a Delta table with UniForm (Iceberg reads) enabled
- C. Append raw change records only
- D. Use Clean Rooms

??? success "Answer"
    **B.** Apply CDC with AUTO CDC/MERGE and expose Iceberg metadata with UniForm, or use a managed Iceberg target (Ch 8 §8.4).
</div>

</div>

## After the mock

- Below 70% in a section: re-read that part of the book and redo its chapter questions.
- Note every question you got right by guessing, and treat it as wrong.
- Then try [Mock exam 2](mock-exam-2.md) and review the [cheat sheet](cheat-sheet.md).

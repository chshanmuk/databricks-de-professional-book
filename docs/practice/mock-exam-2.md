---
chapter: "Practice"
---
# Mock exam 2

A second full mock: 60 new questions, 120 minutes, the same section weights. It has a few **"choose two"** questions, as the real exam can. Press **Start** to begin.

!!! tip "Before you start"
    Take this one at least a few days after [Mock exam 1](mock-exam-1.md), once you've reviewed your weak sections. A score of **80% or more** on both mocks is a good sign you're ready to book the exam.

<div class="mock-exam" data-minutes="120" markdown>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q1.** Which function returns the previous row's value within a partition?

- A. `LEAD`
- B. `FIRST_VALUE` with no frame
- C. `LAG`
- D. `NTILE`

??? success "Answer"
    **C.** LAG looks back, LEAD looks forward (Ch 10 §10.1).
</div>

<div class="mcq" data-answer="B,D" data-section="4" markdown>
**Q2.** Which TWO are typical uses of SQL alerts? (Choose two.)

- A. Granting permissions automatically
- B. Notifying when daily spend in system tables exceeds a budget threshold
- C. Compacting small files
- D. Notifying when a data quality metric drops below a threshold

??? success "Answer"
    **B and D.** Alerts evaluate queries over costs, quality metrics and more (Ch 12 §12.4).
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q3.** A source system sends change events to Kafka. The target must be an SCD1 Delta table. Which pipeline design fits?

- A. Stream from Kafka into a bronze streaming table, parse, then AUTO CDC into the silver target keyed on the business key
- B. Clean Room
- C. Daily full overwrite from Kafka
- D. Federation to Kafka

??? success "Answer"
    **A.** Land raw events, then apply them with AUTO CDC (Ch 8 §8.4, Ch 4).
</div>

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q4.** Which statement about column masks is correct?

- A. A mask permanently changes stored data
- B. A mask is a UDF attached to a column that returns the value each caller should see
- C. Masks only work through views
- D. Masks are enforced only for the table owner

??? success "Answer"
    **B.** Masks apply at query time based on the function's logic (Ch 15 §15.2).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q5.** In an AUTO CDC SCD2 target, how do you find the current version of each key?

- A. Rows where `__START_AT` is NULL
- B. Rows with `_change_type = 'insert'`
- C. The row with the smallest `__START_AT`
- D. Rows where `__END_AT` is NULL

??? success "Answer"
    **D.** The open interval (`__END_AT` NULL) is the current row (Ch 4 §4.5).
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q6.** A job ran with the wrong date parameter and two tasks failed. Fix it without re-running successful tasks.

- A. Edit the job default and wait
- B. Repair run with a parameter override
- C. Run now with the new date
- D. Delete the run

??? success "Answer"
    **B.** Repair supports parameter overrides (Ch 17 §17.5).
</div>

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q7.** Which compute can query a table protected by an ABAC policy?

- A. Any runtime
- B. Serverless or Databricks Runtime 16.4 and above
- C. Only SQL warehouses on runtime 13
- D. Only single-node clusters

??? success "Answer"
    **B.** ABAC needs DBR 16.4+ or serverless (Ch 15 §15.2).
</div>

<div class="mcq" data-answer="A" data-section="7" markdown>
**Q8.** Which statement about tags is correct?

- A. Tags are metadata; only an ABAC policy matching a governed tag enforces access rules
- B. Tags can't be set on columns
- C. Tags restrict access on their own
- D. Tag values are encrypted

??? success "Answer"
    **A.** Tags inform; policies enforce (Ch 16 §16.1).
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q9.** A pipeline must stop the update entirely if any record has a NULL primary key. Which expectation fits?

- A. `expect_or_fail`
- B. `expect_all`
- C. `expect`
- D. `expect_or_drop`

??? success "Answer"
    **A.** expect_or_fail fails the update on a violation (Ch 11).
</div>

<div class="mcq" data-answer="C" data-section="7" markdown>
**Q10.** A user can query a view but has no privileges on its base table. Why does it work?

- A. Base table privileges are inherited from the view
- B. It's a bug
- C. Views run with their owner's privileges on underlying objects
- D. Views copy the data

??? success "Answer"
    **C.** Owner's rights make views useful for subsets (Ch 16 §16.2).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q11.** A stream-stream join of impressions and clicks keeps growing its state. What bounds the state?

- A. Watermarks on both sides plus a time-range condition in the join
- B. `trigger(availableNow=True)`
- C. A larger cluster
- D. Output mode complete

??? success "Answer"
    **A.** Watermarks and time constraints let Spark drop old state (Ch 7 §7.5).
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q12.** A recipient on another Databricks account must read a shared table **including its history**, for example to stream changes. What must the provider do?

- A. Enable Predictive Optimization
- B. Create a Clean Room
- C. Grant MODIFY to the recipient
- D. Add the table to the share `WITH HISTORY`

??? success "Answer"
    **D.** Sharing with history enables time travel and streaming reads for recipients (Ch 9 §9.1).
</div>

<div class="mcq" data-answer="D" data-section="6" markdown>
**Q13.** A retention policy requires deleting orders older than 7 years from all tables, including physically. Which plan is complete?

- A. Drop the table every year
- B. A one-time DELETE
- C. Disable time travel
- D. Scheduled DELETE by date, REORG PURGE where deletion vectors are on, and VACUUM (or Predictive Optimization) after retention

??? success "Answer"
    **D.** Delete, rewrite, then vacuum (Ch 15 §15.5).
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q14.** A join must treat NULL keys on both sides as equal. Which operator is used?

- A. `=`
- B. `LIKE`
- C. `IS DISTINCT FROM`
- D. `<=>` (null-safe equality)

??? success "Answer"
    **D.** `<=>` returns true for NULL <=> NULL (Ch 10 §10.2).
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q15.** Why is partitioning by a high-cardinality column like `user_id` harmful?

- A. It's not allowed by Delta
- B. It disables Photon
- C. It prevents time travel
- D. It creates huge numbers of tiny files and partitions, slowing metadata operations and scans

??? success "Answer"
    **D.** Over-partitioning causes the small-file problem (Ch 13 §13.4).
</div>

<div class="mcq" data-answer="B,D" data-section="2" markdown>
**Q16.** Which TWO are valid ways to read a Kafka topic incrementally on Databricks? (Choose two.)

- A. `read_files` pointing at the broker
- B. `spark.readStream.format('kafka')`
- C. `COPY INTO` from the topic
- D. `read_kafka` in a streaming table

??? success "Answer"
    **B and D.** Kafka is read with the Structured Streaming Kafka source or SQL `read_kafka` (Ch 8 §8.2).
</div>

<div class="mcq" data-answer="A" data-section="6" markdown>
**Q17.** Which data is still personal data under GDPR?

- A. Pseudonymized data (tokens re-identifiable with a key or mapping)
- B. Aggregated counts over large groups
- C. Properly anonymized data
- D. Random synthetic data

??? success "Answer"
    **A.** Pseudonymization reduces risk but doesn't remove personal-data status (Ch 15 §15.3).
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q18.** Outside a pipeline, which Delta feature rejects writes that contain negative quantities?

- A. `ALTER TABLE … ADD CONSTRAINT qty_ok CHECK (quantity >= 0)`
- B. A column comment
- C. A PRIMARY KEY with RELY
- D. A tag `qty = positive`

??? success "Answer"
    **A.** CHECK constraints are enforced on write (Ch 11, Ch 19).
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q19.** With Lakeflow Connect database CDC, what does the **ingestion gateway** do?

- A. Runs continuously to extract snapshots and change logs from the source database into staging
- B. Runs SQL alerts
- C. Shares tables with partners
- D. Serves dashboards

??? success "Answer"
    **A.** The gateway extracts; the ingestion pipeline applies changes to the destination tables (Ch 8 §8.5).
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q20.** A production job deployed by a bundle was changed in the UI. What happens at the next bundle deploy?

- A. The UI change is overwritten by the bundle definition
- B. The job is deleted
- C. The UI change is merged into the YAML
- D. The deploy fails

??? success "Answer"
    **A.** The bundle is the source of truth (Ch 18 §18.3).
</div>

<div class="mcq" data-answer="C" data-section="2" markdown>
**Q21.** One share must return different rows to each recipient. What is used?

- A. A separate share per row
- B. Clean Rooms
- C. A dynamic view in the share using `CURRENT_RECIPIENT()` properties
- D. A row filter based on `current_user()`

??? success "Answer"
    **C.** Recipient properties with CURRENT_RECIPIENT() filter shared views per recipient (Ch 9 §9.1).
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q22.** One query must return totals by (region, product), by region, and a grand total. What is the most direct SQL?

- A. `PIVOT`
- B. `GROUP BY ROLLUP(region, product)`
- C. Three queries with UNION ALL
- D. `GROUP BY region, product` with a window

??? success "Answer"
    **B.** ROLLUP produces hierarchical subtotals and a grand total (Ch 10 §10.3).
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q23.** What is the default retention for files removed from a Delta table before VACUUM can delete them?

- A. 24 hours
- B. 30 days
- C. 1 year
- D. 7 days

??? success "Answer"
    **D.** `delta.deletedFileRetentionDuration` defaults to 7 days; log retention to 30 days (Ch 13 §13.8).
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q24.** Fixed-width text files must be ingested incrementally. What is a sound approach?

- A. `read_files` with `format = 'parquet'`
- B. Auto Loader with `format text`, then `substring` (or a parsing UDF) per field position
- C. OpenSharing
- D. Lakehouse Federation

??? success "Answer"
    **B.** Read lines as text incrementally, then slice by position (Ch 8 §8.1).
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q25.** How do you extract the string field `city` from a VARIANT column `payload` at path `address.city`?

- A. `payload['city']`
- B. `get_json_object(payload, 'city')`
- C. `payload:address.city::string`
- D. `payload.address.city`

??? success "Answer"
    **C.** VARIANT uses the `:` path syntax with a cast (Ch 10 §10.4).
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q26.** A team wants to be told automatically when a job run takes much longer than usual, without waiting for it to fail. What should be configured?

- A. Retries
- B. A cluster policy
- C. A larger cluster
- D. A health rule on run duration with a notification

??? success "Answer"
    **D.** Job health rules notify when duration thresholds are exceeded (Ch 5 §5.8, Ch 12 §12.5).
</div>

<div class="mcq" data-answer="A,D" data-section="5" markdown>
**Q27.** Which TWO actions does Adaptive Query Execution take at runtime? (Choose two.)

- A. Coalescing small shuffle partitions
- B. Running VACUUM
- C. Choosing liquid clustering keys
- D. Switching a sort-merge join to a broadcast join when a side is small

??? success "Answer"
    **A and D.** AQE also splits skewed join partitions (Ch 14 §14.5).
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q28.** A CDC source only delivers full daily snapshots of a table, with no change records. Which AUTO CDC API fits?

- A. `readChangeFeed`
- B. `MERGE` with `whenNotMatchedBySourceDelete` only
- C. `create_auto_cdc_from_snapshot_flow`
- D. `create_auto_cdc_flow`

??? success "Answer"
    **C.** Snapshot CDC compares snapshots to derive changes (Ch 4 §4.6).
</div>

<div class="mcq" data-answer="D" data-section="9" markdown>
**Q29.** Which column definition generates surrogate keys automatically?

- A. `id BIGINT DEFAULT uuid()`
- B. `id BIGINT PRIMARY KEY` alone
- C. `id BIGINT CHECK (id > 0)`
- D. `id BIGINT GENERATED ALWAYS AS IDENTITY`

??? success "Answer"
    **D.** Identity columns generate unique values (Ch 19 §19.2).
</div>

<div class="mcq" data-answer="D" data-section="6" markdown>
**Q30.** An on-call group must be able to run and cancel a production job, but not edit it. Which permission?

- A. CAN MANAGE
- B. IS OWNER
- C. CAN VIEW
- D. CAN MANAGE RUN

??? success "Answer"
    **D.** CAN MANAGE RUN allows run control without edits (Ch 15 §15.1).
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q31.** A declarative pipeline fails to start after a teammate added `pandas==1.5.3` to its environment, while the runtime ships pandas 2.x and another library needs pandas>=2. What is the root cause and fix?

- A. The pipeline needs a bigger driver
- B. Photon doesn't support pandas; disable Photon
- C. A dependency version conflict; remove or align the pin with the runtime and other libraries
- D. A network error; retry

??? success "Answer"
    **C.** Conflicting pins are a classic install failure; align versions (Ch 1 §1.6).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q32.** A grouped transformation must run custom pandas code per `store_id` group and return a DataFrame of a new schema. Which API fits?

- A. `mapInArrow` without grouping
- B. `groupBy('store_id').applyInPandas(func, schema)`
- C. A scalar Python UDF
- D. A SQL UDF

??? success "Answer"
    **B.** applyInPandas runs a pandas function per group (Ch 2).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q33.** An Auto Loader stream has new columns appearing occasionally. The team wants the stream to never fail, and unexpected fields captured for later review without changing the schema. Which setting fits?

- A. `failOnNewColumns`
- B. `cloudFiles.schemaEvolutionMode = rescue`
- C. `addNewColumns`
- D. `cloudFiles.inferColumnTypes = false`

??? success "Answer"
    **B.** rescue mode keeps the schema and puts unknown fields in `_rescued_data` (Ch 3 §3.3).
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q34.** In a bundle, which file declares targets, variables and which resource YAML files to include?

- A. `pyproject.toml`
- B. `conftest.py`
- C. `databricks.yml` at the bundle root
- D. `requirements.txt`

??? success "Answer"
    **C.** databricks.yml is the bundle's root configuration (Ch 1 §1.1–1.2).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q35.** Which CLI command triggers an existing job and waits for it to finish?

- A. `databricks jobs run-now <job_id>`
- B. `databricks bundle validate`
- C. `databricks clusters start`
- D. `databricks fs ls`

??? success "Answer"
    **A.** run-now starts the job (and waits by default) (Ch 5 §5.4).
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q36.** A query profile shows that the scan reads 98% of files, though the WHERE clause filters on `country`, the 60th column of the table. What is likely?

- A. The disk cache is cold
- B. AQE is off
- C. Statistics are only collected for the first 32 columns by default, so `country` can't be used for skipping
- D. Photon is disabled

??? success "Answer"
    **C.** Move the column into the stats columns or cluster by it (Ch 14 §14.3).
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q37.** Thousands of product descriptions need sentiment labels in a batch pipeline with the least custom code. Which option fits?

- A. A Python loop calling an external API row by row
- B. `ai_mask`
- C. `ai_analyze_sentiment(description)` or `ai_query` in SQL
- D. A CHECK constraint

??? success "Answer"
    **C.** Task-specific AI functions and ai_query run inference in SQL at scale (Ch 10 §10.5).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q38.** Which statement about Unity Catalog Python UDFs (`CREATE FUNCTION … LANGUAGE PYTHON`) is correct?

- A. They can't be used in SQL
- B. They're session-scoped and disappear when the notebook detaches
- C. They can only return strings
- D. They're governed UC objects, called with EXECUTE privileges, and run in an isolated environment

??? success "Answer"
    **D.** UC functions are persistent, governed and callable from SQL (Ch 2).
</div>

<div class="mcq" data-answer="C" data-section="5" markdown>
**Q39.** Changing a liquid-clustered table's keys with `ALTER TABLE … CLUSTER BY (new_col)` does what to existing files?

- A. Converts the table to partitioned
- B. Rewrites them immediately
- C. Nothing immediately; later OPTIMIZE runs (or `OPTIMIZE FULL`) recluster
- D. Drops them

??? success "Answer"
    **C.** Key changes are metadata-only (Ch 13 §13.2).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q40.** In a declarative pipeline, a streaming table's upstream source files older than the retention period were deleted. What happens on a **full refresh** of that table?

- A. Nothing changes
- B. Full refresh is blocked for streaming tables
- C. The deleted data is restored from the checkpoint
- D. The table is rebuilt only from files that still exist, so the deleted data is lost from it

??? success "Answer"
    **D.** Full refresh reprocesses available input from scratch (Ch 3 §3.4).
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q41.** A downstream task needs the row count computed by an upstream notebook task in the same job run. How is it passed?

- A. An environment variable
- B. A global temp view
- C. A widget default value
- D. `dbutils.jobs.taskValues.set('rows', n)` upstream, read with `{{tasks.<key>.values.rows}}` or `taskValues.get`

??? success "Answer"
    **D.** Task values pass small values between tasks (Ch 5 §5.3).
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q42.** Which privilege lets a user query tables in a foreign catalog created through Lakehouse Federation?

- A. `USE CONNECTION` only
- B. `USE CATALOG`, `USE SCHEMA` and `SELECT` on the foreign catalog objects
- C. Workspace admin
- D. `CREATE CONNECTION`

??? success "Answer"
    **B.** Foreign catalogs are governed like other UC catalogs (Ch 9 §9.4).
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q43.** Tasks fail with `ExecutorLostFailure … exceeding memory limits`. What is the likely cause?

- A. A VACUUMed file
- B. A schema mismatch
- C. A permissions error
- D. Executor out-of-memory, often from large partitions or skew

??? success "Answer"
    **D.** Executors killed for memory = OOM (Ch 17 §17.2).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q44.** Which reason favours Spark Structured Streaming in a job over a declarative pipeline?

- A. You want built-in expectations
- B. You need fine-grained custom logic such as `transformWithState` or custom sinks that the pipeline abstractions don't cover
- C. You want automatic MV refresh
- D. You want automatic dependency management between tables

??? success "Answer"
    **B.** Pipelines handle orchestration and quality; Structured Streaming gives full control (Ch 3 §3.6).
</div>

<div class="mcq" data-answer="A" data-section="9" markdown>
**Q45.** Spark and an external Iceberg engine must both **write** a UC table. Which table type fits?

- A. Managed Iceberg table
- B. Delta with UniForm
- C. External CSV table
- D. Materialized view

??? success "Answer"
    **A.** UniForm gives Iceberg reads; managed Iceberg supports external writes via the Iceberg REST catalog (Ch 19 §19.1).
</div>

<div class="mcq" data-answer="A" data-section="5" markdown>
**Q46.** A query joins a large fact with a 5 MB dimension, but EXPLAIN shows SortMergeJoin because statistics overestimate the dimension. What is the quickest fix?

- A. A `BROADCAST` hint on the dimension (or rely on AQE converting at runtime)
- B. Partition the fact table
- C. Increase shuffle partitions
- D. Disable AQE

??? success "Answer"
    **A.** Broadcast avoids shuffling the fact (Ch 14 §14.4).
</div>

<div class="mcq" data-answer="B" data-section="5" markdown>
**Q47.** Which plan operator indicates a missing equality join condition?

- A. `BroadcastHashJoin`
- B. `BroadcastNestedLoopJoin` or `CartesianProduct`
- C. `HashAggregate`
- D. `SortMergeJoin`

??? success "Answer"
    **B.** Non-equi or missing conditions fall back to nested loop or cartesian (Ch 14 §14.4).
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q48.** Which query reads a pipeline's event log in SQL?

- A. `SELECT * FROM system.billing.usage`
- B. `SHOW GRANTS ON PIPELINE`
- C. `DESCRIBE HISTORY pipeline`
- D. `SELECT * FROM event_log(TABLE(my_catalog.my_schema.my_streaming_table))` (or the pipeline ID)

??? success "Answer"
    **D.** event_log() exposes pipeline events (Ch 12 §12.3).
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q49.** On serverless compute, where do you investigate a slow query?

- A. The Spark UI of the serverless cluster
- B. The query profile in query history
- C. Cluster event log
- D. Init script logs

??? success "Answer"
    **B.** Serverless has no classic Spark UI; use the query profile (Ch 17 §17.1).
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q50.** A latency-sensitive serverless job must start and run as fast as possible, cost being secondary. Which setting fits?

- A. Standard performance mode
- B. Performance-optimized mode (`performance_target`)
- C. More retries
- D. High concurrency cluster

??? success "Answer"
    **B.** Performance-optimized serverless favours fast startup and execution (Ch 5 §5.7).
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q51.** Integration tests for a pipeline should run in CI against a real workspace. What is the recommended approach?

- A. Deploy the bundle to a staging target and run a job that executes the tests on test data
- B. Run them only in a developer's notebook
- C. Skip integration tests if unit tests pass
- D. Run them against production tables

??? success "Answer"
    **A.** Integration tests run in a non-prod target with test data (Ch 6, Ch 18 §18.5).
</div>

<div class="mcq" data-answer="D" data-section="5" markdown>
**Q52.** In a CDF result, which `_change_type` value holds a row's values **before** an update?

- A. `delete`
- B. `update_postimage`
- C. `insert`
- D. `update_preimage`

??? success "Answer"
    **D.** Pre-image = before, post-image = after (Ch 13 §13.7).
</div>

<div class="mcq" data-answer="C" data-section="4" markdown>
**Q53.** Which states can a SQL alert evaluation end in?

- A. PENDING, RUNNING, SUCCESS
- B. GREEN, AMBER, RED
- C. OK, TRIGGERED, ERROR
- D. QUEUED, BLOCKED

??? success "Answer"
    **C.** Alerts report OK, TRIGGERED or ERROR (Ch 12 §12.4).
</div>

<div class="mcq" data-answer="A" data-section="9" markdown>
**Q54.** How do you query the measure `revenue` from a metric view `gold.sales_metrics` by month?

- A. `SELECT order_month, MEASURE(revenue) FROM gold.sales_metrics GROUP BY ALL`
- B. `REFRESH METRIC VIEW`
- C. `SELECT * FROM table_changes('gold.sales_metrics', 1)`
- D. `SELECT order_month, SUM(revenue) FROM gold.sales_metrics`

??? success "Answer"
    **A.** Measures are evaluated with MEASURE() (Ch 19 §19.4).
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q55.** Which system table helps find the slowest SQL statements on a warehouse and who ran them?

- A. `information_schema.columns`
- B. `system.billing.list_prices`
- C. `system.storage.predictive_optimization_operations_history`
- D. `system.query.history`

??? success "Answer"
    **D.** Query history records duration, user, warehouse and status (Ch 12 §12.1).
</div>

<div class="mcq" data-answer="D" data-section="7" markdown>
**Q56.** Which query lists all columns tagged `pii` across a catalog?

- A. `system.billing.usage`
- B. `SHOW TBLPROPERTIES`
- C. `DESCRIBE HISTORY`
- D. `SELECT * FROM <catalog>.information_schema.column_tags WHERE tag_name = 'pii'`

??? success "Answer"
    **D.** Tags are exposed in information_schema (Ch 16 §16.1).
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q57.** Which identity should production jobs deployed by a bundle run as?

- A. A shared admin user
- B. Any user with CAN VIEW
- C. The developer who wrote the code
- D. A service principal set with `run_as` in the prod target

??? success "Answer"
    **D.** Service principals decouple runs from people (Ch 18 §18.2).
</div>

<div class="mcq" data-answer="A,C" data-section="5" markdown>
**Q58.** Which TWO are true of deletion vectors? (Choose two.)

- A. They make small deletes and updates cheaper by marking rows instead of rewriting files
- B. They replace the transaction log
- C. Physical removal of deleted rows needs a file rewrite and VACUUM
- D. They make reads faster than without them in all cases

??? success "Answer"
    **A and C.** DVs are merge-on-read; physical removal needs rewrite + VACUUM (Ch 13 §13.3).
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q59.** A production job runs notebooks from Git with `git_source`. Which reference guarantees only released code runs?

- A. A developer's Git folder
- B. A feature branch
- C. A tag or commit
- D. The `main` branch

??? success "Answer"
    **C.** Tags and commits are immutable (Ch 18 §18.4).
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q60.** Security wants a list of who changed permissions on any table last week. Which source fits?

- A. `system.billing.usage`
- B. `system.compute.node_timeline`
- C. The Spark UI
- D. `system.access.audit` filtered on Unity Catalog permission-change actions

??? success "Answer"
    **D.** Audit logs record governance actions (Ch 12 §12.1).
</div>

</div>

## After the mock

- Compare your per-section scores with Mock exam 1. A section that's weak in both needs another full read.
- Re-read the [cheat sheet](cheat-sheet.md) and the [exam-day page](exam-day.md) the day before the exam.

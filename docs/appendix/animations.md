---
chapter: "Appendix"
---
# Animation gallery

Every animated diagram and interactive playground in the book, in one place: 38 animations and 3 playgrounds. In an animation, use **Next ▶ / ◀ Back** or the arrow keys, or **▶ Play** to run it automatically. Each chapter also ends with a **worked scenario** you can step through.

## Interactive playgrounds

Change the inputs and watch the result update.

| Playground | What you can try | Chapter |
|---|---|---|
| [AUTO CDC playground: SCD Type 1 vs Type 2](../assets/animations/scd2-playground.html) | An interactive playground where you send change events, including late ones, and watch SCD1 and SCD2 targets update | [4](../chapters/04-auto-cdc-scd.md) |
| [Window function playground](../assets/animations/window-frames.html) | An interactive table where you pick a window function and frame, and click a row to see the rows its frame covers | [10](../chapters/10-data-manipulation.md) |
| [Row filters and column masks: who sees what](../assets/animations/masks-viewer.html) | An interactive table showing what three users see with a row filter and a column mask switched on or off | [15](../chapters/15-security.md) |

## Step-through animations

| Animation | What it shows | Chapter |
|---|---|---|
| [Delta transaction log](../assets/animations/delta-log.html) | Commits, copy-on-write, optimistic concurrency, checkpoints, time travel, deletion vectors and VACUUM | [0](../chapters/00-foundations.md) |
| [How Spark runs a query](../assets/animations/spark-execution.html) | A query becoming a job, stages and tasks, a shuffle between stages, and a collect() that overloads the driver | [0](../chapters/00-foundations.md) |
| [Rows moving through bronze, silver and gold](../assets/animations/medallion.html) | Sample rows landing in bronze, being cleaned and deduplicated into silver with bad rows quarantined, and aggregated into gold | [0](../chapters/00-foundations.md) |
| [The bundle deploy loop](../assets/animations/bundle-deploy.html) | Validate, deploy and run against a dev target, then deploy to prod as a service principal, then destroy | [1](../chapters/01-bundles-dependencies.md) |
| [How a wheel reaches compute](../assets/animations/library-install.html) | A wheel built, uploaded and installed on classic compute, serverless environments and with %pip, plus the common failures | [1](../chapters/01-bundles-dependencies.md) |
| [Row UDF vs pandas UDF](../assets/animations/udf-arrow.html) | Rows crossing to Python one at a time for a row UDF, compared with Arrow batches for a pandas UDF | [2](../chapters/02-udfs.md) |
| [Auto Loader](../assets/animations/autoloader.html) | File discovery, schema inference, schema evolution modes, rescued data | [3](../chapters/03-pipelines-autoloader.md) |
| [Pipeline refresh](../assets/animations/pipeline-refresh.html) | Incremental updates, streaming tables vs MVs, full refresh risks | [3](../chapters/03-pipelines-autoloader.md) |
| [Pipeline modes and refreshes](../assets/animations/pipeline-modes.html) | Triggered vs continuous, development vs production mode, validate, and why a full refresh can lose data | [3](../chapters/03-pipelines-autoloader.md) |
| [AUTO CDC and SCD](../assets/animations/auto-cdc.html) | Out-of-order events, deletes, SCD1 vs SCD2 history | [4](../chapters/04-auto-cdc-scd.md) |
| [Job control flow](../assets/animations/job-control-flow.html) | If/else, For each, Run if, failures and repair | [5](../chapters/05-lakeflow-jobs.md) |
| [Job parameters and task values](../assets/animations/task-values.html) | Job parameters reaching tasks, one task setting a task value, a later task reading it, and an If/else branch using it | [5](../chapters/05-lakeflow-jobs.md) |
| [Comparing DataFrames in tests](../assets/animations/df-testing.html) | A test failing on row order and floating-point noise, then passing with assertDataFrameEqual and a tolerance | [6](../chapters/06-testing.md) |
| [Watermarks](../assets/animations/watermark.html) | Event-time windows, late data, state cleanup, output modes | [7](../chapters/07-stateful-streaming.md) |
| [A stream-stream join and its state](../assets/animations/stream-join-state.html) | Impressions and clicks buffered in the state store, matched within a time bound, and evicted by the watermark | [7](../chapters/07-stateful-streaming.md) |
| [What a checkpoint does after a crash](../assets/animations/checkpoint-restart.html) | Offsets, commits and state written per batch, a crash mid-batch, and an exactly-once restart into a Delta sink | [7](../chapters/07-stateful-streaming.md) |
| [Choosing an ingestion path](../assets/animations/ingest-paths.html) | Auto Loader, COPY INTO, Kafka, Lakeflow Connect and Zerobus side by side, with the question that picks each one | [8](../chapters/08-ingestion.md) |
| [How a share reaches a recipient](../assets/animations/sharing-flow.html) | A provider creating a share with history, granting it to a recipient, and the recipient mounting it as a catalog | [9](../chapters/09-sharing-federation.md) |
| [Federation and pushdown](../assets/animations/federation-pushdown.html) | A federated query sending filters to PostgreSQL, getting back only matching rows, and joining them with a Delta table | [9](../chapters/09-sharing-federation.md) |
| [Parsing JSON with VARIANT](../assets/animations/variant-parse.html) | Raw JSON stored as VARIANT, fields read with path syntax and casts, and shredding for faster reads | [10](../chapters/10-data-manipulation.md) |
| [Expectations: warn, drop, fail](../assets/animations/expectations.html) | Four rows meeting warn, drop and fail expectations, a NULL counting as a failure, and the event log counts | [11](../chapters/11-data-quality.md) |
| [The quarantine pattern](../assets/animations/quarantine.html) | One rules dictionary driving both the clean table and the quarantine table | [11](../chapters/11-data-quality.md) |
| [Cost per job from system tables](../assets/animations/system-tables-cost.html) | Billing usage joined to list prices and job names to get cost per job | [12](../chapters/12-monitoring.md) |
| [An SQL alert's life cycle](../assets/animations/sql-alert.html) | An alert moving from OK to TRIGGERED, notifying, and returning to OK | [12](../chapters/12-monitoring.md) |
| [Clustering](../assets/animations/clustering.html) | Partitioning vs Z-order vs liquid clustering and data skipping | [13](../chapters/13-delta-optimization.md) |
| [Deletion vectors](../assets/animations/deletion-vectors.html) | A delete rewriting a whole file without deletion vectors, compared with a small bitmap with them, and later compaction | [13](../chapters/13-delta-optimization.md) |
| [Change Data Feed](../assets/animations/change-data-feed.html) | An insert, update and delete producing insert, preimage, postimage and delete rows in the change feed | [13](../chapters/13-delta-optimization.md) |
| [VACUUM and time travel](../assets/animations/vacuum-timetravel.html) | Versions over time, tombstoned files, VACUUM removing them after 7 days, and time travel failing afterwards | [13](../chapters/13-delta-optimization.md) |
| [Joins and skew](../assets/animations/joins.html) | Sort-merge vs broadcast joins, skew, AQE | [14](../chapters/14-query-tuning.md) |
| [Adaptive Query Execution](../assets/animations/aqe.html) | AQE coalescing small shuffle partitions, switching to a broadcast join, and splitting a skewed partition | [14](../chapters/14-query-tuning.md) |
| [Spill](../assets/animations/spill.html) | A task's partition outgrowing its memory, spilling to disk, how it shows in the Spark UI, and the fixes | [14](../chapters/14-query-tuning.md) |
| [Right to erasure on Delta tables](../assets/animations/erasure.html) | Finding a customer's data, deleting it, purging deletion vectors, vacuuming, and handling streaming readers | [15](../chapters/15-security.md) |
| [Permission inheritance](../assets/animations/uc-permissions.html) | USE CATALOG / USE SCHEMA / SELECT, inheritance, no deny | [16](../chapters/16-governance.md) |
| [Tags and comments](../assets/animations/tags.html) | Tags and comments set at catalog, table and column level, found through information_schema and used by policies | [16](../chapters/16-governance.md) |
| [Diagnosing a failed run](../assets/animations/oom-diagnosis.html) | An out-of-memory failure traced through the stages tab, task metrics and the query plan to a skewed join key | [17](../chapters/17-debugging.md) |
| [CI/CD with bundles](../assets/animations/ci-cd.html) | A pull request running tests and a staging deploy, then a merge deploying to prod as a service principal | [18](../chapters/18-deployment.md) |
| [A star schema on the lakehouse](../assets/animations/star-schema.html) | A fact table with date, product and SCD2 store dimensions, informational keys with RELY, and clustering | [19](../chapters/19-data-modeling.md) |
| [How a materialized view refreshes](../assets/animations/mv-refresh.html) | A new row arriving and an incremental refresh recomputing only the affected group | [19](../chapters/19-data-modeling.md) |

<iframe class="anim-frame tall" src="../../assets/animations/joins.html" title="Joins and skew animation" loading="lazy"></iframe>
<div class="anim-print-note">The animations and playgrounds work in the online version of the book.</div>

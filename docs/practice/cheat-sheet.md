---
chapter: "Practice"
---
# Cheat sheet

Everything that most often decides an answer, one section of the exam per block. Read it the evening before and the morning of the exam. Each line points to the chapter that explains it.

## 1 · Developing code (23%)

| Topic | Remember |
|---|---|
| Bundles | `databricks.yml` + `resources/*.yml` + `src/` package + `tests/`. `validate → deploy → run`. Targets carry workspace, variables, `run_as`, permissions. ([Ch 1](../chapters/01-bundles-dependencies.md)) |
| Dependencies | Serverless: environment spec (no init scripts). Pin versions. Conflicts with runtime-provided libraries are the classic failure. |
| UDFs | Built-in > SQL UDF > pandas UDF (Arrow) > Python UDF. UC functions: `CREATE FUNCTION`, governed, need `EXECUTE`. `applyInPandas` per group. ([Ch 2](../chapters/02-udfs.md)) |
| Auto Loader | `cloudFiles`, schema location, `addNewColumns` (fail once, then continue), `rescue` (never fail, `_rescued_data`), `failOnNewColumns`, `none`. File events/notifications for scale. ([Ch 3](../chapters/03-pipelines-autoloader.md)) |
| ST vs MV | Streaming table = append-only incremental input, low latency. MV = correct result of a query, handles updates/deletes, refreshed (incrementally if possible). |
| Pipelines vs Structured Streaming | Pipelines: dependencies, expectations, managed infra. Structured Streaming: custom logic, `transformWithState`, any sink. |
| AUTO CDC | `dp.create_auto_cdc_flow(target, source, keys, sequence_by, apply_as_deletes, stored_as_scd_type, track_history_column_list/except_column_list)`. Snapshot version: `create_auto_cdc_from_snapshot_flow`. SCD2 current row: `__END_AT IS NULL`. ([Ch 4](../chapters/04-auto-cdc-scd.md)) |
| Jobs | Task values `dbutils.jobs.taskValues.set/get`, `{{tasks.x.values.y}}`, `{{job.parameters.p}}`. If/else condition task, For each with `concurrency`. Run if: All succeeded / At least one failed / All done … ([Ch 5](../chapters/05-lakeflow-jobs.md)) |
| Compute | Serverless standard vs performance-optimized; high memory for OOM; retries for transient errors; timeouts and health rules. |
| Testing | Pure transforms, small DataFrames, `assertDataFrameEqual`/`assertSchemaEqual`, Databricks Connect, integration tests in staging. ([Ch 6](../chapters/06-testing.md)) |
| Streaming state | Watermark = max event time − delay, applied next batch. Append emits final windows once; update emits changed rows; complete rewrites all. Stream-stream joins need watermarks + time bounds. `foreachBatch` + `txnAppId`/`txnVersion` for idempotency. Changing stateful logic can break the checkpoint. ([Ch 7](../chapters/07-stateful-streaming.md)) |

## 2 · Ingestion (12%)

| Topic | Remember |
|---|---|
| Files | Auto Loader (streaming, scale), `read_files` (SQL, also in STs), `COPY INTO` (idempotent batch, smaller scale). Fixed-width: read as text, slice. ([Ch 8](../chapters/08-ingestion.md)) |
| Message buses | `readStream.format("kafka")` / `read_kafka`; Kinesis, Event Hubs (Kafka API), Pub/Sub connectors. Value is binary: cast and parse. |
| CDC targets | AUTO CDC / MERGE into Delta; managed Iceberg for multi-engine writes; UniForm for Iceberg reads. |
| Lakeflow Connect | Database CDC = ingestion **gateway** (extract) + ingestion **pipeline** (apply). SaaS connectors without a gateway. |
| OpenSharing | D2D (UC to UC, no token) vs D2O (credential file, any client). `WITH HISTORY` for time travel/streaming. `CURRENT_RECIPIENT()` in shared views. Read-only for recipients. ([Ch 9](../chapters/09-sharing-federation.md)) |
| Clean Rooms | Joint analysis without exposing raw data; approved notebooks. |
| Federation | Connection (credentials) + foreign catalog; governed with UC privileges; query federation pushes down to the source. |

## 3 · Manipulation (12%)

| Topic | Remember |
|---|---|
| Windows | ORDER BY without frame = RANGE to current row (peers included). Use ROWS for running totals. `QUALIFY` filters windows. LAG back, LEAD forward. ([Ch 10](../chapters/10-data-manipulation.md)) |
| Joins | Anti join for "not in" (NOT IN breaks with NULLs). `<=>` null-safe. Semi join = exists. |
| Aggregation | GROUPING SETS / ROLLUP (hierarchy) / CUBE (all combos). HOFs: `transform`, `filter`, `aggregate`, `exists`. |
| VARIANT | `parse_json`, `col:path.field::type`, `variant_get`, `schema_of_variant`, shredding for speed. |
| AI functions | `ai_query(endpoint, …)`, `ai_classify`, `ai_extract`, `ai_analyze_sentiment`, `ai_mask`. Batch inference in pipelines. |
| Quality | `expect` (keep, record) / `expect_or_drop` / `expect_or_fail`; `expect_all*` for dicts. Quarantine = NOT(rules), NULL-safe. Delta CHECK and NOT NULL enforced. ([Ch 11](../chapters/11-data-quality.md)) |

## 4 · Monitoring (10%)

| Topic | Remember |
|---|---|
| System tables | `billing.usage` (+ `list_prices`) for cost, `access.audit`, `query.history`, `lakeflow.job_run_timeline`/`job_task_run_timeline`, `compute.*`, `access.table_lineage`. ([Ch 12](../chapters/12-monitoring.md)) |
| APIs | Jobs API 2.2 `runs/get`, `runs/list`; CLI `databricks jobs get-run`; SDK `w.jobs.get_run`, wait helpers. Life-cycle vs result state. |
| Event log | `event_log(TABLE(...))` or pipeline ID; `flow_progress` (rows, expectations), `update_progress`, errors, `user_action`. |
| Alerts | SQL query + condition + schedule; states OK / TRIGGERED / ERROR; alerts as job tasks for branching; anomaly detection and data profiling for tables. |
| Jobs UI | Queue vs setup vs execution duration; matrix view; health rules on duration and streaming backlog. |

## 5 · Cost and performance (15%)

| Topic | Remember |
|---|---|
| Managed + PO | Predictive Optimization = OPTIMIZE, VACUUM, ANALYZE automatically on UC **managed** tables. ([Ch 13](../chapters/13-delta-optimization.md)) |
| Liquid | `CLUSTER BY` ≤ 4 keys, incremental OPTIMIZE, key change is metadata-only (`OPTIMIZE FULL` to recluster), not with partitioning/ZORDER. `CLUSTER BY AUTO` needs PO. |
| Deletion vectors | Cheap updates/deletes (merge-on-read); purge = `REORG … APPLY (PURGE)` + VACUUM. Row-level concurrency with liquid. |
| Partitioning | Only huge tables, low-cardinality column, ≥1 GB per partition. |
| Disk cache | Automatic, local SSD, consistent. `cache()` = manual, memory, can be stale. |
| CDF | `delta.enableChangeDataFeed`; `table_changes`, `readChangeFeed`; `_change_type` insert / update_preimage / update_postimage / delete; only from enablement; subject to VACUUM. |
| Files | Optimized writes, auto compaction, `delta.targetFileSize`. VACUUM 7 days (`deletedFileRetentionDuration`), log 30 days. |
| Tuning | Profile first. Skipping needs stats (first 32 cols) + clustering + no function on the column. Broadcast small sides. Skew = max ≫ median → broadcast / AQE skew join / filter hot keys / salt. Spill = partitions too big → more partitions, fewer columns, more memory. AQE: coalesce, broadcast switch, skew split. Python UDFs and `collect()` are slow. ([Ch 14](../chapters/14-query-tuning.md)) |

## 6 · Security (8%)

| Topic | Remember |
|---|---|
| Privileges | Read = USE CATALOG + USE SCHEMA + SELECT. Groups, service principals, group owners. Jobs: CAN MANAGE RUN; warehouses: CAN USE. ([Ch 15](../chapters/15-security.md)) |
| Fine-grained | Dynamic view → row filter / column mask (UDF on the table) → ABAC policy on governed tags (catalog/schema, covers future tables, DBR 16.4+/serverless, needs MANAGE + EXECUTE). |
| Privacy | Pseudonymized = still personal data. Keyed hash with pepper in a secret; `aes_encrypt`; generalization for anonymization. |
| PII in pipelines | Restricted bronze → mask in silver (regex, `ai_mask`) in batch and streaming; expectations for leftover patterns. |
| Erasure | DELETE → REORG PURGE → VACUUM after retention; propagate downstream (CDF, `skipChangeCommits` + delete); deep clones too. |

## 7 · Governance (5%)

| Topic | Remember |
|---|---|
| Metadata | `COMMENT ON …`, `ALTER … SET TAGS`, governed tags, `information_schema.*_tags`, lineage system tables, BROWSE. ([Ch 16](../chapters/16-governance.md)) |
| Inheritance | Grants flow to current and future children. No deny; REVOKE on a child can't remove a parent grant. Views use owner's rights. |

## 8 · Debugging and deploying (10%)

| Topic | Remember |
|---|---|
| Where to look | Task output → driver logs → Spark UI (OOM, skew, lost executors) → event log (cluster) → query profile (SQL/serverless) → system tables (patterns). Log delivery to a volume. ([Ch 17](../chapters/17-debugging.md)) |
| Repair | Re-runs failed + dependent tasks, same run, current code, parameter overrides. Run now = new run of everything. |
| Bundles deploy | Dev mode: `[dev user]` prefix, paused schedules. Prod mode: stricter checks. `generate` + `deployment bind` to adopt. UI edits get overwritten. ([Ch 18](../chapters/18-deployment.md)) |
| CI/CD | Service principal; workload identity federation > OAuth M2M > PAT. Unit tests → validate → staging deploy + integration tests → prod. `git_source` pinned to tag/commit. |

## 9 · Modeling (5%)

| Topic | Remember |
|---|---|
| Layout | Liquid on filter keys; partition rarely; managed Iceberg vs UniForm. ([Ch 19](../chapters/19-data-modeling.md)) |
| Stars | Grain first; SCD2 dims; identity surrogate keys; PK/FK informational (RELY helps optimizer); NOT NULL/CHECK enforced. |
| MV vs metric view | MV = stored result at fixed grain. Metric view = YAML measures/dimensions, `MEASURE()`, correct ratios at any grain. |

## Renamed products

DLT → **Lakeflow Spark Declarative Pipelines** · APPLY CHANGES → **AUTO CDC** · Workflows → **Lakeflow Jobs** · Asset Bundles → **Declarative Automation Bundles** · Delta Sharing → **OpenSharing** · Lakehouse Monitoring → **data quality monitoring / data profiling**. More in the [glossary](../appendix/glossary.md).

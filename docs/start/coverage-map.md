---
chapter: Start here
---
# Objective coverage map

This page lists **every objective in the exam guide dated October 9, 2026**, in the guide's order, and shows where the book teaches it. The objectives are paraphrased. The guide itself uses bullets, so the numbers (1.1, 1.2 …) are the book's own, used throughout the chapters.

Tick an objective off once you can explain it out loud **and** answer its practice questions. Your ticks reset when you reload the page, so keep your own copy if you want to track them over time.

!!! success "Nothing is missing"
    9 sections, 45 objectives, all mapped. Section weights are the guide's.

## Section 1: Developing Code for Data Processing using Python and SQL (23%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 1.1 | Structure Python projects for Declarative Automation Bundles for modular development and CI/CD | [Ch 1 §1.2–1.4](../chapters/01-bundles-dependencies.md) | <input type="checkbox"> |
| 1.2 | Troubleshoot dependency conflicts and library install failures on serverless, pipelines and bundles | [Ch 1 §1.5–1.7](../chapters/01-bundles-dependencies.md#15-how-libraries-get-onto-compute) | <input type="checkbox"> |
| 1.3 | Build Python, Pandas and SQL UDFs, including Unity Catalog functions | [Ch 2](../chapters/02-udfs.md) | <input type="checkbox"> |
| 1.4 | Build production streaming pipelines with Lakeflow Pipelines and Auto Loader | [Ch 3 §3.1–3.4](../chapters/03-pipelines-autoloader.md) | <input type="checkbox"> |
| 1.5 | Automate ETL with Lakeflow Jobs through the UI, the REST API and the CLI | [Ch 5 §5.2–5.4](../chapters/05-lakeflow-jobs.md) | <input type="checkbox"> |
| 1.6 | Choose a streaming table or a materialized view based on latency, cost and refresh needs | [Ch 3 §3.5](../chapters/03-pipelines-autoloader.md#35-streaming-table-or-materialized-view) | <input type="checkbox"> |
| 1.7 | Implement CDC with the AUTO CDC APIs, including SCD Type 1 and Type 2 | [Ch 4](../chapters/04-auto-cdc-scd.md) | <input type="checkbox"> |
| 1.8 | Choose Spark Structured Streaming or Declarative Pipelines for scalable ETL | [Ch 3 §3.6](../chapters/03-pipelines-autoloader.md#36-structured-streaming-or-declarative-pipelines) | <input type="checkbox"> |
| 1.9 | Build Lakeflow Jobs with If/Else conditions and For Each loops | [Ch 5 §5.5–5.6](../chapters/05-lakeflow-jobs.md#55-control-flow-ifelse-conditions) | <input type="checkbox"> |
| 1.10 | Select compute and configuration: serverless environments, dependencies, performance mode, high memory, retries | [Ch 5 §5.7–5.8](../chapters/05-lakeflow-jobs.md#57-choosing-compute) | <input type="checkbox"> |
| 1.11 | Write unit and integration tests with DataFrame comparison helpers and testable transforms | [Ch 6](../chapters/06-testing.md) | <input type="checkbox"> |
| 1.12 | Apply stateful streaming: watermarks, output modes, `foreachBatch`, checkpoints | [Ch 7](../chapters/07-stateful-streaming.md) | <input type="checkbox"> |

## Section 2: Data Ingestion & Acquisition (12%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 2.1 | Ingest many formats from message buses and cloud storage | [Ch 8 §8.1–8.3](../chapters/08-ingestion.md) | <input type="checkbox"> |
| 2.2 | Configure incremental CDC pipelines into Delta or Iceberg targets | [Ch 8 §8.4](../chapters/08-ingestion.md#84-incremental-cdc-into-delta-or-iceberg) and [Ch 4](../chapters/04-auto-cdc-scd.md) | <input type="checkbox"> |
| 2.3 | Ingest CDC from relational databases with Lakeflow Connect | [Ch 8 §8.5](../chapters/08-ingestion.md#85-lakeflow-connect-database-cdc) | <input type="checkbox"> |
| 2.4 | Implement OpenSharing (Databricks-to-Databricks and Databricks-to-Open) and Clean Rooms | [Ch 9 §9.1–9.3](../chapters/09-sharing-federation.md) | <input type="checkbox"> |
| 2.5 | Configure Lakehouse Federation with governance and connection credentials | [Ch 9 §9.4](../chapters/09-sharing-federation.md#94-lakehouse-federation) | <input type="checkbox"> |

## Section 3: Data Manipulation (12%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 3.1 | Use window functions, joins and aggregations in Spark SQL and PySpark | [Ch 10 §10.1–10.3](../chapters/10-data-manipulation.md) | <input type="checkbox"> |
| 3.2 | Model and query semi-structured data with VARIANT | [Ch 10 §10.4](../chapters/10-data-manipulation.md#104-semi-structured-data-with-variant) | <input type="checkbox"> |
| 3.3 | Use AI functions such as `ai_query` for inference in pipelines | [Ch 10 §10.5](../chapters/10-data-manipulation.md#105-ai-functions-in-pipelines) | <input type="checkbox"> |
| 3.4 | Set data quality expectations to quarantine, drop or fail bad records | [Ch 11](../chapters/11-data-quality.md) | <input type="checkbox"> |

## Section 4: Monitoring and Alerting (10%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 4.1 | Use system tables for cost analysis, auditing and workload monitoring | [Ch 12 §12.1](../chapters/12-monitoring.md) | <input type="checkbox"> |
| 4.2 | Monitor jobs and pipelines with the REST API, CLI and SDK | [Ch 12 §12.2](../chapters/12-monitoring.md#122-monitoring-with-the-rest-api-cli-and-sdk) | <input type="checkbox"> |
| 4.3 | Use pipeline event logs to track pipeline health and data quality | [Ch 12 §12.3](../chapters/12-monitoring.md#123-pipeline-event-logs) | <input type="checkbox"> |
| 4.4 | Use alerts for governed metrics, data quality, usage and cost, warehouse health, security events, AI agent quality and job branching | [Ch 12 §12.4](../chapters/12-monitoring.md#124-alerts) | <input type="checkbox"> |
| 4.5 | Use the Jobs UI and Jobs API to track job status and performance | [Ch 12 §12.5](../chapters/12-monitoring.md#125-monitoring-jobs-in-the-ui-and-api) | <input type="checkbox"> |

## Section 5: Cost & Performance Optimization (15%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 5.1 | Explain how managed tables, Predictive Optimization and liquid clustering cut maintenance work | [Ch 13 §13.1–13.2](../chapters/13-delta-optimization.md) | <input type="checkbox"> |
| 5.2 | Pick a Delta optimization (deletion vectors, liquid clustering, CLUSTER BY AUTO) for an access pattern | [Ch 13 §13.3–13.5](../chapters/13-delta-optimization.md#133-deletion-vectors) | <input type="checkbox"> |
| 5.3 | Explain how the Delta (disk) cache speeds up repeated reads | [Ch 13 §13.6](../chapters/13-delta-optimization.md#136-the-disk-cache) | <input type="checkbox"> |
| 5.4 | Use Change Data Feed to expose row-level changes for incremental processing | [Ch 13 §13.7](../chapters/13-delta-optimization.md#137-change-data-feed) | <input type="checkbox"> |
| 5.5 | Use query profiles to find bottlenecks: data skipping, join strategy, shuffles | [Ch 14](../chapters/14-query-tuning.md) | <input type="checkbox"> |
| 5.6 | Compare liquid clustering with partitioning and Z-order | [Ch 13 §13.4](../chapters/13-delta-optimization.md#134-partitioning-z-order-and-liquid-clustering) | <input type="checkbox"> |

## Section 6: Ensuring Data Security and Compliance (8%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 6.1 | Apply least-privilege ACLs to Unity Catalog objects and workspace resources | [Ch 15 §15.1](../chapters/15-security.md) | <input type="checkbox"> |
| 6.2 | Enforce row filters and column masks with ABAC policies and governed tags | [Ch 15 §15.2](../chapters/15-security.md#152-row-filters-column-masks-and-abac) | <input type="checkbox"> |
| 6.3 | Anonymize and pseudonymize confidential data | [Ch 15 §15.3](../chapters/15-security.md#153-anonymization-and-pseudonymization) | <input type="checkbox"> |
| 6.4 | Build batch and streaming pipelines that detect and mask PII | [Ch 15 §15.4](../chapters/15-security.md#154-detecting-and-masking-pii-in-pipelines) | <input type="checkbox"> |
| 6.5 | Design purging for retention and erasure with Delta and Unity Catalog | [Ch 15 §15.5](../chapters/15-security.md#155-purging-retention-and-the-right-to-erasure) | <input type="checkbox"> |

## Section 7: Data Governance (5%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 7.1 | Add discoverability metadata with Unity Catalog tags and comments | [Ch 16 §16.1](../chapters/16-governance.md) | <input type="checkbox"> |
| 7.2 | Explain how Unity Catalog permissions inherit across catalogs, schemas and objects | [Ch 16 §16.2](../chapters/16-governance.md#162-how-permissions-inherit) | <input type="checkbox"> |

## Section 8: Debugging and Deploying (10%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 8.1 | Diagnose errors with the Spark UI, cluster logs, system tables and query profiles | [Ch 17 §17.1–17.4](../chapters/17-debugging.md) | <input type="checkbox"> |
| 8.2 | Fix failed job runs with repairs and parameter overrides | [Ch 17 §17.5](../chapters/17-debugging.md#175-repairing-failed-runs) | <input type="checkbox"> |
| 8.3 | Deploy resources with Declarative Automation Bundles | [Ch 18 §18.1–18.3](../chapters/18-deployment.md) | <input type="checkbox"> |
| 8.4 | Set up Git-based CI/CD with Git folders | [Ch 18 §18.4–18.5](../chapters/18-deployment.md#184-git-folders) | <input type="checkbox"> |

## Section 9: Data Modeling (5%)

| # | Objective (paraphrased) | Where it's taught | Done |
|---|---|---|---|
| 9.1 | Design scalable Delta or Iceberg layouts: partitioning, clustering, file sizing, compaction | [Ch 19 §19.1](../chapters/19-data-modeling.md) and [Ch 13](../chapters/13-delta-optimization.md) | <input type="checkbox"> |
| 9.2 | Design dimensional models with materialized views and Unity Catalog metric views | [Ch 19 §19.2–19.4](../chapters/19-data-modeling.md#192-dimensional-modeling-on-the-lakehouse) | <input type="checkbox"> |

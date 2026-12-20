---
chapter: "Appendix"
---
# Glossary

## Renamed products and features

The exam uses the current names. Older names still appear in blogs, courses and code.

| Current name (exam) | Older name | Notes |
|---|---|---|
| Lakeflow Spark Declarative Pipelines (Lakeflow Pipelines) | Delta Live Tables (DLT) | Python module `from pyspark import pipelines as dp` (was `import dlt`) |
| AUTO CDC (`dp.create_auto_cdc_flow`, `AUTO CDC INTO`) | APPLY CHANGES (`dlt.apply_changes`, `APPLY CHANGES INTO`) | Snapshot variant: `create_auto_cdc_from_snapshot_flow` |
| Lakeflow Jobs | Databricks Workflows / Jobs | Same Jobs API |
| Lakeflow Connect | Managed ingestion connectors | Database connectors use an ingestion gateway |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) | CLI still `databricks bundle …` |
| OpenSharing | Delta Sharing | D2D and D2O sharing |
| Data quality monitoring / data profiling | Lakehouse Monitoring | Profile and drift metrics tables, anomaly detection |
| Git folders | Repos | |
| Disk cache | Delta cache / DBIO cache | |
| `@dp.table`, `@dp.materialized_view`, `dp.create_streaming_table` | `@dlt.table`, `@dlt.view`, `dlt.create_streaming_table` | |

## Terms

| Term | Meaning | Chapter |
|---|---|---|
| ABAC | Attribute-based access control: policies that apply row filters or column masks to columns matching governed tags | [15](../chapters/15-security.md) |
| AQE | Adaptive Query Execution: runtime re-optimization at shuffle boundaries | [14](../chapters/14-query-tuning.md) |
| Auto Loader | Incremental file ingestion source `cloudFiles` | [3](../chapters/03-pipelines-autoloader.md) |
| Broadcast hash join | Join that copies the small side to every executor, no shuffle of the big side | [14](../chapters/14-query-tuning.md) |
| CDF | Change Data Feed: row-level change records for a Delta table | [13](../chapters/13-delta-optimization.md) |
| Checkpoint | Streaming progress and state location | [7](../chapters/07-stateful-streaming.md) |
| Clean Room | Privacy-safe environment for joint analysis across organizations | [9](../chapters/09-sharing-federation.md) |
| Deletion vector | Bitmap marking deleted rows in a file, avoiding a rewrite | [13](../chapters/13-delta-optimization.md) |
| Event log | Pipeline's record of updates, flows, expectations and errors | [12](../chapters/12-monitoring.md) |
| Expectation | Data quality rule in a pipeline: keep, drop or fail | [11](../chapters/11-data-quality.md) |
| Foreign catalog | UC catalog mirroring an external database through federation | [9](../chapters/09-sharing-federation.md) |
| Governed tag | Tag with controlled values and controlled assignment, usable by ABAC | [15](../chapters/15-security.md), [16](../chapters/16-governance.md) |
| Identity column | `GENERATED ALWAYS AS IDENTITY` surrogate key | [19](../chapters/19-data-modeling.md) |
| Liquid clustering | Incremental, flexible data layout by up to 4 keys | [13](../chapters/13-delta-optimization.md) |
| Materialized view | Stored, refreshed query result | [3](../chapters/03-pipelines-autoloader.md), [19](../chapters/19-data-modeling.md) |
| Metric view | UC view defining dimensions and measures in YAML, queried with `MEASURE()` | [19](../chapters/19-data-modeling.md) |
| Photon | Vectorized C++ query engine | [14](../chapters/14-query-tuning.md) |
| Predictive Optimization | Automatic OPTIMIZE, VACUUM and ANALYZE on managed tables | [13](../chapters/13-delta-optimization.md) |
| Repair run | Re-running failed and dependent tasks of a job run | [17](../chapters/17-debugging.md) |
| Salting | Spreading a hot key over random sub-keys to fix skew | [14](../chapters/14-query-tuning.md) |
| SCD 1 / 2 | Overwrite in place / keep history rows with validity intervals | [4](../chapters/04-auto-cdc-scd.md) |
| Service principal | Non-human identity for jobs and CI/CD | [15](../chapters/15-security.md), [18](../chapters/18-deployment.md) |
| Skew | Uneven data distribution making one task far slower | [14](../chapters/14-query-tuning.md) |
| Spill | Writing intermediate data to disk when it doesn't fit in memory | [14](../chapters/14-query-tuning.md) |
| Streaming table | Delta table fed incrementally by a streaming flow | [3](../chapters/03-pipelines-autoloader.md) |
| Task values | Small values passed between job tasks | [5](../chapters/05-lakeflow-jobs.md) |
| UniForm | Delta tables that also expose Iceberg metadata for readers | [8](../chapters/08-ingestion.md), [19](../chapters/19-data-modeling.md) |
| VARIANT | Binary type for semi-structured data | [10](../chapters/10-data-manipulation.md) |
| Watermark | Threshold for how late event-time data is accepted, used to drop state | [7](../chapters/07-stateful-streaming.md) |

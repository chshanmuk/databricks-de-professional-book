---
chapter: "Part 4 · Monitoring and alerting (10%)"
---
# 12. Monitoring and Alerting

<span class="obj">4.1</span> Use system tables for cost analysis, auditing and workload monitoring
<span class="obj">4.2</span> Monitor jobs and pipelines with the REST API, CLI and SDK
<span class="obj">4.3</span> Use pipeline event logs to track pipeline health and data quality
<span class="obj">4.4</span> Use alerts for governed metrics, data quality, usage and cost, warehouse health, security events, AI agent quality and job branching
<span class="obj">4.5</span> Use the Jobs UI and Jobs API to track job status and performance

Monitoring questions are practical: *"Which table tells you X?"*, *"Where do expectation metrics live?"*, *"How do you get alerted when Y?"*. This chapter is organised around those questions. This is also your strongest area from work (you've built an RCA alerting system), so focus on the **exact Databricks objects and names**.

---

## 12.1 System tables

System tables are Databricks-managed Delta tables in the **`system` catalog**, holding operational data for the whole account. Access is governed by Unity Catalog: an account or metastore admin grants `USE CATALOG`/`USE SCHEMA`/`SELECT` on them.

```mermaid
flowchart LR
  subgraph system catalog
    B[billing<br/>usage · list_prices]
    A[access<br/>audit · table_lineage · column_lineage]
    C[compute<br/>clusters · node_timeline · warehouses · warehouse_events]
    L[lakeflow<br/>jobs · job_tasks · job_run_timeline · job_task_run_timeline · pipelines]
    Q[query<br/>history]
    S[storage<br/>predictive_optimization_operations_history]
  end
  B --> COST[Cost & chargeback]
  A --> SEC[Security & audit, lineage]
  C --> UTIL[Utilisation & sizing]
  L --> OPS[Job & pipeline reliability]
  Q --> PERF[Slow / expensive queries]
```

| Question | Table |
|---|---|
| How many DBUs did each job, pipeline, warehouse or tag use? | `system.billing.usage` |
| What does a DBU of a given SKU cost? | `system.billing.list_prices` |
| Who accessed, granted or deleted what, and when? | `system.access.audit` |
| Which tables or columns feed which? | `system.access.table_lineage`, `column_lineage` |
| How busy were my cluster nodes (CPU, memory)? | `system.compute.node_timeline` |
| When did a warehouse scale, start or stop? | `system.compute.warehouse_events` |
| Job definitions, and each run's or task's start, end and result | `system.lakeflow.jobs`, `job_run_timeline`, `job_task_run_timeline` |
| Slowest or most expensive SQL statements | `system.query.history` |
| What did Predictive Optimization do and what did it cost? | `system.storage.predictive_optimization_operations_history` |

### Cost: DBUs × price, attributed to jobs

```sql
SELECT u.usage_metadata.job_id                       AS job_id,
       j.name                                        AS job_name,
       SUM(u.usage_quantity)                         AS dbus,
       SUM(u.usage_quantity * p.pricing.default)     AS list_cost
FROM system.billing.usage u
JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
LEFT JOIN (SELECT job_id, name FROM system.lakeflow.jobs
           QUALIFY ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY change_time DESC) = 1) j
  ON u.usage_metadata.job_id = j.job_id
WHERE u.usage_date >= current_date() - INTERVAL 30 DAYS
  AND u.usage_metadata.job_id IS NOT NULL
GROUP BY ALL
ORDER BY list_cost DESC;
```

Things to know about `billing.usage`:

- `usage_metadata` holds the IDs that tell you **what** consumed the DBUs: `job_id`, `job_run_id`, `dlt_pipeline_id`, `warehouse_id`, `notebook_id`, `endpoint_name` and others.
- `custom_tags` carries cluster or pool tags and **serverless budget policy tags**, which is how you do chargeback by team for serverless.
- `identity_metadata.run_as` shows **who** the workload ran as.
- `billing_origin_product` and `product_features` (for example `is_serverless`) let you split by product.
- List prices are **list** prices: your contract discounts aren't applied.
- Slowly changing tables like `lakeflow.jobs` keep a row per change. Take the latest one (as above).

### Audit and security

```sql
-- Who changed permissions on production tables in the last week?
SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE service_name = 'unityCatalog'
  AND action_name IN ('updatePermissions', 'updateSharePermissions')
  AND event_date >= current_date() - 7
ORDER BY event_time DESC;

-- Failed login attempts by source IP
SELECT source_ip_address, count(*) AS failures
FROM system.access.audit
WHERE action_name LIKE '%login%' AND response.status_code <> 200
  AND event_date = current_date()
GROUP BY source_ip_address ORDER BY failures DESC;
```

### Workload monitoring

```sql
-- Longest-running warehouse queries today
SELECT statement_id, executed_by, total_duration_ms/1000 AS secs, read_bytes, statement_text
FROM system.query.history
WHERE start_time >= current_date()
ORDER BY total_duration_ms DESC LIMIT 20;

-- Job success rate over 30 days
SELECT job_id,
       count_if(result_state = 'SUCCEEDED') / count(*) AS success_rate,
       avg(timestampdiff(SECOND, period_start_time, period_end_time)) AS avg_secs
FROM system.lakeflow.job_run_timeline
WHERE period_start_time >= current_date() - 30
GROUP BY job_id ORDER BY success_rate;
```

!!! danger "Exam traps"
    - Cost **per job** → `billing.usage` with `usage_metadata.job_id`, priced with `list_prices`. The Jobs UI doesn't show cost.
    - "Who dropped the table?" → `access.audit`, not `DESCRIBE HISTORY`: history shows table versions, and once a table is dropped you can't query it.
    - Serverless chargeback by team → **budget policies** → `custom_tags` in `billing.usage`.

<iframe class="anim-frame" src="../../assets/animations/system-tables-cost.html" loading="lazy" title="Animation: Cost per job from system tables"></iframe>
<div class="anim-print-note">Animation (online version): Billing usage joined to list prices and job names to get cost per job.</div>

---

## 12.2 Monitoring with the REST API, CLI and SDK

Use these when monitoring must be **automated**: a CI gate, an external scheduler, a custom health dashboard or a Slack bot.

| Goal | REST | CLI | Python SDK |
|---|---|---|---|
| List runs of a job | `GET /api/2.2/jobs/runs/list?job_id=…` | `databricks jobs list-runs --job-id …` | `w.jobs.list_runs(job_id=…)` |
| Get one run (with task states and durations) | `GET /api/2.2/jobs/runs/get?run_id=…` | `databricks jobs get-run …` | `w.jobs.get_run(run_id)` |
| Get a task's output or error | `GET /api/2.2/jobs/runs/get-output?run_id=<task run>` | `databricks jobs get-run-output …` | `w.jobs.get_run_output(run_id)` |
| Pipeline state and latest updates | `GET /api/2.0/pipelines/{id}` | `databricks pipelines get …` | `w.pipelines.get(pipeline_id)` |
| Pipeline updates history | `GET /api/2.0/pipelines/{id}/updates` | `databricks pipelines list-updates …` | `w.pipelines.list_updates(pipeline_id)` |
| Pipeline events | `GET /api/2.0/pipelines/{id}/events` | `databricks pipelines list-pipeline-events …` | `w.pipelines.list_pipeline_events(pipeline_id)` |
| Start a pipeline update | `POST /api/2.0/pipelines/{id}/updates` | `databricks pipelines start-update …` | `w.pipelines.start_update(pipeline_id, full_refresh=False)` |

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState

w = WorkspaceClient()
failed = []
for run in w.jobs.list_runs(job_id=123456, completed_only=True, limit=25):
    if run.state.result_state != RunResultState.SUCCESS:
        failed.append((run.run_id, run.state.result_state, run.state.state_message))

for p in w.pipelines.list_pipelines():
    detail = w.pipelines.get(p.pipeline_id)
    last = detail.latest_updates[0] if detail.latest_updates else None
    print(p.name, detail.state, last.state if last else None)
```

**Run states you must recognise**

| Field | Values (main ones) |
|---|---|
| Life-cycle state | `QUEUED`, `PENDING`, `RUNNING`, `TERMINATING`, `TERMINATED`, `SKIPPED`, `INTERNAL_ERROR`, `BLOCKED`, `WAITING_FOR_RETRY` |
| Result state | `SUCCESS`, `FAILED`, `TIMEDOUT`, `CANCELED`, `EXCLUDED`, `SUCCESS_WITH_FAILURES`, `UPSTREAM_FAILED`, `UPSTREAM_CANCELED`, `MAXIMUM_CONCURRENT_RUNS_REACHED` |

`SUCCESS_WITH_FAILURES` means the run succeeded overall while some tasks failed (for example a failure on a branch that was allowed by Run if settings). `EXCLUDED` is the branch an If/else didn't take. `UPSTREAM_FAILED` is a task that didn't run because a dependency failed.

---

## 12.3 Pipeline event logs

Every declarative pipeline writes an **event log**: a Delta table of everything that happened, including updates, flow progress, data quality, lineage, autoscaling and user actions.

### Reading it

```sql
-- by pipeline ID
SELECT * FROM event_log('a1b2c3d4-…') ORDER BY timestamp DESC;

-- by any table the pipeline owns
SELECT * FROM event_log(TABLE(main.sales.orders_silver));
```

You can also **publish** the event log to a Unity Catalog table in the pipeline settings (catalog, schema, name). Other users and jobs can then query it with normal grants, and you can build dashboards and alerts on it.

### Schema essentials

| Column | Meaning |
|---|---|
| `timestamp`, `level` (`INFO`, `WARN`, `ERROR`, `METRICS`) | When, and how severe |
| `event_type` | `create_update`, `update_progress`, `flow_progress`, `flow_definition`, `planning_information`, `cluster_resources`, `user_action`, … |
| `origin` | Struct with `pipeline_id`, `update_id`, `flow_name`, `dataset_name` … |
| `details` | JSON string with the event-specific payload |
| `error` | Error details for failures |

### The queries you should be able to write

```sql
-- 1. Data quality: pass/fail counts per expectation (latest update)
WITH latest AS (
  SELECT origin.update_id AS update_id FROM event_log(TABLE(main.sales.orders_silver))
  WHERE event_type = 'create_update' ORDER BY timestamp DESC LIMIT 1)
SELECT e.origin.dataset_name AS dataset, x.name AS expectation,
       SUM(x.passed_records) AS passed, SUM(x.failed_records) AS failed
FROM event_log(TABLE(main.sales.orders_silver)) e
JOIN latest l ON e.origin.update_id = l.update_id,
LATERAL explode(from_json(e.details:flow_progress:data_quality:expectations,
        'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS t(x)
WHERE e.event_type = 'flow_progress'
GROUP BY ALL;

-- 2. Backlog: how far behind is each streaming flow?
SELECT timestamp, origin.flow_name,
       details:flow_progress:metrics:backlog_bytes::bigint AS backlog_bytes
FROM event_log(TABLE(main.sales.orders_silver))
WHERE event_type = 'flow_progress' ORDER BY timestamp DESC;

-- 3. Was the materialized view refreshed incrementally or fully?
SELECT timestamp, origin.dataset_name, details:planning_information AS plan
FROM event_log(TABLE(main.sales.gold_daily))
WHERE event_type = 'planning_information' ORDER BY timestamp DESC;

-- 4. Who started, stopped or fully refreshed the pipeline?
SELECT timestamp, details:user_action:user_name::string AS who, details:user_action:action::string AS action
FROM event_log(TABLE(main.sales.orders_silver)) WHERE event_type = 'user_action';
```

| Need | `event_type` | Where in `details` |
|---|---|---|
| Expectation metrics | `flow_progress` | `flow_progress.data_quality.expectations` (and `dropped_records`) |
| Rows processed, backlog | `flow_progress` | `flow_progress.metrics` (`num_output_rows`, `backlog_bytes`, …) |
| Update start/end/state | `create_update`, `update_progress` | `update_progress.state` |
| Lineage (inputs → outputs) | `flow_definition` | `flow_definition.input_datasets`, `output_dataset` |
| MV refresh technique | `planning_information` | e.g. complete vs incremental technique chosen |
| Autoscaling | `cluster_resources` | executor counts, task slots |
| Audit of user actions | `user_action` | user, action |

---

## 12.4 Alerts

A Databricks SQL **alert** runs a query on a schedule, evaluates a condition on the result (for example `failed > 0`), and notifies when the condition is met. Each alert has its own query. Its state is **OK**, **TRIGGERED** or **ERROR**. Notifications go to email or **notification destinations** (Slack, Microsoft Teams, PagerDuty, generic webhooks).

```sql
-- Alert query: expectation failures in the last hour (on the published event log table)
SELECT coalesce(SUM(x.failed_records), 0) AS failed
FROM ops.pipeline_events e,
LATERAL explode(from_json(e.details:flow_progress:data_quality:expectations,
        'array<struct<name:string,failed_records:bigint>>')) AS t(x)
WHERE e.event_type = 'flow_progress' AND e.timestamp >= now() - INTERVAL 1 HOUR;
-- Condition: failed > 0 → TRIGGERED → notify #data-oncall
```

The exam guide lists many alert **use cases**. They all follow the same pattern. Only the source changes:

| Use case | Query source | Example condition |
|---|---|---|
| **Governed business metrics** | A UC **metric view** or gold table ([Ch 19](19-data-modeling.md)) | Daily revenue drops below 70% of its 7-day average |
| **Data quality** | Event log expectations, data quality monitoring and profiling results | Any failed records, a stale table, or anomalous completeness |
| **Usage and cost** | `system.billing.usage` + `list_prices` | A team's DBUs this week are more than 120% of last week's |
| **Warehouse health** | `system.compute.warehouse_events`, `system.query.history` | Queued queries above a threshold, p95 duration rising |
| **Security events** | `system.access.audit` | Permission changes on prod, repeated failed logins, unusual downloads |
| **AI agent quality** | MLflow evaluation and monitoring results for agents | Groundedness or safety score below a threshold |
| **Job branching** | An alert run as a **SQL task in a job** | Downstream tasks branch on whether the alert triggered |

**Alerts inside jobs.** A job can run an alert as a task. Its result (triggered or not) feeds later tasks, for example *"if the quality alert triggers, skip publish and open a ticket"*. That gives you quality gates in the orchestration itself.

### Data quality monitoring and profiling

| Feature | What it does | Output |
|---|---|---|
| **Anomaly detection** (enabled per schema) | Learns normal **freshness** and **completeness** patterns for each table and flags anomalies, with no rules to write | Results you can browse and alert on |
| **Data profiling** (formerly Lakehouse Monitoring) | Profiles a table on a schedule: Snapshot, TimeSeries or InferenceLog profiles, custom metrics, drift between windows | A `…_profile_metrics` and a `…_drift_metrics` table, plus a generated dashboard |

Alerts on the profile or drift metric tables turn profiling into notifications.

!!! question "How the exam asks"
    - *"Notify the on-call channel when any pipeline drops more than 1% of records."* → an alert on a query over the (published) **event log** expectation metrics, sent to a Slack destination.
    - *"Detect tables that stopped being updated, across a whole schema, without writing rules."* → **data quality monitoring anomaly detection** (freshness).
    - *"Stop the publish task when the quality check fails."* → an **alert task** in the job and branching on its result (or an If/else on a task value).
    - *"Warn when the marketing team's serverless spend spikes."* → an alert on `billing.usage` filtered by budget-policy `custom_tags`.

<iframe class="anim-frame" src="../../assets/animations/sql-alert.html" loading="lazy" title="Animation: An SQL alert's life cycle"></iframe>
<div class="anim-print-note">Animation (online version): An alert moving from OK to TRIGGERED, notifying, and returning to OK.</div>

---

## 12.5 Monitoring jobs in the UI and API

What the Jobs UI gives you:

- **Runs matrix**: a grid of recent runs (columns) by task (rows), coloured by result. You can spot a flaky task at a glance.
- **Run page**: the task DAG with each task's state, duration and attempts (retries), the cluster or serverless details, and the output and error for each task. From here you **Repair run** ([§17.5](17-debugging.md#175-repairing-failed-runs)).
- **Timeline view**: tasks on a time axis that shows parallelism, queueing and the critical path, so you can see which task actually made the run slow.
- **Job runs page** (across all jobs): filter by status, time, job or run-as identity.
- **Duration warnings and streaming backlog** health rules show on runs, and notify if configured ([Ch 5](05-lakeflow-jobs.md)).
- **Compare runs**: see differences in parameters, duration and outcome.

What the Jobs API adds for performance analysis. `runs/get` returns timing per run and per task:

| Field | Meaning |
|---|---|
| `queue_duration` | Waiting in the queue (concurrency limits) |
| `setup_duration` | Cluster start or environment set-up |
| `execution_duration` | Actual work |
| `cleanup_duration` | Teardown |
| `run_duration` | Whole run (multi-task jobs) |

A run that's "slow" because of `setup_duration` needs **compute** changes (serverless, pools, a shared job cluster). One slow because of `execution_duration` needs **code or data** changes ([Ch 14](14-query-tuning.md)). One slow because of `queue_duration` needs **concurrency** changes.

For history beyond what the UI shows, or across many jobs, use **`system.lakeflow.job_run_timeline` and `job_task_run_timeline`**.

---

## 12.6 Lab

1. Write the "cost per job for 30 days" query and a "top 10 slowest queries" query, and pin them to a dashboard.
2. Publish a pipeline's event log to a UC table. Write the expectation-metrics query, then build an alert on it with a notification destination.
3. With the SDK, write a 20-line script that prints every job whose last three runs weren't all successful.
4. Add an alert task to a job and make a downstream task depend on its outcome.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 12.1: A job&#x27;s cost doubled this week" markdown>

<div class="sc-step" data-label="Problem" markdown>

Finance asks why the `orders_etl` job cost twice as much this week. Nobody changed its code. Find the cause with system tables.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>what the queries below return</strong></p>
<table><thead><tr><th>usage_date</th><th>runs</th><th>dbus</th></tr></thead><tbody>
<tr><td>Dec 14</td><td>1</td><td>40</td></tr>
<tr><td>Dec 15</td><td>1</td><td>42</td></tr>
<tr class="row-chg"><td>Dec 16</td><td>2</td><td>81</td></tr>
<tr class="row-chg"><td>Dec 17</td><td>2</td><td>83</td></tr>
<tr class="row-chg"><td>Dec 18</td><td>3</td><td>118</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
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
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. Query 1 shows cost per run is steady (about 40 DBUs). The number of **runs** went up, not the cost of each.
2. Query 2 shows the extra runs have `trigger_type = FILE_ARRIVAL`. Before Dec 16 every run was `PERIODIC` (the schedule).
3. `system.access.audit` filtered on `service_name = 'jobs'` and `action_name = 'update'` shows who added a file arrival trigger on Dec 16. The partner now drops files several times a day.

</div>

<div class="sc-step" data-label="Result" markdown>

The job runs more often, not more expensively. Fix it by deciding what the business needs: keep only the schedule, or keep file arrival with a minimum time between triggers, or make the job cheaper per run (serverless, incremental reads). For ongoing control, an **SQL alert** on query 1 fires when daily DBUs go above a threshold.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Show cost in money, not DBUs."* → join `billing.list_prices` on `sku_name` and the time range. *"Find which **team** spends most on serverless"* → budget policy tags in `custom_tags`. *"Who changed the job?"* → `access.audit`.

</div>

</div>

---

## Key takeaways

- System tables: `billing.usage` × `list_prices` for cost (`usage_metadata` IDs, `custom_tags`), `access.audit` for security, `lakeflow.*` for job history, `query.history` for SQL performance, `compute.*` for utilisation.
- Automate monitoring with the Jobs and Pipelines APIs, the CLI or the SDK. Know the run life-cycle and result states.
- The event log (`event_log()` or a published table): `flow_progress` has expectations and backlog, `planning_information` has the MV refresh technique, `user_action` is the audit trail, `flow_definition` is lineage.
- Alerts = scheduled query + condition + destination. States OK/TRIGGERED/ERROR. They can run as job tasks for branching. Apply them to metrics, quality, cost, warehouses, security and agent quality.
- Jobs UI: runs matrix, timeline, repair. API timings (`queue`, `setup`, `execution`) tell you *why* a run is slow.

---

## Practice questions

<div class="mcq" data-answer="A" data-section="4" markdown>
**Q12.1** Finance wants the list-price cost of each Lakeflow job over the last month. Which approach is correct?

- A. Join `system.billing.usage` (grouped by `usage_metadata.job_id`) with `system.billing.list_prices` on SKU and price validity period
- B. Sum `execution_duration` from `jobs/runs/list` and multiply by the cluster size
- C. Read `system.access.audit` for job run events
- D. Use `DESCRIBE HISTORY` on each job's output tables

??? success "Answer"
    **A.** `billing.usage` records DBUs with the job ID in `usage_metadata`. `list_prices` gives the price per SKU for the right period. Durations don't translate reliably into cost, especially on serverless.
</div>

<div class="mcq" data-answer="C" data-section="4" markdown>
**Q12.2** A production table was dropped last night. Which source tells you who did it?

- A. `DESCRIBE HISTORY` on the table
- B. `system.billing.usage`
- C. `system.access.audit`, filtered on Unity Catalog delete-table actions
- D. The pipeline event log

??? success "Answer"
    **C.** The audit log records the action, the user identity, the time and the request parameters. Once a table is dropped you can't query its history, and history wouldn't show the drop anyway.
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q12.3** Where are the per-expectation passed and failed record counts of a declarative pipeline recorded?

- A. In the target table's Delta transaction log
- B. In `system.query.history`
- C. In the job run's output
- D. In the pipeline event log, in `flow_progress` events under `details.flow_progress.data_quality`

??? success "Answer"
    **D.** Expectation metrics are emitted in `flow_progress` events. Read them with `event_log()` or from a published event log table.
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q12.4** A team wants to know whether last night's refresh of a materialized view was incremental or a full recompute. Where should they look?

- A. `system.billing.usage`
- B. The pipeline event log's `planning_information` events
- C. The `_metadata` column of the view
- D. `system.compute.node_timeline`

??? success "Answer"
    **B.** `planning_information` events record the refresh technique the engine chose for each materialized view, and why.
</div>

<div class="mcq" data-answer="C" data-section="4" markdown>
**Q12.5** A daily job must not publish to the gold layer if a data quality check finds violations. The team wants this logic inside the job, using an existing Databricks SQL alert. What should they do?

- A. Email the on-call engineer and ask them to cancel the job
- B. Add `max_retries` to the publish task
- C. Run the alert as a task in the job and make the publish task depend on the alert's outcome
- D. Schedule the alert to run at the same time as the job

??? success "Answer"
    **C.** Alerts can run as job tasks, and downstream tasks can branch on whether they triggered. That's an orchestration-level quality gate.
</div>

<div class="mcq" data-answer="A" data-section="4" markdown>
**Q12.6** The API shows a job run with a large `setup_duration` and a small `execution_duration`. What is the most effective improvement?

- A. Reduce compute start-up time, for example by switching to serverless or sharing one job cluster across tasks
- B. Optimise the SQL in the tasks
- C. Increase `max_concurrent_runs`
- D. Add Z-ordering to the output tables

??? success "Answer"
    **A.** The time is spent getting compute ready, not doing work. Code or data optimisations target execution time.
</div>

<div class="mcq" data-answer="B" data-section="4" markdown>
**Q12.7** An engineer needs a script, run from CI, that fails the build if any of a list of pipelines has a failed latest update. What is the most appropriate tool?

- A. The Jobs UI runs matrix
- B. The Databricks Python SDK (`w.pipelines.get(...)` / `list_updates`) or the equivalent REST or CLI calls
- C. A SQL alert with an email destination
- D. `system.billing.usage`

??? success "Answer"
    **B.** Programmatic checks in CI need the API, CLI or SDK. The UI isn't automatable, and billing data doesn't hold pipeline states.
</div>

<div class="mcq" data-answer="D" data-section="4" markdown>
**Q12.8** The data team wants to be told when any table in a schema stops being updated on its usual schedule, without writing rules per table. What should they use?

- A. A CHECK constraint on each table
- B. An expectation with `expect_or_fail`
- C. `DESCRIBE HISTORY` in a nightly notebook
- D. Data quality monitoring anomaly detection enabled on the schema, which learns freshness patterns

??? success "Answer"
    **D.** Anomaly detection learns each table's normal freshness and completeness and flags deviations, with no per-table rules.
</div>

<div class="mcq" data-answer="C" data-section="4" markdown>
**Q12.9** What does the result state `UPSTREAM_FAILED` on a task mean?

- A. The task itself raised an exception
- B. The task was the branch not taken by an If/else condition
- C. The task didn't run because a task it depends on failed
- D. The job reached its maximum number of concurrent runs

??? success "Answer"
    **C.** The task was skipped because a dependency failed. B describes `EXCLUDED`, and D describes `MAXIMUM_CONCURRENT_RUNS_REACHED`.
</div>

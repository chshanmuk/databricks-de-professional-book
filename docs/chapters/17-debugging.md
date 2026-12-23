---
chapter: "Part 8 · Debugging & deploying (10%)"
---
# 17. Debugging and Repairing Pipelines

<span class="obj">8.1</span> Diagnose errors with the Spark UI, cluster logs, system tables and query profiles
<span class="obj">8.2</span> Fix failed job runs with repairs and parameter overrides

This is the chapter closest to your daily work (and to your RCA alert system). The exam gives a failure, a symptom or an error message and asks **where you'd look first** or **what fixes it with the least rework**. Knowing which tool shows which evidence is most of the score.

---

## 17.1 A map of where to look

```mermaid
flowchart TD
  F[Job run failed] --> T[Run page → failed task<br/>error message + output]
  T --> Q{What kind of error?}
  Q -- code / data error, stack trace --> N[Notebook / task output,<br/>driver logs stdout/stderr]
  Q -- slow, OOM, lost executor --> U[Spark UI: stages, tasks,<br/>executors, GC, spill]
  Q -- cluster didn't start, nodes lost --> E[Compute event log,<br/>init script logs]
  Q -- SQL / serverless query --> P[Query profile + query history]
  Q -- pipeline update --> L[Pipeline UI + event log]
  Q -- pattern over many runs --> S[System tables:<br/>lakeflow, compute, query, billing]
```

| Evidence | Where | Shows |
|---|---|---|
| Error message and stack trace | Job run → task → *Output* / error panel | The exception, the failing cell or line |
| Driver logs | Compute → *Driver logs* (stdout, stderr, log4j) | Prints, Python tracebacks, Spark driver errors, library install errors |
| Executor logs | Spark UI → *Executors* → stderr/stdout per executor | Task-side exceptions, OOM kills |
| Spark UI | Compute → *Spark UI* (classic) | Jobs, stages, tasks, failed tasks, shuffle, spill, GC, SQL plan |
| Compute event log | Compute → *Event log* | Start/terminate, resizes, lost nodes, spot preemption, init script results, driver restarts |
| Cluster log delivery | Compute config → logging destination (a UC volume) | Driver, executor and init script logs kept after the cluster ends |
| Query profile | Query history → query | Operator time, rows, files pruned, spill (SQL warehouses, serverless) |
| Pipeline event log | Pipeline UI / `event_log()` | Flow progress, expectations, errors, autoscaling ([§12.3](12-monitoring.md#123-pipeline-event-logs)) |
| System tables | `system.lakeflow.*`, `system.compute.*`, `system.query.history`, `system.access.audit` | Trends and fleet-wide questions: which jobs fail most, which clusters were short of memory |

!!! tip "Serverless changes where you look"
    Serverless compute has **no Spark UI or driver logs in the classic sense**. You use the **query profile**, the task output, query history and system tables. If an exam option says "open the Spark UI on the serverless job", it's usually wrong.

---

## 17.2 Using the Spark UI to diagnose failures

| Symptom in the Spark UI | Meaning | Usual fix |
|---|---|---|
| Stage failed, tasks show `ExecutorLostFailure … exited with code 137` / "Container killed … exceeding memory limits" | Executor out of memory | Smaller partitions (more shuffle partitions), fix skew, fewer columns, memory-optimized workers |
| `FetchFailedException` | Executor holding shuffle data died (often OOM or spot loss) | Fix the memory issue; avoid spot for critical stages or enable decommissioning |
| A few tasks retried repeatedly then the stage fails | Bad data in one partition, or skew on one task | Look at the failing task's error; isolate the record (bad-record handling, rescued data) |
| Driver crash, "Spark driver has stopped unexpectedly", `java.lang.OutOfMemoryError` on driver | `collect()`, `toPandas()`, huge broadcast, too many small files listed, or very large plans | Remove driver-side collections; larger driver; compact files |
| Very high GC time on executors | Memory pressure | As for executor OOM |
| One task ≫ others | Skew | [§14.6](14-query-tuning.md) |
| Long gaps with no tasks running | Driver-side work: listing files, Python code on the driver, waiting for autoscaling | Check driver logs and the event log |

To find the code that caused a slow or failing stage: SQL/DataFrame tab → the query → its plan nodes link to the stages; the stage page shows the call site.

<iframe class="anim-frame" src="../../assets/animations/oom-diagnosis.html" loading="lazy" title="Animation: Diagnosing a failed run"></iframe>
<div class="anim-print-note">Animation (online version): An out-of-memory failure traced through the stages tab, task metrics and the query plan to a skewed join key.</div>

---

## 17.3 Cluster logs and the event log

- **Driver logs**: `stdout` (your `print` output), `stderr` (Python tracebacks, library errors), `log4j` (Spark's own logging). Available while the cluster exists, and kept if **log delivery** is configured.
- **Configure log delivery** to a UC volume (`/Volumes/ops/logs/clusters`) so logs survive termination. Job clusters disappear after the run, so this matters for production debugging.
- **Init script logs** are delivered too. A cluster that fails to start with "init script failure" → read the init script log in the delivery location.
- **Event log** entries to recognise: `STARTING`, `RUNNING`, `RESIZING`, `UPSIZE_COMPLETED`, `NODES_LOST` (spot preemption or cloud issues), `DRIVER_HEALTHY`/`DRIVER_NOT_RESPONDING`, `INIT_SCRIPTS_FINISHED`, `TERMINATING` with a reason (inactivity, job finished, cloud provider error, quota).

```python
# Log with context from code so the driver log is searchable
import logging
log = logging.getLogger("orders_pipeline")
log.info("Loaded %s rows for %s", df.count(), run_date)
```

---

## 17.4 System tables and query profiles for diagnosis

```sql
-- Which job tasks failed most in the last 7 days, and how?
SELECT job_id, task_key, result_state, termination_code, COUNT(*) AS runs
FROM system.lakeflow.job_task_run_timeline
WHERE period_start_time >= current_date() - INTERVAL 7 DAYS
  AND result_state IN ('FAILED', 'ERROR', 'TIMED_OUT')
GROUP BY ALL ORDER BY runs DESC;

-- Failed SQL statements and their errors
SELECT statement_id, executed_by, error_message, total_duration_ms
FROM system.query.history
WHERE execution_status = 'FAILED' AND start_time >= current_date() - 1;

-- Were the nodes of a cluster short of memory? (classic compute)
SELECT cluster_id, instance_id, AVG(mem_used_percent) AS mem, MAX(mem_used_percent) AS peak
FROM system.compute.node_timeline
WHERE cluster_id = '0123-456789-abcd' GROUP BY ALL;

-- Who changed a job before it broke?
SELECT event_time, user_identity.email, action_name, request_params
FROM system.access.audit
WHERE service_name = 'jobs' AND action_name IN ('update', 'reset')
ORDER BY event_time DESC;
```

### Common errors and their fixes

| Error | Cause | Fix |
|---|---|---|
| `[DELTA_*] … A schema mismatch detected when writing` | Incoming columns or types differ from the table | `mergeSchema` / schema evolution if intended; otherwise fix the source or cast |
| `ConcurrentAppendException`, `ConcurrentDeleteReadException`, `ConcurrentTransactionException` | Two writers touched the same files | Liquid clustering + deletion vectors (row-level concurrency); make the MERGE condition more selective; serialize writers; retry |
| Stream fails: "Detected a data update … in the source table" | Streaming source received an UPDATE/DELETE/MERGE commit | `skipChangeCommits`, or read the change feed ([§13.7](13-delta-optimization.md#137-change-data-feed)) |
| Stream fails to start after a code change | Changed stateful logic is incompatible with the checkpoint | New checkpoint (and backfill), or revert ([§7.7](07-stateful-streaming.md#77-checkpoints)) |
| `FileNotFoundException` / `DELTA_FILE_NOT_FOUND` reading an old version | VACUUM removed the files; or a shallow clone lost its source files | Read a newer version; increase retention; re-create the clone |
| `PERMISSION_DENIED` / `INSUFFICIENT_PERMISSIONS` | Missing UC privilege for the job's run-as identity | Grant to the service principal; check USE CATALOG/USE SCHEMA ([§15.1](15-security.md)) |
| `ModuleNotFoundError`, library conflicts | Library not installed, or version clash with the runtime | Pin versions in the environment / requirements, check the install logs ([Ch 1](01-bundles-dependencies.md)) |
| Cast / parse errors in ANSI mode (`CAST_INVALID_INPUT`, `DIVIDE_BY_ZERO`) | Bad data under ANSI SQL (default on serverless and recent runtimes) | `try_cast`, `try_divide`, data-quality rules |
| Run `TIMED_OUT` | Task exceeded its timeout | Find the slow stage; adjust timeout and health rule thresholds |

---

## 17.5 Repairing failed runs

When a multi-task job fails part-way, you **don't** want to re-run everything: the successful tasks may have taken hours and written data. **Repair run** re-runs only what's needed.

```mermaid
flowchart LR
  A[ingest ✔] --> B[transform ✘ failed]
  A --> C[quality ✔]
  B --> D[publish ⊘ upstream failed]
  C --> D
  D --> E[notify ⊘]
  R[Repair run] -. re-runs .-> B & D & E
  R -. keeps .-> A & C
```

What repair does:

- Re-runs **failed tasks and their dependents** (the tasks that were skipped as *upstream failed*). Successful tasks keep their results and aren't re-run, unless you select them.
- Runs as part of the **same job run** (new repair attempt, same run ID), so history and the run page show the attempts together.
- Uses the **current** job and task settings and the current code, so you can **fix the bug first, then repair**.
- Lets you **override parameters** (job parameters, or task parameters for the re-run tasks) for the repair only.
- Task values set by successful upstream tasks remain available to the re-run tasks.

```bash
# CLI
databricks jobs repair-run 123456789 --rerun-all-failed-tasks
databricks jobs repair-run 123456789 --rerun-tasks transform --rerun-dependent-tasks \
  --job-parameters '{"run_date": "2026-12-19"}'
```

```python
# REST API 2.2 / SDK
w.jobs.repair_run(run_id=123456789,
                  rerun_tasks=["transform"], rerun_dependent_tasks=True,
                  job_parameters={"run_date": "2026-12-19"})
```

| Need | Use |
|---|---|
| A task failed due to a transient error, retry automatically | Task **retries** (max retries, interval, retry on timeout) |
| A task failed due to a bug; you fixed the code | **Repair run** after fixing |
| Re-run for a different date with everything | **Run now with different parameters** (a new run) |
| Re-run failed tasks with a corrected input date | **Repair run with parameter overrides** |
| Reprocess one pipeline table from scratch | Pipeline update with **full refresh of selected tables** |
| Pipeline update failed on a transient error | Start a new update (it resumes from checkpoints) / pipeline retry settings |

!!! danger "Exam traps"
    - Repair re-runs failed **and dependent** tasks, not the whole job, and not only the single failed task (unless you choose so).
    - "Run now" creates a **new** run and re-runs **all** tasks. That's the wrong answer when successful tasks are expensive.
    - Make tasks **idempotent** (MERGE, `replaceWhere`, `txnAppId`/`txnVersion` in foreachBatch) so a repair or retry can't duplicate data ([§7.6](07-stateful-streaming.md#76-foreachbatch-the-escape-hatch)).

---

## 17.6 Lab

1. Build a 4-task job where task 2 divides by zero for a chosen parameter value. Run it, read the error in the run page, then fix the parameter with a **repair run** override.
2. Configure cluster log delivery to a volume, run a job on a job cluster, and find its driver log after the cluster terminates.
3. Query `system.lakeflow.job_task_run_timeline` for your failed runs.
4. Cause an executor OOM on purpose (huge `collect_list` on one key) and identify it in the Spark UI executors tab and event log.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 17.1: Repairing a failed run with a corrected parameter" markdown>

<div class="sc-step" data-label="Problem" markdown>

The `month_end` job has three tasks: `extract` → `transform` → `publish`. Last night `transform` failed because the job parameter `fx_date` was set to `2026-11-31`, which doesn't exist. `extract` took two hours and succeeded. Finish the run without repeating `extract`.

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>task</th><th>status</th><th>duration</th></tr></thead><tbody>
<tr><td>extract</td><td>Succeeded</td><td>2 h 04 min</td></tr>
<tr class="row-gone"><td>transform</td><td>Failed: invalid date &#x27;2026-11-31&#x27;</td><td>1 min</td></tr>
<tr class="row-gone"><td>publish</td><td>Upstream failed</td><td>-</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```bash
databricks jobs repair-run 987654321 --json '{
  "rerun_all_failed_tasks": true,
  "job_parameters": {"fx_date": "2026-11-30"}
}'
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. The run page shows the error in `transform`'s output. The cause is the parameter, not the code or the data, so a plain retry would fail again.
2. **Repair run** with `rerun_all_failed_tasks` reruns `transform` and everything downstream of it that didn't succeed (`publish`). `extract` keeps its earlier success.
3. The repair passes the corrected `fx_date`, which overrides the value from the original run.
4. The original run and the repair share one run ID; the run page shows each repair attempt in its history.

<table><thead><tr><th>task</th><th>after repair</th></tr></thead><tbody>
<tr><td>extract</td><td>Succeeded (original run)</td></tr>
<tr class="row-new"><td>transform</td><td>Succeeded (repair 1)</td></tr>
<tr class="row-new"><td>publish</td><td>Succeeded (repair 1)</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Month-end finished in minutes instead of another two hours. If the failure had been in the code, you'd fix and deploy the code first, then repair. A repair runs the job's current definition for the tasks it reruns.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Run now with different parameters"* → starts a **new** run from the beginning, including the two-hour extract. *"Where do you find why a task failed?"* → the task run's output and logs; for Spark errors, the Spark UI linked from it.

</div>

</div>

---

## Key takeaways

- Error first in the **task output**; then driver logs (code errors), Spark UI (OOM, skew, lost executors), event log (cluster problems), query profile (SQL/serverless), system tables (patterns).
- Deliver cluster logs to a volume so job-cluster logs survive.
- Know the classic errors: schema mismatch, concurrent write conflicts, stream source updated, checkpoint incompatibility, VACUUMed files, permissions, ANSI cast errors.
- **Repair** = re-run failed + dependent tasks in the same run, with current code and optional parameter overrides. Retries are for transient errors.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q17.1** A 6-task job fails at task 4 after tasks 1–3 ran for 3 hours. The engineer fixes a bug in task 4's notebook. What is the most efficient way to complete the run?

- A. Click *Run now* on the job
- B. Repair the run, which re-runs task 4 and the tasks that depend on it
- C. Delete and recreate the job
- D. Add retries to task 4 and wait for the next schedule

??? success "Answer"
    **B.** Repair keeps the successful tasks' results and re-runs failed and dependent tasks with the updated code.
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q17.2** A job ran with `run_date = 2026-12-18` by mistake. Two tasks failed because the source data for that date doesn't exist. What is the best way to fix the run without re-running the successful tasks?

- A. Edit the job's default parameter and wait for tomorrow's schedule
- B. Run now with `run_date = 2026-12-19`
- C. Restart the cluster
- D. Repair the run with a parameter override `run_date = 2026-12-19`

??? success "Answer"
    **D.** Repair runs accept parameter overrides for the re-run tasks. *Run now* would start a new run of all tasks.
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q17.3** Tasks in a stage fail with "ExecutorLostFailure … Container killed … exceeding memory limits". Where do you confirm the cause, and what is a likely fix?

- A. Spark UI executors and stage pages; reduce data per task (more shuffle partitions, fix skew) or use memory-optimized workers
- B. The audit log; grant the job more permissions
- C. `DESCRIBE HISTORY`; run VACUUM
- D. The query result cache; disable it

??? success "Answer"
    **A.** An executor killed for memory is an OOM. The Spark UI shows which stage and tasks, and whether skew is involved.
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q17.4** A production job runs on a job cluster. The run failed overnight, and the engineer wants the driver's log4j output, but the cluster has terminated. What should have been configured?

- A. A larger driver
- B. Autoscaling
- C. Cluster log delivery to a Unity Catalog volume
- D. The disk cache

??? success "Answer"
    **C.** Log delivery keeps driver, executor and init script logs after the compute terminates.
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q17.5** A job running on serverless compute is slow. An engineer suggests opening the Spark UI to check stage times. What is the better approach?

- A. Switch the job to a SQL warehouse to see the Spark UI
- B. Use the query profile from the task's query history, which shows operator time, rows, files pruned and spill
- C. Enable cluster log delivery on the serverless job
- D. Check `system.billing.usage` for the slow stage

??? success "Answer"
    **B.** Serverless doesn't expose the classic Spark UI. The query profile gives the operator-level view.
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q17.6** Two jobs MERGE into the same Delta table at the same time, and one fails with `ConcurrentAppendException`. Which change most reduces these conflicts?

- A. Increase the driver size
- B. Disable optimized writes
- C. Run VACUUM more often
- D. Use liquid clustering with deletion vectors for row-level concurrency, and make each MERGE's condition as selective as possible

??? success "Answer"
    **D.** Row-level concurrency avoids conflicts when writers touch different rows. Selective conditions reduce the files each transaction reads.
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q17.7** An engineer wants a list of the job tasks that failed most often in the last month, with their termination codes, across the whole workspace. What is the best source?

- A. `system.lakeflow.job_task_run_timeline`
- B. The Spark UI of each job cluster
- C. The compute event log
- D. `DESCRIBE HISTORY` of the output tables

??? success "Answer"
    **A.** Lakeflow system tables record every job and task run with result state and termination code.
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q17.8** A cluster fails to start, and the event log shows an init script failure. Where is the detail?

- A. The Spark UI
- B. `system.query.history`
- C. The init script logs, in the cluster's log delivery location
- D. The job's task values

??? success "Answer"
    **C.** Init script output (and its errors) is written to the log delivery location.
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q17.9** A streaming job reading a Delta table starts failing after a data engineer runs a `DELETE` on that table to remove test rows. What is the cause?

- A. The checkpoint is corrupted and must be deleted
- B. A streaming read of a Delta table expects append-only commits, and the DELETE created a non-append commit
- C. Deletion vectors aren't supported by streaming
- D. The stream lacks `MODIFY` on the table

??? success "Answer"
    **B.** Use `skipChangeCommits` to ignore such commits, or read the change data feed if downstream needs the deletes.
</div>

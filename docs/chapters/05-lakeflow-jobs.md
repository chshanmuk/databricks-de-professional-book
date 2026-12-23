---
chapter: "Part 1 · Developing code (23%)"
---
# 5. Orchestrating with Lakeflow Jobs

<span class="obj">1.5</span> Automate ETL with Lakeflow Jobs through the UI, the REST API and the CLI
<span class="obj">1.9</span> Build Lakeflow Jobs with If/Else conditions and For Each loops
<span class="obj">1.10</span> Select compute and configuration: serverless environments, dependencies, performance mode, high memory, retries

**Lakeflow Jobs** (formerly Databricks Workflows) is the built-in orchestrator. A job is a DAG of **tasks** with triggers, parameters, compute, retries and notifications. You already run jobs at work. The Professional exam goes further: it expects you to **choose** the right trigger, control-flow construct, compute and retry policy, and to drive jobs from code.

---

## 5.1 The job model

```mermaid
flowchart LR
  T[Trigger<br/>schedule · file arrival<br/>table update · continuous · manual/API] --> J
  subgraph J[Job · parameters · max concurrent runs · queueing · notifications]
    A[ingest<br/>pipeline task] --> B[validate<br/>notebook task]
    B --> C{has_rows?<br/>If/else task}
    C -- true --> D[For each region<br/>notebook per input]
    C -- false --> E[notify_empty<br/>SQL alert task]
    D --> F[publish<br/>run job task]
  end
```

**Task types** you should recognise:

| Task type | Runs | Typical use |
|---|---|---|
| Notebook | A notebook (workspace or Git) | Most ETL |
| Python script | A `.py` file | Plain scripts |
| Python wheel | An entry point in a wheel | Packaged code from a bundle ([Ch 1](01-bundles-dependencies.md)) |
| JAR | A Scala/Java main class | JVM code |
| SQL | A query, file, dashboard refresh or alert on a SQL warehouse | Gold refreshes, checks |
| Pipeline | A Lakeflow Declarative Pipeline update | Declarative ETL ([Ch 3](03-pipelines-autoloader.md)) |
| dbt | dbt commands | dbt projects |
| Run Job | Another job | Reuse and modular orchestration |
| If/else condition | A boolean comparison | Branching |
| For each | A nested task once per input | Fan-out over a list |
| Dashboard | Refreshes a dashboard | Publishing |

**Dependencies.** Each task lists `depends_on`. A task's **Run if** condition decides whether it runs, based on how its dependencies ended:

| Run if | Runs when… |
|---|---|
| `ALL_SUCCESS` (default) | every dependency succeeded |
| `AT_LEAST_ONE_SUCCESS` | at least one succeeded |
| `NONE_FAILED` | none failed (skipped is OK) |
| `ALL_DONE` | all finished, whatever the result (clean-up tasks) |
| `AT_LEAST_ONE_FAILED` | at least one failed (alerting or compensation) |
| `ALL_FAILED` | every dependency failed |

!!! danger "Exam trap"
    A clean-up or "always send the report" task needs `ALL_DONE`. If you leave the default `ALL_SUCCESS`, it's skipped exactly when you need it most, after a failure.

---

## 5.2 Building jobs in the UI

In the UI you add tasks on the canvas, pick each task's type, source and compute, and set:

- **Job parameters**: key/value pairs passed to every task. Override them per run in *Run now with different parameters*.
- **Triggers**: schedule (cron with time zone), file arrival, table update, continuous.
- **Notifications**: email or a notification destination (Slack, Teams, PagerDuty, webhook) on start, success, failure, duration warning, or streaming backlog.
- **Max concurrent runs** and **queueing**. With queueing on, runs that hit the concurrency limit wait instead of being skipped.
- **Run as**: the identity that runs the job. Use a service principal for production.

Jobs are best kept as code (bundles, [Ch 18](18-deployment.md)). The UI's *View as code* (YAML/JSON) is a quick way to get that code.

### Triggers compared

| Trigger | Fires when | Settings worth knowing |
|---|---|---|
| Scheduled | Cron time | Quartz cron, `timezone_id`, pause status |
| File arrival | New files land in a UC volume or external location | `min_time_between_triggers_seconds`, `wait_after_last_change_seconds` (lets a batch of files finish landing) |
| Table update | One or more UC tables are updated | `ANY_UPDATED` / `ALL_UPDATED`, minimum time between triggers |
| Continuous | Always: a new run starts as soon as the previous one ends | Streaming jobs. Retries are handled automatically with backoff. |
| Manual / API | `run-now` | CI/CD, external orchestrators |

!!! question "How the exam asks"
    *"Files arrive at unpredictable times. Process them within minutes, without paying for an always-on cluster."* → **file arrival trigger** (and Auto Loader with `availableNow` inside the task). *"Downstream must run only after both `orders` and `customers` are refreshed by other teams."* → **table update trigger** with `ALL_UPDATED`.

---

## 5.3 Parameters and passing values between tasks

Three mechanisms, often confused:

| Mechanism | Scope | How |
|---|---|---|
| **Job parameters** | Whole job, overridable per run | `{{job.parameters.env}}`, or `dbutils.widgets.get("env")` in a notebook |
| **Task parameters** | One task | Notebook `base_parameters`, wheel `parameters`/`named_parameters` |
| **Task values** | Produced by one task at run time, read by later tasks | `dbutils.jobs.taskValues.set(...)` / `.get(...)`, or `{{tasks.<task>.values.<key>}}` |

```python
# task "validate"
n = spark.table("main.sales.orders_silver").where("order_date = current_date()").count()
dbutils.jobs.taskValues.set(key="row_count", value=n)
dbutils.jobs.taskValues.set(key="regions", value=["emea", "apac", "amer"])
```

```python
# a later task
n = dbutils.jobs.taskValues.get(taskKey="validate", key="row_count",
                                default=0, debugValue=42)   # debugValue is used when run interactively
```

**Dynamic value references** are placeholders resolved when the run starts: `{{job.id}}`, `{{job.run_id}}`, `{{job.start_time.iso_date}}`, `{{task.name}}`, `{{job.parameters.<name>}}`, `{{tasks.<task>.values.<key>}}`, and `{{input}}` inside a For each loop.

<iframe class="anim-frame" src="../../assets/animations/task-values.html" loading="lazy" title="Animation: Job parameters and task values"></iframe>
<div class="anim-print-note">Animation (online version): Job parameters reaching tasks, one task setting a task value, a later task reading it, and an If/else branch using it.</div>

---

## 5.4 Driving jobs from the REST API, CLI and SDK

### REST API (Jobs API 2.2)

| Endpoint | What it does |
|---|---|
| `POST /api/2.2/jobs/create` | Create a job and return a `job_id` |
| `POST /api/2.2/jobs/update` | Change **some** settings |
| `POST /api/2.2/jobs/reset` | **Replace all** settings |
| `POST /api/2.2/jobs/run-now` | Run a saved job (optionally with `job_parameters`) and return a `run_id` |
| `POST /api/2.2/jobs/runs/submit` | One-time run of a task definition **without creating a job** |
| `GET /api/2.2/jobs/runs/get` | State and result of a run, including its tasks |
| `GET /api/2.2/jobs/runs/list` | Runs of a job, filterable by state and time |
| `POST /api/2.2/jobs/runs/repair` | Rerun failed/selected tasks of a run ([§17.5](17-debugging.md#175-repairing-failed-runs)) |
| `POST /api/2.2/jobs/runs/cancel` | Cancel a run |

```bash
curl -s -X POST "$DATABRICKS_HOST/api/2.2/jobs/run-now" \
  -H "Authorization: Bearer $DATABRICKS_TOKEN" \
  -d '{"job_id": 123456, "job_parameters": {"run_date": "2026-12-01", "env": "prod"}}'
```

!!! danger "Exam trap: update vs reset, run-now vs submit"
    `update` merges your changes into the existing settings. `reset` overwrites them, so any field you leave out is removed. `run-now` runs a saved job. `runs/submit` runs an ad hoc workload that doesn't appear in the Jobs list as a job (useful for external orchestrators).

### Databricks CLI

```bash
databricks jobs create --json @job.json
databricks jobs list --output json
databricks jobs run-now 123456 --json '{"job_parameters": {"env": "prod"}}'
databricks jobs get-run 987654321
databricks jobs repair-run 987654321 --json '{"rerun_all_failed_tasks": true}'
databricks jobs cancel-run 987654321
# with bundles (Ch 18):
databricks bundle deploy -t prod && databricks bundle run -t prod daily_sales
```

`run-now` waits for the run to finish by default and shows progress. Add `--no-wait` to return straight away with the `run_id`.

### Python SDK

```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()                       # auth from env vars, a config profile, or notebook context
run = w.jobs.run_now(job_id=123456, job_parameters={"env": "prod"}).result()  # .result() waits
print(run.state.result_state, run.run_page_url)

for r in w.jobs.list_runs(job_id=123456, limit=5):
    print(r.run_id, r.state.life_cycle_state, r.state.result_state)
```

The SDK is the best fit when Python code must create, run or monitor jobs (in a notebook, a CI step, or an external service). The CLI suits shell scripts and CI. Raw REST suits any other language or tool.

---

## 5.5 Control flow: If/else conditions

An **If/else condition task** compares two values and has an outcome of `true` or `false`. Downstream tasks depend on a specific outcome.

```yaml
tasks:
  - task_key: validate
    notebook_task: { notebook_path: ../src/validate.py }

  - task_key: has_rows
    depends_on: [{ task_key: validate }]
    condition_task:
      op: GREATER_THAN                       # EQUAL_TO, NOT_EQUAL, GREATER_THAN(_OR_EQUAL), LESS_THAN(_OR_EQUAL)
      left: "{{tasks.validate.values.row_count}}"
      right: "0"

  - task_key: publish
    depends_on: [{ task_key: has_rows, outcome: "true" }]
    notebook_task: { notebook_path: ../src/publish.py }

  - task_key: notify_empty
    depends_on: [{ task_key: has_rows, outcome: "false" }]
    sql_task: { alert: { alert_id: "abc-123" }, warehouse_id: "${var.warehouse_id}" }
```

- The operands are usually dynamic value references (task values or job parameters).
- The branch that isn't taken is marked **Excluded**, which isn't a failure.
- Need more than two branches? Chain condition tasks.
- Branching on "did the upstream task fail?" isn't an If/else job. That's **Run if** (`AT_LEAST_ONE_FAILED`).

<iframe class="anim-frame" src="../../assets/animations/job-control-flow.html" title="Lakeflow Jobs control flow animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): a job run stepping through an If/else branch, a For each fan-out with concurrency 2, a failed iteration, and a repair run.</div>

---

## 5.6 Control flow: For each loops

A **For each task** runs a nested task once per element of an input array, optionally in parallel.

```yaml
  - task_key: per_region
    depends_on: [{ task_key: has_rows, outcome: "true" }]
    for_each_task:
      inputs: "{{tasks.validate.values.regions}}"   # or a literal JSON array: '["emea","apac"]'
      concurrency: 3                                # iterations running at once (default 1)
      task:
        task_key: per_region_iteration
        notebook_task:
          notebook_path: ../src/load_region.py
          base_parameters: { region: "{{input}}" }  # the current element
```

- Each element can be a string, a number, or a JSON object (`{{input.country}}` reads a field).
- The nested task is a **single** task. To loop over several steps, make the nested task a **Run Job** task that calls a job containing them.
- If any iteration fails, the For each task fails. A **repair** reruns only the failed iterations.
- Retries can be set on the nested task, so a flaky iteration retries on its own.

!!! question "How the exam asks"
    *"Load 40 country tables with the same notebook, at most 5 at a time, list decided at run time."* → For each with `inputs` from a task value and `concurrency: 5`. *"Run three steps for each country."* → For each whose nested task is a Run Job task.

---

## 5.7 Choosing compute

| Compute | Start-up | You manage | Best for |
|---|---|---|---|
| **Serverless jobs** | Seconds | Nothing (environment + dependencies only) | Default for new jobs: no idle cost, automatic scaling |
| **Job cluster** (classic) | Minutes | Node types, sizes, Spark config, init scripts, policies | Custom JARs/init scripts, GPU, special networking, fixed-cost tuning |
| **All-purpose cluster** | Already running | Everything | Interactive development. Not for production jobs: higher cost, shared state. |
| **SQL warehouse** | Seconds (serverless) | Size, scaling | SQL tasks, dashboards, alerts |

Several tasks can share one **job cluster** (declared once under `job_clusters` and referenced with `job_cluster_key`) to avoid repeated start-up.

### Serverless configuration

Serverless tasks don't take Spark configs or init scripts. You configure them through an **environment**:

```yaml
environments:
  - environment_key: default
    spec:
      environment_version: "4"          # pins the Python/library baseline
      dependencies:
        - ../dist/*.whl                 # your wheel
        - requests==2.32.3              # PyPI pins
        - /Volumes/main/libs/whl/acme_utils-1.4.0-py3-none-any.whl
tasks:
  - task_key: ingest
    environment_key: default
    python_wheel_task: { package_name: sales_etl, entry_point: ingest }
```

- **Performance mode.** A serverless job is either **performance optimized** (fast start-up and execution, for time-sensitive work) or **standard** (cheaper, with a few minutes' extra start-up, for jobs that can wait). In the job definition it's `performance_target`.
- **High memory.** If a serverless notebook or job fails with driver out-of-memory errors (for example big `toPandas()` calls or large Python objects), switch the environment's memory setting to **high memory** instead of rewriting the job straight away. The real fix is usually to keep the work distributed.
- **Budget policies** tag serverless usage for cost attribution ([Ch 12](12-monitoring.md)).

!!! danger "Exam trap"
    "Set `spark.sql.shuffle.partitions` on the serverless job" or "add an init script to serverless" are wrong: serverless doesn't accept them. Dependencies go in the environment. Most Spark tuning is automatic.

---

## 5.8 Retries, timeouts, health rules and notifications

```yaml
tasks:
  - task_key: ingest
    max_retries: 3
    min_retry_interval_millis: 120000      # wait 2 minutes between attempts
    retry_on_timeout: true
    timeout_seconds: 3600
    health:
      rules:
        - metric: RUN_DURATION_SECONDS
          op: GREATER_THAN
          value: 2700                      # warn at 45 min, before the 60-min timeout
    email_notifications:
      on_failure: [data-oncall@example.com]
      on_duration_warning_threshold_exceeded: [data-oncall@example.com]
```

| Setting | Use it for |
|---|---|
| `max_retries` + `min_retry_interval_millis` | Transient failures (throttling, spot loss, network) |
| `retry_on_timeout` | Whether a timed-out attempt is retried |
| `timeout_seconds` | Stop runaway tasks from burning money |
| `health.rules` (`RUN_DURATION_SECONDS`, streaming backlog metrics) | Warn **before** things fail |
| `max_concurrent_runs` + `queue.enabled` | Prevent overlapping runs. Queue instead of skipping. |
| Notifications | Email or destinations on start, success, failure, duration warning, backlog |

!!! abstract "Internals: retries and idempotency"
    A retry reruns the **whole task**. If your task appended half its rows before failing, a blind retry duplicates them. Make tasks idempotent: write with `MERGE`, `replaceWhere`, or streaming checkpoints, and avoid plain `append` of batch results. Retries fix transient errors. They don't fix bad code or bad data. Those need a fix plus a **repair run**.

---

## 5.9 Lab

1. Write a job YAML (or build it in the UI) with: `validate` (sets `row_count` and `regions` task values) → `has_rows` (If/else) → `per_region` (For each, concurrency 2) → `publish`, plus a `cleanup` task with Run if `ALL_DONE`.
2. Make one region fail on purpose. Watch the For each task fail, then repair the run and confirm only that iteration reruns.
3. Trigger the job three ways: UI, `databricks jobs run-now`, and the SDK with a different `job_parameters` value.
4. Switch the job between performance optimized and standard mode and compare the start-up time in the run's timeline.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 5.1: One country fails in a For each loop" markdown>

<div class="sc-step" data-label="Problem" markdown>

A nightly job finds which countries have new files, then processes each country in parallel with a For each task. Tonight `DE` fails because of a bad file. You fix the file. How do you finish the run without reprocessing the other countries?

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>task</th><th>output</th></tr></thead><tbody>
<tr><td>find_countries</td><td>taskValues: countries = [&quot;IN&quot;,&quot;US&quot;,&quot;DE&quot;,&quot;FR&quot;]</td></tr>
<tr><td>process_country (For each)</td><td>runs 4 iterations, concurrency 2</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
# find_countries notebook
countries = [r.country for r in spark.sql(
    "SELECT DISTINCT country FROM bronze.new_files").collect()]
dbutils.jobs.taskValues.set(key="countries", value=countries)
```

```yaml
- task_key: process_country
  depends_on: [{task_key: find_countries}]
  for_each_task:
    inputs: "{{tasks.find_countries.values.countries}}"
    concurrency: 2
    task:
      task_key: process_country_iteration
      notebook_task:
        notebook_path: ../src/process_country.py
        base_parameters:
          country: "{{input}}"
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

<table><thead><tr><th>iteration</th><th>status</th></tr></thead><tbody>
<tr><td>IN</td><td>succeeded</td></tr>
<tr><td>US</td><td>succeeded</td></tr>
<tr class="row-gone"><td>DE</td><td>failed: corrupt file</td></tr>
<tr><td>FR</td><td>succeeded</td></tr>
</tbody></table>

1. Because one iteration failed, the For each task is **Failed**, and so is the run.
2. You fix the bad file in the landing volume.
3. In the run page you click **Repair run** (or call `jobs/runs/repair` with `rerun_all_failed_tasks: true`).
4. The repair reruns only the failed work: the `DE` iteration. `find_countries` is not rerun, so the countries list (task value) from the original run is reused.

<table><thead><tr><th>iteration</th><th>after repair</th></tr></thead><tbody>
<tr><td>IN</td><td>succeeded (kept)</td></tr>
<tr><td>US</td><td>succeeded (kept)</td></tr>
<tr class="row-new"><td>DE</td><td>succeeded (repair)</td></tr>
<tr><td>FR</td><td>succeeded (kept)</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

The run ends green and IN, US and FR weren't processed twice. That only works because each iteration is **idempotent**: rerunning `DE` overwrites that country's slice with `replaceWhere` or MERGE instead of blindly appending.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Rerun the failed run with a different parameter value"* → repair lets you pass new job parameters. *"Retries on the task would have fixed it"* → no: retries help with transient errors, not a corrupt file. Retries rerun the whole task, while a repair reruns only what failed.

</div>

</div>

---

## Key takeaways

- A job is tasks + dependencies + triggers + parameters + compute + retries + notifications.
- **Run if** handles failure-dependent paths (`ALL_DONE` for clean-up). **If/else** branches on values. **For each** fans out over a list, with `concurrency` and `{{input}}`.
- Pass values between tasks with **task values** and read them with `{{tasks.<t>.values.<k>}}`.
- API: `update` merges and `reset` replaces. `run-now` runs a saved job and `runs/submit` runs a one-off. CLI: `databricks jobs …`. SDK: `w.jobs.run_now(...).result()`.
- Serverless: configure through **environments** (version + dependencies). Choose **performance optimized** or **standard**, and use high memory for driver memory errors. No Spark confs or init scripts.
- Retries cover transient errors only. Make tasks idempotent.

---

## Practice questions

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q5.1** A job's final task deletes temporary staging tables. It must run whether the upstream tasks succeed or fail. Which configuration achieves this?

- A. `max_retries: 3` on the clean-up task
- B. An If/else condition task that checks the upstream status
- C. Run if `AT_LEAST_ONE_FAILED`
- D. Run if `ALL_DONE`

??? success "Answer"
    **D.** `ALL_DONE` runs once every dependency has finished, however it ended. `AT_LEAST_ONE_FAILED` would skip clean-up after a successful run. If/else conditions compare values, not task outcomes.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q5.2** A notebook task computes a list of 30 source systems at run time. The same ingestion notebook must then run once per system, at most 4 at a time. What is the simplest design?

- A. 30 notebook tasks generated in the UI
- B. A For each task with `inputs` set to `{{tasks.<task>.values.systems}}`, `concurrency: 4`, and a nested notebook task that reads `{{input}}`
- C. A Run Job task with `max_concurrent_runs: 4`
- D. A Python loop in one notebook calling `dbutils.notebook.run` sequentially

??? success "Answer"
    **B.** For each is built for run-time fan-out, with controlled parallelism and per-iteration repair. Option D is sequential and loses per-iteration visibility. Option A can't use a list that's decided at run time.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q5.3** An external orchestrator must trigger an existing Databricks job and pass `run_date=2026-11-30`. Which REST call does this?

- A. `POST /api/2.2/jobs/run-now` with `job_id` and `job_parameters`
- B. `POST /api/2.2/jobs/runs/submit` with `job_id`
- C. `POST /api/2.2/jobs/reset` with the new parameter default
- D. `POST /api/2.2/jobs/create` with the parameter value

??? success "Answer"
    **A.** `run-now` runs a saved job, and `job_parameters` overrides the defaults for that run only. `runs/submit` runs an ad hoc task definition instead of a saved job. `reset` would permanently replace the job's settings.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q5.4** An engineer calls `jobs/reset` with a JSON body that contains only the new schedule. What happens to the job's tasks?

- A. They are kept. Only the schedule changes.
- B. The call fails because tasks are missing
- C. The job's settings are fully replaced, so the tasks are removed
- D. The tasks are kept, but disabled

??? success "Answer"
    **C.** `reset` overwrites all settings with what you send. To change one field and keep the rest, use `jobs/update`.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q5.5** A serverless job fails with a driver out-of-memory error inside a notebook that calls `toPandas()` on a 6 GB DataFrame for a plotting library. The team needs a quick mitigation while they refactor. What should they do?

- A. Set `spark.driver.memory` in the job's Spark config
- B. Switch the serverless environment's memory setting to high memory
- C. Add an init script that increases the JVM heap
- D. Increase `max_retries`

??? success "Answer"
    **B.** Serverless doesn't accept Spark configs or init scripts, so A and C are impossible. Retries rerun the same out-of-memory failure. High memory is the supported short-term fix. The real fix is to avoid pulling large data to the driver.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q5.6** A nightly batch job isn't time-sensitive, and the team wants to cut its serverless cost. Which setting should they change?

- A. Raise `max_concurrent_runs`
- B. Switch the job to an all-purpose cluster
- C. Set `timeout_seconds` to a lower value
- D. Set the job's performance mode to standard instead of performance optimized

??? success "Answer"
    **D.** Standard mode trades slightly longer start-up and run time for lower cost, which suits jobs that can wait. All-purpose clusters cost more per unit and are meant for interactive work.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q5.7** Partner files land in a Unity Catalog volume at unpredictable times, often a few files over several minutes. The job should start once a batch has finished landing. Which trigger configuration fits best?

- A. A file arrival trigger with `wait_after_last_change_seconds` set to a few minutes
- B. A continuous trigger
- C. A cron schedule every minute
- D. A table update trigger on the volume

??? success "Answer"
    **A.** File arrival triggers watch volumes and external locations. `wait_after_last_change_seconds` delays the run until files stop changing, so one run handles the whole batch. Continuous or per-minute schedules waste compute, and table update triggers watch tables, not volumes.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q5.8** Task `check` sets a task value `status` to `"ok"` or `"empty"`. Task `publish` must run only when `status` is `"ok"`. What should you configure?

- A. Run if `ALL_SUCCESS` on `publish`
- B. A For each task over `["ok"]`
- C. An If/else condition task with `left: "{{tasks.check.values.status}}"`, `op: EQUAL_TO`, `right: "ok"`, and `publish` depending on its `true` outcome
- D. `dbutils.notebook.exit("ok")` in `check`

??? success "Answer"
    **C.** Condition tasks compare values and route through `true` and `false` outcomes. Run if only looks at success or failure, and `check` succeeds in both cases.
</div>

<div class="mcq" data-answer="B,D" data-section="1" markdown>
**Q5.9** *(Choose two.)* A task appends the day's aggregates to a Delta table and sometimes fails halfway because of a transient storage error. The team adds `max_retries: 2`. Which statements are true?

- A. Retries rerun only the part of the task that failed
- B. Without an idempotent write, a retry can duplicate rows that were written before the failure
- C. Retries also fix failures caused by malformed input data
- D. Rewriting the step to use `MERGE` or `replaceWhere` for the day makes retries safe

??? success "Answer"
    **B and D.** A retry reruns the whole task. Idempotent writes make reruns produce the same result. Retries don't help with deterministic failures such as bad data.
</div>

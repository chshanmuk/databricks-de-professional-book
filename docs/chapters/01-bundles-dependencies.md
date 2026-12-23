---
chapter: "Part 1 · Developing code (23%)"
---
# 1. Bundles, project structure & dependencies

<span class="obj">1.1</span> Structure Python projects for Declarative Automation Bundles to support modular development and CI/CD
<span class="obj">1.2</span> Troubleshoot dependency conflicts and library install failures across serverless, pipeline and bundle environments

Production data engineering on Databricks is software engineering. Code lives in Git, is packaged, tested and deployed the same way to dev, staging and prod. **Declarative Automation Bundles** (formerly *Databricks Asset Bundles*, still called "DABs" everywhere) are the tool for that. This chapter covers how to **structure** a bundle project. Chapter 18 covers **deploying** it and CI/CD.

The second half of the chapter is about the most common day-one production failure: **libraries that won't install or won't import**.

---

## 1.1 What a bundle is

A bundle is a folder with a `databricks.yml` file at its root. That file, plus any YAML it includes, declares:

- **resources**: jobs, pipelines, dashboards, schemas, volumes, model-serving endpoints, apps and more,
- **artifacts** to build, such as Python wheels,
- **targets**: named environments like `dev`, `staging` and `prod`, each with its own workspace, settings and identity,
- **variables** that change per target.

The Databricks CLI turns that declaration into real workspace objects:

```mermaid
flowchart LR
    G[(Git repo)] --> V["databricks bundle validate"]
    V --> B["build artifacts<br/>(e.g. uv build → .whl)"]
    B --> U["upload files + wheel<br/>to workspace root_path"]
    U --> D["create / update jobs,<br/>pipelines, schemas …"]
    D --> S[".bundle state<br/>(tracks what this<br/>bundle owns)"]
```

**Declarative** is the key word. You describe the end state. Running `databricks bundle deploy -t prod` twice changes nothing the second time. Removing a job from the YAML and deploying again deletes that job, because the bundle tracks what it owns.

!!! info "Renamed"
    The exam calls them **Declarative Automation Bundles**. The CLI commands are unchanged: `databricks bundle init | validate | deploy | run | destroy | summary`.

---

## 1.2 Anatomy of a bundle project

This is the layout the default Python template produces (`databricks bundle init default-python`), lightly extended. Learn its shape. The exam asks where things belong.

```text
sales_etl/                       ← bundle root (one Git repo, or a folder in a monorepo)
├── databricks.yml               ← bundle name, includes, variables, artifacts, targets
├── resources/                   ← one YAML file per resource (or per group)
│   ├── sales_job.job.yml
│   └── sales_pipeline.pipeline.yml
├── src/
│   ├── sales_etl/               ← an importable Python package (your shared logic)
│   │   ├── __init__.py
│   │   ├── main.py              ← entry point(s) for wheel tasks
│   │   ├── transforms.py        ← pure DataFrame → DataFrame functions (testable)
│   │   └── io.py                ← reading/writing, kept separate from logic
│   └── sales_pipeline/
│       └── transformations/     ← declarative pipeline source files (.py / .sql)
├── tests/
│   ├── conftest.py              ← SparkSession fixture (Databricks Connect or local)
│   └── test_transforms.py
├── fixtures/                    ← small sample data for tests
├── pyproject.toml               ← package metadata, dependencies, entry points
└── README.md
```

Why this shape matters:

| Principle | How the layout delivers it |
|---|---|
| **Modularity** | Business logic sits in a package (`src/sales_etl`) that many jobs, pipelines and notebooks import, instead of being copied between notebooks. |
| **Testability** | `transforms.py` holds pure functions that take and return DataFrames, so `tests/` can call them with small inputs (Chapter 6). |
| **One deployable unit** | The wheel, the job definitions and the pipeline definitions are versioned together. A Git commit identifies exactly what runs in prod. |
| **Environment independence** | Nothing in `src/` hard-codes `prod`. Catalog and schema names arrive as parameters or bundle variables. |
| **CI/CD** | A pipeline runner checks out the repo, runs `pytest`, then `databricks bundle deploy -t staging`. No manual clicking. |

### `databricks.yml`

```yaml
bundle:
  name: sales_etl

include:
  - resources/*.yml          # pull in every resource file

variables:
  catalog:
    description: Unity Catalog catalog to write to
    default: dev
  notify_email:
    default: data-alerts@example.com

artifacts:
  python_artifact:
    type: whl
    build: uv build --wheel   # or: python -m build --wheel
    path: .

targets:
  dev:
    mode: development         # prefixes resource names, pauses schedules
    default: true
    workspace:
      host: https://dev-workspace.cloud.databricks.com

  prod:
    mode: production          # stricter validation; deploy as a service principal
    workspace:
      host: https://prod-workspace.cloud.databricks.com
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    variables:
      catalog: prod
    run_as:
      service_principal_name: 6f1c…-sp-application-id
    permissions:
      - group_name: data-engineers
        level: CAN_VIEW
```

Key ideas the exam probes:

- **`mode: development`** prefixes every deployed resource with `[dev your_name]`, **pauses schedules and triggers**, and lets each developer deploy their own copy into the same workspace without collisions.
- **`mode: production`** checks the configuration is safe for production (for example that resources aren't deployed under a personal path) and is normally combined with **`run_as`** a **service principal**, so jobs don't run as, or depend on, a person.
- **Variables** (`${var.catalog}`) and **substitutions** (`${bundle.target}`, `${bundle.name}`, `${workspace.current_user.userName}`, `${resources.jobs.sales_job.id}`) keep one definition working across targets.
- Variables can also be set at deploy time: `databricks bundle deploy -t prod --var="catalog=prod_eu"`, or with an environment variable `BUNDLE_VAR_catalog`.

### A job resource that runs the wheel on serverless

```yaml
# resources/sales_job.job.yml
resources:
  jobs:
    sales_job:
      name: sales-etl
      tasks:
        - task_key: ingest
          environment_key: default
          python_wheel_task:
            package_name: sales_etl
            entry_point: ingest          # name from [project.scripts]
            parameters: ["--catalog", "${var.catalog}"]

        - task_key: refresh_pipeline
          depends_on: [{ task_key: ingest }]
          pipeline_task:
            pipeline_id: ${resources.pipelines.sales_pipeline.id}

      environments:
        - environment_key: default
          spec:
            environment_version: "4"     # serverless environment version; use a current one
            dependencies:
              - ../dist/*.whl            # the wheel the bundle just built (path relative to this file)
              - requests==2.32.3

      email_notifications:
        on_failure: ["${var.notify_email}"]
```

And the matching `pyproject.toml`:

```toml
[project]
name = "sales_etl"
version = "0.4.2"
requires-python = ">=3.10"
dependencies = [
  "requests>=2.31",      # runtime deps — NOT pyspark
]

[project.scripts]
ingest = "sales_etl.main:ingest"     # python_wheel_task entry_point → this function

[dependency-groups]
dev = ["pytest", "databricks-connect"]   # local/CI only, never shipped to the cluster

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/sales_etl"]
```

!!! danger "Exam trap"
    **Never list `pyspark` as a runtime dependency** of a package you install on Databricks compute. The runtime already provides Spark. Installing another `pyspark` replaces it and breaks the session in confusing ways. `databricks-connect` belongs in your **dev/test** dependencies only.

### A pipeline resource

```yaml
# resources/sales_pipeline.pipeline.yml
resources:
  pipelines:
    sales_pipeline:
      name: sales-pipeline
      catalog: ${var.catalog}
      schema: sales
      serverless: true
      root_path: ../src/sales_pipeline
      libraries:
        - glob:
            include: ../src/sales_pipeline/transformations/**
      environment:
        dependencies:
          - ../dist/*.whl          # shared package available to pipeline code
      configuration:
        source_path: /Volumes/${var.catalog}/sales/landing
```

The `configuration` map becomes Spark configuration that pipeline code reads with `spark.conf.get("source_path")`. That's how you parameterize a pipeline per target.

---

## 1.3 Modular code that works in notebooks, Git folders and wheels

There are three ways for code in one file to use code in another. You should know when each applies:

| Mechanism | How it works | Use it when |
|---|---|---|
| **Python package in a wheel** | `pip`-installed on the compute; `import sales_etl.transforms` works anywhere | Production jobs and pipelines. The best choice for shared, versioned logic. |
| **Workspace files / Git folder imports** | In a Git folder, the folder holding your notebook is on `sys.path`, so `from utils.cleaning import fix_dates` imports `utils/cleaning.py` from the repo | Development, small projects, notebooks that import helper modules in the same repo |
| **`%run ./other_notebook`** | Executes another notebook in the current context | Legacy code. It isn't a real import, can't be unit tested well, and pollutes the namespace. Avoid in new code. |

If a module is outside the notebook's folder, add the repo root to `sys.path` explicitly:

```python
import os, sys
repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.append(repo_root)
from src.sales_etl.transforms import clean_orders
```

### Keep logic pure

```python
# src/sales_etl/transforms.py
from pyspark.sql import DataFrame, functions as F

def clean_orders(df: DataFrame) -> DataFrame:
    """Pure transformation: no reads, no writes, no spark.conf. Easy to test."""
    return (df
            .filter(F.col("order_id").isNotNull())
            .withColumn("order_ts", F.to_timestamp("order_ts"))
            .withColumn("amount", F.col("amount").cast("decimal(18,2)"))
            .dropDuplicates(["order_id"]))
```

```python
# src/sales_etl/main.py
import argparse
from databricks.sdk.runtime import spark   # works in jobs; in tests you inject a session
from sales_etl.transforms import clean_orders

def ingest():
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", required=True)
    args = p.parse_args()
    raw = spark.read.table(f"{args.catalog}.sales.orders_bronze")
    clean_orders(raw).write.mode("overwrite").saveAsTable(f"{args.catalog}.sales.orders_silver")
```

!!! tip "Python-defined resources"
    Bundles can also define resources in **Python** instead of YAML (with the `databricks-bundles` package), which helps when you'd otherwise generate many similar jobs. YAML stays the default and is what the exam shows.

!!! question "How the exam asks this"
    *"A team copies the same cleansing function into 15 notebooks and wants changes tested and deployed consistently to dev and prod. What should they do?"* Look for: **move the function into a Python package in the bundle's `src/`, build it as a wheel artifact, reference it from job and pipeline environments, and test it with pytest in CI.** Wrong answers: `%run` a shared notebook, copy files with `dbutils.fs.cp`, or keep a separate workspace folder per environment.

---

## 1.4 Targets, identities and the deploy loop

```mermaid
sequenceDiagram
    autonumber
    participant Dev as Developer laptop / IDE
    participant Git as Git (PR)
    participant CI as CI runner
    participant DevWS as Dev workspace
    participant Prod as Prod workspace
    Dev->>DevWS: databricks bundle deploy (target dev, mode development)
    Dev->>DevWS: databricks bundle run sales_job
    Dev->>Git: push branch, open PR
    Git->>CI: trigger
    CI->>CI: pytest (unit tests)
    CI->>DevWS: bundle deploy -t staging + run integration tests
    Git->>CI: merge to main
    CI->>Prod: bundle deploy -t prod (as service principal, OAuth)
```

Chapter 18 covers this flow in depth: authentication, Git folders, and promotion between workspaces.

<iframe class="anim-frame" src="../../assets/animations/bundle-deploy.html" loading="lazy" title="Animation: The bundle deploy loop"></iframe>
<div class="anim-print-note">Animation (online version): Validate, deploy and run against a dev target, then deploy to prod as a service principal, then destroy.</div>

---

## 1.5 How libraries get onto compute

Dependency problems are easy to solve once you know **where each kind of compute gets its libraries from**.

| Compute | How you add libraries | Notes |
|---|---|---|
| **Serverless notebooks** | The notebook's **Environment** side panel: pick an environment version, add dependencies (PyPI specs, wheel paths in volumes or workspace files, `-r requirements.txt`). Or `%pip install` in a cell. | No init scripts. No JARs/Maven. Each environment version ships a fixed set of preinstalled packages. |
| **Serverless jobs** | `environments:` on the job, referenced by tasks through `environment_key` | Notebook tasks can use the notebook's own environment instead. |
| **Serverless pipelines** | The pipeline's **environment → dependencies** setting | Applies to all source files in the pipeline. |
| **Classic clusters** | **Cluster libraries** (PyPI, Maven, wheel/JAR from a volume or workspace file), **init scripts**, or notebook-scoped `%pip install` | On **standard** access mode, JARs, Maven coordinates and init scripts must be on the metastore **allowlist**. |
| **Classic job clusters** | Task-level `libraries:` in the job definition | Installed when the job cluster starts. |
| **Bundles** | Whatever the resource definition says (environments, libraries), plus artifacts the bundle builds and uploads | The bundle resolves local paths like `../dist/*.whl` to the uploaded copy. |

### Notebook-scoped `%pip`

```python
%pip install great-expectations==1.3.0
# %pip restarts the Python process: variables defined earlier are lost.
# Put every %pip command in the FIRST cells of the notebook.
dbutils.library.restartPython()   # needed after some installs, e.g. upgrading an already-imported package
```

- Notebook-scoped libraries apply only to the current notebook session, not to other notebooks on the same cluster.
- In a job, `%pip` runs at the start of every run, which adds time. For production, declare dependencies on the environment or cluster.

<iframe class="anim-frame" src="../../assets/animations/library-install.html" loading="lazy" title="Animation: How a wheel reaches compute"></iframe>
<div class="anim-print-note">Animation (online version): A wheel built, uploaded and installed on classic compute, serverless environments and with %pip, plus the common failures.</div>

---

## 1.6 The failures you'll see, and their fixes

| Symptom | Likely cause | Fix |
|---|---|---|
| `ERROR: ResolutionImpossible` / "conflicting dependencies" during install | Your pin clashes with a preinstalled package or another dependency (for example you pin `pandas<2` but the environment's other packages need pandas 2) | Relax the pin, pick an environment version whose preinstalled packages fit, or align versions in `pyproject.toml`. Check what's preinstalled in the release notes for that environment version or runtime. |
| Install works, but code fails with odd Spark/Py4J errors after installing a package | The package pulled in its own `pyspark`, or `databricks-connect` was installed on the cluster | Remove `pyspark`/`databricks-connect` from runtime dependencies. Install with `--no-deps` if a third-party package insists on pyspark. |
| `... .whl is not a supported wheel on this platform` | Wheel built for another Python version or CPU architecture (for example a `cp312` wheel on a Python 3.11 runtime) | Build a pure-Python `py3-none-any` wheel, or build for the runtime's Python version. |
| `ModuleNotFoundError` even though the wheel installed | The package directory wasn't included in the wheel (wrong `packages` setting with a `src/` layout), or you import by the distribution name instead of the module name | Fix the build config. Inspect the wheel with `unzip -l dist/*.whl`. |
| Old code keeps running after you redeploy | Same wheel version number, so the environment or cluster reuses the cached install | Bump the version on every release, or let the bundle build a fresh artifact each deploy. Restart classic clusters, since they keep installed libraries. |
| Install hangs or fails with connection errors on serverless | Serverless **network policies** (egress controls) block PyPI, or the package is on a private index | Have an admin allow the domain, configure the workspace's **default Python package repositories** (private index) for serverless, or upload the wheel to a **volume** and install from `/Volumes/...`. |
| `PERMISSION_DENIED` reading `/Volumes/.../lib.whl` | The run identity lacks `READ VOLUME` (plus `USE CATALOG`/`USE SCHEMA`) | Grant the privileges to the job's run-as identity (often a service principal). |
| Library install fails on a standard-access cluster ("not allowlisted") | JARs, Maven coordinates and init scripts need the **allowlist** on standard access mode | A metastore admin adds the path or coordinate to the allowlist, or use dedicated access mode. |
| Feature needs a JAR or init script, but the task runs on serverless | Serverless doesn't support either | Move that task to classic job compute, or find a pure-Python alternative. |
| Pipeline fails at startup with an import error | The pipeline's environment doesn't include the package, or `%pip` is in a source file that loaded after imports ran | Add the package to the pipeline **environment dependencies**. Avoid `%pip` in pipeline source files. |
| Behaviour differs between dev (laptop) and the job | Your laptop has different versions than the compute | Pin versions, use the same environment version in CI tests through Databricks Connect against serverless, and keep a lock file (`uv.lock`). |

### A troubleshooting routine

```mermaid
flowchart TD
    A[Library problem] --> B{Install failed<br/>or import failed?}
    B -->|install| C{Error type}
    C -->|ResolutionImpossible| C1[Compare your pins with<br/>preinstalled versions of the<br/>environment version / runtime]
    C -->|network / timeout| C2[Egress policy or private index?<br/>Use package repo setting<br/>or a volume wheel]
    C -->|permission| C3[Run-as identity needs READ VOLUME<br/>/ allowlist on standard mode]
    C -->|unsupported wheel| C4[Rebuild: py3-none-any or<br/>matching Python/arch]
    B -->|import| D{Module present?}
    D -->|no| D1[Check wheel contents,<br/>package name vs module name]
    D -->|yes, old code| D2[Version not bumped:<br/>cached install]
    D -->|Spark errors| D3[A pyspark was installed<br/>over the runtime's]
```

!!! abstract "Internals: why serverless is stricter"
    Serverless compute is shared, managed infrastructure. Databricks controls the base image per **environment version**, so it can patch and scale it without breaking you. That's why you can't run init scripts or attach JARs: both would let your code change the image. What you *can* control is the Python dependency list, which is installed into an isolated virtual environment and cached by its exact contents. Change one version pin and you get a fresh environment.

!!! question "How the exam asks this"
    *"A job on serverless fails with a dependency conflict after the team added `pandas==1.5.3`. Other tasks work."* The right answer usually involves **aligning the pin with the environment version's preinstalled packages** (or upgrading the environment version), not "use a bigger cluster" or "add an init script". *"Code changes aren't picked up after deploying a new wheel"* points to **an unchanged version number and a cached install**.

---

## 1.7 Lab: build and deploy a bundle with a wheel

!!! example "Lab (Free Edition)"
    1. `databricks bundle init default-python` and answer the prompts (include the sample job and pipeline).
    2. Add a function to `src/<project>/transforms.py` and a test for it in `tests/`.
    3. `databricks bundle validate`, then `databricks bundle deploy` (the default target is `dev`).
    4. Open **Jobs & Pipelines** and note the `[dev <you>]` prefix and the paused schedule.
    5. `databricks bundle run <job_key>` and watch the run.
    6. Pin a conflicting version (for example `numpy<1.20`) in the environment dependencies, redeploy, run, and read the error. Then fix it.
    7. `databricks bundle destroy` to clean up.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 1.1: &quot;ModuleNotFoundError&quot; only in the deployed job" markdown>

<div class="sc-step" data-label="Problem" markdown>

Your notebook `transform.py` does `from etl_lib.cleaning import normalize_phone`. It works in your Git folder. After `databricks bundle deploy -t prod`, the job fails on its first task with `ModuleNotFoundError: No module named 'etl_lib'`.

</div>

<div class="sc-step" data-label="Data" markdown>

Project layout:

```text
my_bundle/
├── databricks.yml
├── pyproject.toml          # builds the etl_lib wheel
├── src/etl_lib/cleaning.py
└── resources/orders_job.yml
```

In your Git folder, the notebook's working directory is the repo, so Python can import `src/etl_lib` through the path. The job runs on serverless compute in a different place, with nothing installed.

</div>

<div class="sc-step" data-label="Code" markdown>

```yaml
# resources/orders_job.yml  (before: no library, no environment)
resources:
  jobs:
    orders_job:
      tasks:
        - task_key: transform
          notebook_task:
            notebook_path: ../src/transform.py
```

The fix adds an artifact build and an environment for the serverless task:

```yaml
# databricks.yml
artifacts:
  etl_lib:
    type: whl
    build: uv build --wheel
    path: .

# resources/orders_job.yml
resources:
  jobs:
    orders_job:
      environments:
        - environment_key: default
          spec:
            environment_version: "4"
            dependencies:
              - ../dist/*.whl
      tasks:
        - task_key: transform
          environment_key: default
          notebook_task:
            notebook_path: ../src/transform.py
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. `databricks bundle validate -t prod` resolves variables and checks the YAML.
2. `databricks bundle deploy -t prod` runs the **artifact build** (`uv build --wheel`), uploads `etl_lib-0.3.0-py3-none-any.whl` to the bundle's workspace files, then creates or updates the job.
3. When the job starts, serverless compute creates the task's **environment** and installs the wheel.
4. `from etl_lib.cleaning import normalize_phone` now works, because the package is installed, not found through a path.

</div>

<div class="sc-step" data-label="Result" markdown>

The job runs the same code you tested, packaged as a versioned wheel. For classic job clusters you'd use `libraries: - whl: ../dist/*.whl` on the task instead of an environment. For a quick notebook test, `%pip install` of the wheel also works, but it only lasts for that notebook session.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Which option installs a wheel for a serverless notebook task?"* → an **environment** with `dependencies`. Cluster-scoped `libraries` don't apply to serverless. And if you rebuild the wheel without bumping its version, already-running clusters may keep the old copy, so bump the version or restart.

</div>

</div>

---

## Key takeaways

- A bundle = `databricks.yml` + resource YAML + source code + targets. It's declarative and idempotent.
- Put shared logic in a **package** under `src/`, build a **wheel artifact**, and reference it from job `environments` and pipeline `environment.dependencies`.
- `mode: development` prefixes names and pauses schedules. `mode: production` plus `run_as` a service principal is the production pattern.
- Serverless: **no init scripts, no JARs**. Dependencies come from the environment version plus your pip list.
- Most install failures are **version conflicts with preinstalled packages**, **network or permission problems**, or **stale wheel versions**. Never install `pyspark` onto Databricks compute.

---

## Practice questions

<div class="mcq" data-answer="B" markdown>
**Q1.1** A team wants each developer to deploy their own copy of a bundle's jobs into the shared dev workspace without overwriting each other's jobs or triggering production schedules. What should the dev target use?

- A. `mode: production` with a different `root_path` for each developer
- B. `mode: development`
- C. A separate Git branch for each developer, with no change to the target
- D. `run_as` set to each developer's user name

??? success "Answer"
    **B.** Development mode prefixes resource names with the deploying user (`[dev name]`) and pauses schedules and triggers, so copies don't collide or run on a schedule. Production mode is for shared, locked-down deployments.
</div>

<div class="mcq" data-answer="C" markdown>
**Q1.2** Where in a bundle project should a reusable `standardize_addresses(df)` function used by three jobs and one pipeline live?

- A. In a notebook that each job calls with `%run`
- B. Copied into each job's notebook, so jobs can change independently
- C. In a Python package under `src/`, built as a wheel artifact and added as a dependency of the jobs and the pipeline
- D. In a workspace folder that an init script copies onto each cluster

??? success "Answer"
    **C.** A package gives one versioned, testable source of truth that every resource installs. `%run` isn't a real import, copies drift, and init scripts aren't available on serverless.
</div>

<div class="mcq" data-answer="A" markdown>
**Q1.3** After a serverless job's environment dependencies were changed to add a third-party library, tasks now fail with Py4J errors when they create DataFrames. The library's `requirements` include `pyspark`. What's the best fix?

- A. Stop the library from installing its own `pyspark`, for example by installing it with `--no-deps` and adding its other requirements explicitly
- B. Switch the job to a larger serverless performance mode
- C. Add `pyspark` to the environment dependencies with the latest version
- D. Add an init script that uninstalls pyspark

??? success "Answer"
    **A.** A second `pyspark` overrides the runtime's Spark integration. Prevent it from being installed. Serverless doesn't support init scripts, and compute size has nothing to do with it.
</div>

<div class="mcq" data-answer="D" markdown>
**Q1.4** A developer redeploys a bundle with a bug fix in `src/sales_etl/transforms.py`, but the job on a classic all-purpose cluster still runs the old logic. `pyproject.toml` still says `version = "0.4.2"`. What's the most likely reason?

- A. Bundles only deploy notebooks, not wheels
- B. The job needs `mode: production` to install wheels
- C. Wheel tasks always run the version installed when the job was first created
- D. The cluster already has `sales_etl 0.4.2` installed and reuses it because the version didn't change

??? success "Answer"
    **D.** Installed libraries persist on a running classic cluster, and the same version number looks identical to pip. Bump the version (or restart the cluster). In general, prefer job compute or serverless for jobs so each run gets a clean environment.
</div>

<div class="mcq" data-answer="B" markdown>
**Q1.5** A pipeline on serverless needs a private package hosted on the company's internal PyPI mirror. Installs time out. What should the team do?

- A. Add an init script that sets `PIP_INDEX_URL`
- B. Have a workspace admin configure the private repository as the default Python package repository for serverless (or allow it in the network policy), or upload the wheel to a Unity Catalog volume and install it from there
- C. Use `%pip install` with `--trusted-host` in every source file
- D. Switch to a SQL warehouse

??? success "Answer"
    **B.** Serverless reaches package indexes through workspace-level settings and egress controls. Init scripts aren't supported on serverless. Uploading the wheel to a volume avoids the network path entirely.
</div>

<div class="mcq" data-answer="C" markdown>
**Q1.6** In a bundle, a job resource file at `resources/etl.job.yml` lists `- ../dist/*.whl` under `environments.spec.dependencies`. What does that path refer to?

- A. A folder in the workspace called `dist` at the workspace root
- B. A volume called `dist`
- C. The wheel built by the bundle's artifact build, resolved relative to the resource file, which the bundle uploads and rewrites to its workspace location
- D. Nothing. Wildcards aren't allowed, so the deploy fails.

??? success "Answer"
    **C.** Local paths in bundle configuration are relative to the file that declares them. During deploy the CLI builds the artifact, uploads it, and replaces the local path with the uploaded location.
</div>

<div class="mcq" data-answer="A" markdown>
**Q1.7** Which pair of capabilities is **not** available on serverless compute for jobs?

- A. Init scripts and JAR libraries
- B. PyPI packages and wheel files from volumes
- C. Notebook tasks and Python script tasks
- D. Job parameters and task values

??? success "Answer"
    **A.** Serverless supports Python dependencies (PyPI, wheels, requirements files) and all the usual task types and parameters. It doesn't run init scripts or attach JARs/Maven libraries. Use classic job compute for those.
</div>

<div class="mcq" data-answer="D" markdown>
**Q1.8** A notebook has `%pip install xyz==2.0` in cell 7. Cells 1–6 define DataFrames and variables that cell 8 uses, and cell 8 fails with `NameError`. Why?

- A. `%pip` isn't supported in notebooks attached to serverless compute
- B. `xyz` conflicts with a preinstalled package
- C. `%pip` installs the library on every node, which resets Spark
- D. `%pip` restarts the Python process, so everything defined in cells 1–6 was lost

??? success "Answer"
    **D.** Notebook-scoped installs restart the Python interpreter. Put `%pip` cells at the top of the notebook.
</div>

<div class="mcq" data-answer="B" markdown>
**Q1.9** A production job deployed by a bundle must not depend on the employee who deployed it. Which configuration achieves this?

- A. `mode: development` in the prod target
- B. `run_as` with a service principal in the prod target, with deployments done by CI using that principal's credentials
- C. Sharing the deployer's personal access token with the team
- D. Setting the job owner to the `admins` group

??? success "Answer"
    **B.** Running as a service principal removes the dependency on a person's account and permissions. CI authenticates as that principal (preferably with OAuth or workload identity federation, not personal tokens).
</div>

---
chapter: "Part 8 · Debugging & deploying (10%)"
---
# 18. Deployment: Bundles, Git Folders and CI/CD

<span class="obj">8.3</span> Deploy resources with Declarative Automation Bundles
<span class="obj">8.4</span> Set up Git-based CI/CD with Git folders

[Chapter 1](01-bundles-dependencies.md) covered what a bundle is, its layout and how code and libraries get onto compute. This chapter is about **deploying**: targets and modes, identities, the commands you run, bringing existing jobs under a bundle, Git folders, and a full CI/CD pipeline. You already know Jenkins-style CI/CD from ADP and have used GitHub Actions; the exam wants the Databricks-specific parts.

---

## 18.1 Targets and deployment modes

```yaml
# databricks.yml
bundle:
  name: sales_etl

include:
  - resources/*.yml

variables:
  catalog:
    description: Target catalog
    default: dev
  warehouse_id:
    lookup:
      warehouse: "Shared Serverless"      # resolved to the ID at deploy time

targets:
  dev:
    mode: development
    default: true
    workspace:
      host: https://adb-111.azuredatabricks.net

  staging:
    workspace:
      host: https://adb-222.azuredatabricks.net
    variables:
      catalog: staging
    run_as:
      service_principal_name: 6f3c…-staging-sp

  prod:
    mode: production
    workspace:
      host: https://adb-333.azuredatabricks.net
      root_path: /Workspace/Shared/.bundle/${bundle.name}/${bundle.target}
    variables:
      catalog: prod
    run_as:
      service_principal_name: 9a1d…-prod-sp
    permissions:
      - group_name: data-platform-oncall
        level: CAN_MANAGE
      - group_name: analysts
        level: CAN_VIEW
```

| | `mode: development` | `mode: production` |
|---|---|---|
| Resource names | Prefixed `[dev your_name]` so each developer gets their own copy | As written |
| Schedules and triggers | **Paused** | Active |
| Default root path | Your user folder | You set a shared path |
| Concurrency | Concurrent runs allowed, compute overrides allowed (`--cluster-id`) | No cluster override |
| Checks | Few | Validates that a **run identity** is set suitably, and warns or fails on risky settings such as a branch override or personal paths |

**Presets** fine-tune behaviour per target (e.g. `name_prefix`, `trigger_pause_status`, `jobs_max_concurrent_runs`, `tags`, `pipelines_development`), and modes are really bundles of presets.

Per-target overrides merge with the top-level definition, so you can change, say, a job's cluster size only in prod:

```yaml
targets:
  prod:
    resources:
      jobs:
        sales_job:
          job_clusters:
            - job_cluster_key: main
              new_cluster: { num_workers: 8 }
```

Substitutions you'll see: `${bundle.name}`, `${bundle.target}`, `${var.catalog}`, `${workspace.current_user.userName}`, `${workspace.current_user.short_name}`, `${resources.jobs.sales_job.id}`, `${resources.pipelines.sales_pipeline.id}`.

!!! question "How the exam asks"
    *"Two developers deploy the same bundle to the dev workspace and overwrite each other's job."* → use `mode: development` (per-user name prefixes and paths). *"After deploying to dev, the job ran on its schedule and wrote to production tables."* → dev mode pauses schedules; and the catalog should be a per-target **variable**.

---

## 18.2 Identities, permissions and authentication

- **`run_as`**: the identity jobs and pipelines run as. In staging and prod, use a **service principal**, so runs don't depend on a person's account and permissions are controlled centrally.
- **Deploying identity**: who runs `bundle deploy`. In CI that's also a service principal. It needs permission to create the resources and, if `run_as` differs, the **Service Principal User** role on the run-as principal.
- **`permissions`** at the top level (or per resource) set ACLs on everything the bundle deploys, such as CAN_VIEW for analysts and CAN_MANAGE_RUN for on-call ([§15.1](15-security.md)).
- **Authentication for automation**:

| Method | Use | Notes |
|---|---|---|
| **Workload identity federation** (OIDC from GitHub Actions, Azure DevOps, GitLab…) | CI/CD | **No stored secret**: the CI system's short-lived token is exchanged for a Databricks token. Preferred. |
| **OAuth machine-to-machine** (client ID + secret of a service principal) | CI/CD, scripts | Secret stored in the CI secret store |
| **OAuth user-to-machine** (`databricks auth login`) | Developers locally | Browser login, tokens refreshed automatically |
| **Personal access tokens** | Legacy | Long-lived and tied to a person. Avoid for production automation. |

---

## 18.3 Deploying with the CLI

```bash
databricks bundle init default-python          # start from a template (or a custom template)
databricks bundle validate -t prod             # schema, references, variables, permissions
databricks bundle deploy -t dev                # build artifacts, upload files, create/update resources
databricks bundle run -t dev sales_job         # run a job or pipeline by its resource key
databricks bundle run -t dev sales_pipeline --refresh-all
databricks bundle summary -t prod              # what's deployed, with links
databricks bundle deploy -t prod --var="catalog=prod_eu"
databricks bundle destroy -t dev               # delete everything this bundle deployed to the target
```

### Bringing existing resources under a bundle

```bash
# Generate YAML (and download notebooks) for a job built in the UI
databricks bundle generate job --existing-job-id 123456 --key sales_job

# Link the bundle resource to the existing job so deploy updates it instead of creating a copy
databricks bundle deployment bind sales_job 123456 -t prod
databricks bundle deployment unbind sales_job -t prod
```

Facts worth knowing:

- Deploys are **declarative and stateful**: the bundle keeps deployment state in the workspace (under the root path). Removing a resource from YAML and deploying again **deletes** it.
- A **deployment lock** stops two deploys to the same target running at once.
- Resource types include **jobs, pipelines, schemas, volumes, dashboards, apps, model serving endpoints, registered models, experiments, clusters, SQL warehouses, quality monitors, secret scopes** and more, so a whole data product (schema + pipeline + job + dashboard) can ship together.
- **Custom templates** (`databricks bundle init <git-url>`) standardize new projects across teams.
- `bundle validate` catches YAML and reference errors; it doesn't run your code. Tests do that ([Ch 6](06-testing.md)).

!!! danger "Exam traps"
    - Editing a bundle-deployed job **in the UI** is overwritten by the next `bundle deploy`. Production jobs should be changed in Git only (prod-mode deployments can mark resources as managed by a bundle).
    - `bundle destroy` deletes the deployed jobs and pipelines (and pipeline-managed tables can go with them). It's not a "pause".
    - To adopt a UI-created job, **generate + bind**. Deploying the generated YAML without binding creates a **second** job.

---

## 18.4 Git folders

**Git folders** (formerly Repos) clone a Git repository into the workspace, so notebooks, Python files and bundle sources are versioned.

| You can | Notes |
|---|---|
| Clone a repo, create and switch branches | GitHub, GitLab, Azure DevOps, Bitbucket, AWS CodeCommit … |
| Commit and push, pull, merge, rebase, resolve conflicts | From the Git dialog in the workspace |
| Edit files (`.py`, `.sql`, `.ipynb`, `.yml`) and import modules from the repo | Python modules in the folder are importable from notebooks in it |
| Use sparse checkout | For large monorepos |
| Deploy and run a bundle from the workspace | The workspace can deploy a bundle located in a Git folder |

Credentials: each user links their Git provider (personal token or a Git provider app); service principals can have Git credentials too, for automation.

### Patterns

```mermaid
flowchart LR
  D1[Developer Git folder<br/>/Users/alice/sales_etl<br/>feature branch] -- push --> R[(Remote repo)]
  D2[Developer Git folder<br/>/Users/bob/sales_etl] -- push --> R
  R -- PR + review + CI --> M[main]
  M -- CI: bundle deploy -t prod --> P[Prod jobs & pipelines<br/>running from deployed files]
```

- Each developer works in **their own Git folder** on a feature branch. Don't share one folder for development.
- Production runs from **deployed** code (bundle deploy from CI), not from someone's Git folder.
- Alternatively, a job task can run directly from Git with **`git_source`** (a branch, tag or commit). Pin a **tag or commit** for production reproducibility; a branch can change under you.
- A production Git folder (if used) is updated only by automation (e.g. the Repos API `update` to a branch or tag after merge), never edited by hand.

!!! question "How the exam asks"
    *"Ensure a production job always runs exactly the reviewed code."* → deploy with a bundle from CI after merge, or use `git_source` pinned to a **tag/commit**, not a branch name, and not a developer's Git folder.

---

## 18.5 CI/CD with bundles

A typical pipeline:

```mermaid
flowchart LR
  PR[Pull request] --> UT[Unit tests<br/>pytest + Databricks Connect]
  UT --> VAL[bundle validate]
  VAL --> STG[bundle deploy -t staging<br/>+ run integration job]
  STG --> MERGE[Merge to main]
  MERGE --> PROD[bundle deploy -t prod<br/>service principal]
```

GitHub Actions with workload identity federation (no stored secret):

```yaml
# .github/workflows/deploy.yml
name: deploy
on:
  pull_request:
  push:
    branches: [main]

permissions:
  id-token: write        # allows the OIDC token
  contents: read

jobs:
  test-and-stage:
    runs-on: ubuntu-latest
    env:
      DATABRICKS_HOST: ${{ vars.STAGING_HOST }}
      DATABRICKS_CLIENT_ID: ${{ vars.STAGING_SP_CLIENT_ID }}
      DATABRICKS_AUTH_TYPE: github-oidc
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: pip install -r requirements-dev.txt && pytest tests/unit
      - run: databricks bundle validate -t staging
      - run: databricks bundle deploy -t staging
      - run: databricks bundle run -t staging integration_tests

  prod:
    if: github.ref == 'refs/heads/main'
    needs: test-and-stage
    runs-on: ubuntu-latest
    environment: production          # optional manual approval
    env:
      DATABRICKS_HOST: ${{ vars.PROD_HOST }}
      DATABRICKS_CLIENT_ID: ${{ vars.PROD_SP_CLIENT_ID }}
      DATABRICKS_AUTH_TYPE: github-oidc
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle deploy -t prod
```

The same steps work in Jenkins, Azure DevOps or GitLab: install the CLI, authenticate as a service principal, `validate`, `deploy -t <target>`, `run` tests.

Promotion rules the exam likes:

- **Same code, different config**: promote the same commit through dev → staging → prod; only target variables differ.
- **Separate workspaces (or at least catalogs) per environment**, with workspace-catalog binding.
- **Tests gate deploys**: unit tests on every PR, integration tests in staging before prod.
- **Service principals deploy and run** in staging and prod. Humans don't deploy to prod from laptops.

<iframe class="anim-frame" src="../../assets/animations/ci-cd.html" loading="lazy" title="Animation: CI/CD with bundles"></iframe>
<div class="anim-print-note">Animation (online version): A pull request running tests and a staging deploy, then a merge deploying to prod as a service principal.</div>

---

## 18.6 Lab

1. `databricks bundle init default-python`, add `staging` and `prod` targets with different `catalog` variables, and deploy to dev. Check the `[dev …]` prefix and the paused schedule.
2. Build a job in the UI, then `bundle generate job` + `deployment bind`, change a setting in YAML and deploy. Confirm no second job appears.
3. Create a Git folder for your book repo, make a branch, edit a page, commit and push.
4. Add the workflow above to a test repo with a service principal set up for GitHub OIDC (federation policy), and run it.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 18.1: A dev deploy that wrote to production tables" markdown>

<div class="sc-step" data-label="Problem" markdown>

A developer ran `databricks bundle deploy -t dev`. An hour later the dev copy of the job ran on its schedule and overwrote `prod.sales.orders`. How do you set up the bundle so this can't happen?

</div>

<div class="sc-step" data-label="Data" markdown>

```yaml
# databricks.yml (before)
targets:
  dev:
    workspace: {host: https://adb-111.azuredatabricks.net}
  prod:
    workspace: {host: https://adb-111.azuredatabricks.net}
resources:
  jobs:
    orders_job:
      schedule: {quartz_cron_expression: "0 0 * * * ?", timezone_id: Asia/Kolkata}
      parameters: [{name: catalog, default: prod}]
```

</div>

<div class="sc-step" data-label="Code" markdown>

```yaml
# databricks.yml (after)
variables:
  catalog: {default: dev}

targets:
  dev:
    mode: development          # prefixes names, pauses schedules
    default: true
    workspace: {host: https://adb-111.azuredatabricks.net}
  prod:
    mode: production
    workspace: {host: https://adb-111.azuredatabricks.net,
                root_path: /Workspace/Shared/.bundle/${bundle.name}/prod}
    variables:
      catalog: prod
    run_as:
      service_principal_name: 7f3c…   # the prod SP's application ID

resources:
  jobs:
    orders_job:
      parameters: [{name: catalog, default: "${var.catalog}"}]
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **`mode: development`** names the job `[dev priya] orders_job`, so each developer gets their own copy, and **pauses its schedules and triggers**. It won't run until someone starts it.
2. **The catalog is a variable**: dev deploys point at the `dev` catalog, and only the prod target sets `catalog: prod`.
3. **`mode: production`** checks the deploy settings (for example, that `root_path` is set so only one copy exists), and **`run_as`** makes the job run as a service principal, not as whoever deployed it.
4. Grants then keep developers' identities from writing to `prod` at all, which is the backstop if a setting is wrong.

<table><thead><tr><th>target</th><th>job name</th><th>schedule</th><th>writes to</th><th>runs as</th></tr></thead><tbody>
<tr class="row-chg"><td>dev</td><td>[dev priya] orders_job</td><td>paused</td><td>dev catalog</td><td>priya</td></tr>
<tr><td>prod</td><td>orders_job</td><td>active</td><td>prod catalog</td><td>service principal</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

A dev deploy can no longer touch production: it's paused, it's pointed at dev tables, and the developer has no write access to prod. Production changes go out through CI/CD, which deploys `-t prod` as the service principal.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Two developers deploying the same bundle overwrite each other's job"* → `mode: development` (per-user prefixes and paths). *"A prod deploy by a user fails and asks for `workspace.root_path` to be set"* → that's production mode's safety check doing its job; deploy as the service principal from CI/CD.

</div>

</div>

---

## Key takeaways

- Targets carry per-environment workspaces, variables, `run_as` and permissions. **Development mode** = name prefixes, paused schedules; **production mode** = stricter checks.
- `validate` → `deploy` → `run`; `summary`, `destroy`; `generate` + `deployment bind` to adopt existing resources.
- Deploys are stateful: removing a resource from YAML deletes it; UI edits get overwritten.
- Service principals run and deploy; prefer **workload identity federation**, then OAuth M2M; avoid PATs.
- Git folders for development per user; production from CI deployments or `git_source` pinned to a tag/commit.
- CI/CD: unit tests → validate → staging deploy + integration tests → prod deploy.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q18.1** Five developers deploy the same bundle to a shared dev workspace and keep overwriting each other's jobs. What is the simplest fix?

- A. Give each developer a separate bundle name
- B. Use `bundle destroy` before each deploy
- C. Set `mode: development` on the dev target, which prefixes resource names and paths per user
- D. Deploy only from CI

??? success "Answer"
    **C.** Development mode isolates each developer's deployment with a `[dev username]` prefix and a per-user root path.
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q18.2** A team built a job in the UI and now wants to manage it with a bundle without creating a duplicate job. What should they do?

- A. `databricks bundle generate job --existing-job-id …`, then `databricks bundle deployment bind` the resource to the existing job ID, then deploy
- B. Copy the job JSON into `databricks.yml` and deploy
- C. Delete the job and redeploy it from YAML with the same name
- D. Run `databricks bundle summary`

??? success "Answer"
    **A.** Generating writes the YAML; binding links it to the existing job so deploy updates it.
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q18.3** A production job deployed with a bundle was hot-fixed in the UI. The next CI deployment ran. What happened to the hotfix?

- A. It was merged with the bundle definition
- B. The deploy failed because of a conflict
- C. It was preserved because UI changes take priority
- D. It was overwritten by the bundle's definition

??? success "Answer"
    **D.** The bundle is the source of truth. Make the fix in Git and redeploy.
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q18.4** Which authentication setup is most secure for deploying bundles from GitHub Actions?

- A. A personal access token of the team lead stored as a repository secret
- B. Workload identity federation: GitHub's OIDC token exchanged for a Databricks token for a service principal
- C. The service principal's client secret committed to the repo
- D. A username and password

??? success "Answer"
    **B.** Federation needs no long-lived secret, and the deploying identity is a service principal.
</div>

<div class="mcq" data-answer="C" data-section="8" markdown>
**Q18.5** A production job task runs a notebook directly from Git with `git_source`. Which setting best guarantees that only reviewed, released code runs?

- A. `git_branch: main`
- B. `git_branch` set to each developer's feature branch
- C. `git_tag` (or `git_commit`) pointing at the release
- D. A Git folder in the job owner's user directory

??? success "Answer"
    **C.** A tag or commit is immutable. A branch moves whenever someone merges.
</div>

<div class="mcq" data-answer="A" data-section="8" markdown>
**Q18.6** In a bundle, which setting makes production jobs run as a service principal rather than as the person or CI identity that deployed them?

- A. `run_as` in the prod target
- B. `permissions` with `CAN_MANAGE`
- C. `mode: production`
- D. `workspace.root_path`

??? success "Answer"
    **A.** `run_as` sets the execution identity. Permissions control who can view or manage, not who runs.
</div>

<div class="mcq" data-answer="D" data-section="8" markdown>
**Q18.7** What does `databricks bundle deploy -t prod` do when a job that was previously in the bundle has been removed from the YAML?

- A. Leaves the job unchanged
- B. Pauses the job's schedule
- C. Fails until the job is deleted manually
- D. Deletes the job, because the bundle tracks the resources it owns

??? success "Answer"
    **D.** Bundles are declarative and keep state. Resources removed from the definition are removed on the next deploy.
</div>

<div class="mcq" data-answer="B" data-section="8" markdown>
**Q18.8** What is the recommended way for several engineers to develop the same project in the workspace?

- A. One shared Git folder edited by everyone
- B. Each engineer uses their own Git folder on a feature branch, pushes, and merges through pull requests
- C. Each engineer copies the notebooks to their home folder without Git
- D. Everyone edits the production Git folder directly

??? success "Answer"
    **B.** Per-user Git folders with branches avoid overwriting each other, and pull requests gate what reaches main.
</div>

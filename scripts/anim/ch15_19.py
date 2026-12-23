from dsl import *

# ---------- Ch 15: right to erasure ----------
items = [
 B("req", 20, 20, 250, 60, "Request: erase customer\nC-1042 within 30 days", cls="small", color="purple"),
 B("map", 20, 100, 250, 150, "Where does C-1042 live?\n• bronze.raw_events\n• silver.customers\n• silver.orders\n• gold.customer_ltv\nfind it with lineage + tags (pii)", cls="small", center=False),
 B("del", 300, 20, 500, 80, "DELETE FROM silver.customers WHERE id = 'C-1042';\nDELETE FROM silver.orders WHERE customer_id = 'C-1042';\n... and bronze; then refresh gold", mono=True, cls="small", center=False, color="red"),
 B("dv", 300, 120, 500, 60, "With deletion vectors the rows are only MARKED deleted. The bytes are\nstill in the Parquet files, and old versions still reference them.", cls="small", color="amber"),
 B("purge", 300, 200, 500, 50, "REORG TABLE silver.customers APPLY (PURGE);   -- rewrite files", mono=True, cls="small", color="amber"),
 B("vac", 300, 270, 500, 50, "VACUUM silver.customers;   -- after retention, files physically gone", mono=True, cls="small", color="green"),
 B("stream", 20, 270, 250, 140, "Streaming readers of\nthese tables will fail on\nthe delete. Restart with\nskipChangeCommits = true,\nor use CDF so downstream\ntables get the delete too.", cls="small", color="red"),
 B("pseudo", 300, 340, 500, 70, "Design tip: keep PII in one table keyed by a surrogate id; other\ntables hold only the id, so erasure touches one table. Hashing ids\nis pseudonymization (still personal data), not anonymization.", cls="small", center=False),
]
steps = [
 {"cap": "<b>A deletion request arrives.</b> You must remove one customer's data everywhere it lives.", "on": ["req"], "hl": ["req"]},
 {"cap": "<b>Find every copy</b> using lineage and PII tags, including bronze, which is append-only by design.", "on": ["map"], "hl": ["map"]},
 {"cap": "<b>Delete the rows</b> in every table and refresh or re-derive the aggregates.", "on": ["del"], "hl": ["del"]},
 {"cap": "<b>Not done yet.</b> Deletion vectors only mark rows, and time travel can still read old versions.", "on": ["dv"], "hl": ["dv"]},
 {"cap": "<b>Purge</b> rewrites the files without the deleted rows.", "on": ["purge"], "hl": ["purge"]},
 {"cap": "<b>VACUUM</b> after the retention period removes the old files from storage. Now the data is truly gone.", "on": ["vac"], "hl": ["vac"]},
 {"cap": "<b>Streams break on deletes</b> in a source table. Plan for it: <code>skipChangeCommits</code> or propagate deletes with CDF.", "on": ["stream"], "hl": ["stream"]},
 {"cap": "<b>Design for erasure</b> so a request touches as few tables as possible.", "on": ["pseudo"], "hl": ["pseudo"]},
]
page("erasure", "Right to erasure on Delta tables", "Delete, purge, vacuum, and what streams do", 820, 420, items, steps)

# ---------- Ch 16: tags and comments ----------
items = [
 B("cat", 20, 30, 220, 50, "catalog: main", color="blue", solid=True),
 B("sch", 60, 110, 220, 50, "schema: main.crm", color="teal", solid=True),
 B("tbl", 100, 190, 260, 50, "table: main.crm.customers", color="purple", solid=True),
 B("col", 140, 270, 260, 50, "column: email", color="acc", solid=True),
 A("a1", 130, 82, 130, 108, hide=False), A("a2", 170, 162, 170, 188, hide=False), A("a3", 210, 242, 210, 268, hide=False),
 B("t1", 420, 30, 380, 50, "ALTER CATALOG main SET TAGS ('env' = 'prod')", mono=True, cls="small", color="blue"),
 B("t2", 420, 190, 380, 50, "COMMENT ON TABLE ... IS 'One row per customer'", mono=True, cls="small", color="purple"),
 B("t3", 420, 270, 380, 50, "ALTER TABLE ... ALTER COLUMN email\n  SET TAGS ('pii' = 'email')", mono=True, cls="small", color="acc", center=False),
 B("find", 20, 345, 380, 65, "SELECT * FROM system.information_schema\n  .column_tags WHERE tag_name = 'pii'", mono=True, cls="small", center=False, color="green"),
 B("use", 420, 345, 380, 65, "Tags drive search and discovery, ABAC policies\n(mask every column tagged pii) and audits.\nComments feed AI-generated docs and search.", cls="small", center=False, color="green"),
 B("gov", 420, 110, 380, 50, "Governed tags: only allowed users and values", cls="small", color="amber"),
]
steps = [
 {"cap": "<b>The Unity Catalog hierarchy:</b> catalog → schema → table → column. Tags can sit at every level.", "on": ["cat", "sch", "tbl", "col"], "hl": ["cat"]},
 {"cap": "<b>Tag a catalog</b> to describe the environment or owner of everything inside it.", "on": ["t1"], "hl": ["t1", "cat"]},
 {"cap": "<b>Governed tags</b> restrict who can apply a tag and which values are allowed, so tags stay trustworthy.", "on": ["gov"], "hl": ["gov"]},
 {"cap": "<b>Comments</b> describe what a table or column means. They power search and documentation.", "on": ["t2"], "hl": ["t2", "tbl"]},
 {"cap": "<b>Tag sensitive columns</b>, for example <code>pii = email</code>.", "on": ["t3"], "hl": ["t3", "col"]},
 {"cap": "<b>Find them later</b> through information_schema tag views.", "on": ["find"], "hl": ["find"]},
 {"cap": "<b>Tags do real work:</b> ABAC policies can mask or filter based on tags, so new tagged columns are protected automatically.", "on": ["use"], "hl": ["use"]},
]
page("tags", "Tags and comments for discovery and governance", "Tag once, find and protect everywhere", 820, 420, items, steps)

# ---------- Ch 17: diagnosing an OOM ----------
items = [
 B("err", 20, 20, 780, 50, "Job run failed: SparkException: Job aborted due to stage failure: Task 37 in stage 12.0 failed 4 times\n... ExecutorLostFailure (executor 5 exited ... Container killed: exceeding memory limits)", mono=True, cls="small", center=False, color="red"),
 B("s1", 20, 90, 250, 120, "1 Spark UI → Stages\nstage 12: 199 tasks done in\n~20 s, task 37 ran 14 min\nthen failed", cls="small", center=False, color="amber"),
 B("s2", 285, 90, 250, 120, "2 Task metrics for stage 12\nshuffle read: median 40 MB,\nmax 9.8 GB (task 37)\nspill (disk): 6 GB", cls="small", center=False, color="amber"),
 B("s3", 550, 90, 250, 120, "3 SQL / query profile\nSortMergeJoin on customer_id;\ncustomer_id = NULL for 30%\nof orders rows", cls="small", center=False, color="amber"),
 B("dx", 20, 230, 780, 50, "Diagnosis: skewed join key (NULL) → one huge partition → one task spills, then runs out of memory.", cls="small", color="purple"),
 B("f1", 20, 300, 250, 110, "Fix the data\nfilter NULL keys before the\njoin (they can't match), or\nhandle them separately", cls="small", center=False, color="green"),
 B("f2", 285, 300, 250, 110, "Let AQE help\nskewJoin enabled; or salt\nthe hot key; or broadcast\nthe small side", cls="small", center=False, color="green"),
 B("f3", 550, 300, 250, 110, "Not the fix\nbigger cluster for every\ntask: costs more and the\none task is still huge", cls="small", center=False, color="red"),
]
steps = [
 {"cap": "<b>The run failed.</b> The message says a task failed 4 times and the executor was killed for using too much memory.", "on": ["err"], "hl": ["err"]},
 {"cap": "<b>Stages tab:</b> almost every task finished fast; one task ran for 14 minutes. One slow task means skew.", "on": ["s1"], "hl": ["s1"]},
 {"cap": "<b>Task metrics</b> confirm it: one task read 9.8 GB of shuffle data while the median read 40 MB, and it spilled.", "on": ["s2"], "hl": ["s2"]},
 {"cap": "<b>The query plan</b> shows which operation: a sort-merge join on a key that is NULL for a third of the rows.", "on": ["s3"], "hl": ["s3"]},
 {"cap": "<b>Diagnosis</b> in one sentence links symptom, cause and the operation.", "on": ["dx"], "hl": ["dx"]},
 {"cap": "<b>Fix the cause:</b> NULL keys can't match in an inner join, so filter them first.", "on": ["f1"], "hl": ["f1"]},
 {"cap": "<b>Or spread the load</b> with AQE skew handling, salting or a broadcast join.", "on": ["f2"], "hl": ["f2"]},
 {"cap": "<b>The exam's trap answer</b> is a bigger cluster. It doesn't split the one huge partition.", "on": ["f3"], "hl": ["f3"]},
]
page("oom-diagnosis", "Diagnosing a failed run in the Spark UI", "From error message to root cause", 820, 420, items, steps)

# ---------- Ch 18: CI/CD ----------
items = [
 B("pr", 20, 30, 150, 50, "pull request", color="purple", solid=True),
 B("ci", 200, 20, 280, 140, "", title="CI (on every PR)", color="blue"),
 B("c1", 215, 45, 250, 30, "pytest (unit tests)", mono=True, cls="small"),
 B("c2", 215, 82, 250, 30, "databricks bundle validate", mono=True, cls="small"),
 B("c3", 215, 119, 250, 30, "deploy -t staging + run tests", mono=True, cls="small"),
 B("mg", 20, 200, 150, 50, "merge to main", color="green", solid=True),
 B("cd", 200, 190, 280, 110, "", title="CD (on main)", color="green"),
 B("d1", 215, 215, 250, 30, "databricks bundle deploy -t prod", mono=True, cls="small"),
 B("d2", 215, 255, 250, 30, "(optional) bundle run smoke test", mono=True, cls="small"),
 B("auth", 520, 20, 280, 140, "How CI signs in\nservice principal + OAuth\n(workload identity federation:\nGitHub OIDC token, no\nstored secret)", cls="small", color="amber"),
 B("ws", 520, 190, 280, 110, "Prod workspace\njobs run_as the service\nprincipal; humans have\nCAN_VIEW, not edit", cls="small", color="green"),
 A("a1", 172, 55, 198, 55), A("a2", 172, 225, 198, 225), A("a3", 482, 240, 518, 240),
 B("git", 20, 320, 780, 90, "Git folders vs bundles: Git folders give each developer a synced clone for interactive work.\nBundles are what CI/CD deploys. Don't run production from a Git folder; deploy a bundle as a SP.\nEditing prod code in the UI breaks the \"Git is the source of truth\" rule; the next deploy overwrites it.", cls="small", center=False),
]
steps = [
 {"cap": "<b>A developer opens a pull request</b> with code and bundle changes.", "on": ["pr"], "hl": ["pr"]},
 {"cap": "<b>CI runs checks</b>: unit tests, bundle validation, then a deploy to a staging target with integration tests.", "on": ["ci", "c1", "c2", "c3", "a1"], "hl": ["ci"]},
 {"cap": "<b>CI authenticates as a service principal.</b> With OAuth workload identity federation there is no long-lived token to leak.", "on": ["auth"], "hl": ["auth"]},
 {"cap": "<b>After merge</b>, CD deploys the same bundle to the production target.", "on": ["mg", "cd", "d1", "d2", "a2"], "hl": ["cd"]},
 {"cap": "<b>Production runs as the service principal</b>; people can view runs but not change the job by hand.", "on": ["ws", "a3"], "hl": ["ws"]},
 {"cap": "<b>Git folders</b> are for development; bundles are the deployment unit.", "on": ["git"], "hl": ["git"]},
]
page("ci-cd", "CI/CD with bundles", "Pull request → checks → deploy as a service principal", 820, 420, items, steps)

# ---------- Ch 19: star schema ----------
items = [
 B("f", 300, 160, 220, 110, "fact_sales\nsale_id, date_key,\nproduct_key, store_key,\nqty, amount", cls="small", color="acc"),
 B("dd", 40, 30, 200, 80, "dim_date\ndate_key, day, month,\nquarter, is_holiday", cls="small", color="blue"),
 B("dp", 580, 30, 200, 80, "dim_product\nproduct_key (identity),\nsku, name, category", cls="small", color="teal"),
 B("ds", 580, 300, 200, 90, "dim_store (SCD2)\nstore_key, store_id, city,\n__START_AT, __END_AT", cls="small", color="purple"),
 B("dc", 40, 300, 200, 90, "Facts: many rows, narrow,\nnumbers + foreign keys.\nDims: few rows, wide,\ndescriptive text.", cls="small"),
 A("l1", 298, 180, 242, 90), A("l2", 522, 180, 578, 90), A("l3", 522, 250, 578, 320),
 B("pk", 260, 20, 310, 110, "CONSTRAINT pk PRIMARY KEY (product_key) RELY\n... FOREIGN KEY (product_key)\n    REFERENCES dim_product\nInformational, not enforced. RELY lets\nthe optimizer remove unneeded joins.", mono=True, cls="small", center=False, color="amber"),
 B("lay", 270, 290, 290, 110, "Layout: liquid clustering on the\nfact by date_key (and a common\nfilter); small dims need none.\nIdentity columns generate\nsurrogate keys.", cls="small", color="green"),
]
steps = [
 {"cap": "<b>The fact table</b> records events (sales) as numbers plus keys to the dimensions.", "on": ["f"], "hl": ["f"]},
 {"cap": "<b>Dimensions</b> describe the who, what, where and when.", "on": ["dd", "dp", "l1", "l2"], "hl": ["dd", "dp"]},
 {"cap": "<b>An SCD Type 2 dimension</b> keeps history, so a sale joins to the store's attributes as they were at the time.", "on": ["ds", "l3"], "hl": ["ds"]},
 {"cap": "<b>Shapes differ</b>: long and narrow facts, short and wide dimensions.", "on": ["dc"], "hl": ["dc"]},
 {"cap": "<b>Keys and constraints.</b> Primary and foreign keys are informational in Databricks. With RELY, the optimizer can skip joins it can prove unnecessary.", "on": ["pk"], "hl": ["pk"]},
 {"cap": "<b>Physical layout</b>: cluster the big fact on the columns queries filter by; let identity columns produce surrogate keys.", "on": ["lay"], "hl": ["lay"]},
]
page("star-schema", "A star schema on the lakehouse", "Facts, dimensions, keys and layout", 820, 420, items, steps)

# ---------- Ch 19: materialized view refresh ----------
items = [
 B("mv", 20, 20, 780, 60, "CREATE MATERIALIZED VIEW gold.daily_sales AS\nSELECT date_key, store_key, sum(amount) AS revenue FROM silver.fact_sales GROUP BY ALL", mono=True, cls="small", center=False, color="acc"),
 TB("src", 20, 120, ["date_key", "store", "amount"], [["1222", "S1", "100"], ["1222", "S2", "40"], ["1223", "S1", "70"]], [90, 70, 80], title="silver.fact_sales"),
 TB("res", 300, 120, ["date_key", "store", "revenue"], [["1222", "S1", "100"], ["1222", "S2", "40"], ["1223", "S1", "70"]], [90, 70, 90], head="acc", title="gold.daily_sales"),
 B("new", 20, 240, 240, 40, "+ 1223  S1  30  (new row)", mono=True, cls="small", color="green"),
 TX("r3", 306, 205, "1223    S1     100", cls="mono small", hide=True),
 B("inc", 560, 110, 240, 120, "Incremental refresh\nonly the 1223/S1 group is\nrecomputed (needs Delta\nsources with row tracking\nand serverless)", cls="small", color="green"),
 B("full", 560, 250, 240, 90, "Full recompute when the\nquery can't be incrementalized\n(e.g. some non-deterministic\nfunctions)", cls="small", color="amber"),
 B("sch", 20, 300, 520, 110, "Keeping it fresh\nSCHEDULE EVERY 1 HOUR, TRIGGER ON UPDATE, or a refresh task in a job.\nMVs always return results that match the query on the sources as of the\nlast refresh; streaming tables, by contrast, only append new input.", cls="small", center=False),
]
steps = [
 {"cap": "<b>A materialized view</b> stores the result of a query and keeps it up to date on refresh.", "on": ["mv", "src", "res"], "hl": ["mv"]},
 {"cap": "<b>A new sale arrives</b> for 1223 at store S1.", "on": ["new"], "hl": ["new"]},
 {"cap": "<b>Incremental refresh</b> recomputes only the affected group, so 1223/S1 becomes 100.", "on": ["inc", "r3"], "hl": ["inc", "r3"]},
 {"cap": "<b>Some queries can't be incrementalized</b>, so the refresh recomputes everything. The result is still correct, just slower.", "on": ["full"], "hl": ["full"]},
 {"cap": "<b>Choose how it refreshes</b>: a schedule, when sources change, or from a job.", "on": ["sch"], "hl": ["sch"]},
]
page("mv-refresh", "How a materialized view refreshes", "Incremental when possible, full when needed", 820, 420, items, steps)

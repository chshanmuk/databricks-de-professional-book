from dsl import *

# ---------- Ch 0: how Spark runs a query ----------
items = [
 B("code", 20, 20, 390, 54, 'df = spark.read.table("orders")\n(df.groupBy("country").count().collect())', mono=True, center=False),
 B("drv", 20, 100, 180, 64, "Driver\nplans + schedules", color="purple", solid=True),
 B("plan", 220, 100, 190, 64, "logical → optimized\n→ physical plan", color="purple", cls="small"),
 TX("jobT", 440, 34, "Job 0  (one action = one job)", cls="big", hide=True),
 B("st1", 440, 48, 360, 140, "", title="Stage 1: scan + partial count (map side)", color="blue"),
 C("t1", 490, 120, 16, "blue", "t1"), C("t2", 570, 120, 16, "blue", "t2"), C("t3", 650, 120, 16, "blue", "t3"), C("t4", 730, 120, 16, "blue", "t4"),
 T("pp", 470, 160, "p0          p1          p2          p3", cls="mono small mut"),
 A("shuf", 620, 190, 620, 238, label="shuffle (Exchange)"),
 B("st2", 440, 242, 360, 112, "", title="Stage 2: final count (reduce side)", color="green"),
 C("u1", 560, 305, 16, "green", "t5"), C("u2", 680, 305, 16, "green", "t6"),
 B("res", 20, 250, 390, 70, "collect(): every result row travels\nback to the driver (big result → driver OOM)", color="red", cls="small"),
 A("back", 438, 300, 414, 290),
 B("rule", 20, 350, 780, 60, "Tasks per stage = partitions. Stage boundary = shuffle. Narrow ops (filter, select) stay in one stage;\nwide ops (groupBy, join, distinct, repartition) need a shuffle and start a new stage.", cls="small", color="amber"),
]
steps = [
 {"cap": "<b>Transformations are lazy.</b> <code>read</code>, <code>groupBy</code> and <code>count</code> only describe work. Nothing has run yet.", "on": ["code"], "hl": ["code"]},
 {"cap": "<b>An action</b> (<code>collect</code>) makes the <b>driver</b> turn the code into a logical plan, optimize it with Catalyst, and pick a physical plan.", "on": ["drv", "plan"], "hl": ["plan"]},
 {"cap": "<b>One action = one job.</b> The scheduler cuts the plan into <b>stages</b> wherever data must move between machines (a shuffle).", "on": ["jobT", "st1", "st2", "shuf"], "dim": ["st2", "shuf"]},
 {"cap": "<b>Stage 1</b> runs one <b>task per input partition</b>, 4 here, in parallel on executor cores. Each task counts its own rows per country (partial aggregation).", "on": ["t1", "t2", "t3", "t4", "pp"], "hl": ["st1"]},
 {"cap": "<b>Shuffle.</b> Stage 1 tasks write their partial counts by key to local disk. Stage 2 tasks fetch the rows for their keys. The number of reduce tasks comes from <code>spark.sql.shuffle.partitions</code>, which AQE can coalesce.", "undim": ["st2", "shuf"], "on": ["u1", "u2"], "hl": ["shuf", "st2"]},
 {"cap": "<b>Results return to the driver.</b> Fine for a small count; <code>collect()</code> on a big table pulls everything into driver memory and fails. Prefer writing to a table or <code>limit</code>/<code>display</code>.", "on": ["res", "back"], "hl": ["res"]},
 {"cap": "<b>Read the Spark UI with this model.</b> Jobs → stages → tasks. A slow stage with one long task means skew; many tiny tasks means too many partitions.", "on": ["rule"], "hl": ["rule"]},
]
page("spark-execution", "How Spark runs a query: jobs, stages and tasks", "One action, two stages, six tasks", 820, 430, items, steps)

# ---------- Ch 0: medallion ----------
items = [
 B("src", 20, 20, 170, 50, "cloud storage files", color="grey"),
 B("hb", 220, 20, 180, 50, "Bronze", color="amber", solid=True),
 B("hs", 430, 20, 180, 50, "Silver", color="teal", solid=True),
 B("hg", 640, 20, 160, 50, "Gold", color="acc", solid=True),
 A("a1", 192, 45, 218, 45, hide=False), A("a2", 402, 45, 428, 45, hide=False), A("a3", 612, 45, 638, 45, hide=False),
 B("files", 20, 90, 170, 70, "orders_0001.json\norders_0002.json", mono=True, cls="small"),
 TB("tb", 220, 100, ["raw value"], [['{"id":1,"amt":"20"}'], ['{"id":1,"amt":"20"}'], ['{"id":2,"amt":"x"}'], ['{"id":3,"amt":"35"}']], [180], title="append-only, as received"),
 TB("ts", 430, 100, ["id", "amt"], [["1", "20.00"], ["3", "35.00"]], [60, 120], head="teal", title="typed, deduplicated"),
 B("q", 430, 180, 180, 46, "quarantine: id 2\n(amt not a number)", color="red", cls="small"),
 TB("tg", 640, 100, ["day", "revenue"], [["12-23", "55.00"]], [70, 90], head="acc", title="business aggregate"),
 B("n1", 220, 250, 180, 80, "keeps history, so\nyou can rebuild\neverything downstream", cls="small", color="amber"),
 B("n2", 430, 250, 180, 80, "one clean version of\neach entity; joins\nand conformed types", cls="small", color="teal"),
 B("n3", 640, 250, 160, 80, "shaped for BI and\nML; small, fast\nto query", cls="small", color="acc"),
 B("who", 20, 350, 780, 56, "Typical tools: Auto Loader or a streaming table into bronze; AUTO CDC, expectations and MERGE into silver;\nmaterialized views or metric views for gold.", cls="small"),
]
steps = [
 {"cap": "<b>Files land</b> in cloud storage or a volume. Two order files arrive; one has a duplicate record and one has a bad amount.", "on": ["src", "files"], "hl": ["files"]},
 {"cap": "<b>Bronze</b> stores records exactly as received, append-only, with ingestion metadata. Nothing is fixed here, so the duplicate and the bad row are kept.", "on": ["tb", "n1"], "hl": ["hb", "tb"]},
 {"cap": "<b>Silver</b> casts types, removes the duplicate and enforces quality rules. The bad row goes to a quarantine table instead of breaking the load.", "on": ["ts", "q", "n2"], "hl": ["hs", "ts", "q"]},
 {"cap": "<b>Gold</b> holds business-level aggregates: revenue per day = 20 + 35 = 55. Dashboards read gold, not bronze.", "on": ["tg", "n3"], "hl": ["hg", "tg"]},
 {"cap": "<b>Why layers?</b> Each layer has one job, and bronze is a replayable source. If a silver rule was wrong, fix it and reprocess from bronze.", "on": ["who"], "hl": ["n1"]},
]
page("medallion", "The medallion architecture with real rows", "Bronze → Silver → Gold", 820, 420, items, steps)

# ---------- Ch 1: bundle deploy loop ----------
items = [
 B("proj", 20, 20, 230, 150, "databricks.yml\nresources/etl_job.yml\nsrc/etl/transform.py\ntests/\npyproject.toml", mono=True, center=False, title="your repo"),
 B("yml", 20, 190, 230, 160, "bundle: {name: orders}\ntargets:\n  dev:  {mode: development,\n        default: true}\n  prod: {mode: production,\n        run_as: sp-orders}", mono=True, center=False, cls="small", color="purple"),
 B("cV", 290, 40, 200, 40, "bundle validate -t dev", mono=True, color="blue"),
 B("cD", 290, 110, 200, 40, "bundle deploy -t dev", mono=True, color="blue"),
 B("cR", 290, 180, 200, 40, "bundle run -t dev etl", mono=True, color="blue"),
 B("cP", 290, 250, 200, 40, "bundle deploy -t prod", mono=True, color="green"),
 B("cX", 290, 320, 200, 40, "bundle destroy -t dev", mono=True, color="red"),
 B("merge", 530, 20, 270, 80, "resolved config = top level\n+ dev overrides. Schema checked,\nvariables filled in.", cls="small"),
 B("ws", 530, 110, 270, 90, ".bundle/orders/dev/files ← code\njob \"[dev shanmuk] etl\"\nschedule PAUSED", mono=True, cls="small", color="blue", center=False),
 B("run", 530, 210, 270, 40, "run 812 ▶ running as you", cls="small", color="blue"),
 B("prod", 530, 260, 270, 70, "job \"etl\"  (no prefix)\nschedule ACTIVE\nruns as service principal", mono=True, cls="small", color="green", center=False),
 B("gone", 530, 340, 270, 40, "dev job + files removed (state)", cls="small", color="red"),
]
steps = [
 {"cap": "<b>A bundle is a folder</b> with <code>databricks.yml</code> at the root. Code, job and pipeline definitions, and tests live together in Git.", "on": ["proj"], "hl": ["proj"]},
 {"cap": "<b>Targets</b> describe where it goes. <code>dev</code> is the default and uses development mode; <code>prod</code> uses production mode and runs as a service principal.", "on": ["yml"], "hl": ["yml"]},
 {"cap": "<b>validate</b> merges the top-level settings with the target's overrides, fills in variables and checks the schema. Nothing is deployed.", "on": ["cV", "merge"], "hl": ["cV", "merge"]},
 {"cap": "<b>deploy</b> builds artifacts (such as a wheel), uploads files to the bundle root and creates or updates the job. Development mode prefixes names with <code>[dev &lt;you&gt;]</code> and pauses schedules so two people never collide.", "on": ["cD", "ws"], "hl": ["cD", "ws"]},
 {"cap": "<b>run</b> starts a deployed job or pipeline by its resource key and streams the run's progress back to your terminal.", "on": ["cR", "run"], "hl": ["cR", "run"]},
 {"cap": "<b>Same code, prod target.</b> No name prefix, schedules stay active, and <code>run_as</code> makes the job run as a service principal, not as whoever deployed it.", "on": ["cP", "prod"], "hl": ["cP", "prod"]},
 {"cap": "<b>destroy</b> removes what the bundle deployed for that target, using the deployment state it keeps in the workspace.", "on": ["cX", "gone"], "hl": ["cX", "gone"]},
]
page("bundle-deploy", "The bundle loop: validate, deploy, run", "One project, two targets", 820, 400, items, steps)

# ---------- Ch 1: how libraries reach compute ----------
items = [
 B("src", 20, 30, 200, 60, "src/orders_lib/\npyproject.toml", mono=True),
 B("whl", 20, 130, 200, 50, "orders_lib-1.4.0-\npy3-none-any.whl", mono=True, cls="small", color="amber"),
 A("b1", 120, 92, 120, 128, label="artifacts: build"),
 B("up", 260, 130, 260, 50, "uploaded to the bundle's artifact\npath (or a UC volume)", cls="small"),
 A("b2", 222, 155, 258, 155),
 B("cl", 560, 20, 240, 110, "Classic job cluster\ntask libraries:\n  - whl: ./dist/*.whl\ninstalled when the cluster starts", mono=True, cls="small", center=False, color="blue"),
 B("sv", 560, 145, 240, 110, "Serverless job\nenvironments:\n  dependencies:\n    - ./dist/*.whl", mono=True, cls="small", center=False, color="green"),
 B("nb", 560, 270, 240, 90, "Notebook only\n%pip install pkg==1.2\nPython restarts; scope =\nthis notebook session", mono=True, cls="small", center=False, color="purple"),
 A("c1", 522, 150, 558, 80), A("c2", 522, 160, 558, 200),
 B("err", 20, 220, 500, 140, "Common failures\n• ModuleNotFoundError: wheel not attached to the task's compute\n• old code runs: same version number, cached wheel → bump the version\n• version conflict with the runtime's package → pin compatible versions\n• %pip after imports: restart Python, then import again", cls="small", center=False, color="red"),
]
steps = [
 {"cap": "<b>Package shared code</b> as a Python project. Notebooks then import it instead of copying cells around.", "on": ["src"], "hl": ["src"]},
 {"cap": "<b>The bundle builds a wheel</b> during deploy (an <code>artifacts</code> entry), so every deploy ships the exact code from Git.", "on": ["whl", "b1"], "hl": ["whl"]},
 {"cap": "<b>Upload.</b> The wheel goes to the bundle's workspace path or a Unity Catalog volume, where compute can read it.", "on": ["up", "b2"], "hl": ["up"]},
 {"cap": "<b>Classic compute</b> installs task libraries when the job cluster starts. Every task that imports the package must list it.", "on": ["cl", "c1"], "hl": ["cl"]},
 {"cap": "<b>Serverless</b> has no cluster libraries. You declare dependencies in the task's <b>environment</b> instead.", "on": ["sv", "c2"], "hl": ["sv"]},
 {"cap": "<b>Notebook-scoped</b> <code>%pip install</code> affects only that notebook's Python process and restarts it, so run it first.", "on": ["nb"], "hl": ["nb"]},
 {"cap": "<b>The exam's favourite failures</b> come from these paths. Match the symptom to where the library should have been attached.", "on": ["err"], "hl": ["err"]},
]
page("library-install", "How your code and libraries reach compute", "Wheel → upload → cluster, serverless or notebook", 820, 380, items, steps)

# ---------- Ch 2: row UDF vs pandas UDF ----------
items = [
 T("h1", 20, 24, "Python UDF (row at a time)", cls="big", hide=False),
 T("h2", 430, 24, "pandas UDF (Arrow batches)", cls="big", hide=False),
 B("j1", 20, 50, 160, 200, "", title="executor JVM / Photon", color="blue"),
 B("p1", 250, 50, 160, 200, "", title="Python worker", color="amber"),
 B("j2", 430, 50, 160, 200, "", title="executor JVM / Photon", color="blue"),
 B("p2", 640, 50, 160, 200, "", title="Python worker", color="amber"),
 C("r1", 100, 90, 9, "blue"), C("r2", 100, 120, 9, "blue"), C("r3", 100, 150, 9, "blue"), C("r4", 100, 180, 9, "blue"), C("r5", 100, 210, 9, "blue"),
 B("bat", 470, 90, 80, 130, "Arrow\nbatch\n10,000\nrows", color="teal", solid=True, cls="small"),
 B("ser", 640, 260, 160, 40, "pd.Series → pd.Series", mono=True, cls="small", color="amber"),
 B("cost1", 20, 270, 390, 70, "each row pickled across the process boundary,\nopaque to the optimizer, no Photon", cls="small", color="red"),
 B("cost2", 430, 310, 370, 50, "columnar, vectorized, far fewer crossings", cls="small", color="green"),
 B("best", 20, 360, 780, 50, "Best of all: a built-in function (e.g. regexp_extract, date_trunc) never leaves the JVM/Photon.", cls="small", color="green"),
]
steps = [
 {"cap": "<b>Two processes.</b> Spark executors run in the JVM (or Photon). Python UDF code runs in a separate Python worker next to it.", "on": [], "hl": ["j1", "p1"]},
 {"cap": "<b>Row UDF.</b> Each row is serialized, sent to Python, processed alone and sent back. Watch rows cross one by one.", "on": ["r1", "r2", "r3", "r4", "r5"], "move": {"r1": [230, 0]}, "hl": ["r1"]},
 {"cap": "Row after row makes the same trip. For a billion rows, that is a billion round trips of serialization.", "move": {"r1": [230, 0], "r2": [230, 0], "r3": [230, 0]}},
 {"cap": "<b>The hidden costs:</b> serialization, no Catalyst optimization inside the function, and Photon falls back for that part of the plan.", "move": {"r1": [230, 0], "r2": [230, 0], "r3": [230, 0], "r4": [230, 0], "r5": [230, 0]}, "on": ["cost1"], "hl": ["cost1"]},
 {"cap": "<b>pandas UDF.</b> Spark sends a whole <b>Arrow batch</b> of columnar data at once.", "on": ["j2", "p2", "bat"], "hl": ["bat"]},
 {"cap": "The function receives a pandas Series and returns one, using vectorized NumPy/pandas operations.", "move": {"bat": [200, 0]}, "on": ["ser", "cost2"], "hl": ["ser"]},
 {"cap": "<b>Rule zero:</b> if a built-in function can do it, use it. Then SQL UDF, then pandas UDF, and a row-at-a-time Python UDF last.", "on": ["best"], "hl": ["best"]},
]
page("udf-arrow", "Why a Python UDF is slow and a pandas UDF is faster", "Row-at-a-time vs Arrow batches", 820, 420, items, steps)

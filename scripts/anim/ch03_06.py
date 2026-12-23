from dsl import *

# ---------- Ch 3: pipeline run modes ----------
items = [
 B("f", 20, 40, 120, 46, "files in\nvolume", cls="small"),
 B("b", 180, 40, 150, 46, "bronze\nstreaming table", cls="small", color="amber"),
 B("s", 370, 40, 150, 46, "silver\nstreaming table", cls="small", color="teal"),
 B("g", 560, 40, 150, 46, "gold\nmaterialized view", cls="small", color="acc"),
 A("a1", 142, 63, 178, 63, hide=False), A("a2", 332, 63, 368, 63, hide=False), A("a3", 522, 63, 558, 63, hide=False),
 B("trig", 20, 120, 380, 100, "Triggered\nprocesses everything available, then stops.\nRun it on a schedule (hourly, daily).\nCheapest; latency = schedule interval.", cls="small", color="blue"),
 B("cont", 420, 120, 380, 100, "Continuous\ncompute stays up and keeps processing.\nSeconds of latency; pay for always-on compute.\nMVs refresh as their sources change.", cls="small", color="purple"),
 B("dev", 20, 240, 380, 80, "Development mode\nreuses the compute between updates; no automatic\nretries, so errors show fast while you iterate", cls="small", color="amber"),
 B("prod", 420, 240, 380, 80, "Production mode\nretries recoverable errors, restarts compute on\nfailure; use it for scheduled pipelines", cls="small", color="green"),
 B("val", 20, 340, 250, 60, "Validate: checks the graph and\nschemas, processes no data", cls="small"),
 B("fr", 290, 340, 510, 60, "Full refresh: clears the table and its checkpoints and reprocesses ALL\nsource data. If old source files were deleted, those rows are gone.", cls="small", color="red"),
]
steps = [
 {"cap": "<b>A pipeline is a graph of datasets.</b> You declare tables; the pipeline works out the order and the incremental processing.", "on": ["f"], "hl": ["b", "s", "g"]},
 {"cap": "<b>Triggered</b> runs an <i>update</i> that processes all new data, then shuts compute down. Schedule it with a job.", "on": ["trig"], "hl": ["trig"]},
 {"cap": "<b>Continuous</b> keeps compute running and processes data as it arrives. Use it only when the business needs low latency.", "on": ["cont"], "hl": ["cont"]},
 {"cap": "<b>Development mode</b> keeps compute warm and turns off retries, so you see your mistakes quickly.", "on": ["dev"], "hl": ["dev"]},
 {"cap": "<b>Production mode</b> retries recoverable errors and restarts compute. Pair production mode with a triggered schedule for most batch work.", "on": ["prod"], "hl": ["prod"]},
 {"cap": "<b>Validate</b> catches bad references and schema problems without processing data. Use it in CI.", "on": ["val"], "hl": ["val"]},
 {"cap": "<b>Full refresh</b> is the dangerous button: streaming tables replay from the start of the source. If retention deleted old files or Kafka offsets, that history is lost.", "on": ["fr"], "hl": ["fr"]},
]
page("pipeline-modes", "Pipeline run modes: triggered, continuous, development, production", "What each setting does to compute, latency and retries", 820, 420, items, steps)

# ---------- Ch 5: passing values between tasks ----------
items = [
 B("p", 20, 20, 780, 46, "job parameters: run_date = {{job.start_time.iso_date}}    env = prod", mono=True, cls="small", color="purple"),
 B("t1", 20, 110, 160, 56, "ingest\n(notebook)", color="blue", solid=True),
 B("t2", 220, 110, 170, 56, "check_rows\n(notebook)", color="blue", solid=True),
 B("t3", 430, 110, 170, 56, "has_rows?\nif/else task", color="amber", solid=True),
 B("t4", 640, 80, 160, 50, "publish", color="green", solid=True),
 B("t5", 640, 150, 160, 50, "alert_empty", color="red", solid=True),
 A("e1", 182, 138, 218, 138, hide=False), A("e2", 392, 138, 428, 138, hide=False),
 A("e3", 602, 130, 638, 105, label="true"), A("e4", 602, 145, 638, 175, label="false"),
 B("c1", 20, 220, 370, 70, 'n = spark.table("silver.orders")\\\n      .where(f"day = \'{run_date}\'").count()\ndbutils.jobs.taskValues.set("row_count", n)', mono=True, cls="small", center=False),
 B("c2", 430, 220, 370, 70, "condition:\n{{tasks.check_rows.values.row_count}}\n  >  0", mono=True, cls="small", center=False, color="amber"),
 B("c3", 20, 310, 780, 60, 'in publish: dbutils.jobs.taskValues.get(taskKey="check_rows", key="row_count")\nor pass {{tasks.check_rows.values.row_count}} as a task parameter', mono=True, cls="small", center=False, color="green"),
 B("lim", 20, 385, 780, 36, "Task values are small JSON values (not DataFrames). Pass data through tables; pass decisions through task values.", cls="small"),
 TX("v", 305, 200, "row_count = 1,284", cls="mono", hide=True, anchor="middle"),
]
steps = [
 {"cap": "<b>Job parameters</b> are set once per run and are visible to every task. Dynamic value references like <code>{{job.start_time.iso_date}}</code> are filled in at run time.", "on": ["t1", "t2", "t3", "t4", "t5", "e3", "e4"], "hl": ["p"]},
 {"cap": "<b>ingest</b> loads the day's data. Tasks run in dependency order.", "on": [], "hl": ["t1"]},
 {"cap": "<b>check_rows</b> counts the rows and <b>sets a task value</b> with <code>dbutils.jobs.taskValues.set</code>.", "on": ["c1", "v"], "hl": ["t2", "c1"]},
 {"cap": "<b>The if/else task</b> reads the value through a reference: <code>{{tasks.check_rows.values.row_count}}</code>. 1,284 &gt; 0, so the true branch runs.", "on": ["c2"], "hl": ["t3", "c2", "t4"], "dim": ["t5"]},
 {"cap": "<b>Downstream tasks</b> can read the value with <code>taskValues.get</code> or receive it as a parameter.", "on": ["c3"], "hl": ["c3"]},
 {"cap": "<b>Keep values small.</b> They carry decisions and counts. Data itself moves through tables.", "on": ["lim"], "hl": ["lim"]},
]
page("task-values", "Passing values between tasks", "Job parameters, task values and an if/else branch", 820, 430, items, steps)

# ---------- Ch 6: why the test fails ----------
items = [
 TB("exp", 20, 40, ["id", "total"], [["1", "10.0"], ["2", "20.1"], ["3", "30.0"]], [60, 100], title="expected", head="green"),
 TB("act", 220, 40, ["id", "total"], [["2", "20.100000001"], ["1", "10.0"], ["3", "30.0"]], [60, 140], title="actual (from Spark)", head="blue"),
 B("bad", 460, 30, 340, 100, "assert actual.collect() == expected.collect()\n✘ fails: row order differs and\n20.1 != 20.100000001", mono=True, cls="small", color="red", center=False),
 B("good", 460, 150, 340, 120, "from pyspark.testing import \\\n    assertDataFrameEqual\nassertDataFrameEqual(actual, expected,\n    rtol=1e-6)   # row order ignored\n✔ passes", mono=True, cls="small", color="green", center=False),
 B("sch", 20, 160, 420, 110, "assertSchemaEqual(actual.schema, expected.schema)\ncatches: column renamed, type changed\n(int vs long), nullable flags differ", mono=True, cls="small", center=False, color="amber"),
 B("pyr", 20, 290, 780, 110, "Testing pyramid for data code\n• many fast unit tests on pure transform functions with tiny DataFrames (local Spark or Databricks Connect)\n• fewer integration tests that run the real job or pipeline on a test catalog\n• a few end-to-end checks after deploy (row counts, expectations, freshness)", cls="small", center=False),
]
steps = [
 {"cap": "<b>You expect three rows.</b> Your transform is a pure function: DataFrame in, DataFrame out. That makes it testable.", "on": ["exp"], "hl": ["exp"]},
 {"cap": "<b>Spark returns the same rows in a different order</b>, and floating-point maths left a tiny difference.", "on": ["act"], "hl": ["act"]},
 {"cap": "<b>Comparing collected lists fails</b> even though the data is right. Spark never promises row order without ORDER BY.", "on": ["bad"], "hl": ["bad"]},
 {"cap": "<b>assertDataFrameEqual</b> ignores row order by default and accepts a tolerance for floats. The test now checks what matters.", "on": ["good"], "hl": ["good"]},
 {"cap": "<b>assertSchemaEqual</b> catches schema drift, such as an int column turning into a long.", "on": ["sch"], "hl": ["sch"]},
 {"cap": "<b>Put tests at the right level.</b> Most tests are small unit tests; a few integration tests run the deployed job against test data.", "on": ["pyr"], "hl": ["pyr"]},
]
page("df-testing", "Why a correct DataFrame test fails, and the fix", "Row order, float tolerance and schema checks", 820, 420, items, steps)

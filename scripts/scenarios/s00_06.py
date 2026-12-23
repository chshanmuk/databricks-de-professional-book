from sclib import *

# ---------------- Chapter 0 ----------------
s01 = scenario("Scenario 0.1: Two nightly MERGE jobs collide", [
("Problem", """
Two jobs update `silver.orders` every night at 02:00. The India job merges Indian orders and the EU job merges EU orders. About once a week the EU job fails with `ConcurrentAppendException` (on other nights `ConcurrentDeleteReadException`). A colleague wants to add three retries and move on. What's really happening, and what's the proper fix?
"""),
("Data", tbl(["order_id", "region", "status", "file"],
  [["1001", "IN", "shipped", "part-07"], ["1002", "EU", "packed", "part-07"], ["1003", "IN", "paid", "part-08"], ["1004", "EU", "paid", "part-09"]],
  caption="silver.orders (no partitioning, files mix both regions)") + """

Each data file holds rows from both regions, because the table was never laid out by region.
"""),
("Code", code("sql", """
-- India job
MERGE INTO silver.orders t
USING updates_in s ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- EU job: same statement with updates_eu
""")),
("Run, step by step", """
1. Both jobs read **version 41** of the table at 02:00.
2. The India job rewrites `part-07` (order 1001 changed) and commits **version 42**.
3. The EU job also needs to rewrite `part-07` (order 1002 changed). When it tries to commit version 42, Delta sees that version 42 already exists.
4. Delta checks for a logical conflict. The EU job read `part-07`, which the India job has just removed, and its condition `t.order_id = s.order_id` could match rows in the files the India job just added. Either one is a conflict, so the EU job fails.

""" + tbl(["version", "writer", "files removed", "files added", "result"],
  [["42", "India MERGE", "part-07", "part-21", "committed"], ["42 (attempt)", "EU MERGE", "part-07", "part-22", "conflict: fails"]], ["new", "gone"])),
("Result", """
Retries would make the job pass most nights, but the two jobs still fight over the same files and one of them repeats all its work. The real fixes:

- **Make the transactions provably disjoint.** Put the region in the merge condition (`ON t.order_id = s.order_id AND t.region = 'EU'`) and lay the table out by region (liquid clustering on `region`), so the two jobs touch different files and Delta can see they don't overlap.
- **Use row-level concurrency.** On a table with deletion vectors and no partitioning (liquid clustering is fine), recent runtimes check conflicts at the **row** level, so two MERGEs that change different rows in the same file can both commit.
- **Or run them in sequence** as two tasks in one job, if they don't need to run in parallel.
"""),
("Exam twist", """
*"Two jobs only INSERT into the same table at the same time. One fails. Why?"* Trick question: **blind appends never conflict** with each other. Look for something else, like a schema change in one of them. And remember: Delta has no table locks, so "lock the table" is never the answer.
"""),
])

# ---------------- Chapter 1 ----------------
s11 = scenario("Scenario 1.1: \"ModuleNotFoundError\" only in the deployed job", [
("Problem", """
Your notebook `transform.py` does `from etl_lib.cleaning import normalize_phone`. It works in your Git folder. After `databricks bundle deploy -t prod`, the job fails on its first task with `ModuleNotFoundError: No module named 'etl_lib'`.
"""),
("Data", """
Project layout:

```text
my_bundle/
├── databricks.yml
├── pyproject.toml          # builds the etl_lib wheel
├── src/etl_lib/cleaning.py
└── resources/orders_job.yml
```

In your Git folder, the notebook's working directory is the repo, so Python can import `src/etl_lib` through the path. The job runs on serverless compute in a different place, with nothing installed.
"""),
("Code", code("yaml", """
# resources/orders_job.yml  (before: no library, no environment)
resources:
  jobs:
    orders_job:
      tasks:
        - task_key: transform
          notebook_task:
            notebook_path: ../src/transform.py
""") + "\n\nThe fix adds an artifact build and an environment for the serverless task:\n\n" + code("yaml", """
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
""")),
("Run, step by step", """
1. `databricks bundle validate -t prod` resolves variables and checks the YAML.
2. `databricks bundle deploy -t prod` runs the **artifact build** (`uv build --wheel`), uploads `etl_lib-0.3.0-py3-none-any.whl` to the bundle's workspace files, then creates or updates the job.
3. When the job starts, serverless compute creates the task's **environment** and installs the wheel.
4. `from etl_lib.cleaning import normalize_phone` now works, because the package is installed, not found through a path.
"""),
("Result", """
The job runs the same code you tested, packaged as a versioned wheel. For classic job clusters you'd use `libraries: - whl: ../dist/*.whl` on the task instead of an environment. For a quick notebook test, `%pip install` of the wheel also works, but it only lasts for that notebook session.
"""),
("Exam twist", """
*"Which option installs a wheel for a serverless notebook task?"* → an **environment** with `dependencies`. Cluster-scoped `libraries` don't apply to serverless. And if you rebuild the wheel without bumping its version, already-running clusters may keep the old copy, so bump the version or restart.
"""),
])

# ---------------- Chapter 2 ----------------
s21 = scenario("Scenario 2.1: A UDF that made the job 12 times slower", [
("Problem", """
A pipeline masks phone numbers with a Python UDF. On 200 million rows it takes 38 minutes. Before the UDF it took 3. You need the same output, faster.
"""),
("Data", tbl(["customer_id", "phone"], [["C1", "+91 98480 22338"], ["C2", "9848022339"], ["C3", None]], caption="silver.customers (sample)") + """

Wanted: keep only the last four digits, like `******2338`, and keep NULL as NULL.
"""),
("Code", code("python", """
# Before: row-at-a-time Python UDF
from pyspark.sql.functions import udf
@udf("string")
def mask(p):
    if p is None:
        return None
    digits = "".join(ch for ch in p if ch.isdigit())
    return "*" * 6 + digits[-4:]

df.withColumn("phone_masked", mask("phone"))
""") + "\n\n" + code("python", """
# After: built-in functions only, runs in Photon, no Python
from pyspark.sql import functions as F
digits = F.regexp_replace("phone", r"[^0-9]", "")
df.withColumn("phone_masked",
    F.when(F.col("phone").isNull(), None)
     .otherwise(F.concat(F.lit("******"), F.substring(digits, -4, 4))))
""")),
("Run, step by step", """
1. **Row UDF:** each row is serialized from the JVM to a Python worker, the function runs, and the result is serialized back. That's 200 million round trips, and Photon can't run the UDF, so the stage falls back to the slower engine.
2. **Built-ins:** `regexp_replace`, `substring` and `concat` run inside the engine on whole columns. Photon handles them, and the optimizer understands them.
3. If you truly needed Python (say, a library call), a **pandas UDF** would send Arrow batches of ~10,000 rows at a time instead of single rows.

""" + tbl(["version", "time on 200M rows"], [["Python UDF", "38 min"], ["pandas UDF", "~9 min"], ["built-in functions", "~3 min"]], ["gone", "chg", "new"], caption="Illustrative timings")),
("Result", """
Rule zero holds: if built-in functions can express it, use them. Reach for a pandas UDF only when you need Python logic, and for a Unity Catalog Python UDF when the function must be governed and shared across workspaces.
"""),
("Exam twist", """
*"A pandas UDF still runs slowly, and the Spark UI shows one huge task."* That's skew or one big partition, not the UDF type. Another favourite: a UDF that calls an external API per row. The answer is batching (pandas UDF or `mapInPandas`) so you call once per batch.
"""),
])

# ---------------- Chapter 3 ----------------
s31 = scenario("Scenario 3.1: A new column arrives in the landing folder", [
("Problem", """
An Auto Loader stream reads JSON orders into a bronze streaming table. The vendor starts sending a new field, `coupon_code`, without telling you. What happens with each schema evolution mode, and which one keeps the data and the pipeline running?
"""),
("Data", tbl(["file", "fields"], [["orders_0601.json", "order_id, amount, ts"], ["orders_0602.json", "order_id, amount, ts"], ["orders_0603.json", "order_id, amount, ts, coupon_code"]], ["", "", "new"])),
("Code", code("python", """
from pyspark import pipelines as dp

@dp.table(name="bronze_orders")
def bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")  # the default
            .load("/Volumes/raw/vendor/orders/"))
""")),
("Run, step by step", """
1. Auto Loader inferred the schema from the first files and stored it under the schema location: `order_id, amount, ts`.
2. `orders_0603.json` arrives with `coupon_code`. Auto Loader detects a column that isn't in the stored schema.
3. With **addNewColumns**, it adds `coupon_code` to the stored schema and **stops the stream** with an `UnknownFieldException`.
4. In a declarative pipeline the update **restarts automatically** and continues with the new schema. Older rows have `coupon_code = NULL`.

""" + tbl(["order_id", "amount", "coupon_code"], [["501", "120.0", "NULL"], ["502", "80.0", "NULL"], ["503", "99.0", "NEW10"]], ["", "", "new"], caption="bronze_orders after the restart")),
("Result", """
How the four modes behave when `coupon_code` appears:

""" + tbl(["mode", "what happens"], [
 ["addNewColumns (default)", "stream stops once, schema gains the column, restart continues"],
 ["rescue", "schema never changes; coupon_code lands in _rescued_data as JSON; no failure"],
 ["failOnNewColumns", "stream fails and stays failed until you change the schema or the data"],
 ["none", "column ignored; nothing rescued unless rescuedDataColumn is set"]])),
("Exam twist", """
*"The bronze table must never stop, and no data may be lost when columns change."* → **rescue** mode (or schema hints plus `_rescued_data`). *"A job using plain Structured Streaming fails on a new column and never recovers."* → it needs a restart policy (job retries); only declarative pipelines restart for you.
"""),
])

# ---------------- Chapter 4 ----------------
s41 = scenario("Scenario 4.1: A late correction in an SCD Type 2 dimension", [
("Problem", """
Customer 1 moved from Vizag to Hyderabad (sequence 3) and later to Goa (sequence 4). Then the source system sends a correction it had delayed: at sequence 2.5 the customer lived in Chennai. With a hand-written MERGE this would corrupt history. What does AUTO CDC do?
"""),
("Data", tbl(["seq", "id", "city", "op"], [["1", "1", "Vizag", "UPSERT"], ["3", "1", "Hyderabad", "UPSERT"], ["4", "1", "Goa", "UPSERT"], ["2.5", "1", "Chennai", "UPSERT"]], ["", "", "", "new"], caption="customers_cdc arriving in this order")),
("Code", code("python", """
from pyspark import pipelines as dp

dp.create_streaming_table("dim_customer")

dp.create_auto_cdc_flow(
    target="dim_customer",
    source="customers_cdc",
    keys=["id"],
    sequence_by="seq",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op", "seq"],
    stored_as_scd_type=2,
)
""")),
("Run, step by step", "Before the late event:\n\n" + tbl(["id", "city", "__START_AT", "__END_AT"], [["1", "Vizag", "1", "3"], ["1", "Hyderabad", "3", "4"], ["1", "Goa", "4", "NULL"]]) + """

The event with `seq = 2.5` arrives in a later micro-batch. AUTO CDC orders changes **by `sequence_by`, not by arrival**, so it slots Chennai between Vizag and Hyderabad:

""" + tbl(["id", "city", "__START_AT", "__END_AT"], [["1", "Vizag", "1", "2.5"], ["1", "Chennai", "2.5", "3"], ["1", "Hyderabad", "3", "4"], ["1", "Goa", "4", "NULL"]], ["chg", "new", "", ""]) + """

Try it yourself in the [AUTO CDC playground](#auto-cdc-playground): press **Example: late event**.
"""),
("Result", """
History stays correct without any extra code. With `stored_as_scd_type=1`, the same late event is simply ignored, because a newer value (Goa, seq 4) already won.
"""),
("Exam twist", """
*"Rows with the same key and the same sequence value"* → AUTO CDC can't order them; the sequence column must be unique per key change. *"Track history only when the address changes, not when `last_login` changes"* → `track_history_column_list=["city"]` (or `track_history_except_column_list`).
"""),
])

# ---------------- Chapter 5 ----------------
s51 = scenario("Scenario 5.1: One country fails in a For each loop", [
("Problem", """
A nightly job finds which countries have new files, then processes each country in parallel with a For each task. Tonight `DE` fails because of a bad file. You fix the file. How do you finish the run without reprocessing the other countries?
"""),
("Data", tbl(["task", "output"], [["find_countries", "taskValues: countries = [\"IN\",\"US\",\"DE\",\"FR\"]"], ["process_country (For each)", "runs 4 iterations, concurrency 2"]])),
("Code", code("python", """
# find_countries notebook
countries = [r.country for r in spark.sql(
    "SELECT DISTINCT country FROM bronze.new_files").collect()]
dbutils.jobs.taskValues.set(key="countries", value=countries)
""") + "\n\n" + code("yaml", """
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
""")),
("Run, step by step", tbl(["iteration", "status"], [["IN", "succeeded"], ["US", "succeeded"], ["DE", "failed: corrupt file"], ["FR", "succeeded"]], ["", "", "gone", ""]) + """

1. Because one iteration failed, the For each task is **Failed**, and so is the run.
2. You fix the bad file in the landing volume.
3. In the run page you click **Repair run** (or call `jobs/runs/repair` with `rerun_all_failed_tasks: true`).
4. The repair reruns only the failed work: the `DE` iteration. `find_countries` is not rerun, so the countries list (task value) from the original run is reused.

""" + tbl(["iteration", "after repair"], [["IN", "succeeded (kept)"], ["US", "succeeded (kept)"], ["DE", "succeeded (repair)"], ["FR", "succeeded (kept)"]], ["", "", "new", ""])),
("Result", """
The run ends green and IN, US and FR weren't processed twice. That only works because each iteration is **idempotent**: rerunning `DE` overwrites that country's slice with `replaceWhere` or MERGE instead of blindly appending.
"""),
("Exam twist", """
*"Rerun the failed run with a different parameter value"* → repair lets you pass new job parameters. *"Retries on the task would have fixed it"* → no: retries help with transient errors, not a corrupt file. Retries rerun the whole task, while a repair reruns only what failed.
"""),
])

# ---------------- Chapter 6 ----------------
s61 = scenario("Scenario 6.1: A unit test that fails for the wrong reason", [
("Problem", """
You wrote a test for `add_tax(df)`, which adds an 18% GST column. The logic is right, but the test fails in CI and sometimes passes locally. Why, and how do you write the assertion properly?
"""),
("Data", tbl(["item", "price"], [["pen", "10.0"], ["book", "250.0"]], caption="input") + "\n\n" + tbl(["item", "price", "price_with_tax"], [["pen", "10.0", "11.799999999999999"], ["book", "250.0", "295.0"]], caption="what the function returns")),
("Code", code("python", """
# Fragile test
def test_add_tax(spark):
    out = add_tax(spark.createDataFrame([("pen", 10.0), ("book", 250.0)], "item string, price double"))
    expected = [("pen", 10.0, 11.8), ("book", 250.0, 295.0)]
    assert out.collect() == expected          # order + float problems
""") + "\n\n" + code("python", """
# Robust test
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

def test_add_tax(spark):
    df = spark.createDataFrame([("pen", 10.0), ("book", 250.0)], "item string, price double")
    out = add_tax(df)
    expected = spark.createDataFrame(
        [("book", 250.0, 295.0), ("pen", 10.0, 11.8)],
        "item string, price double, price_with_tax double")
    assertSchemaEqual(out.schema, expected.schema)
    assertDataFrameEqual(out, expected, rtol=1e-6)   # ignores row order by default
""")),
("Run, step by step", """
1. `collect()` returns rows in partition order, which can change between a laptop and a cluster, so `==` on lists fails at random.
2. `10.0 * 1.18` in floating point is `11.799999999999999`, not `11.8`, so an exact comparison fails every time.
3. `assertDataFrameEqual` compares the rows as sets (unless you pass `checkRowOrder=True`) and allows the tolerance you give with `rtol`/`atol`.
4. `assertSchemaEqual` catches a different failure: a column that became `decimal` or nullable without anyone noticing.
"""),
("Result", """
The test now fails only when the logic or schema is really wrong. Keep the transform as a pure function of DataFrames (no reads or writes inside), so the test needs only a small in-memory DataFrame and runs in seconds with Databricks Connect or local Spark.
"""),
("Exam twist", """
*"Which comparison should a unit test use for DataFrames with floating-point columns?"* → `assertDataFrameEqual` with a tolerance. *"How do you test the full pipeline with real tables?"* → an **integration test**: deploy the bundle to a test target and run the job there, not a unit test.
"""),
])

save("00", [s01]); save("01", [s11]); save("02", [s21]); save("03", [s31]); save("04", [s41]); save("05", [s51]); save("06", [s61])

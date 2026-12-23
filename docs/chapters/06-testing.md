---
chapter: "Part 1 · Developing code (23%)"
---
# 6. Testing Data Pipelines

<span class="obj">1.11</span> Write unit and integration tests with DataFrame comparison helpers and testable transforms

Testing is where many data engineers are weakest, and the exam knows it. The questions are rarely about syntax. They ask **how to structure code so it can be tested**, **which helper compares DataFrames correctly**, and **what belongs in a unit test versus an integration test**.

---

## 6.1 The testing pyramid for data

```mermaid
flowchart TB
  E2E["End-to-end / integration tests<br/>deploy bundle to a test target, run the job, check tables<br/><i>few · slow · realistic</i>"]
  INT["Component tests<br/>a pipeline or job on small fixture data<br/><i>some</i>"]
  UNIT["Unit tests<br/>pure DataFrame-in / DataFrame-out functions<br/><i>many · fast · run on every commit</i>"]
  DQ["Data quality checks in production<br/>expectations, constraints, monitors (Ch 11–12)"]
  UNIT --> INT --> E2E
  E2E -.-> DQ
```

| Kind | Checks | Runs where | Data |
|---|---|---|---|
| **Unit** | One transform's logic | Locally, in CI, or in a notebook | A few hand-written rows |
| **Integration** | Components working together: reads, writes, permissions, jobs, pipelines | A test workspace or target | Small, realistic fixture datasets |
| **Data quality** | That *today's data* meets expectations | Production, every run | Real data |

!!! danger "Exam trap"
    Tests check **code**. Expectations and constraints check **data**. "Use an expectation to verify that the dedup function works" mixes the two up. Use a unit test with a known input and expected output.

---

## 6.2 Make transforms testable

The rule: **separate I/O from logic.** A transform takes DataFrames and parameters and returns a DataFrame. It doesn't read tables, write tables, call `dbutils`, or look at the clock.

=== "Hard to test"

    ```python
    def build_daily_sales():
        orders = spark.table("prod.sales.orders")                 # hard-coded I/O
        today = datetime.date.today()                             # hidden clock
        out = (orders.where(F.col("order_date") == today)
                     .groupBy("store_id").agg(F.sum("amount").alias("revenue")))
        out.write.mode("overwrite").saveAsTable("prod.sales.daily")  # side effect
    ```

=== "Testable"

    ```python
    # src/sales_etl/transforms.py
    from pyspark.sql import DataFrame, functions as F

    def daily_revenue(orders: DataFrame, run_date: str) -> DataFrame:
        return (orders.where(F.col("order_date") == F.lit(run_date).cast("date"))
                      .groupBy("store_id")
                      .agg(F.sum("amount").alias("revenue")))

    # src/sales_etl/main.py  (thin I/O wrapper, the job's entry point)
    def run(spark, catalog: str, run_date: str):
        orders = spark.table(f"{catalog}.sales.orders")
        (daily_revenue(orders, run_date)
            .write.mode("overwrite")
            .option("replaceWhere", f"order_date = '{run_date}'")
            .saveAsTable(f"{catalog}.sales.daily"))
    ```

The same function works on a **batch or streaming** DataFrame, inside a **declarative pipeline** (`@dp.table def daily(): return daily_revenue(spark.readStream.table(...), ...)`), and in a **unit test** with three rows. Packaging these modules in a wheel or importing them from the bundle's `src/` folder is covered in [Chapter 1](01-bundles-dependencies.md).

---

## 6.3 Unit tests with pytest

```text
sales_etl/
├── src/sales_etl/transforms.py
├── tests/
│   ├── conftest.py
│   └── test_transforms.py
└── pyproject.toml
```

```python
# tests/conftest.py
import pytest

@pytest.fixture(scope="session")
def spark():
    try:                                    # in an IDE or CI: run on Databricks compute
        from databricks.connect import DatabricksSession
        return DatabricksSession.builder.serverless().getOrCreate()
    except ImportError:                     # fallback: plain local Spark
        from pyspark.sql import SparkSession
        return (SparkSession.builder.master("local[2]")
                .config("spark.sql.shuffle.partitions", "2")   # small data: avoid 200 tasks
                .getOrCreate())
```

```python
# tests/test_transforms.py
from datetime import date
from decimal import Decimal
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual
from sales_etl.transforms import daily_revenue

def test_daily_revenue_sums_per_store_for_the_day(spark):
    orders = spark.createDataFrame(
        [(1, "S1", date(2026, 12, 1), Decimal("10.00")),
         (2, "S1", date(2026, 12, 1), Decimal("5.50")),
         (3, "S2", date(2026, 12, 1), Decimal("7.00")),
         (4, "S1", date(2026, 11, 30), Decimal("99.00"))],   # other day: must be excluded
        "order_id INT, store_id STRING, order_date DATE, amount DECIMAL(18,2)")

    expected = spark.createDataFrame(
        [("S1", Decimal("15.50")), ("S2", Decimal("7.00"))],
        "store_id STRING, revenue DECIMAL(28,2)")

    actual = daily_revenue(orders, "2026-12-01")
    assertDataFrameEqual(actual, expected)          # row order ignored by default

def test_daily_revenue_empty_day_returns_no_rows(spark):
    orders = spark.createDataFrame([], "order_id INT, store_id STRING, order_date DATE, amount DECIMAL(18,2)")
    assert daily_revenue(orders, "2026-12-01").count() == 0
```

Good unit tests cover **edge cases**, not only the happy path: NULLs, empty input, duplicates, late or out-of-order records, boundary dates and time zones, and schema surprises.

---

## 6.4 Comparing DataFrames correctly

`actual.collect() == expected.collect()` is a classic beginner bug: it depends on row order, which Spark doesn't guarantee after shuffles, and it gives useless failure messages. PySpark ships proper helpers in `pyspark.testing`:

| Helper | Compares | Useful options |
|---|---|---|
| `assertDataFrameEqual(actual, expected)` | Schema **and** data. Accepts Spark DataFrames, pandas DataFrames or lists of `Row`. | `checkRowOrder=False` (default: order ignored), `rtol` / `atol` (float tolerance), and in recent versions options to ignore column order, names, types or nullability |
| `assertSchemaEqual(actual_schema, expected_schema)` | Only the schema (`StructType`) | Use it when you care about the contract, not the values |

```python
from pyspark.testing import assertDataFrameEqual, assertSchemaEqual

assertDataFrameEqual(actual, expected, checkRowOrder=True)     # only when order is part of the contract (an ORDER BY)
assertDataFrameEqual(actual, expected, rtol=1e-3)              # floats after averaging
assertSchemaEqual(actual.schema, expected.schema)
```

On failure, the helper prints a row-by-row diff that shows exactly which rows differ.

!!! danger "Exam traps"
    - Comparing with `collect()` or `toPandas().equals()`: order-sensitive and fragile. Choose `assertDataFrameEqual`.
    - Exact float equality after aggregations: use `rtol` / `atol`.
    - `checkRowOrder=True` without an `ORDER BY` in the code under test makes the test **flaky**.
    - `count()` equality alone proves very little: two wrong DataFrames can have the same count.

<iframe class="anim-frame" src="../../assets/animations/df-testing.html" loading="lazy" title="Animation: Comparing DataFrames in tests"></iframe>
<div class="anim-print-note">Animation (online version): A test failing on row order and floating-point noise, then passing with assertDataFrameEqual and a tolerance.</div>

---

## 6.5 Where tests run

| Option | How | When |
|---|---|---|
| **Local + Databricks Connect** | Code and pytest run in your IDE or a CI runner. Spark work runs on Databricks serverless or a cluster. | Fast feedback with real Databricks runtime behaviour and UC access |
| **Local Spark only** | `pip install pyspark`, `master("local[*]")` | Pure logic with no Databricks-only features |
| **In a notebook** | `import pytest; pytest.main(["-q", "tests/"])` from a Git folder | Quick checks in the workspace |
| **As a job task in CI** | The bundle defines a test job. CI runs `databricks bundle deploy -t test` then `databricks bundle run -t test run_tests`. | Tests that must run *in* the workspace, against UC test data |

```python
# running pytest from a notebook in a Git folder
import pytest, sys
sys.dont_write_bytecode = True            # don't write .pyc files into the repo folder
rc = pytest.main(["-q", "-p", "no:cacheprovider", "../tests"])
assert rc == 0, "tests failed"
```

!!! tip "Databricks Connect in one line"
    Databricks Connect runs the Spark parts of your local Python code on Databricks compute. Your test file, debugger and breakpoints stay local, while the DataFrame operations run remotely. That's why it's the recommended way to unit-test Databricks code from an IDE or CI.

---

## 6.6 Integration tests

Integration tests prove that the pieces work together: the job's tasks, permissions, paths, pipeline settings and real Delta behaviour.

```mermaid
sequenceDiagram
  participant CI as CI runner
  participant WS as Test workspace / target
  CI->>CI: unit tests (pytest + Databricks Connect)
  CI->>WS: databricks bundle deploy -t test (schema test_${CI_RUN_ID})
  CI->>WS: load fixture files into a test volume
  CI->>WS: databricks bundle run -t test daily_sales
  WS-->>CI: run result
  CI->>WS: assertions job: counts, keys unique, expectations passed, golden rows match
  CI->>WS: drop test schema (always, even on failure)
```

Good practice:

- **Isolate** each run: a unique schema or catalog per CI run, or bundle `dev`/`test` targets with name prefixes.
- **Deterministic fixtures**: small, versioned input files that cover the edge cases, plus "golden" expected outputs.
- **Assert outcomes**, not implementation: key uniqueness, referential integrity, expected row counts, and a sample of known rows with `assertDataFrameEqual`.
- **Clean up** in a final task with Run if `ALL_DONE` ([Ch 5](05-lakeflow-jobs.md)).

---

## 6.7 Testing streaming and pipeline code

- **Streaming transforms.** Because the transform is a pure function, test it as **batch** with `createDataFrame`. Most stateless logic behaves identically. For stateful logic (watermarks, dedup, aggregations), run a short stream in the test with `trigger(availableNow=True)` into a temporary table, then assert on the table. The checkpoint goes in a temporary directory that you remove afterwards.

```python
def test_dedup_stream(spark, tmp_path):
    src = str(tmp_path / "src"); chk = str(tmp_path / "chk")
    spark.createDataFrame([(1, "a"), (1, "a"), (2, "b")], "id INT, v STRING").write.format("delta").save(src)
    q = (dedup(spark.readStream.format("delta").load(src))
           .writeStream.format("memory").queryName("out")
           .option("checkpointLocation", chk).trigger(availableNow=True).start())
    q.awaitTermination()
    assert spark.table("out").count() == 2
```

The memory sink is for tests and debugging only. It runs on the driver and isn't supported on every compute type, including serverless, where you'd write to a temporary Delta table instead.

- **Declarative pipelines.** Keep the logic in importable functions and the `@dp.table` bodies thin, then unit-test the functions. Run the pipeline itself in **development mode** against fixture data for integration testing, and use **validate** to check the graph without processing data. Expectations ([Ch 11](11-data-quality.md)) guard the data in production.

- **`dbutils` and widgets.** Don't call them inside transforms. Read parameters in the thin entry point and pass them in. If you must, inject a fake object in tests.

---

## 6.8 How the exam asks this

!!! question "How the exam asks"
    - *"Which approach makes this function unit-testable?"* → pass DataFrames in, return a DataFrame, keep reads and writes outside.
    - *"A test compares `actual.collect() == expected.collect()` and fails intermittently."* → row order isn't guaranteed. Use `assertDataFrameEqual` (order ignored by default).
    - *"Compare averages computed in Spark."* → `assertDataFrameEqual(..., rtol=...)`.
    - *"Run unit tests from an IDE against Databricks compute."* → Databricks Connect.
    - *"Verify the whole job works with UC permissions and real tables before production."* → integration test: deploy the bundle to a test target and run the job on fixtures.

---

## 6.9 Lab

1. Refactor one of your notebooks into `transforms.py` (pure functions) plus `main.py` (I/O).
2. Write three tests: happy path, NULL keys, duplicates. Use `assertDataFrameEqual`.
3. Run them twice: with local `pyspark`, then with Databricks Connect against serverless. Note any behaviour differences.
4. Add a `test` target to your bundle with a job that runs the tests, and call it from a CI workflow.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 6.1: A unit test that fails for the wrong reason" markdown>

<div class="sc-step" data-label="Problem" markdown>

You wrote a test for `add_tax(df)`, which adds an 18% GST column. The logic is right, but the test fails in CI and sometimes passes locally. Why, and how do you write the assertion properly?

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>input</strong></p>
<table><thead><tr><th>item</th><th>price</th></tr></thead><tbody>
<tr><td>pen</td><td>10.0</td></tr>
<tr><td>book</td><td>250.0</td></tr>
</tbody></table>

<p class="sc-cap"><strong>what the function returns</strong></p>
<table><thead><tr><th>item</th><th>price</th><th>price_with_tax</th></tr></thead><tbody>
<tr><td>pen</td><td>10.0</td><td>11.799999999999999</td></tr>
<tr><td>book</td><td>250.0</td><td>295.0</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
# Fragile test
def test_add_tax(spark):
    out = add_tax(spark.createDataFrame([("pen", 10.0), ("book", 250.0)], "item string, price double"))
    expected = [("pen", 10.0, 11.8), ("book", 250.0, 295.0)]
    assert out.collect() == expected          # order + float problems
```

```python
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
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. `collect()` returns rows in partition order, which can change between a laptop and a cluster, so `==` on lists fails at random.
2. `10.0 * 1.18` in floating point is `11.799999999999999`, not `11.8`, so an exact comparison fails every time.
3. `assertDataFrameEqual` compares the rows as sets (unless you pass `checkRowOrder=True`) and allows the tolerance you give with `rtol`/`atol`.
4. `assertSchemaEqual` catches a different failure: a column that became `decimal` or nullable without anyone noticing.

</div>

<div class="sc-step" data-label="Result" markdown>

The test now fails only when the logic or schema is really wrong. Keep the transform as a pure function of DataFrames (no reads or writes inside), so the test needs only a small in-memory DataFrame and runs in seconds with Databricks Connect or local Spark.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Which comparison should a unit test use for DataFrames with floating-point columns?"* → `assertDataFrameEqual` with a tolerance. *"How do you test the full pipeline with real tables?"* → an **integration test**: deploy the bundle to a test target and run the job there, not a unit test.

</div>

</div>

---

## Key takeaways

- Separate **I/O from logic**: DataFrame in, DataFrame out. The same function then works in jobs, pipelines, streams and tests.
- Use `pyspark.testing.assertDataFrameEqual` (row order ignored by default, tolerances for floats) and `assertSchemaEqual`. Never compare `collect()` output.
- **Unit** tests check logic on tiny data. **Integration** tests deploy to a test target and run the real job. **Expectations** check production data.
- Databricks Connect runs local tests against Databricks compute.
- Test stateful streaming with `availableNow` into a temporary table, with a temporary checkpoint.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q6.1** A unit test compares `actual.collect() == expected.collect()` for a function that ends with a `groupBy`. It passes locally but fails intermittently in CI. What is the best fix?

- A. Add `.coalesce(1)` before `collect()`
- B. Use `assertDataFrameEqual(actual, expected)`, which ignores row order by default
- C. Increase `spark.sql.shuffle.partitions`
- D. Retry the test up to three times

??? success "Answer"
    **B.** Row order after a shuffle isn't guaranteed. `assertDataFrameEqual` compares the content regardless of order and prints a useful diff. `coalesce(1)` doesn't guarantee order either.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q6.2** Which function signature is the most unit-testable?

- A. `def clean_orders(): spark.table("prod.orders")...write.saveAsTable("prod.orders_clean")`
- B. `def clean_orders(table_name: str) -> None`
- C. `def clean_orders(spark) -> None` that reads `dbutils.widgets.get("date")`
- D. `def clean_orders(orders: DataFrame, run_date: str) -> DataFrame`

??? success "Answer"
    **D.** It takes its inputs as arguments and returns a result, with no I/O or hidden state, so a test can pass a three-row DataFrame and check the output.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q6.3** A test checks a function that computes average order value. Results differ from the expected values in the 12th decimal place. What should the engineer do?

- A. Use `assertDataFrameEqual(actual, expected, rtol=1e-6)` (or `atol`)
- B. Cast all columns to strings before comparing
- C. Use `checkRowOrder=True`
- D. Compare only `actual.count()` with `expected.count()`

??? success "Answer"
    **A.** Floating-point aggregation isn't exact. The tolerance parameters exist for this. Casting to strings still fails, and comparing counts hides real bugs.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q6.4** A developer wants to run pytest from VS Code on a laptop, with DataFrame operations executing on Databricks serverless compute with access to Unity Catalog test tables. What should they use?

- A. A local `SparkSession` with `master("local[*]")`
- B. The Jobs API `runs/submit`
- C. Databricks Connect
- D. The memory sink

??? success "Answer"
    **C.** Databricks Connect runs local Python code, including tests, while executing the Spark operations on Databricks compute. Local Spark has no access to Unity Catalog.
</div>

<div class="mcq" data-answer="B" data-section="1" markdown>
**Q6.5** Which is an integration test rather than a unit test?

- A. Checking that `normalize_phone()` turns `"+91 98480 22338"` into `"919848022338"`
- B. Deploying the bundle to a `test` target, running the job on fixture files, and checking the output table's row count and key uniqueness
- C. Checking that a function returns an empty DataFrame for empty input
- D. Checking the schema returned by a pure transform with `assertSchemaEqual`

??? success "Answer"
    **B.** It exercises deployment, job orchestration, storage and permissions together. The others test single functions in isolation.
</div>

<div class="mcq" data-answer="D" data-section="1" markdown>
**Q6.6** A team wants to make sure every production run of a pipeline rejects orders with a negative amount. Which mechanism fits?

- A. A pytest test with a negative-amount fixture
- B. `assertDataFrameEqual` in the job's final task
- C. A CI integration test
- D. A pipeline expectation (or a Delta CHECK constraint) on the table

??? success "Answer"
    **D.** Checking *production data* on every run is data quality, not testing. Tests check code before deployment. Expectations and constraints check data at run time.
</div>

<div class="mcq" data-answer="A" data-section="1" markdown>
**Q6.7** An engineer must test a streaming deduplication function that uses `withWatermark` and `dropDuplicatesWithinWatermark`. What is the most reliable approach in an automated test?

- A. Run a short stream over fixture data with `trigger(availableNow=True)` into a temporary table, using a temporary checkpoint, then assert on the table
- B. Start a continuous stream and check the results after a fixed `time.sleep(60)`
- C. Test only the schema of the streaming DataFrame
- D. Deploy to production and watch the event log

??? success "Answer"
    **A.** `availableNow` processes everything available and then stops, so the test is deterministic. Sleeping is slow and flaky. Schema checks don't exercise the stateful logic.
</div>

<div class="mcq" data-answer="C" data-section="1" markdown>
**Q6.8** A team's integration tests sometimes fail because two CI runs write to the same test tables at once. What is the best fix?

- A. Add retries to the test job
- B. Set `max_concurrent_runs: 1` on every production job
- C. Give each CI run its own schema (for example suffixed with the CI run ID) and drop it at the end
- D. Run integration tests only once a week

??? success "Answer"
    **C.** Isolation removes interference between runs. A clean-up task with Run if `ALL_DONE` drops the schema even when tests fail.
</div>

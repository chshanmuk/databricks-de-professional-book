---
chapter: "Part 1 · Developing code (23%)"
---
# 2. UDFs: Python, Pandas, SQL & Unity Catalog

<span class="obj">1.3</span> Build UDFs in Pandas, Python and SQL, including Unity Catalog functions

A user-defined function (UDF) runs your own logic on each row or batch of rows. UDFs are powerful, and they're also one of the easiest ways to make a fast pipeline slow. The exam tests both sides: **which kind of UDF to build for a scenario**, and **when not to build one at all**.

---

## 2.1 Rule zero: prefer built-in functions

Spark has hundreds of built-in functions (`regexp_extract`, `transform`, `aggregate`, `from_json`, `date_trunc`, `sha2`, `try_cast` …). They run inside the JVM or Photon, Catalyst understands them, and they can be pushed down and optimized. A UDF is a **black box**: Catalyst can't look inside, can't push filters through it, and Photon can't run Python.

```mermaid
flowchart LR
    subgraph JVM["Executor JVM / Photon"]
        A[Row data<br/>in Tungsten format]
    end
    subgraph PY["Python worker process"]
        U[Your Python function]
    end
    A -- "serialize<br/>(pickle or Arrow)" --> U
    U -- "deserialize<br/>results" --> A
```

Every Python UDF call crosses that boundary. The kind of UDF decides **how** data crosses (row by row with pickle, or in columnar batches with Apache Arrow), and that's most of the performance difference.

!!! danger "Exam trap"
    If an option rewrites a UDF as a built-in expression (for example `F.when(...)`, `regexp_replace`, or a higher-order function like `transform`), it's almost always the **best-performance** answer.

---

## 2.2 The kinds of UDF

| Kind | Defined in | Unit of work | Serialization | Governed by Unity Catalog? | Typical use |
|---|---|---|---|---|---|
| **Python UDF** (`@udf`) | Python session | One row | Pickle (or Arrow if `useArrow=True`) | No, session-scoped | Simple logic you can't express with built-ins |
| **Pandas UDF** (`@pandas_udf`) | Python session | A batch of rows as `pd.Series` | Arrow, vectorized | No | Numeric or vectorizable logic, ML inference |
| **Pandas function APIs** (`mapInPandas`, `applyInPandas`) | Python session | Whole DataFrames per partition or per group | Arrow | No | Per-group models, complex per-group logic |
| **SQL UDF** (`CREATE FUNCTION … RETURN expr`) | SQL, temporary or in UC | Expression inlined into the plan | None: it's just SQL | Yes, if created in a catalog and schema | Reusable business rules, row filters and masks |
| **Unity Catalog Python UDF** (`LANGUAGE PYTHON`) | SQL DDL, stored in UC | One row, or batches in the batch style | Runs in an isolated sandbox | Yes: `EXECUTE` privilege, lineage, sharing across workspaces | Governed Python logic callable from SQL warehouses and notebooks |
| **Python UDTF** (`@udtf`) | Python session (or UC) | One input row → many output rows | Pickle or Arrow | Optional | Exploding, parsing, generating rows |

---

## 2.3 Python UDFs (row at a time)

```python
from pyspark.sql import functions as F, types as T

@F.udf(returnType=T.StringType())
def mask_email(email: str) -> str:
    if email is None:            # UDFs receive None for SQL NULL: always handle it
        return None
    user, _, domain = email.partition("@")
    return user[:1] + "***@" + domain

df = spark.table("book.lab.customers")
df.select("customer_id", mask_email("email").alias("email_masked")).show()

# Make it callable from SQL in this session
spark.udf.register("mask_email", mask_email)
spark.sql("SELECT mask_email(email) FROM book.lab.customers").show()
```

### Arrow-optimized Python UDFs

```python
@F.udf(returnType="string", useArrow=True)    # batches rows through Arrow instead of pickle
def normalize_city(c):
    return c.strip().title() if c else None
```

Arrow-optimized UDFs keep the simple row-wise programming model and move the data in columnar batches, which cuts serialization cost. You can turn this on for every Python UDF with `spark.sql.execution.pythonUDF.arrow.enabled = true`. Recent runtimes enable it by default in many cases.

!!! danger "Exam trap: silent NULLs"
    If a classic Python UDF returns a value that doesn't match its declared `returnType` (for example it returns `3.7` while declared `IntegerType()`), Spark often gives you **NULL** with no error. Data quietly disappears. Always check that the declared type matches what the function returns.

!!! note "Determinism"
    Spark assumes UDFs are deterministic and may call them more than once or reorder them. If a UDF uses randomness or the current time, mark it with `.asNondeterministic()`.

---

## 2.4 Pandas UDFs (vectorized)

A Pandas UDF receives **Arrow batches** turned into Pandas objects. One Python call handles thousands of rows, and NumPy does the math in C. Batch size is set by `spark.sql.execution.arrow.maxRecordsPerBatch` (default 10,000 rows).

The type hints decide which variant you get:

=== "Series → Series"

    ```python
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("double")
    def fahrenheit_to_celsius(f: pd.Series) -> pd.Series:
        return (f - 32) * 5.0 / 9.0

    df.withColumn("temp_c", fahrenheit_to_celsius("temp_f"))
    ```
    Same number of rows out as in. The workhorse.

=== "Iterator of Series → Iterator of Series"

    ```python
    from typing import Iterator

    @pandas_udf("double")
    def score(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
        model = load_model_once()          # expensive set-up runs ONCE per task, not per batch
        for features in batches:
            yield pd.Series(model.predict(features.to_frame()))
    ```
    Use this when there's **expensive initialization**: loading an ML model, opening a connection, reading a lookup file.

=== "Iterator of tuples (several columns)"

    ```python
    from typing import Iterator, Tuple

    @pandas_udf("double")
    def weighted(batches: Iterator[Tuple[pd.Series, pd.Series]]) -> Iterator[pd.Series]:
        for value, weight in batches:
            yield value * weight

    df.select(weighted("value", "weight"))
    ```

=== "Series → scalar (grouped aggregate)"

    ```python
    @pandas_udf("double")
    def robust_mean(v: pd.Series) -> float:
        q1, q3 = v.quantile(0.25), v.quantile(0.75)
        return float(v[(v >= q1) & (v <= q3)].mean())

    df.groupBy("sensor_id").agg(robust_mean("reading").alias("iqr_mean"))
    ```
    Works like a built-in aggregate in `groupBy().agg()` and in window functions. Each group must fit in memory.

### Pandas function APIs

These work on whole DataFrames, not columns:

```python
# One model per store: each group arrives as a full pandas DataFrame
def fit_store(pdf: pd.DataFrame) -> pd.DataFrame:
    slope = pdf["sales"].diff().mean()
    return pd.DataFrame({"store_id": [pdf["store_id"].iloc[0]], "trend": [slope]})

trends = (spark.table("book.lab.daily_sales")
          .groupBy("store_id")
          .applyInPandas(fit_store, schema="store_id long, trend double"))

# mapInPandas: iterator of DataFrames per partition; can change row count and schema
def explode_tags(it):
    for pdf in it:
        yield pdf.assign(tag=pdf["tags"].str.split(",")).explode("tag")[["id", "tag"]]

df.mapInPandas(explode_tags, schema="id long, tag string")
```

!!! abstract "Internals: memory"
    `applyInPandas` loads **an entire group** into one Python worker's memory. One giant group (skew) means one huge pandas DataFrame and a possible out-of-memory error. `mapInPandas` and Pandas UDFs work batch by batch and don't have that problem.

<iframe class="anim-frame" src="../../assets/animations/udf-arrow.html" loading="lazy" title="Animation: Row UDF vs pandas UDF"></iframe>
<div class="anim-print-note">Animation (online version): Rows crossing to Python one at a time for a row UDF, compared with Arrow batches for a pandas UDF.</div>

---

## 2.5 SQL UDFs

```sql
-- Scalar SQL UDF stored in Unity Catalog
CREATE OR REPLACE FUNCTION book.lab.net_price(price DECIMAL(18,2), discount_pct DOUBLE)
  RETURNS DECIMAL(18,2)
  DETERMINISTIC
  COMMENT 'Price after discount, never below zero'
  RETURN greatest(price * (1 - discount_pct / 100), 0);

SELECT order_id, book.lab.net_price(price, discount) AS net FROM book.lab.orders;

-- SQL table function (returns rows)
CREATE OR REPLACE FUNCTION book.lab.orders_for(cust BIGINT)
  RETURNS TABLE (order_id BIGINT, amount DECIMAL(18,2))
  RETURN SELECT order_id, amount FROM book.lab.orders WHERE customer_id = cust;

SELECT * FROM book.lab.orders_for(42);

-- Temporary function: session only, not in UC
CREATE TEMPORARY FUNCTION clean_sku(s STRING) RETURNS STRING RETURN upper(trim(s));
```

SQL UDFs are **inlined**: the optimizer replaces the call with its expression. They run at full built-in speed, work in Photon, and can be pushed down. When a rule can be written in SQL, a SQL UDF beats a Python UDF every time.

---

## 2.6 Unity Catalog Python UDFs

A Python function **stored in Unity Catalog** like a table. You govern it with `GRANT EXECUTE`, it appears in lineage, and anyone with access can call it from a notebook, a job or a **SQL warehouse**.

```sql
CREATE OR REPLACE FUNCTION book.lab.luhn_valid(card STRING)
  RETURNS BOOLEAN
  LANGUAGE PYTHON
  COMMENT 'Checks a card number with the Luhn algorithm'
  AS $$
    if card is None:
        return None
    digits = [int(c) for c in card if c.isdigit()]
    checksum = 0
    for i, d in enumerate(reversed(digits)):
        if i % 2 == 1:
            d = d * 2 - 9 if d * 2 > 9 else d * 2
        checksum += d
    return checksum % 10 == 0
  $$;

GRANT EXECUTE ON FUNCTION book.lab.luhn_valid TO `fraud-analysts`;
SELECT card_no, book.lab.luhn_valid(card_no) FROM book.lab.payments;
```

Things to know:

- The body runs in a **secure, isolated sandbox**, separate from the Spark executor's Python, so it's safe on shared compute and SQL warehouses.
- Callers need `EXECUTE` on the function plus `USE CATALOG` and `USE SCHEMA`.
- Recent releases let a UC Python UDF declare its own **package dependencies** and support a **batch (vectorized) style** that receives pandas batches through a handler. Check the current documentation for the exact syntax. The exam focuses on *when* to use UC functions, not on their newest options.

### Batch UC Python UDF (vectorized style)

```sql
CREATE OR REPLACE FUNCTION book.lab.double_it(x DOUBLE)
  RETURNS DOUBLE
  LANGUAGE PYTHON
  PARAMETER STYLE PANDAS
  HANDLER 'handler'
  AS $$
import pandas as pd
from typing import Iterator
def handler(batches: Iterator[pd.Series]) -> Iterator[pd.Series]:
    for s in batches:
        yield s * 2
  $$;
```

---

## 2.7 Python UDTFs (table functions)

A UDTF returns **zero or more rows per input row**.

```python
from pyspark.sql.functions import udtf

@udtf(returnType="word string, position int")
class SplitWords:
    def eval(self, text: str):
        for i, w in enumerate((text or "").split()):
            yield (w, i)

spark.udtf.register("split_words", SplitWords)
spark.sql("""
  SELECT r.review_id, w.word, w.position
  FROM book.lab.reviews r, LATERAL split_words(r.body) w
""").show()
```

---

## 2.8 Choosing the right one

```mermaid
flowchart TD
    A[Need custom logic] --> B{Can built-in functions<br/>or higher-order functions do it?}
    B -->|yes| Z[Use built-ins. No UDF.]
    B -->|no| C{Expressible in SQL?}
    C -->|yes| D[SQL UDF<br/>in UC if shared]
    C -->|no| E{Must be governed, shared<br/>across workspaces, or called<br/>from SQL warehouses?}
    E -->|yes| F[Unity Catalog Python UDF]
    E -->|no| G{Vectorizable / numeric /<br/>model inference?}
    G -->|yes| H{Expensive setup<br/>like loading a model?}
    H -->|yes| I[Pandas UDF<br/>Iterator → Iterator]
    H -->|no| J[Pandas UDF<br/>Series → Series]
    G -->|no| K{Whole group needed?}
    K -->|yes| L[groupBy.applyInPandas]
    K -->|no| M[Python UDF with useArrow=True]
```

!!! question "How the exam asks this"
    - *"Logic must be callable from a SQL warehouse dashboard and access must be controlled per group"* → **Unity Catalog function** (SQL if possible, Python if needed).
    - *"A model must score millions of rows and loading it takes 30 seconds"* → **Pandas UDF, iterator variant**, so the model loads once per task.
    - *"A Python UDF is slow"* → first rewrite with **built-ins**. If that's impossible, use a **Pandas UDF** or **Arrow optimization**.
    - *"Fit one model per customer segment"* → **`groupBy().applyInPandas`**.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 2.1: A UDF that made the job 12 times slower" markdown>

<div class="sc-step" data-label="Problem" markdown>

A pipeline masks phone numbers with a Python UDF. On 200 million rows it takes 38 minutes. Before the UDF it took 3. You need the same output, faster.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>silver.customers (sample)</strong></p>
<table><thead><tr><th>customer_id</th><th>phone</th></tr></thead><tbody>
<tr><td>C1</td><td>+91 98480 22338</td></tr>
<tr><td>C2</td><td>9848022339</td></tr>
<tr><td>C3</td><td>NULL</td></tr>
</tbody></table>

Wanted: keep only the last four digits, like `******2338`, and keep NULL as NULL.

</div>

<div class="sc-step" data-label="Code" markdown>

```python
# Before: row-at-a-time Python UDF
from pyspark.sql.functions import udf
@udf("string")
def mask(p):
    if p is None:
        return None
    digits = "".join(ch for ch in p if ch.isdigit())
    return "*" * 6 + digits[-4:]

df.withColumn("phone_masked", mask("phone"))
```

```python
# After: built-in functions only, runs in Photon, no Python
from pyspark.sql import functions as F
digits = F.regexp_replace("phone", r"[^0-9]", "")
df.withColumn("phone_masked",
    F.when(F.col("phone").isNull(), None)
     .otherwise(F.concat(F.lit("******"), F.substring(digits, -4, 4))))
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **Row UDF:** each row is serialized from the JVM to a Python worker, the function runs, and the result is serialized back. That's 200 million round trips, and Photon can't run the UDF, so the stage falls back to the slower engine.
2. **Built-ins:** `regexp_replace`, `substring` and `concat` run inside the engine on whole columns. Photon handles them, and the optimizer understands them.
3. If you truly needed Python (say, a library call), a **pandas UDF** would send Arrow batches of ~10,000 rows at a time instead of single rows.

<p class="sc-cap"><strong>Illustrative timings</strong></p>
<table><thead><tr><th>version</th><th>time on 200M rows</th></tr></thead><tbody>
<tr class="row-gone"><td>Python UDF</td><td>38 min</td></tr>
<tr class="row-chg"><td>pandas UDF</td><td>~9 min</td></tr>
<tr class="row-new"><td>built-in functions</td><td>~3 min</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Rule zero holds: if built-in functions can express it, use them. Reach for a pandas UDF only when you need Python logic, and for a Unity Catalog Python UDF when the function must be governed and shared across workspaces.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"A pandas UDF still runs slowly, and the Spark UI shows one huge task."* That's skew or one big partition, not the UDF type. Another favourite: a UDF that calls an external API per row. The answer is batching (pandas UDF or `mapInPandas`) so you call once per batch.

</div>

</div>

---

## Key takeaways

- Built-ins first: Catalyst and Photon can optimize them, and UDFs are black boxes.
- Python UDF = row at a time, pickle (unless `useArrow=True`). Pandas UDF = Arrow batches, vectorized.
- Iterator-style Pandas UDFs run expensive setup **once per task**.
- SQL UDFs are inlined and as fast as built-ins.
- Unity Catalog functions (SQL or Python) are governed with `EXECUTE`, show in lineage and run on SQL warehouses.
- A Python UDF returning the wrong type silently produces NULLs.

---

## Practice questions

<div class="mcq" data-answer="C" markdown>
**Q2.1** A team needs a function that standardizes product codes. It must be called from Databricks SQL dashboards and notebooks across two workspaces attached to the same metastore, and only the `merch` group may use it. The logic is a chain of `upper`, `trim` and `regexp_replace`. What should they build?

- A. A Python UDF registered with `spark.udf.register` in a shared notebook
- B. A Pandas UDF packaged in a wheel and installed on every cluster
- C. A SQL UDF created in a Unity Catalog schema, with `EXECUTE` granted to `merch`
- D. A temporary SQL function created at the start of each dashboard query

??? success "Answer"
    **C.** The logic is pure SQL, so a SQL UDF is inlined and fast. Creating it in Unity Catalog makes it usable from every attached workspace and from SQL warehouses, governed with `EXECUTE`. Session UDFs and temporary functions aren't shared or governed.
</div>

<div class="mcq" data-answer="A" markdown>
**Q2.2** A Pandas UDF loads a 2 GB model from a volume inside the function body. The job is very slow, and the logs show the model loading thousands of times. What's the fix?

- A. Change it to an Iterator[pd.Series] → Iterator[pd.Series] Pandas UDF and load the model once before the loop
- B. Increase `spark.sql.execution.arrow.maxRecordsPerBatch` to 1 so each batch is small
- C. Convert it to a classic Python UDF so the model loads per row
- D. Broadcast the model with `spark.sparkContext.broadcast` inside the UDF body

??? success "Answer"
    **A.** A Series→Series Pandas UDF is called once per batch, so setup in its body runs per batch. The iterator variant gets the whole iterator of batches for a task, so setup before the loop runs once per task. A batch size of 1 would make it far worse.
</div>

<div class="mcq" data-answer="D" markdown>
**Q2.3** A Python UDF is declared with `returnType=IntegerType()` but computes averages like `12.5`. What does the output column contain?

- A. The values rounded down to integers
- B. A runtime error on the first row
- C. The values as doubles, because Spark widens the type automatically
- D. NULL for rows where the function returns a float

??? success "Answer"
    **D.** Classic Python UDFs don't convert mismatched return values. They return NULL, silently. Declare the right type (`DoubleType`) or cast inside the function.
</div>

<div class="mcq" data-answer="B" markdown>
**Q2.4** Which statement about SQL UDFs is true?

- A. They run in a Python sandbox, so they're slower than built-in functions
- B. The optimizer inlines their body into the query plan, so they perform like the equivalent built-in expression
- C. They can only be temporary, because Unity Catalog stores only Python functions
- D. They can't be used in row filters or column masks

??? success "Answer"
    **B.** SQL UDFs are expanded inline, so Catalyst and Photon optimize them like any expression. They can be persisted in Unity Catalog, and they're the usual way to implement row filters and column masks.
</div>

<div class="mcq" data-answer="C" markdown>
**Q2.5** A data scientist must fit a separate forecasting model for each of 3,000 stores, using all of each store's history at once. Which API fits best?

- A. A Series → Series Pandas UDF
- B. `mapInPandas` over the store table
- C. `groupBy("store_id").applyInPandas(fit_fn, schema)`
- D. A SQL table function

??? success "Answer"
    **C.** `applyInPandas` gives the function a complete pandas DataFrame for each group, which is what per-group modeling needs. `mapInPandas` works per partition and doesn't guarantee a store's rows arrive together. A Series UDF sees columns in batches, not whole groups.
</div>

<div class="mcq" data-answer="A" markdown>
**Q2.6** A classic Python UDF is a bottleneck. The logic can't be expressed with built-ins and isn't vectorizable. What's the lowest-effort way to cut its serialization overhead?

- A. Declare it with `useArrow=True` (Arrow-optimized Python UDF)
- B. Rewrite it in Scala and register it through a JAR on serverless
- C. Call `df.repartition(1)` before applying it
- D. Cache the input DataFrame before applying the UDF

??? success "Answer"
    **A.** Arrow optimization keeps the row-wise function but transfers data in columnar batches, which removes most of the pickling cost. Serverless doesn't take JARs, repartitioning to one partition kills parallelism, and caching doesn't change UDF serialization.
</div>

<div class="mcq" data-answer="D" markdown>
**Q2.7** What does a caller need in order to run `SELECT prod.utils.mask_iban(iban) FROM prod.finance.payments`?

- A. Only `SELECT` on the table
- B. `ALL PRIVILEGES` on the function
- C. `MODIFY` on the function and `SELECT` on the table
- D. `EXECUTE` on the function, `SELECT` on the table, and `USE CATALOG`/`USE SCHEMA` on the catalogs and schemas involved

??? success "Answer"
    **D.** Functions are Unity Catalog securables that need `EXECUTE`. Every object also needs `USE CATALOG` and `USE SCHEMA` on its parents, and the table needs `SELECT`.
</div>

<div class="mcq" data-answer="B" markdown>
**Q2.8** A function must return several rows for each input row, for example one row per line item parsed from a JSON order. The team wants to call it in SQL with `LATERAL`. What should they build?

- A. A Series → scalar Pandas UDF
- B. A Python UDTF (or a SQL table function)
- C. A Python UDF returning `ArrayType`, followed by `collect_list`
- D. A scalar SQL UDF

??? success "Answer"
    **B.** Table functions return rows, and UDTFs are made for one-to-many expansion and are called with `LATERAL`. (A UDF returning an array followed by `explode` also works, but `collect_list` goes the wrong way.)
</div>

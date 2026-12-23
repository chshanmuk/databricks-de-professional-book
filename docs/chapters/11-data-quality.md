---
chapter: "Part 3 · Data manipulation (12%)"
---
# 11. Data Quality: Expectations, Quarantine and Constraints

<span class="obj">3.4</span> Set data quality expectations to quarantine, drop or fail bad records

Bad data is inevitable. The Professional exam tests whether you can choose **what should happen** to a bad record (keep it and count it, drop it, isolate it, or stop everything) and **which mechanism** implements that choice: pipeline expectations, Delta constraints, or custom logic.

---

## 11.1 The decision first

```mermaid
flowchart TD
  Q{A record violates a rule. What should happen?}
  Q -->|Keep it, just measure how often| W[Expectation with WARN<br/>default action]
  Q -->|Remove it from this table| D[Expectation with DROP ROW]
  Q -->|Keep it, but separately, for review / fixing| QU[Quarantine pattern:<br/>valid table + quarantine table]
  Q -->|Never allow it: stop the update| F[Expectation with FAIL UPDATE<br/>or Delta CHECK / NOT NULL constraint]
```

| Action | Record ends up | Pipeline update | Metrics recorded | Use when |
|---|---|---|---|---|
| **Warn** (retain) | In the target | Continues | Yes | Monitoring a soft rule, or a new rule you're not sure of yet |
| **Drop** | Nowhere | Continues | Yes (dropped count) | Junk you never want and don't need to keep |
| **Fail** | n/a | **Stops**. The flow's transaction is rolled back. | Yes | A violation means something is seriously wrong (contract broken) |
| **Quarantine** | In a separate table | Continues | Yes | Bad records must be kept for repair, audit or upstream feedback |

---

## 11.2 Expectations in declarative pipelines

=== "Python"

    ```python
    from pyspark import pipelines as dp

    @dp.table(comment="Orders with basic quality rules")
    @dp.expect("recent_order", "order_date >= '2020-01-01'")                # warn
    @dp.expect_or_drop("valid_id", "order_id IS NOT NULL")                  # drop
    @dp.expect_or_fail("non_negative_amount", "amount >= 0")                # fail
    def orders_silver():
        return spark.readStream.table("orders_bronze")

    rules = {"valid_email": "email RLIKE '^[^@]+@[^@]+$'",
             "valid_country": "country IN ('IN','US','GB')"}

    @dp.table
    @dp.expect_all_or_drop(rules)                                           # a dict of rules at once
    def customers_silver():
        return spark.readStream.table("customers_bronze")
    ```

=== "SQL"

    ```sql
    CREATE OR REFRESH STREAMING TABLE orders_silver (
      CONSTRAINT recent_order        EXPECT (order_date >= '2020-01-01'),
      CONSTRAINT valid_id            EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
      CONSTRAINT non_negative_amount EXPECT (amount >= 0)          ON VIOLATION FAIL UPDATE
    ) AS SELECT * FROM STREAM(orders_bronze);
    ```

| Python decorator | SQL clause |
|---|---|
| `@dp.expect` / `expect_all` | `EXPECT (cond)` |
| `@dp.expect_or_drop` / `expect_all_or_drop` | `EXPECT (cond) ON VIOLATION DROP ROW` |
| `@dp.expect_or_fail` / `expect_all_or_fail` | `EXPECT (cond) ON VIOLATION FAIL UPDATE` |

Facts that get tested:

- The condition is any **boolean SQL expression** over the row (no subqueries or aggregates over other rows). A row **passes** when the expression is true. A NULL result counts as a failure for drop and fail.
- Expectations can be put on **streaming tables, materialized views and views** inside a pipeline.
- Each expectation's **pass/fail counts** are written to the pipeline **event log** (`flow_progress` events, `details.flow_progress.data_quality.expectations`) and shown in the pipeline UI ([§12.3](12-monitoring.md#123-pipeline-event-logs)).
- With **fail**, the update stops at the first violating record and reports which rule and record failed. Nothing from that flow's batch is committed. You fix the data or the rule, then rerun.
- Expectations exist only in declarative pipelines. In a plain notebook or job, use Delta constraints (§11.4) or your own checks (§11.5).

!!! danger "Exam trap: drop vs fail vs warn"
    - *"Bad rows must not reach silver, but the pipeline must keep running"* → **drop** (or quarantine if they must be kept).
    - *"Any violation means upstream sent corrupt data. Stop immediately."* → **fail**.
    - *"Track how many rows violate the new rule before enforcing it"* → **warn**.

<iframe class="anim-frame" src="../../assets/animations/expectations.html" loading="lazy" title="Animation: Expectations: warn, drop, fail"></iframe>
<div class="anim-print-note">Animation (online version): Four rows meeting warn, drop and fail expectations, a NULL counting as a failure, and the event log counts.</div>

---

## 11.3 The quarantine pattern

Expectations themselves can't *move* bad rows somewhere. You build quarantine from two datasets with **opposite** rules:

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

rules = {
    "valid_id":     "order_id IS NOT NULL",
    "valid_amount": "amount >= 0",
    "valid_date":   "order_date IS NOT NULL",
}
all_rules = " AND ".join(f"({r})" for r in rules.values())

@dp.table(name="orders_silver")
@dp.expect_all_or_drop(rules)                       # keep only valid rows (metrics per rule)
def orders_silver():
    return spark.readStream.table("orders_bronze")

@dp.table(name="orders_quarantine")
def orders_quarantine():
    return (spark.readStream.table("orders_bronze")
            .where(f"NOT ({all_rules}) OR ({all_rules}) IS NULL")      # the exact complement, NULL-safe
            .withColumn("quarantined_at", F.current_timestamp()))
```

A variant that keeps everything in one table with a flag (useful when consumers decide for themselves):

```python
@dp.table
@dp.expect_all(rules)                                                   # warn only: metrics
def orders_flagged():
    return (spark.readStream.table("orders_bronze")
            .withColumn("is_valid", F.expr(f"coalesce({all_rules}, false)")))
```

Downstream readers then filter `WHERE is_valid`, and a repair process works on the rest.

!!! abstract "Internals: why the complement must be NULL-safe"
    `NOT (amount >= 0)` is NULL, not true, when `amount` is NULL. A row with a NULL amount would then fail the silver rule (dropped) **and** miss the quarantine filter, vanishing silently. Always check that the valid set plus the quarantine set adds up to the source.

**Portable rules.** Teams often keep rules in a Delta table (`name, constraint, tag`) and load them when the pipeline starts, so analysts can maintain rules without editing code:

```python
def get_rules(tag):
    return {r["name"]: r["constraint"]
            for r in spark.read.table("ops.dq_rules").where(f"tag = '{tag}'").collect()}

@dp.table
@dp.expect_all_or_drop(get_rules("orders"))
def orders_silver(): ...
```

<iframe class="anim-frame" src="../../assets/animations/quarantine.html" loading="lazy" title="Animation: The quarantine pattern"></iframe>
<div class="anim-print-note">Animation (online version): One rules dictionary driving both the clean table and the quarantine table.</div>

---

## 11.4 Delta table constraints

Constraints are enforced by **Delta itself**, for **every** writer: pipelines, jobs, notebooks, SQL, external engines.

```sql
ALTER TABLE silver.orders ALTER COLUMN order_id SET NOT NULL;
ALTER TABLE silver.orders ADD CONSTRAINT positive_amount CHECK (amount > 0);
ALTER TABLE silver.orders DROP CONSTRAINT positive_amount;

-- Informational (not enforced) keys, used for documentation and query optimisation
ALTER TABLE gold.dim_customer ADD CONSTRAINT pk_customer PRIMARY KEY (customer_key) RELY;
ALTER TABLE gold.fact_sales  ADD CONSTRAINT fk_customer FOREIGN KEY (customer_key)
  REFERENCES gold.dim_customer (customer_key);
```

| | Pipeline expectations | Delta CHECK / NOT NULL | PK / FK |
|---|---|---|---|
| Enforced for | That pipeline's flow | **Every write to the table** | Not enforced (informational) |
| Violation | Warn, drop or fail (your choice) | **Whole transaction fails** | n/a |
| Metrics | Yes, in the event log | No | n/a |
| Adding to an existing table | Applies to new data | **Fails if existing rows violate it** | Always succeeds |

`RELY` on a primary key tells the optimizer it can trust the key's uniqueness (for example to remove unnecessary joins or aggregations). If the data actually violates it, results can be wrong.

!!! question "How the exam asks"
    *"Several teams write to a table from different jobs and engines. Negative amounts must be rejected no matter who writes."* → Delta **CHECK constraint** (enforced by the table). Pipeline expectations only apply inside that pipeline.

---

## 11.5 Quality checks outside pipelines

In a plain job you combine:

- **Constraints** for hard rules.
- **Custom validation** in a task: count the violations, write them to a quarantine table, and fail or warn using task values and an If/else task ([Ch 5](05-lakeflow-jobs.md)).
- **Data quality monitoring** ([Ch 12](12-monitoring.md)): automatic **freshness and completeness anomaly detection** across schemas, and **data profiling** (formerly Lakehouse Monitoring) for distributions and drift on specific tables, with alerts on top.

```python
bad = df.where("NOT (amount >= 0) OR amount IS NULL")
n_bad = bad.count()
bad.withColumn("run_id", F.lit(run_id)).write.mode("append").saveAsTable("ops.orders_quarantine")
dbutils.jobs.taskValues.set("bad_rows", n_bad)
if n_bad > 1000:
    raise ValueError(f"{n_bad} invalid orders: stopping before publish")
```

---

## 11.6 Lab

1. Build `orders_silver` with one warn, one drop and one fail expectation on generated data with planted errors. Run it, read the counts in the UI and the event log, then trigger the fail rule.
2. Implement quarantine with a NULL-safe complement. Prove that `count(silver) + count(quarantine) = count(bronze)`.
3. Add a CHECK constraint to a table that already has a violating row and read the error. Fix the row and retry.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 11.1: Three rules, three different actions" markdown>

<div class="sc-step" data-label="Problem" markdown>

An orders pipeline has three rules. A missing `order_id` makes the row useless. A negative `amount` must never reach silver, but you must be able to review those rows. A missing `email` is acceptable but should be counted. Which expectation action fits each, and where do the bad rows go?

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>bronze_orders</strong></p>
<table><thead><tr><th>order_id</th><th>amount</th><th>email</th></tr></thead><tbody>
<tr><td>O1</td><td>120</td><td>a@x.com</td></tr>
<tr class="row-gone"><td>NULL</td><td>40</td><td>b@x.com</td></tr>
<tr class="row-chg"><td>O3</td><td>-15</td><td>c@x.com</td></tr>
<tr><td>O4</td><td>60</td><td>NULL</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```python
from pyspark import pipelines as dp

rules = {"valid_id": "order_id IS NOT NULL", "positive_amount": "amount >= 0"}

@dp.table
@dp.expect("has_email", "email IS NOT NULL")          # warn: keep and count
@dp.expect_all_or_drop(rules)                          # drop if any rule fails
def silver_orders():
    return spark.readStream.table("bronze_orders")

@dp.table
def quarantine_orders():
    return (spark.readStream.table("bronze_orders")
            .where("NOT ((order_id IS NOT NULL) AND (amount >= 0))"))
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. **O1** passes every rule and goes to silver.
2. The row with NULL `order_id` fails `valid_id`: dropped from silver, landed in quarantine.
3. **O3** has `amount = -15`: dropped from silver, landed in quarantine for review.
4. **O4** has no email: `has_email` fails, but `expect` only records it, so the row goes to silver.
5. The event log records passed and failed counts per expectation, for each update.

<table><thead><tr><th>table</th><th>rows</th></tr></thead><tbody>
<tr><td>silver_orders</td><td>O1, O4</td></tr>
<tr><td>quarantine_orders</td><td>NULL-id row, O3</td></tr>
<tr><td>event log</td><td>has_email: 1 failed; valid_id: 1 failed; positive_amount: 1 failed</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Clean rows flow on, bad rows are kept for review, and every failure is counted. If a rule failing means the whole batch is wrong (for example a wrong currency in a finance feed), use `expect_or_fail` instead: the update stops and nothing from that batch is written.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"A rule like `amount >= 0` and a row where amount is NULL"* → the expression is NULL, which counts as a **failure**, so the row is dropped. Write `amount IS NULL OR amount >= 0` if NULLs should pass. The same NULL also makes the quarantine filter NULL, so that row would vanish from both tables; wrap the condition in `coalesce(..., false)` to keep it.

</div>

</div>

---

## Key takeaways

- **Warn** retains rows and records metrics. **Drop** removes them. **Fail** stops the update and rolls back the flow. **Quarantine** = a valid table plus a NULL-safe complement table.
- Python `expect`, `expect_or_drop`, `expect_or_fail` (and `expect_all_*`) map to SQL `EXPECT … [ON VIOLATION DROP ROW | FAIL UPDATE]`.
- Metrics live in the event log's `flow_progress` data-quality details.
- Delta CHECK and NOT NULL constraints apply to **every writer** and fail the whole transaction. PK/FK are informational (`RELY` helps the optimizer).
- Outside pipelines: constraints, custom checks with quarantine tables, and data quality monitoring.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q11.1** A silver table must exclude orders with a NULL `customer_id`. The pipeline must keep running, and the team wants a count of excluded rows in the pipeline UI. Which expectation fits?

- A. `@dp.expect("valid_customer", "customer_id IS NOT NULL")`
- B. `@dp.expect_or_fail("valid_customer", "customer_id IS NOT NULL")`
- C. `@dp.expect_or_drop("valid_customer", "customer_id IS NOT NULL")`
- D. A Delta CHECK constraint on the bronze table

??? success "Answer"
    **C.** Drop removes violating rows, keeps the pipeline running and records how many were dropped. Warn (A) would keep the bad rows. A CHECK constraint (D) would fail the whole write.
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q11.2** Invalid records must be kept for the source team to fix, while silver contains only valid rows. How should this be implemented in a pipeline?

- A. Two tables from the same source: one with `expect_all_or_drop(rules)` and one that selects the NULL-safe complement of those rules
- B. `expect_or_fail` on the silver table
- C. A single expectation with action QUARANTINE
- D. A Delta CHECK constraint that redirects bad rows

??? success "Answer"
    **A.** There's no quarantine action. You build it from a valid table and a complement table. Constraints can't redirect rows.
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q11.3** What happens when a row violates an expectation defined with `ON VIOLATION FAIL UPDATE`?

- A. The row is written with a violation flag
- B. The row is dropped and the update continues
- C. Only that row's micro-batch is skipped, and processing continues with the next
- D. The update stops, the flow's changes for that batch aren't committed, and the error identifies the failing expectation

??? success "Answer"
    **D.** Fail stops the update and rolls back the transaction for the affected flow. Someone must fix the problem before rerunning.
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q11.4** A table is written by a pipeline, two notebooks and an external Spark job. Negative `quantity` values must be rejected whoever writes. What should be used?

- A. An `expect_or_drop` expectation in the pipeline
- B. `ALTER TABLE … ADD CONSTRAINT non_negative_qty CHECK (quantity >= 0)`
- C. An informational primary key with `RELY`
- D. A data profiling monitor

??? success "Answer"
    **B.** CHECK constraints are enforced by Delta for every writer. Pipeline expectations apply only within that pipeline, and monitors detect problems after the fact.
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q11.5** Where can you query the historical pass and fail counts of each expectation in a pipeline?

- A. `DESCRIBE HISTORY` of the target table
- B. The `system.billing.usage` table
- C. The pipeline event log (`flow_progress` events with data-quality details)
- D. The table's `_rescued_data` column

??? success "Answer"
    **C.** Expectation metrics are recorded in the event log for each flow update. You can read it with the `event_log()` table-valued function or from the published event log table.
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q11.6** A quarantine table is defined as `WHERE NOT (amount >= 0)`, and silver uses `expect_or_drop("valid_amount", "amount >= 0")`. Some rows appear in neither table. Why?

- A. Rows with a NULL `amount` fail the silver rule but `NOT (NULL >= 0)` is NULL, so they don't match the quarantine filter either
- B. Expectations randomly sample rows
- C. The quarantine table needs `expect_or_fail`
- D. Streaming tables drop late data

??? success "Answer"
    **A.** Three-valued logic: the complement must also catch NULLs, for example `NOT (cond) OR (cond) IS NULL`, or `coalesce(cond, false) = false`.
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q11.7** A team adds a new business rule and wants to know how often current data breaks it before deciding whether to enforce it, without changing what lands in the table. What should they use?

- A. `expect_or_drop`
- B. `expect_or_fail`
- C. A CHECK constraint
- D. `expect` (warn)

??? success "Answer"
    **D.** Warn keeps all rows and records the violation counts, which is exactly what you need to evaluate a rule before enforcing it.
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q11.8** An engineer runs `ALTER TABLE silver.orders ADD CONSTRAINT c CHECK (amount > 0)` on a table that already contains rows with `amount = 0`. What happens?

- A. The constraint is added and only applies to new rows
- B. The command fails, because existing rows violate the constraint
- C. The violating rows are deleted
- D. The constraint is added as informational only

??? success "Answer"
    **B.** Delta checks the existing data when you add a CHECK constraint, and refuses if any row violates it. Clean the data first.
</div>

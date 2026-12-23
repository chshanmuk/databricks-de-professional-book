---
chapter: "Part 3 · Data manipulation (12%)"
---
# 10. Windows, Joins, Aggregations, VARIANT and AI Functions

<span class="obj">3.1</span> Use window functions, joins and aggregations in Spark SQL and PySpark
<span class="obj">3.2</span> Model and query semi-structured data with VARIANT
<span class="obj">3.3</span> Use AI functions such as `ai_query` for inference in pipelines

You write SQL and PySpark daily, so this chapter skips the basics and focuses on **the details exam questions turn on**: window frames, semi and anti joins, NULL behaviour, grouping sets, VARIANT path syntax and AI-function cost.

Every example comes in both SQL and PySpark, because the exam mixes them.

---

## 10.1 Window functions

```sql
SELECT order_id, customer_id, order_ts, amount,
       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) AS rn,
       SUM(amount)  OVER (PARTITION BY customer_id ORDER BY order_ts
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)  AS running_total,
       AVG(amount)  OVER (PARTITION BY customer_id ORDER BY order_ts
                          ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)          AS moving_avg_3,
       LAG(amount)  OVER (PARTITION BY customer_id ORDER BY order_ts)        AS prev_amount
FROM silver.orders;
```

```python
from pyspark.sql import functions as F, Window as W

w_order = W.partitionBy("customer_id").orderBy("order_ts")
df = (orders
      .withColumn("rn", F.row_number().over(W.partitionBy("customer_id").orderBy(F.desc("order_ts"))))
      .withColumn("running_total", F.sum("amount").over(w_order.rowsBetween(W.unboundedPreceding, W.currentRow)))
      .withColumn("moving_avg_3", F.avg("amount").over(w_order.rowsBetween(-2, W.currentRow)))
      .withColumn("prev_amount", F.lag("amount").over(w_order)))
```

### Ranking functions

| Function | Ties | Example for values 10, 20, 20, 30 |
|---|---|---|
| `row_number()` | Arbitrary, unique numbers | 1, 2, 3, 4 |
| `rank()` | Same rank, then a gap | 1, 2, 2, 4 |
| `dense_rank()` | Same rank, no gap | 1, 2, 2, 3 |
| `ntile(n)` | Splits into n buckets | |
| `percent_rank()`, `cume_dist()` | Relative position | |

### Frames: the classic traps

- With `ORDER BY` and **no explicit frame**, the default frame is **`RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`**. `RANGE` includes **all peers with the same ORDER BY value**, so rows with equal timestamps get the **same running total**. Use `ROWS` when you mean row by row.
- `last_value(x) OVER (… ORDER BY t)` with the default frame returns the **current row's** value, not the partition's last value. Use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`, or `first_value` with descending order.
- `row_number()` with an ORDER BY that has ties is **non-deterministic**. Add a tie-breaker column, or reruns can pick different "latest" rows.

### Latest row per key with QUALIFY

```sql
SELECT * FROM silver.customer_updates
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, lsn DESC) = 1;
```

`QUALIFY` filters on window results without a subquery. In PySpark: `.withColumn("rn", …).filter("rn = 1").drop("rn")`. Another shortcut is `max_by(struct_of_columns, updated_at)` in a `GROUP BY`.

!!! danger "Exam trap: windows on streams"
    Non-time window functions (`row_number() OVER …`) aren't supported on streaming DataFrames. Use `foreachBatch`, AUTO CDC or `dropDuplicatesWithinWatermark` instead ([Ch 7](07-stateful-streaming.md)). Time windows (`window()` in `groupBy`) are fine.

<a id="window-playground"></a>

<iframe class="anim-frame play" src="../../assets/animations/window-frames.html" loading="lazy" title="Interactive: Window function playground"></iframe>
<div class="anim-print-note">Interactive playground (online version): An interactive table where you pick a window function and frame, and click a row to see the rows its frame covers.</div>

---

## 10.2 Joins

| Join | Returns | SQL | PySpark `how=` |
|---|---|---|---|
| Inner | Matching rows from both | `JOIN` | `"inner"` |
| Left / right outer | All left (right) rows + matches, NULLs otherwise | `LEFT JOIN` | `"left"` |
| Full outer | All rows from both | `FULL OUTER JOIN` | `"full"` |
| **Left semi** | Left rows **that have** a match, left columns only, no duplication | `LEFT SEMI JOIN` / `WHERE EXISTS` | `"left_semi"` |
| **Left anti** | Left rows **with no** match | `LEFT ANTI JOIN` / `WHERE NOT EXISTS` | `"left_anti"` |
| Cross | Cartesian product | `CROSS JOIN` | `crossJoin()` |

```python
new_customers   = incoming.join(dim_customer, "customer_id", "left_anti")    # not yet in the dimension
active_products = products.join(recent_orders, "product_id", "left_semi")    # had at least one order
```

**NULL keys never match** with `=`. Use the null-safe operator to treat NULL as equal to NULL:

```sql
SELECT * FROM a JOIN b ON a.region <=> b.region;            -- SQL
```
```python
a.join(b, a.region.eqNullSafe(b.region))                     # PySpark
```

**Duplicate keys multiply rows.** Joining orders to a dimension that accidentally has two rows per key doubles revenue. Check dimension key uniqueness ([Ch 11](11-data-quality.md) expectations), or use a semi join when you only need existence.

**`NOT IN` with NULLs.** `WHERE id NOT IN (SELECT id FROM t)` returns **no rows** if the subquery contains a NULL. `NOT EXISTS` or a left anti join behaves as you'd expect.

**Join hints**, when the optimizer chooses badly (details in [Ch 14](14-query-tuning.md)):

```sql
SELECT /*+ BROADCAST(s) */ * FROM sales f JOIN stores s USING (store_id);
-- other hints: MERGE (sort-merge), SHUFFLE_HASH, SHUFFLE_REPLICATE_NL
```
```python
sales.join(F.broadcast(stores), "store_id")
```

---

## 10.3 Aggregations

```sql
SELECT region, product,
       SUM(amount)                                   AS revenue,
       COUNT(DISTINCT customer_id)                   AS customers,
       approx_count_distinct(customer_id)            AS customers_approx,
       SUM(amount) FILTER (WHERE channel = 'web')    AS web_revenue,
       max_by(product, amount)                       AS top_product_by_single_sale,
       percentile_approx(amount, 0.5)                AS median_amount,
       GROUPING_ID()                                 AS gid
FROM silver.sales
GROUP BY GROUPING SETS ((region, product), (region), ());
```

| Construct | Produces |
|---|---|
| `GROUPING SETS ((a,b),(a),())` | Exactly the listed groupings in one pass |
| `ROLLUP(a, b)` | `(a,b)`, `(a)`, `()`: hierarchical subtotals |
| `CUBE(a, b)` | All combinations: `(a,b)`, `(a)`, `(b)`, `()` |
| `grouping(col)` / `grouping_id()` | Tells subtotal rows (where a NULL means "all") apart from real NULLs |

PySpark: `df.rollup("region", "product").agg(...)`, `df.cube(...)`, and `df.groupBy("region").pivot("quarter", ["Q1","Q2","Q3","Q4"]).sum("amount")`. Listing the pivot values avoids an extra pass to discover them.

**Exact vs approximate**: `COUNT(DISTINCT)` needs a large shuffle. `approx_count_distinct` (HyperLogLog++, about 5% default error) is far cheaper for dashboards. Exact counts belong in finance reconciliations.

**Arrays and higher-order functions** avoid exploding and regrouping:

```sql
SELECT order_id,
       transform(items, i -> i.qty * i.price)                       AS line_totals,
       aggregate(items, 0D, (acc, i) -> acc + i.qty * i.price)      AS order_total,
       filter(items, i -> i.qty > 10)                               AS bulk_items,
       exists(items, i -> i.sku IS NULL)                            AS has_bad_sku
FROM silver.orders_nested;
```

`explode` turns an array into rows (no row when the array is empty or NULL). `explode_outer` keeps those rows with NULL. `posexplode` adds the position.

---

## 10.4 Semi-structured data with VARIANT

`VARIANT` stores semi-structured data (JSON-like) in an efficient **binary encoding**, so you don't have to fix a schema up front, and queries are much faster than parsing JSON strings again and again.

### Three ways to store JSON-like data

| Type | Schema | Read speed | Schema changes | Choose when |
|---|---|---|---|---|
| `STRING` (raw JSON) | None | Slow: parsed on every query | Free | Only for raw landing |
| `STRUCT` / typed columns | Fixed | Fastest, with full statistics | Need DDL / schema evolution | Stable, well-known schema |
| **`VARIANT`** | Flexible per row | Fast: binary, no reparsing | Free | Evolving or sparse schemas, many optional fields, heterogeneous events |

### Creating and querying VARIANT

```sql
CREATE TABLE silver.events (event_id STRING, payload VARIANT);

INSERT INTO silver.events
SELECT event_id, parse_json(raw_json) FROM bronze.events_raw;          -- try_parse_json returns NULL instead of failing

SELECT event_id,
       payload:device.os                         AS os_variant,        -- path → VARIANT
       payload:device.os::string                 AS os,                -- cast to a type
       payload:amount::decimal(18,2)             AS amount,
       payload:items[0].sku::string              AS first_sku,         -- array index
       variant_get(payload, '$.device.model', 'string')     AS model,  -- function form
       try_variant_get(payload, '$.amount', 'int')          AS amount_int_or_null
FROM silver.events
WHERE payload:event_type::string = 'purchase';

-- explode an array inside a variant
SELECT e.event_id, i.value:sku::string AS sku
FROM silver.events e, LATERAL variant_explode(e.payload:items) AS i;

-- discover the schema
SELECT schema_of_variant_agg(payload) FROM silver.events;
```

```python
from pyspark.sql import functions as F
events = (spark.table("bronze.events_raw")
          .select("event_id", F.parse_json("raw_json").alias("payload")))
events.select(F.variant_get("payload", "$.device.os", "string").alias("os"),
              F.try_variant_get("payload", "$.amount", "decimal(18,2)").alias("amount"))
```

**Ingesting straight into VARIANT**: Auto Loader and `read_files` can load each JSON record as one VARIANT column, so schema drift never breaks the stream:

```sql
CREATE OR REFRESH STREAMING TABLE bronze.events AS
SELECT * FROM STREAM read_files('/Volumes/main/landing/events/',
                                format => 'json', singleVariantColumn => 'payload');
```

!!! danger "Exam traps"
    - `payload:amount` is still a **VARIANT**. Cast it (`::decimal(18,2)`) before doing arithmetic, sorting, grouping or comparing it with typed values.
    - A cast that fails **errors**. `try_variant_get` / `try_cast` return NULL instead.
    - VARIANT columns can't be partition or clustering keys, and you can't sort or group by a raw VARIANT. Extract the field and cast it first.
    - Field names in paths are **case-sensitive**.
    - Very stable, frequently queried fields? Promote them to typed columns next to the VARIANT for the best data skipping.

<iframe class="anim-frame" src="../../assets/animations/variant-parse.html" loading="lazy" title="Animation: Parsing JSON with VARIANT"></iframe>
<div class="anim-print-note">Animation (online version): Raw JSON stored as VARIANT, fields read with path syntax and casts, and shredding for faster reads.</div>

---

## 10.5 AI functions in pipelines

AI functions call models served on Databricks (foundation models or your own endpoints) **from SQL or PySpark**, so classification, extraction and generation become one more column in a pipeline.

### Task-specific functions (no prompt engineering needed)

| Function | Does |
|---|---|
| `ai_classify(text, ARRAY('billing','bug','other'))` | Picks one label |
| `ai_extract(text, ARRAY('person','company','date'))` | Pulls named entities into a struct |
| `ai_analyze_sentiment(text)` | positive / negative / neutral / mixed |
| `ai_summarize(text, max_words)` | Summary |
| `ai_translate(text, 'hi')` | Translation |
| `ai_fix_grammar(text)` | Grammar correction |
| `ai_mask(text, ARRAY('email','phone','person'))` | Replaces those entities with `[MASKED]` ([Ch 15](15-security.md)) |
| `ai_similarity(a, b)` | Semantic similarity score |
| `ai_parse_document(content)` | Text, tables and layout from PDFs and images (binary input) |

### `ai_query`: the general-purpose one

```sql
SELECT ticket_id,
       ai_query(
         'databricks-meta-llama-3-3-70b-instruct',                 -- serving endpoint name
         CONCAT('Return the product mentioned in this ticket, or NONE: ', body),
         modelParameters => named_struct('max_tokens', 50, 'temperature', 0.0),
         failOnError => false                                      -- returns a struct {result, errorMessage}
       ) AS product_guess
FROM silver.support_tickets;
```

- The first argument is the **endpoint name**: a foundation model, an external model, or your own custom model endpoint (then `request` can be a struct of features).
- `returnType` / `responseFormat` force a type or a JSON schema for structured output.
- `failOnError => false` keeps the query running and lets you quarantine the failing rows.
- `ai_query` is optimised for **batch inference**: Databricks parallelises calls across the table.

### Using them in a pipeline without burning money

```sql
CREATE OR REFRESH STREAMING TABLE silver.tickets_enriched AS
SELECT t.*,
       ai_classify(t.body, ARRAY('billing','outage','feature_request','other')) AS category,
       ai_analyze_sentiment(t.body)                                             AS sentiment,
       ai_mask(t.body, ARRAY('email','phone'))                                  AS body_masked
FROM STREAM(bronze.tickets) t;
```

!!! question "How the exam asks"
    - *"Classify every new support ticket as it arrives, without re-scoring old tickets."* → AI function in a **streaming table** (each row is processed once). A **view** or a full-recompute table would call the model again on every query or refresh, which costs a lot.
    - *"Extract fields from scanned invoices (PDF) in a volume."* → read `binaryFile` / `read_files(format => 'binaryFile')` + `ai_parse_document` (+ `ai_query` or `ai_extract`).
    - *"Some rows fail inference and the whole job fails."* → `failOnError => false`, then route rows with a non-null `errorMessage` to quarantine.
    - *"Use the team's own fine-tuned model."* → `ai_query('<your-endpoint>', …)`.

!!! danger "Exam trap"
    Putting `ai_query` in a **view** used by a dashboard means a model call per row, every time anyone opens the dashboard. Materialise the results (a streaming table or materialized view) instead.

---

## 10.6 Lab

1. Write the "latest row per key" query three ways: `QUALIFY`, a subquery with `row_number`, and `max_by(struct(*), updated_at)`. Compare their plans.
2. Create a table with a duplicated timestamp and compare the running totals with the default `RANGE` frame and with `ROWS`.
3. Load a folder of varied JSON events into a VARIANT column with `singleVariantColumn`, then query nested arrays with `variant_explode`.
4. On a Free Edition workspace, run `ai_classify` and `ai_query` over 20 rows in a streaming table. Then deliberately break the prompt and use `failOnError => false`.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 10.1: Keep only the latest record per customer" markdown>

<div class="sc-step" data-label="Problem" markdown>

A bronze table receives full customer records several times a day. Silver must keep one row per customer: the latest by `updated_at`. If two records tie, prefer the one from the CRM source.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>bronze.customers</strong></p>
<table><thead><tr><th>customer_id</th><th>city</th><th>source</th><th>updated_at</th></tr></thead><tbody>
<tr><td>C1</td><td>Vizag</td><td>web</td><td>2026-12-20 09:00</td></tr>
<tr><td>C1</td><td>Hyderabad</td><td>crm</td><td>2026-12-22 18:00</td></tr>
<tr><td>C2</td><td>Pune</td><td>web</td><td>2026-12-21 10:00</td></tr>
<tr><td>C2</td><td>Goa</td><td>crm</td><td>2026-12-21 10:00</td></tr>
<tr><td>C2</td><td>Chennai</td><td>web</td><td>2026-12-21 10:00</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
CREATE OR REPLACE TABLE silver.customers AS
SELECT *
FROM bronze.customers
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY customer_id
  ORDER BY updated_at DESC,
           CASE source WHEN 'crm' THEN 0 ELSE 1 END
) = 1;
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. `PARTITION BY customer_id` splits the rows into one window per customer.
2. `ORDER BY updated_at DESC` puts the newest first. For C2 three rows tie at 10:00, so the second sort key puts `crm` first.
3. `ROW_NUMBER()` numbers 1, 2, 3… with no ties, and `QUALIFY` keeps only row 1, without a subquery.

<table><thead><tr><th>customer_id</th><th>city</th><th>source</th><th>rn</th></tr></thead><tbody>
<tr class="row-new"><td>C1</td><td>Hyderabad</td><td>crm</td><td>1</td></tr>
<tr class="row-gone"><td>C1</td><td>Vizag</td><td>web</td><td>2</td></tr>
<tr class="row-new"><td>C2</td><td>Goa</td><td>crm</td><td>1</td></tr>
<tr class="row-gone"><td>C2</td><td>Pune</td><td>web</td><td>2</td></tr>
<tr class="row-gone"><td>C2</td><td>Chennai</td><td>web</td><td>3</td></tr>
</tbody></table>

Change the function and frame yourself in the [window function playground](#window-playground).

</div>

<div class="sc-step" data-label="Result" markdown>

Silver has exactly one row per customer: C1 in Hyderabad, C2 in Goa. Without the tie-breaker, C2's result would change from run to run, because `ROW_NUMBER` picks any of the tied rows.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"`RANK()` instead of `ROW_NUMBER()` returns duplicates."* → ties all get rank 1. *"Do this incrementally as new data streams in"* → not with a window over the whole table; use `foreachBatch` + MERGE or AUTO CDC with `sequence_by`.

</div>

</div>

---

## Key takeaways

- Default frame with ORDER BY = `RANGE … CURRENT ROW` (peers included). Use `ROWS` for row-wise running totals. `last_value` needs a full frame.
- `QUALIFY` filters window results. Always add tie-breakers to `row_number`.
- Semi join = "has a match", anti join = "has no match". `<=>` matches NULLs. `NOT IN` with NULLs returns nothing.
- `GROUPING SETS` / `ROLLUP` / `CUBE` + `grouping_id()`. `approx_count_distinct` for cheap distinct counts. Higher-order functions for arrays.
- VARIANT: `parse_json`, `col:path::type`, `variant_get` / `try_variant_get`, `variant_explode`, `singleVariantColumn` ingestion. Cast before using.
- AI functions: task-specific functions or `ai_query(endpoint, …)`. Run them in streaming tables so each row is scored once, and use `failOnError => false` to quarantine failures.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q10.1** `SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_date)` gives two orders on the same date the same running total. Why, and what fixes it?

- A. `SUM` ignores duplicates. Use `COUNT`.
- B. The default frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, which includes peers. Specify `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` and add a tie-breaker to the ORDER BY.
- C. Partitioning is wrong. Remove `PARTITION BY`.
- D. It's a Spark bug fixed by `spark.sql.adaptive.enabled`.

??? success "Answer"
    **B.** `RANGE` frames treat rows with equal ORDER BY values as peers and include them all. `ROWS` counts physical rows, and a tie-breaker makes the order deterministic.
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q10.2** You need the customers in `staging.customers` that don't yet exist in `gold.dim_customer`, returning only staging columns. Which join type fits best?

- A. Left outer join
- B. Full outer join
- C. Left semi join
- D. Left anti join

??? success "Answer"
    **D.** A left anti join returns left-side rows with no match. A left semi join returns the rows that *do* match.
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q10.3** A query `SELECT * FROM orders WHERE customer_id NOT IN (SELECT customer_id FROM blocked)` returns zero rows, although most customers aren't blocked. What is the most likely cause?

- A. `blocked.customer_id` contains a NULL
- B. `NOT IN` isn't supported in Spark SQL
- C. The subquery is too large
- D. `orders` uses deletion vectors

??? success "Answer"
    **A.** With a NULL in the list, `x NOT IN (…)` evaluates to UNKNOWN for every row. Use `NOT EXISTS` or a left anti join.
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q10.4** A VARIANT column `payload` holds `{"amount": 12.5, "currency": "INR"}`. Which expression gives a value you can sum?

- A. `payload.amount`
- B. `payload:amount`
- C. `payload:amount::decimal(18,2)`
- D. `get_json_object(payload, '$.amount')`

??? success "Answer"
    **C.** The colon path returns a VARIANT, which you must cast to a numeric type before aggregating. Dot syntax is for structs. `get_json_object` works on JSON strings, not VARIANT.
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q10.5** Clickstream events from 30 different apps have different, frequently changing nested fields. The team wants flexible storage with fast queries and no ingestion failures when fields change. What should they use?

- A. A `STRING` column holding the raw JSON, parsed with `from_json` in every query
- B. A `VARIANT` column, loaded with `read_files(..., singleVariantColumn => 'payload')` or `parse_json`
- C. A wide `STRUCT` with every possible field declared up front
- D. A separate table per app with a fixed schema

??? success "Answer"
    **B.** VARIANT handles heterogeneous, changing structures in an efficient binary form. Raw strings are slow to query, and fixed structs or per-app tables break whenever the schema changes.
</div>

<div class="mcq" data-answer="D" data-section="3" markdown>
**Q10.6** A dashboard reads from a **view** that calls `ai_classify` on 5 million product reviews. Costs are high and the dashboard is slow. What is the best fix?

- A. Increase the SQL warehouse size
- B. Replace `ai_classify` with `ai_query`
- C. Add `LIMIT 1000` to the view
- D. Materialise the classification in a streaming table (or materialized view), so each review is scored once, and point the dashboard at that table

??? success "Answer"
    **D.** A view re-runs inference on every query. A streaming table scores each new review once. A bigger warehouse doesn't reduce model calls.
</div>

<div class="mcq" data-answer="A" data-section="3" markdown>
**Q10.7** A batch inference job with `ai_query` fails when a handful of rows hit model errors. The team wants the job to finish and to quarantine the failures. What should they do?

- A. Call `ai_query(..., failOnError => false)` and route rows with a non-null `errorMessage` to a quarantine table
- B. Wrap the query in a Python `try/except`
- C. Set `max_retries` on the job task to 10
- D. Use `try_cast` on the output

??? success "Answer"
    **A.** With `failOnError => false`, `ai_query` returns a struct with `result` and `errorMessage` per row instead of failing the query. A `try/except` around the query would still lose the whole batch.
</div>

<div class="mcq" data-answer="C" data-section="3" markdown>
**Q10.8** A report needs revenue by (region, product), subtotals by region, and a grand total, in one query. Which construct produces exactly these groupings?

- A. `CUBE(region, product)`
- B. `GROUP BY region, product` followed by a `UNION` of three queries
- C. `ROLLUP(region, product)`
- D. `PIVOT` on product

??? success "Answer"
    **C.** ROLLUP produces the hierarchical groupings `(region, product)`, `(region)` and `()`. CUBE would also add `(product)`. B works but needs three scans.
</div>

<div class="mcq" data-answer="B" data-section="3" markdown>
**Q10.9** Which statement about `last_value(price) OVER (PARTITION BY sku ORDER BY ts)` is correct?

- A. It always returns the latest price in the partition
- B. With the default frame, it returns the current row's price (or that of its last peer), not the partition's last price
- C. It fails without an explicit frame
- D. It returns the first price in the partition

??? success "Answer"
    **B.** The default frame ends at the current row. To get the partition's final value, use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`, or `first_value` ordered descending.
</div>

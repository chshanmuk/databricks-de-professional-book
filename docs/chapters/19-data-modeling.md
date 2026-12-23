---
chapter: "Part 9 · Data modeling (5%)"
---
# 19. Data Modeling on the Lakehouse

<span class="obj">9.1</span> Design scalable Delta or Iceberg layouts: partitioning, clustering, file sizing, compaction
<span class="obj">9.2</span> Design dimensional models with materialized views and Unity Catalog metric views

Section 9 is 5% (about 3 questions). You've built star schemas at work, so the modeling theory is familiar; what's new is how Databricks implements it: **identity columns, informational constraints, materialized views and metric views**. The layout half reuses [Chapter 13](13-delta-optimization.md).

---

## 19.1 Scalable table layouts (Delta and Iceberg)

### Medallion layers and what each needs

| Layer | Content | Typical layout | Write pattern |
|---|---|---|---|
| **Bronze** | Raw, append-only, as received (+ ingest metadata, rescued data) | Liquid clustering on ingest date or source key, or none | Streaming appends (Auto Loader, Kafka) |
| **Silver** | Cleaned, deduplicated, conformed, CDC applied | Liquid clustering on the business keys used in MERGE and joins | MERGE / AUTO CDC, many small changes → deletion vectors |
| **Gold** | Business models: facts, dimensions, aggregates, metric views | Liquid on the most common filter columns (date + a key); MVs for aggregates | Batch or incremental refresh |

### Delta, Iceberg, or both

| Option | What it is | When |
|---|---|---|
| **Managed Delta table** | Default UC table format | Almost everything on Databricks |
| **Managed Iceberg table** | UC-managed table in Apache Iceberg format, readable and writable by Iceberg engines via UC's Iceberg REST catalog | Other engines (Trino, Snowflake, Flink …) must read **and write** it as Iceberg |
| **Delta with UniForm (Iceberg reads)** | Delta table that also writes Iceberg metadata | Databricks writes, external engines read as Iceberg |
| **Foreign Iceberg table** | Iceberg table managed by another catalog (Glue, Snowflake …), read through federation | Data owned elsewhere ([§9.4](09-sharing-federation.md)) |

The layout tools are the same idea on both: **liquid clustering** (supported on managed Iceberg tables too), **compaction** with OPTIMIZE or **Predictive Optimization** on managed tables, and the same file-size goals.

### Layout decisions in one table

| Question | Answer |
|---|---|
| Should I partition? | Usually **no**. Only for very large tables (TB+) with a low-cardinality column in nearly every filter, and ≥1 GB per partition. Otherwise liquid clustering. |
| Which clustering keys? | 1–4 columns most used in filters and joins; or `CLUSTER BY AUTO` when unsure ([§13.5](13-delta-optimization.md)) |
| How big should files be? | Let Databricks tune it (`delta.targetFileSize` / auto-tuning). Small files (≪ 32 MB) hurt; MERGE-heavy tables use somewhat smaller files. |
| Who compacts? | Predictive Optimization on managed tables; otherwise optimized writes + auto compaction + scheduled OPTIMIZE |
| Who cleans old files? | VACUUM (Predictive Optimization or a schedule), retention per compliance needs |
| Many concurrent writers? | Liquid + deletion vectors (row-level concurrency) |

---

## 19.2 Dimensional modeling on the lakehouse

```mermaid
erDiagram
  DIM_CUSTOMER ||--o{ FACT_ORDER_LINE : "customer_sk"
  DIM_PRODUCT  ||--o{ FACT_ORDER_LINE : "product_sk"
  DIM_DATE     ||--o{ FACT_ORDER_LINE : "order_date_sk"
  FACT_ORDER_LINE {
    bigint order_id
    int line_no
    bigint customer_sk FK
    bigint product_sk FK
    int order_date_sk FK
    decimal quantity
    decimal net_amount
  }
  DIM_CUSTOMER {
    bigint customer_sk PK
    bigint customer_id
    string name
    string region
    timestamp __START_AT
    timestamp __END_AT
  }
```

Design steps (Kimball, as it applies here):

1. **Choose the grain** of each fact table: one row per order line, per day per store, per event. Every column must be true at that grain.
2. **Dimensions** describe the who/what/where/when. Keep history with **SCD type 2** when facts must join to the version valid at the time ([§4.5](04-auto-cdc-scd.md)); type 1 when only the current value matters.
3. **Surrogate keys** decouple facts from source keys and SCD versions. On Databricks: **identity columns**.
4. **Conformed dimensions** (one `dim_date`, one `dim_customer`) are shared by many facts, so metrics line up across subject areas.
5. Declare **primary and foreign keys** for documentation, tools and the optimizer.

```sql
CREATE TABLE gold.dim_customer (
  customer_sk BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id BIGINT NOT NULL,
  name STRING, region STRING,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN,
  CONSTRAINT pk_dim_customer PRIMARY KEY (customer_sk) RELY
) CLUSTER BY (customer_id);

CREATE TABLE gold.fact_order_line (
  order_id BIGINT, line_no INT,
  customer_sk BIGINT, product_sk BIGINT, order_date_sk INT,
  quantity DECIMAL(10,2), net_amount DECIMAL(18,2),
  CONSTRAINT pk_fact PRIMARY KEY (order_id, line_no),
  CONSTRAINT fk_cust FOREIGN KEY (customer_sk) REFERENCES gold.dim_customer(customer_sk)
) CLUSTER BY (order_date_sk, customer_sk);
```

Facts to remember:

- **PRIMARY KEY / FOREIGN KEY constraints are informational**: they're **not enforced**. Uniqueness and referential integrity must be guaranteed by your pipeline (MERGE logic, expectations, [Ch 11](11-data-quality.md)).
- With **`RELY`**, you tell the optimizer it can trust the constraint, enabling optimizations such as removing an unnecessary join or `DISTINCT`. Only use RELY if the data really is unique, or results can be wrong.
- `GENERATED ALWAYS AS IDENTITY` values are unique and increasing but **not consecutive** (gaps are normal), and identity columns limit concurrent writes on that table. `GENERATED BY DEFAULT` allows explicit values.
- `NOT NULL` and `CHECK` constraints **are** enforced.
- Lakehouse trade-offs: wide **denormalized** gold tables ("one big table") make BI simple and fast with columnar storage, while stars keep dimensions consistent and history manageable. Many teams keep a star and add MVs or metric views on top.

!!! question "How the exam asks"
    *"Which constraint does Delta enforce?"* → NOT NULL and CHECK; PK/FK are informational. *"Generate surrogate keys for a dimension without a separate sequence job."* → an identity column.

<iframe class="anim-frame" src="../../assets/animations/star-schema.html" loading="lazy" title="Animation: A star schema on the lakehouse"></iframe>
<div class="anim-print-note">Animation (online version): A fact table with date, product and SCD2 store dimensions, informational keys with RELY, and clustering.</div>

---

## 19.3 Materialized views for gold aggregates

A **materialized view (MV)** stores a query's result and refreshes it, **incrementally when possible** (only processing changes in the sources), otherwise fully.

```sql
CREATE MATERIALIZED VIEW gold.daily_revenue_by_region
  SCHEDULE EVERY 1 HOUR
  COMMENT 'Revenue per region per day'
AS
SELECT d.calendar_date, c.region,
       SUM(f.net_amount) AS revenue,
       COUNT(DISTINCT f.order_id) AS orders
FROM gold.fact_order_line f
JOIN gold.dim_date d ON f.order_date_sk = d.date_sk
JOIN gold.dim_customer c ON f.customer_sk = c.customer_sk
GROUP BY ALL;

REFRESH MATERIALIZED VIEW gold.daily_revenue_by_region;   -- on demand, or from a job task
```

```python
@dp.materialized_view(comment="Revenue per region per day")
def daily_revenue_by_region():
    return spark.read.table("gold.fact_order_line").groupBy(...).agg(...)
```

- MVs created in Databricks SQL run on a serverless pipeline behind the scenes; MVs inside a declarative pipeline refresh with each pipeline update.
- **Incremental refresh** depends on the query shape and on source features (row tracking, deletion vectors, change data feed help). Non-deterministic functions and some constructs force full recomputes.
- MV vs streaming table vs view ([§3.5](03-pipelines-autoloader.md#35-streaming-table-or-materialized-view)): MV = always correct result of a query, recomputed (incrementally) when sources change, including updates and deletes; streaming table = append-style incremental processing of new input; view = no storage, computed at query time.
- Readers need `SELECT` on the MV only; the owner's identity reads the sources.

<iframe class="anim-frame" src="../../assets/animations/mv-refresh.html" loading="lazy" title="Animation: How a materialized view refreshes"></iframe>
<div class="anim-print-note">Animation (online version): A new row arriving and an incremental refresh recomputing only the affected group.</div>

---

## 19.4 Unity Catalog metric views

A **metric view** defines business metrics **once**, in YAML, on top of a fact table and its dimensions: dimensions (how to slice) and measures (how to aggregate). Every tool (SQL, dashboards, Genie, BI tools) then asks for a measure **by name**, and gets the same definition and the right aggregation at any grain.

```sql
CREATE OR REPLACE VIEW gold.sales_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Governed sales metrics"
source: gold.fact_order_line
joins:
  - name: customer
    source: gold.dim_customer
    on: source.customer_sk = customer.customer_sk
  - name: d
    source: gold.dim_date
    on: source.order_date_sk = d.date_sk
dimensions:
  - name: order_month
    expr: DATE_TRUNC('MONTH', d.calendar_date)
  - name: region
    expr: customer.region
measures:
  - name: revenue
    expr: SUM(net_amount)
  - name: orders
    expr: COUNT(DISTINCT order_id)
  - name: avg_order_value
    expr: SUM(net_amount) / COUNT(DISTINCT order_id)
$$;

-- Query: measures with MEASURE(), any combination of dimensions
SELECT order_month, region, MEASURE(revenue), MEASURE(avg_order_value)
FROM gold.sales_metrics
GROUP BY ALL;
```

Why it matters, and how it differs from an MV:

| | Materialized view | Metric view |
|---|---|---|
| Stores data | Yes, precomputed at a fixed grain | No, a semantic definition compiled into a query at run time |
| Grain | Fixed by its GROUP BY | Any combination of its dimensions, chosen by the query |
| Ratios and distinct counts | Re-aggregating a stored average or distinct count across groups gives **wrong** answers | Computed correctly at whatever grain is asked |
| Main purpose | Speed / cost of repeated heavy queries | **One governed definition** of each metric for all consumers |
| Governance | UC privileges, comments, tags | Same, plus certified metric definitions for BI and Genie |

They combine well: a metric view can sit on a star (or on MVs), and frequently used results can be materialized for speed where supported.

!!! danger "Exam trap"
    *"Three dashboards compute 'average order value' differently, and summing a daily average per month gives wrong numbers."* → define the measure once in a **metric view** and query it with `MEASURE()`. An MV at daily grain would still produce wrong monthly ratios if users re-aggregate it.

---

## 19.5 Lab

1. Build `dim_customer` (SCD2 via AUTO CDC), `dim_date` and `fact_order_line` with identity keys and PK/FK `RELY` constraints.
2. Create the MV above, insert new facts, refresh it, and check in the pipeline event log whether the refresh was incremental.
3. Create the metric view, then query revenue by month, by region, and by both. Compare `avg_order_value` by month with the average of a daily-grain MV's values.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 19.1: Revenue by the store&#x27;s city at the time of sale" markdown>

<div class="sc-step" data-label="Problem" markdown>

Store S1 moved from Vizag to Hyderabad on Dec 10. The business wants revenue by city where each sale counts for the city the store was in **when the sale happened**, refreshed hourly as a gold table.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>silver.dim_store (SCD Type 2 from AUTO CDC)</strong></p>
<table><thead><tr><th>store_id</th><th>city</th><th>__START_AT</th><th>__END_AT</th></tr></thead><tbody>
<tr><td>S1</td><td>Vizag</td><td>2026-01-01</td><td>2026-12-10</td></tr>
<tr><td>S1</td><td>Hyderabad</td><td>2026-12-10</td><td>NULL</td></tr>
</tbody></table>

<p class="sc-cap"><strong>silver.fact_sales</strong></p>
<table><thead><tr><th>sale_id</th><th>store_id</th><th>sale_ts</th><th>amount</th></tr></thead><tbody>
<tr><td>1</td><td>S1</td><td>2026-12-05</td><td>100</td></tr>
<tr><td>2</td><td>S1</td><td>2026-12-12</td><td>250</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
CREATE OR REPLACE MATERIALIZED VIEW gold.revenue_by_city
SCHEDULE EVERY 1 HOUR
AS
SELECT d.city, sum(f.amount) AS revenue
FROM silver.fact_sales f
JOIN silver.dim_store d
  ON  f.store_id = d.store_id
  AND f.sale_ts >= d.__START_AT
  AND (d.__END_AT IS NULL OR f.sale_ts < d.__END_AT)
GROUP BY d.city;
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. Sale 1 (Dec 5) matches the Vizag row, whose validity runs from Jan 1 to Dec 10.
2. Sale 2 (Dec 12) matches the Hyderabad row, which is still open (`__END_AT` is NULL).
3. A join on `store_id` alone would match **both** rows for each sale and double the revenue. The time-range condition is what makes it an **as-of** join.
4. Each hour the materialized view refreshes, incrementally where it can, so new sales are added without recomputing all of history.

<p class="sc-cap"><strong>gold.revenue_by_city</strong></p>
<table><thead><tr><th>city</th><th>revenue</th></tr></thead><tbody>
<tr class="row-new"><td>Vizag</td><td>100</td></tr>
<tr class="row-new"><td>Hyderabad</td><td>250</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

Each sale is counted once, under the right city. If the business instead wanted all revenue under the store's **current** city, you'd join only the open rows (`__END_AT IS NULL`), or use an SCD Type 1 dimension.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Revenue doubled after switching the dimension to SCD Type 2"* → the join is missing the validity-range condition. *"Define revenue once so every dashboard computes it the same way"* → a Unity Catalog **metric view**.

</div>

</div>

---

## Key takeaways

- Medallion layouts: bronze append, silver MERGE (DVs, liquid on keys), gold clustered on common filters. Partition rarely.
- Managed Iceberg for multi-engine read/write; UniForm for Iceberg reads of Delta; liquid clustering and Predictive Optimization apply.
- Stars: choose the grain, SCD2 dims, identity surrogate keys, conformed dimensions.
- PK/FK are **informational** (RELY lets the optimizer trust them); NOT NULL and CHECK are enforced.
- MVs: stored, incrementally refreshed results at a fixed grain. Metric views: YAML definitions of dimensions and measures, queried with `MEASURE()`, correct at any grain.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="9" markdown>
**Q19.1** A gold dimension needs a surrogate key generated automatically on insert. What is the simplest option?

- A. `monotonically_increasing_id()` in each load, written to the key column
- B. A `BIGINT GENERATED ALWAYS AS IDENTITY` column
- C. `row_number()` over the whole table on every load
- D. A UUID computed by a Python UDF

??? success "Answer"
    **B.** Identity columns produce unique values automatically. `row_number()` and `monotonically_increasing_id()` aren't stable across loads.
</div>

<div class="mcq" data-answer="D" data-section="9" markdown>
**Q19.2** A fact table declares `PRIMARY KEY (order_id, line_no)`. A buggy load inserts duplicate keys. What happens?

- A. The insert fails with a constraint violation
- B. Delta silently drops the duplicates
- C. The table is marked invalid
- D. The insert succeeds, because primary keys are informational and not enforced

??? success "Answer"
    **D.** PK and FK constraints aren't enforced. Uniqueness must come from the pipeline (MERGE, deduplication, expectations). With `RELY`, duplicates could also lead to wrong optimized results.
</div>

<div class="mcq" data-answer="A" data-section="9" markdown>
**Q19.3** Several dashboards and Genie spaces must use identical definitions of revenue, order count and average order value, at whatever grain users choose. What fits best?

- A. A Unity Catalog metric view with these measures, queried with `MEASURE()`
- B. A materialized view grouped by day
- C. A wiki page documenting the SQL
- D. A separate gold table per dashboard

??? success "Answer"
    **A.** Metric views define measures once and compute them correctly at any grain.
</div>

<div class="mcq" data-answer="C" data-section="9" markdown>
**Q19.4** A gold aggregate joins a fact with two dimensions and is queried hundreds of times a day. Sources change every hour, including some updates. Which object gives fast reads with the least maintenance?

- A. A standard view
- B. A streaming table reading the fact table
- C. A materialized view with a refresh schedule, refreshed incrementally where possible
- D. A temporary view in each dashboard query

??? success "Answer"
    **C.** An MV stores the result and refreshes it, handling updates in the sources. A view recomputes on every query; a streaming table only appends.
</div>

<div class="mcq" data-answer="B" data-section="9" markdown>
**Q19.5** Spark and Trino must both write to the same UC table, and Trino speaks only Iceberg. Which table type fits?

- A. Delta table with UniForm
- B. A managed Iceberg table in Unity Catalog
- C. An external Parquet table
- D. A Delta table shared with OpenSharing

??? success "Answer"
    **B.** Managed Iceberg tables can be read and written by Iceberg engines through UC's Iceberg REST catalog. UniForm gives external engines Iceberg **reads** of a Delta table.
</div>

<div class="mcq" data-answer="D" data-section="9" markdown>
**Q19.6** A 200 GB silver table is partitioned by `customer_id` (2 million values), and queries and MERGEs are slow. What layout change fits?

- A. Partition by `customer_id` and `order_date`
- B. Increase `spark.sql.shuffle.partitions`
- C. Add a Z-order on `customer_id` within each partition
- D. Recreate the table without partitioning and with liquid clustering on `customer_id`

??? success "Answer"
    **D.** High-cardinality partitioning creates millions of tiny files. Liquid clustering on the key gives skipping without that cost.
</div>

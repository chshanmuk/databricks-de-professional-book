from sclib import *

# ---------------- Chapter 14 ----------------
s141 = scenario("Scenario 14.1: 199 tasks finish in seconds, one runs for 40 minutes", [
("Problem", """
A job joins `orders` (2 billion rows) with `customers` (30 million rows) on `customer_id`. The join stage has 200 tasks. 199 finish in about 20 seconds; one runs for 40 minutes and sometimes fails with out-of-memory. Find the cause and the fix.
"""),
("Data", tbl(["customer_id", "orders"], [["NULL (guest checkout)", "610 million"], ["C-1001", "4,200"], ["C-1002", "3,900"], ["… 30M others", "~45 each"]], ["chg", "", "", ""], caption="orders per customer_id")),
("Code", code("sql", """
-- Diagnose: how skewed is the key?
SELECT customer_id, count(*) AS n
FROM orders GROUP BY customer_id ORDER BY n DESC LIMIT 5;
""") + "\n\n" + code("python", """
# Fix 1: NULL keys can never match in an inner join, so drop them first
o = spark.table("orders").where("customer_id IS NOT NULL")
o.join(spark.table("customers"), "customer_id")

# Fix 2 (for a left join that must keep guest orders): join the non-NULL part,
# then union the NULL part back with empty customer columns
""")),
("Run, step by step", """
1. **Spark UI → Stages:** the join stage shows a max task duration of 40 min against a median of 20 s. That gap means skew.
2. **Task metrics:** the slow task's shuffle read is about 70 GB; the median is 300 MB. It also shows large spill.
3. **Query profile:** the operator is a SortMergeJoin on `customer_id`. All NULL keys hash to the same partition, so one task gets 610 million rows.
4. **AQE skew join** may split that partition, but each split still carries rows that can never match, so it's wasted work.
5. **Filter NULLs first:** the big partition disappears and the stage finishes in under a minute.

""" + tbl(["metric", "before", "after"], [["max task time", "40 min", "35 s"], ["max shuffle read per task", "70 GB", "450 MB"], ["spill", "52 GB", "0"]], ["", "", ""])),
("Result", """
Skew is a data problem first. Find the hot key, then remove it (NULLs), handle it separately, or spread it (AQE skew join, salting). A broadcast join also avoids it when the smaller side fits in memory, but 30 million customers usually don't.
"""),
("Exam twist", """
*"Add more workers"* → doesn't help: the one big partition still lands on one task. *"`spark.sql.shuffle.partitions` = 2000"* → doesn't help either: all rows with the same key still hash to the same partition.
"""),
])

# ---------------- Chapter 15 ----------------
s151 = scenario("Scenario 15.1: Region analysts see their rows; only support sees emails", [
("Problem", """
The `main.crm.customers` table holds every region. Analysts in `sales_south` must see only south rows. Everyone except the `pii_readers` group must see masked emails. The rule must work in SQL warehouses, notebooks and BI tools, without creating per-team views.
"""),
("Data", tbl(["id", "name", "region", "email"], [["1", "Ana", "south", "ana@mail.com"], ["2", "Ravi", "north", "ravi@mail.com"], ["3", "Meera", "south", "meera@mail.com"]], caption="main.crm.customers")),
("Code", code("sql", """
CREATE FUNCTION main.sec.region_filter(region STRING)
RETURN is_account_group_member('admins')
    OR is_account_group_member(concat('sales_', region));

CREATE FUNCTION main.sec.email_mask(email STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

ALTER TABLE main.crm.customers SET ROW FILTER main.sec.region_filter ON (region);
ALTER TABLE main.crm.customers ALTER COLUMN email SET MASK main.sec.email_mask;
""")),
("Run, step by step", """
A south analyst (`priya`, group `sales_south`) runs `SELECT * FROM main.crm.customers`:

1. For each row, the filter function runs **as the querying user**. Row 2 (north) returns false and is removed.
2. For each remaining row, the mask function replaces the email, because `priya` isn't in `pii_readers`.

""" + tbl(["id", "name", "region", "email"], [["1", "Ana", "south", "***@mail.com"], ["2", "Ravi", "north", ""], ["3", "Meera", "south", "***@mail.com"]], ["chg", "gone", "chg"], caption="what priya sees") + """

Switch users and policies in the [row filter and mask viewer](#masks-viewer).
"""),
("Result", """
One table, one set of rules, enforced everywhere the table is read. To protect many tables at once (every column tagged `pii`), define an **ABAC policy** on a catalog or schema that applies the mask by tag, so new tables are covered automatically.
"""),
("Exam twist", """
*"Use `current_user() = 'priya@corp.com'` in the filter"* → works, but doesn't scale; group membership does. *"Make a dynamic view instead"* → also valid, but users can still query the base table unless you revoke access to it; filters and masks protect the table itself.
"""),
])

# ---------------- Chapter 16 ----------------
s161 = scenario("Scenario 16.1: SELECT granted, but the analyst still gets an error", [
("Problem", """
You ran `GRANT SELECT ON TABLE main.finance.invoices TO analysts`. An analyst runs `SELECT * FROM main.finance.invoices` and gets *"User does not have USE SCHEMA on Schema 'main.finance'"*. What's missing, and what's the least-privilege fix?
"""),
("Data", tbl(["securable", "privileges for `analysts`"], [["catalog main", "(none)"], ["schema main.finance", "(none)"], ["table main.finance.invoices", "SELECT"]], ["gone", "gone", ""])),
("Code", code("sql", """
GRANT USE CATALOG ON CATALOG main TO analysts;
GRANT USE SCHEMA  ON SCHEMA  main.finance TO analysts;
-- SELECT on the table is already granted

-- Alternative: every table in the schema, now and later
GRANT SELECT ON SCHEMA main.finance TO analysts;
""")),
("Run, step by step", """
1. Unity Catalog checks the path from the top: to reach a table you need **USE CATALOG** on its catalog and **USE SCHEMA** on its schema. Neither gives access to data by itself.
2. Then it checks the object: **SELECT** on the table, or SELECT inherited from the schema or catalog.
3. With all three, the query works. Granting `SELECT` on the schema covers tables created there later, because privileges inherit downward.

""" + tbl(["securable", "privileges for `analysts`"], [["catalog main", "USE CATALOG"], ["schema main.finance", "USE SCHEMA"], ["table main.finance.invoices", "SELECT"]], ["new", "new", ""])),
("Result", """
The analyst can read invoices and nothing else in `main`. Watch it in the permissions animation in [section 16.2](#162-how-permissions-inherit): USE privileges open the path, SELECT opens the data.
"""),
("Exam twist", """
*"Grant `ALL PRIVILEGES` on the catalog"* → works but breaks least privilege. *"The analyst can see the table but not query it"* → BROWSE lets people discover objects and read metadata without data access. *"Who owns the table can grant on it"* → yes: owners and users with MANAGE can grant.
"""),
])

# ---------------- Chapter 17 ----------------
s171 = scenario("Scenario 17.1: Repairing a failed run with a corrected parameter", [
("Problem", """
The `month_end` job has three tasks: `extract` → `transform` → `publish`. Last night `transform` failed because the job parameter `fx_date` was set to `2026-11-31`, which doesn't exist. `extract` took two hours and succeeded. Finish the run without repeating `extract`.
"""),
("Data", tbl(["task", "status", "duration"], [["extract", "Succeeded", "2 h 04 min"], ["transform", "Failed: invalid date '2026-11-31'", "1 min"], ["publish", "Upstream failed", "-"]], ["", "gone", "gone"])),
("Code", code("bash", """
databricks jobs repair-run 987654321 --json '{
  "rerun_all_failed_tasks": true,
  "job_parameters": {"fx_date": "2026-11-30"}
}'
""")),
("Run, step by step", """
1. The run page shows the error in `transform`'s output. The cause is the parameter, not the code or the data, so a plain retry would fail again.
2. **Repair run** with `rerun_all_failed_tasks` reruns `transform` and everything downstream of it that didn't succeed (`publish`). `extract` keeps its earlier success.
3. The repair passes the corrected `fx_date`, which overrides the value from the original run.
4. The original run and the repair share one run ID; the run page shows each repair attempt in its history.

""" + tbl(["task", "after repair"], [["extract", "Succeeded (original run)"], ["transform", "Succeeded (repair 1)"], ["publish", "Succeeded (repair 1)"]], ["", "new", "new"])),
("Result", """
Month-end finished in minutes instead of another two hours. If the failure had been in the code, you'd fix and deploy the code first, then repair. A repair runs the job's current definition for the tasks it reruns.
"""),
("Exam twist", """
*"Run now with different parameters"* → starts a **new** run from the beginning, including the two-hour extract. *"Where do you find why a task failed?"* → the task run's output and logs; for Spark errors, the Spark UI linked from it.
"""),
])

# ---------------- Chapter 18 ----------------
s181 = scenario("Scenario 18.1: A dev deploy that wrote to production tables", [
("Problem", """
A developer ran `databricks bundle deploy -t dev`. An hour later the dev copy of the job ran on its schedule and overwrote `prod.sales.orders`. How do you set up the bundle so this can't happen?
"""),
("Data", code("yaml", """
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
""")),
("Code", code("yaml", """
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
""")),
("Run, step by step", """
1. **`mode: development`** names the job `[dev priya] orders_job`, so each developer gets their own copy, and **pauses its schedules and triggers**. It won't run until someone starts it.
2. **The catalog is a variable**: dev deploys point at the `dev` catalog, and only the prod target sets `catalog: prod`.
3. **`mode: production`** checks the deploy settings (for example, that `root_path` is set so only one copy exists), and **`run_as`** makes the job run as a service principal, not as whoever deployed it.
4. Grants then keep developers' identities from writing to `prod` at all, which is the backstop if a setting is wrong.

""" + tbl(["target", "job name", "schedule", "writes to", "runs as"], [["dev", "[dev priya] orders_job", "paused", "dev catalog", "priya"], ["prod", "orders_job", "active", "prod catalog", "service principal"]], ["chg", ""])),
("Result", """
A dev deploy can no longer touch production: it's paused, it's pointed at dev tables, and the developer has no write access to prod. Production changes go out through CI/CD, which deploys `-t prod` as the service principal.
"""),
("Exam twist", """
*"Two developers deploying the same bundle overwrite each other's job"* → `mode: development` (per-user prefixes and paths). *"A prod deploy by a user fails and asks for `workspace.root_path` to be set"* → that's production mode's safety check doing its job; deploy as the service principal from CI/CD.
"""),
])

# ---------------- Chapter 19 ----------------
s191 = scenario("Scenario 19.1: Revenue by the store's city at the time of sale", [
("Problem", """
Store S1 moved from Vizag to Hyderabad on Dec 10. The business wants revenue by city where each sale counts for the city the store was in **when the sale happened**, refreshed hourly as a gold table.
"""),
("Data", tbl(["store_id", "city", "__START_AT", "__END_AT"], [["S1", "Vizag", "2026-01-01", "2026-12-10"], ["S1", "Hyderabad", "2026-12-10", "NULL"]], caption="silver.dim_store (SCD Type 2 from AUTO CDC)") + "\n\n" + tbl(["sale_id", "store_id", "sale_ts", "amount"], [["1", "S1", "2026-12-05", "100"], ["2", "S1", "2026-12-12", "250"]], caption="silver.fact_sales")),
("Code", code("sql", """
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
""")),
("Run, step by step", """
1. Sale 1 (Dec 5) matches the Vizag row, whose validity runs from Jan 1 to Dec 10.
2. Sale 2 (Dec 12) matches the Hyderabad row, which is still open (`__END_AT` is NULL).
3. A join on `store_id` alone would match **both** rows for each sale and double the revenue. The time-range condition is what makes it an **as-of** join.
4. Each hour the materialized view refreshes, incrementally where it can, so new sales are added without recomputing all of history.

""" + tbl(["city", "revenue"], [["Vizag", "100"], ["Hyderabad", "250"]], ["new", "new"], caption="gold.revenue_by_city")),
("Result", """
Each sale is counted once, under the right city. If the business instead wanted all revenue under the store's **current** city, you'd join only the open rows (`__END_AT IS NULL`), or use an SCD Type 1 dimension.
"""),
("Exam twist", """
*"Revenue doubled after switching the dimension to SCD Type 2"* → the join is missing the validity-range condition. *"Define revenue once so every dashboard computes it the same way"* → a Unity Catalog **metric view**.
"""),
])

save("14", [s141]); save("15", [s151]); save("16", [s161]); save("17", [s171]); save("18", [s181]); save("19", [s191])

---
chapter: "Part 6 · Data security & compliance (8%)"
---
# 15. Security and Compliance

<span class="obj">6.1</span> Apply least-privilege ACLs to Unity Catalog objects and workspace resources
<span class="obj">6.2</span> Enforce row filters and column masks with ABAC policies and governed tags
<span class="obj">6.3</span> Anonymize and pseudonymize confidential data
<span class="obj">6.4</span> Build batch and streaming pipelines that detect and mask PII
<span class="obj">6.5</span> Design purging for retention and erasure with Delta and Unity Catalog

Section 6 is 8% (about 5 questions). They're mostly scenario questions: "analysts in the EU group must see only EU rows", "emails must be hidden from everyone except the support group", "a customer asks to be forgotten". You can usually get these right by knowing the **mechanism** that fits and its one catch.

---

## 15.1 Least-privilege access control

### Unity Catalog privileges

```mermaid
flowchart TD
  M[Metastore] --> C[Catalog]
  C --> S[Schema]
  S --> T[Table / view / materialized view]
  S --> V[Volume]
  S --> F[Function]
  S --> ML[Model]
  M --> EL[External location / storage credential / connection / share]
```

To read a table a user needs **all three**: `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `SELECT` on the table (directly or inherited, [§16.2](16-governance.md#162-how-permissions-inherit)).

| Privilege | On | Allows |
|---|---|---|
| `USE CATALOG` / `USE SCHEMA` | Catalog / schema | Reaching objects inside. Grants nothing to read by itself. |
| `BROWSE` | Catalog | Seeing metadata (names, comments) without data access, e.g. to discover and request access |
| `SELECT` | Table, view, MV (or schema/catalog to inherit) | Reading |
| `MODIFY` | Table | INSERT, UPDATE, DELETE, MERGE |
| `CREATE TABLE` / `CREATE SCHEMA` / `CREATE FUNCTION` / `CREATE VOLUME` … | Schema / catalog | Creating objects |
| `READ VOLUME` / `WRITE VOLUME` | Volume | Reading or writing files in a volume |
| `EXECUTE` | Function, model | Calling a UDF or loading a model |
| `READ FILES` / `WRITE FILES` / `CREATE EXTERNAL TABLE` | External location | Direct path access and external tables |
| `MANAGE` | Any securable | Granting privileges and managing the object without owning it |
| `ALL PRIVILEGES` | Any | Every privilege applicable (except ownership-only actions) |

```sql
GRANT USE CATALOG ON CATALOG sales TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA sales.gold TO `analysts`;       -- all current and future tables
GRANT MODIFY ON TABLE sales.silver.orders TO `etl_sp`;
REVOKE SELECT ON TABLE sales.gold.salaries FROM `analysts`;         -- revoke works only on grants made at that level
SHOW GRANTS ON SCHEMA sales.gold;
ALTER TABLE sales.gold.orders OWNER TO `data_platform_admins`;
```

Least-privilege rules the exam rewards:

- Grant to **groups** (account-level), never to individual users.
- Run production jobs as a **service principal**, not as a person (`run_as` in the job or bundle, [§18.2](18-deployment.md)).
- Make a **group** the owner of production objects, so access doesn't break when someone leaves.
- Grant at the **lowest level that fits**, but grant at schema level when a group should get every current and future table there.
- Give consumers **views** (or shares) rather than base tables when they should see a subset.
- Use **workspace-catalog binding** to restrict a catalog to specific workspaces (e.g. `prod` catalog only from the prod workspace).

### Workspace object permissions

UC governs data. Workspace objects have their own access control lists:

| Object | Levels (lowest → highest) |
|---|---|
| Notebooks, files, folders | CAN READ → CAN RUN → CAN EDIT → CAN MANAGE |
| Jobs | CAN VIEW → CAN MANAGE RUN → IS OWNER / CAN MANAGE |
| Pipelines | CAN VIEW → CAN RUN → CAN MANAGE / IS OWNER |
| Clusters | CAN ATTACH TO → CAN RESTART → CAN MANAGE |
| SQL warehouses | CAN USE → CAN MONITOR → CAN MANAGE / IS OWNER |
| Secret scopes | READ → WRITE → MANAGE |

!!! question "How the exam asks"
    *"An on-call engineer must be able to trigger and cancel a production job but not change its code or settings."* → **CAN MANAGE RUN** on the job. *"Analysts must run queries on a warehouse but not change its size."* → **CAN USE**.

---

## 15.2 Row filters, column masks and ABAC

Three generations of fine-grained access, all still valid:

| | Dynamic views | Row filters / column masks on the table | ABAC policies |
|---|---|---|---|
| Where the rule lives | In a separate view | Attached to one table | A policy on a catalog or schema, matching columns by **governed tags** |
| Users query | The view (base table must be hidden) | The table itself | The table itself |
| Scale | One view per table | One `ALTER` per table/column | **One policy covers every matching table**, including future ones |
| Use for | Simple, older setups; combining logic across tables | A handful of specific tables | Many tables with tagged sensitive columns |

### Dynamic view

```sql
CREATE VIEW sales.gold.orders_v AS
SELECT order_id, region,
       CASE WHEN is_account_group_member('support') THEN email ELSE '***' END AS email,
       amount
FROM sales.gold.orders
WHERE is_account_group_member('global_sales') OR region = 'EU';
```

### Row filter and column mask

A filter or mask is a **SQL UDF**. A row filter returns BOOLEAN; a mask returns the value to show.

```sql
CREATE FUNCTION sec.region_filter(region STRING)
RETURN is_account_group_member('global_sales') OR region = 'EU';

ALTER TABLE sales.gold.orders SET ROW FILTER sec.region_filter ON (region);
ALTER TABLE sales.gold.orders DROP ROW FILTER;

CREATE FUNCTION sec.mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('support') THEN email
            ELSE regexp_replace(email, '^[^@]+', '***') END;

ALTER TABLE sales.gold.orders ALTER COLUMN email SET MASK sec.mask_email;
-- a mask can read other columns:  SET MASK fn USING COLUMNS (country)
ALTER TABLE sales.gold.orders ALTER COLUMN email DROP MASK;
```

### ABAC with governed tags

1. An admin creates a **governed tag** (e.g. `pii` with allowed values `email`, `address`, `phone`) in Catalog → *Govern*. Only users allowed to assign it can tag with it.
2. Data owners tag columns: `ALTER TABLE … ALTER COLUMN email SET TAGS ('pii' = 'email')`.
3. A policy on the catalog or schema applies a mask or filter UDF to every column carrying the tag.

```sql
CREATE POLICY mask_pii_email
ON SCHEMA sales.gold
COMMENT 'Hide emails except for support'
COLUMN MASK sec.mask_email
TO `account users` EXCEPT `support`
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS e
ON COLUMN e;

CREATE POLICY eu_rows_only
ON CATALOG sales
ROW FILTER sec.region_filter
TO `eu_analysts`
FOR TABLES
MATCH COLUMNS has_tag_value('geo', 'region') AS r
USING COLUMNS (r);
```

Facts that get tested:

- ABAC needs **DBR 16.4+ or serverless** for queries on protected tables (older classic compute can't read them).
- Creating a policy needs **`MANAGE`** (or ownership) on the catalog/schema it's attached to, plus `EXECUTE` on the UDF.
- Policies **inherit downwards**: a catalog policy applies to every schema and table, now and in future.
- Governed **tag values are not secret**: they're stored in plain text and visible in metadata. Don't put sensitive values in tags.
- Row filters and masks apply to **everyone who queries**, including table owners, unless the function's logic exempts them.
- Some features have limits on protected tables (e.g. certain clone, time travel or sharing paths). Expect the exam to stay at "ABAC is the scalable answer".

!!! danger "Exam trap"
    *"Hundreds of tables across a catalog contain email columns, and new tables appear weekly. Mask emails for everyone but support with the least ongoing effort."* → **governed tag + ABAC policy at catalog level**. Per-table masks or views don't cover new tables automatically.

<a id="masks-viewer"></a>

<iframe class="anim-frame play" src="../../assets/animations/masks-viewer.html" loading="lazy" title="Interactive: Row filters and column masks: who sees what"></iframe>
<div class="anim-print-note">Interactive playground (online version): An interactive table showing what three users see with a row filter and a column mask switched on or off.</div>

---

## 15.3 Anonymization and pseudonymization

| | Pseudonymization | Anonymization |
|---|---|---|
| Idea | Replace identifiers with a **token or hash**; re-identification possible with a key or lookup | Remove or transform data so a person **can't** be re-identified |
| Reversible | Yes (with the key/mapping), or linkable (same input → same token) | No |
| Still personal data under GDPR | **Yes** | No (if done properly) |
| Keeps joins working | Yes, same token everywhere | Usually not |
| Typical use | Analytics that need to join or count per person without seeing who | Publishing, sharing externally, long-term statistics |

Techniques:

```sql
-- Keyed hashing (pseudonym): salt/pepper kept in a secret, so tokens can't be rebuilt by guessing
SELECT sha2(concat(email, secret('pii', 'hash_pepper')), 256) AS customer_token, …

-- Reversible encryption (pseudonym): only holders of the key can decrypt
SELECT base64(aes_encrypt(ssn, secret('pii', 'aes_key'), 'GCM')) AS ssn_enc;
SELECT CAST(aes_decrypt(unbase64(ssn_enc), secret('pii', 'aes_key'), 'GCM') AS STRING);

-- Tokenization: random token + mapping table in a locked-down schema
-- Generalization (anonymization): reduce precision
SELECT floor(age / 10) * 10 AS age_band, substr(postcode, 1, 3) AS area, …
-- Suppression: drop the column or the rare rows that make people unique
```

- An unsalted hash of an email or phone number is **not** safe: anyone can hash a list of known emails and match them.
- Keep keys and salts in **secret scopes** (`secret()` in SQL, `dbutils.secrets.get` in Python), never in code or tables.
- Anonymization must consider **combinations**: postcode + birth date + gender identifies most people (quasi-identifiers). Generalize until each combination covers many people (k-anonymity).

---

## 15.4 Detecting and masking PII in pipelines

The pattern: **land raw data in a restricted bronze**, detect and mask PII on the way to silver, give everyone else silver and gold only.

```mermaid
flowchart LR
  SRC[Sources] --> B[(bronze<br/>restricted group only)]
  B --> D{detect PII<br/>regex / ai_mask / tags}
  D --> S[(silver<br/>masked or tokenized)]
  D -- unexpected PII --> Q[(quarantine<br/>restricted)]
  S --> G[(gold)]
```

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

EMAIL = r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
PHONE = r"\+?\d[\d\s-]{8,}\d"

@dp.table(comment="Support tickets with PII masked")
@dp.expect("no_raw_email_left", f"NOT regexp_like(body_masked, '{EMAIL}')")
def silver_tickets():
    pepper = dbutils.secrets.get("pii", "hash_pepper")
    return (spark.readStream.table("bronze_tickets")
        .withColumn("customer_token", F.sha2(F.concat("email", F.lit(pepper)), 256))
        .withColumn("body_masked",
            F.regexp_replace(F.regexp_replace("body", EMAIL, "<EMAIL>"), PHONE, "<PHONE>"))
        .drop("email", "body"))
```

For free text where regex misses things (names, addresses), the AI function **`ai_mask`** masks given entity types:

```sql
SELECT ticket_id, ai_mask(body, array('person', 'email', 'phone', 'address')) AS body_masked
FROM bronze_tickets;
```

Other detection aids: **data classification** in Unity Catalog scans tables and suggests or applies tags for sensitive columns (then ABAC policies on those tags take over), and **expectations** that fail or quarantine rows where PII patterns appear in columns that shouldn't contain them ([Ch 11](11-data-quality.md)).

Design points:

- Do the masking in the **streaming** silver step too, not only batch: the same function works on both.
- Restrict bronze and quarantine tables to a small group; the raw data still exists there.
- Keep the pepper or key **outside** the pipeline code (secret scope).
- Masking in the pipeline (data changed at rest) vs masking at query time (ABAC/masks; data intact, view depends on who asks): use the pipeline when nobody downstream should ever have the raw value, query-time when some groups legitimately need it.

---

## 15.5 Purging, retention and the right to erasure

Deleting a person from a Delta table isn't finished when `DELETE` commits. Old data is still reachable through **time travel**, **deletion-vector-masked files**, **change data feed files**, **downstream copies** and **clones**.

```mermaid
flowchart LR
  A[DELETE / MERGE delete<br/>rows gone from latest version] --> B[REORG TABLE … APPLY PURGE<br/>rewrite files with DVs]
  B --> C[VACUUM after retention<br/>old files physically removed]
  A --> D[Propagate downstream<br/>CDF / streaming with skipChangeCommits / MVs]
  C --> E[Time travel to older versions<br/>no longer possible]
```

```sql
-- 1. Remove the rows (can be a scheduled MERGE from an erasure-requests table)
DELETE FROM silver.customers WHERE customer_id IN (SELECT customer_id FROM ops.erasure_requests);

-- 2. Rewrite files that only had the rows masked by deletion vectors
REORG TABLE silver.customers APPLY (PURGE);

-- 3. After the retention window (default 7 days), remove the old files
VACUUM silver.customers;            -- deletes files older than delta.deletedFileRetentionDuration
```

| Concern | What to do |
|---|---|
| Time travel keeps deleted rows | VACUUM after retention. Shorten `delta.deletedFileRetentionDuration` if policy requires faster erasure (and accept less time travel). |
| Deletion vectors | `REORG … APPLY (PURGE)` (or OPTIMIZE) **before** VACUUM |
| Change data feed | CDF files are removed by VACUUM with the same retention |
| Downstream streaming tables | A plain stream fails on deletes upstream. Use CDF to propagate deletes, or `skipChangeCommits` (ignores them) **and** run the same delete downstream. |
| Materialized views | Recompute from the cleaned source on refresh |
| Clones | **Deep** clones hold their own copies: delete there too. Shallow clones reference source files, which VACUUM on the source can break. |
| Dropped managed tables | Data kept for a recovery window (`UNDROP`), then deleted |
| Retention policies ("keep orders 7 years") | Scheduled job: `DELETE WHERE order_date < date_sub(current_date(), 7*365)`, then REORG/VACUUM (Predictive Optimization runs VACUUM on managed tables) |
| Many tables, one person | Keep PII in as few tables as possible (a customer dimension), use tokens elsewhere. Or **crypto-shredding**: encrypt each person's PII with their own key and delete the key. |

!!! danger "Exam trap"
    *"After deleting a customer's rows, an auditor can still query them with `VERSION AS OF`."* → the fix is **VACUUM** (after REORG PURGE if deletion vectors are on), not another DELETE. And *"a downstream streaming table now fails after the delete"* → the stream source saw a non-append commit: use `skipChangeCommits` (and delete downstream too) or read the change feed.

<iframe class="anim-frame" src="../../assets/animations/erasure.html" loading="lazy" title="Animation: Right to erasure on Delta tables"></iframe>
<div class="anim-print-note">Animation (online version): Finding a customer's data, deleting it, purging deletion vectors, vacuuming, and handling streaming readers.</div>

---

## 15.6 Lab

1. Create groups `support` and `eu_analysts`. Attach a row filter on `region` and a mask on `email`, then query as each group (use `is_account_group_member` logic with a test group you belong to).
2. Create a governed tag `pii`, tag two columns in two tables, and attach one ABAC mask policy at schema level. Create a third table with a tagged column and confirm it's masked with no extra work.
3. Pseudonymize emails with `sha2` + a pepper from a secret scope; show the same email gives the same token in two tables.
4. Delete a customer, check `VERSION AS OF` still shows them, then `REORG … APPLY (PURGE)` and `VACUUM … RETAIN 0 HOURS` on a test table (with the safety check disabled **only** in your sandbox) and check again.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 15.1: Region analysts see their rows; only support sees emails" markdown>

<div class="sc-step" data-label="Problem" markdown>

The `main.crm.customers` table holds every region. Analysts in `sales_south` must see only south rows. Everyone except the `pii_readers` group must see masked emails. The rule must work in SQL warehouses, notebooks and BI tools, without creating per-team views.

</div>

<div class="sc-step" data-label="Data" markdown>

<p class="sc-cap"><strong>main.crm.customers</strong></p>
<table><thead><tr><th>id</th><th>name</th><th>region</th><th>email</th></tr></thead><tbody>
<tr><td>1</td><td>Ana</td><td>south</td><td>ana@mail.com</td></tr>
<tr><td>2</td><td>Ravi</td><td>north</td><td>ravi@mail.com</td></tr>
<tr><td>3</td><td>Meera</td><td>south</td><td>meera@mail.com</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
CREATE FUNCTION main.sec.region_filter(region STRING)
RETURN is_account_group_member('admins')
    OR is_account_group_member(concat('sales_', region));

CREATE FUNCTION main.sec.email_mask(email STRING)
RETURN CASE WHEN is_account_group_member('pii_readers') THEN email
            ELSE concat('***@', split(email, '@')[1]) END;

ALTER TABLE main.crm.customers SET ROW FILTER main.sec.region_filter ON (region);
ALTER TABLE main.crm.customers ALTER COLUMN email SET MASK main.sec.email_mask;
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

A south analyst (`priya`, group `sales_south`) runs `SELECT * FROM main.crm.customers`:

1. For each row, the filter function runs **as the querying user**. Row 2 (north) returns false and is removed.
2. For each remaining row, the mask function replaces the email, because `priya` isn't in `pii_readers`.

<p class="sc-cap"><strong>what priya sees</strong></p>
<table><thead><tr><th>id</th><th>name</th><th>region</th><th>email</th></tr></thead><tbody>
<tr class="row-chg"><td>1</td><td>Ana</td><td>south</td><td>***@mail.com</td></tr>
<tr class="row-gone"><td>2</td><td>Ravi</td><td>north</td><td></td></tr>
<tr class="row-chg"><td>3</td><td>Meera</td><td>south</td><td>***@mail.com</td></tr>
</tbody></table>

Switch users and policies in the [row filter and mask viewer](#masks-viewer).

</div>

<div class="sc-step" data-label="Result" markdown>

One table, one set of rules, enforced everywhere the table is read. To protect many tables at once (every column tagged `pii`), define an **ABAC policy** on a catalog or schema that applies the mask by tag, so new tables are covered automatically.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Use `current_user() = 'priya@corp.com'` in the filter"* → works, but doesn't scale; group membership does. *"Make a dynamic view instead"* → also valid, but users can still query the base table unless you revoke access to it; filters and masks protect the table itself.

</div>

</div>

---

## Key takeaways

- Reading needs `USE CATALOG` + `USE SCHEMA` + `SELECT`. Grant to groups, run jobs as service principals, groups own production objects.
- Workspace ACLs: CAN MANAGE RUN (jobs), CAN USE (warehouses), CAN ATTACH TO (clusters).
- Fine-grained: dynamic views → per-table row filters and masks → **ABAC policies on governed tags** (scales, covers new tables, DBR 16.4+/serverless, `MANAGE` to create).
- Pseudonymized data is still personal data; anonymized isn't. Hash with a secret pepper, encrypt with keys in secret scopes.
- Mask PII between restricted bronze and silver, in batch and streaming; `ai_mask` for free text.
- Erasure = DELETE → REORG PURGE → VACUUM, plus downstream tables, CDF, clones.

---

## Practice questions

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q15.1** An analyst has `SELECT` on `sales.gold.orders` but gets a permission error when querying it. What is the most likely missing privilege?

- A. `MODIFY` on the table
- B. `USE CATALOG` on `sales` or `USE SCHEMA` on `sales.gold`
- C. `CREATE TABLE` on the schema
- D. `READ FILES` on the external location

??? success "Answer"
    **B.** All three are required: `USE CATALOG`, `USE SCHEMA` and `SELECT`.
</div>

<div class="mcq" data-answer="D" data-section="6" markdown>
**Q15.2** A catalog has 400 tables, and teams add new ones every week. Any column tagged `pii = email` must be masked for everyone except the support group. What has the least ongoing effort?

- A. A dynamic view for each table
- B. `ALTER COLUMN … SET MASK` on each email column, added to the table-creation checklist
- C. A nightly job that rewrites emails as hashes
- D. An ABAC column-mask policy on the catalog that matches columns with the governed tag `pii = email`

??? success "Answer"
    **D.** A catalog-level policy applies to every matching column in current and future tables.
</div>

<div class="mcq" data-answer="A" data-section="6" markdown>
**Q15.3** An on-call engineer must be able to start, stop and repair a production job, but not edit its tasks or settings. Which job permission fits?

- A. CAN MANAGE RUN
- B. CAN VIEW
- C. CAN MANAGE
- D. IS OWNER

??? success "Answer"
    **A.** CAN MANAGE RUN allows running, cancelling and repairing runs without changing the job definition.
</div>

<div class="mcq" data-answer="C" data-section="6" markdown>
**Q15.4** Which statement about pseudonymized data is correct?

- A. It is anonymous and no longer personal data
- B. It can't be joined across tables
- C. It is still personal data, because it can be re-identified with the key or mapping
- D. An unsalted SHA-256 of an email makes it anonymous

??? success "Answer"
    **C.** Pseudonymization reduces risk but remains personal data. Unsalted hashes of emails can be reversed by hashing candidate emails.
</div>

<div class="mcq" data-answer="B" data-section="6" markdown>
**Q15.5** After a GDPR erasure, a customer's rows were deleted from a Delta table with deletion vectors enabled. An auditor can still see the rows with `VERSION AS OF`. What completes the erasure?

- A. Run the DELETE again
- B. `REORG TABLE … APPLY (PURGE)`, then `VACUUM` once the retention period has passed
- C. Disable the change data feed
- D. `OPTIMIZE … ZORDER BY (customer_id)` only

??? success "Answer"
    **B.** The files must be rewritten without the masked rows, and old files removed by VACUUM. Until then, time travel reaches them.
</div>

<div class="mcq" data-answer="D" data-section="6" markdown>
**Q15.6** A streaming table reads from `silver.customers`. After an erasure job deletes rows from silver, the stream fails. What is the appropriate fix?

- A. Restart the stream with a new checkpoint every time
- B. Disable deletion vectors on silver
- C. Convert silver to an external table
- D. Read silver with `skipChangeCommits` and apply the same deletes downstream, or read silver's change data feed to propagate deletes

??? success "Answer"
    **D.** A plain stream source only accepts appends. Either skip change commits (and delete downstream yourself) or process the change feed.
</div>

<div class="mcq" data-answer="A" data-section="6" markdown>
**Q15.7** Support tickets contain free text with names, emails and phone numbers. The silver table must never contain these values. Which approach fits a streaming pipeline best?

- A. Apply regex replacement and `ai_mask` in the streaming silver transformation, keep bronze restricted, and add an expectation that fails on remaining patterns
- B. Mask the columns at query time with a column mask on bronze
- C. Ask analysts not to select the text column
- D. Run a monthly batch job to scan and fix silver

??? success "Answer"
    **A.** Masking in the pipeline means silver never holds raw values. A query-time mask leaves raw data at rest and doesn't help with free text inside one column.
</div>

<div class="mcq" data-answer="C" data-section="6" markdown>
**Q15.8** A platform team wants to create an ABAC policy on schema `hr.core`. Which privileges do they need?

- A. `SELECT` on every table in the schema
- B. `BROWSE` on the catalog
- C. `MANAGE` (or ownership) on the schema, and `EXECUTE` on the UDF used by the policy
- D. Workspace admin only

??? success "Answer"
    **C.** Policies are managed by those with `MANAGE` on the securable they attach to, and the policy's function must be executable.
</div>

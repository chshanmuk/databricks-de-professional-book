---
chapter: "Part 7 · Data governance (5%)"
---
# 16. Governance: Metadata and Permission Inheritance

<span class="obj">7.1</span> Add discoverability metadata with Unity Catalog tags and comments
<span class="obj">7.2</span> Explain how Unity Catalog permissions inherit across catalogs, schemas and objects

Section 7 is only 5% (about 3 questions), but the questions are quick wins if you know two things exactly: **how to attach and query metadata**, and **how privileges flow down the hierarchy**.

---

## 16.1 Tags and comments for discoverability

### Comments

Comments are free-text descriptions shown in Catalog Explorer, returned by search, and read by Genie and AI assistants to understand your data.

```sql
COMMENT ON CATALOG sales IS 'Sales domain: orders, customers, returns';
COMMENT ON SCHEMA sales.gold IS 'Business-ready tables, refreshed hourly';
COMMENT ON TABLE sales.gold.orders IS 'One row per order line. Source: ERP via Lakeflow Connect.';
ALTER TABLE sales.gold.orders ALTER COLUMN amount COMMENT 'Net amount in EUR, after discounts';

CREATE TABLE sales.gold.returns (
  return_id BIGINT COMMENT 'Surrogate key',
  order_id  BIGINT COMMENT 'FK to orders.order_id'
) COMMENT 'Returned order lines';
```

```python
@dp.table(comment="Cleaned orders", schema="order_id BIGINT COMMENT 'Order key', amount DECIMAL(18,2)")
```

Catalog Explorer can also **suggest AI-generated comments** for tables and columns, which an owner reviews and accepts.

### Tags

Tags are **key-value** labels on catalogs, schemas, tables, views, volumes and **columns**.

```sql
ALTER CATALOG sales SET TAGS ('domain' = 'sales');
ALTER SCHEMA sales.gold SET TAGS ('layer' = 'gold', 'owner_team' = 'commerce');
ALTER TABLE sales.gold.orders SET TAGS ('certified' = 'true', 'refresh' = 'hourly');
ALTER TABLE sales.gold.orders ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE sales.gold.orders UNSET TAGS ('refresh');
```

| Kind | Who can assign | Values | Used for |
|---|---|---|---|
| **Ordinary tags** | Anyone with the right privilege on the object (`APPLY TAG` or ownership/`MANAGE`) | Free | Search, organisation, cost attribution |
| **Governed tags** | Only users granted permission on that tag; created by admins in Catalog → *Govern* | Optional allowed-values list | Consistent classification, **ABAC policies** ([§15.2](15-security.md#152-row-filters-column-masks-and-abac)) |
| **System tags** | Predefined by Databricks (e.g. certification / deprecation status) | Predefined | Signalling trusted or retired assets in search |

Tags are queryable, which is how you build governance reports:

```sql
SELECT catalog_name, schema_name, table_name, column_name, tag_value
FROM system.information_schema.column_tags
WHERE tag_name = 'pii';

SELECT * FROM sales.information_schema.table_tags WHERE tag_name = 'certified';
```

!!! danger "Exam traps"
    - Tags **aren't secret**: anyone who can see the object's metadata can read them. Don't store sensitive values in tag values.
    - Tags on tables or schemas don't change **access** by themselves. Only an **ABAC policy** that matches a governed tag enforces anything.
    - Comments and tags on a pipeline's tables are best set **in the pipeline code** (`comment=`, `table_properties`, SQL `COMMENT`), otherwise the next update can overwrite manual changes.

### Other discoverability features

- **Search** in Catalog Explorer / the workspace searches names, comments and tags.
- **Lineage**: UC records table- and column-level lineage automatically for queries, notebooks, jobs and pipelines. View it in Catalog Explorer or query `system.access.table_lineage` and `system.access.column_lineage`. Useful for impact analysis ("what breaks if I drop this column?").
- **`BROWSE`** privilege lets users discover objects and their metadata without reading data, and request access.
- **Owners** are shown on every object, so make it a group that people can contact.

<iframe class="anim-frame" src="../../assets/animations/tags.html" loading="lazy" title="Animation: Tags and comments"></iframe>
<div class="anim-print-note">Animation (online version): Tags and comments set at catalog, table and column level, found through information_schema and used by policies.</div>

---

## 16.2 How permissions inherit

Step through it:

<iframe class="anim-frame" src="../../assets/animations/uc-permissions.html" title="How Unity Catalog permissions inherit animation" loading="lazy"></iframe>
<div class="anim-print-note">Animation (online version): USE CATALOG and USE SCHEMA as doors, SELECT on a schema inherited by all tables including new ones, and why REVOKE on a child can't remove an inherited grant.</div>

The rules:

1. **Privileges granted on a parent apply to all current and future children** of the right type. `SELECT ON SCHEMA s` = SELECT on every table, view and MV in `s`, including ones created next year. `SELECT ON CATALOG c` = every table in every schema of `c`.
2. **Access needs the whole path**: `USE CATALOG` on the catalog **and** `USE SCHEMA` on the schema, plus the object privilege. `USE CATALOG`/`USE SCHEMA` alone give no data access.
3. **No deny.** You can't grant on a schema and then "subtract" one table. `REVOKE` only removes a grant made **at that exact level**. If access comes from a parent, revoking on the child does nothing.
4. **Ownership** of an object gives full control of it, including granting. Owners of a catalog (and metastore admins) can manage everything inside it. `MANAGE` gives grant and management rights without ownership.
5. **Group membership** is transitive: a user gets everything granted to every group they're in (including nested groups).
6. Some privileges are **only meaningful on certain objects**: `MODIFY` on a schema inherits to its tables; `EXECUTE` on a schema inherits to its functions; `READ VOLUME` on a schema inherits to volumes.

```sql
-- Analysts read all of gold, now and in the future
GRANT USE CATALOG ON CATALOG sales TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA sales.gold TO `analysts`;

-- Hide one sensitive table from them: it can't stay in gold with a schema-level grant.
-- Option 1: move it to a restricted schema
ALTER TABLE sales.gold.salaries RENAME TO sales.restricted.salaries;
-- Option 2: grant table by table instead of on the schema
-- Option 3: keep it, but protect the rows/columns with a row filter or mask (Ch 15)

-- Check effective access
SHOW GRANTS ON TABLE sales.gold.orders;          -- includes inherited grants
SHOW GRANTS `analysts` ON SCHEMA sales.gold;
```

### Views and functions: owner's rights

A **view** runs with the privileges of its **owner** for the underlying tables. A user who has `SELECT` on the view (plus USE on its catalog and schema) can query it **without** `SELECT` on the base tables. That's what makes views useful for sharing subsets. The same applies to SQL UDFs used as row filters and masks: callers don't need access to tables the function reads.

!!! question "How the exam asks"
    - *"A group was granted SELECT on the schema. An admin revokes SELECT on one table, but the group can still read it. Why?"* → inherited from the schema; revoke on the child has no effect.
    - *"Least effort: give a group read access to every table that will ever be created in `finance.reporting`."* → `USE CATALOG` + `USE SCHEMA` + `SELECT ON SCHEMA`.
    - *"Users can query a view but not its base table. Is that allowed?"* → yes: views use the owner's privileges on the base tables.

---

## 16.3 Lab

1. Add comments to a table and two columns, then find the table through workspace search by a word in the comment.
2. Tag three columns `pii = …` and list them with `information_schema.column_tags`.
3. Reproduce the animation: grant SELECT on a schema, create a new table, query it as the group; then revoke on the table and confirm nothing changes.
4. Create a view on a table the group can't read, grant SELECT on the view, and query it.
5. Query `system.access.table_lineage` for the downstream tables of one silver table.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 16.1: SELECT granted, but the analyst still gets an error" markdown>

<div class="sc-step" data-label="Problem" markdown>

You ran `GRANT SELECT ON TABLE main.finance.invoices TO analysts`. An analyst runs `SELECT * FROM main.finance.invoices` and gets *"User does not have USE SCHEMA on Schema 'main.finance'"*. What's missing, and what's the least-privilege fix?

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>securable</th><th>privileges for `analysts`</th></tr></thead><tbody>
<tr class="row-gone"><td>catalog main</td><td>(none)</td></tr>
<tr class="row-gone"><td>schema main.finance</td><td>(none)</td></tr>
<tr><td>table main.finance.invoices</td><td>SELECT</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
GRANT USE CATALOG ON CATALOG main TO analysts;
GRANT USE SCHEMA  ON SCHEMA  main.finance TO analysts;
-- SELECT on the table is already granted

-- Alternative: every table in the schema, now and later
GRANT SELECT ON SCHEMA main.finance TO analysts;
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. Unity Catalog checks the path from the top: to reach a table you need **USE CATALOG** on its catalog and **USE SCHEMA** on its schema. Neither gives access to data by itself.
2. Then it checks the object: **SELECT** on the table, or SELECT inherited from the schema or catalog.
3. With all three, the query works. Granting `SELECT` on the schema covers tables created there later, because privileges inherit downward.

<table><thead><tr><th>securable</th><th>privileges for `analysts`</th></tr></thead><tbody>
<tr class="row-new"><td>catalog main</td><td>USE CATALOG</td></tr>
<tr class="row-new"><td>schema main.finance</td><td>USE SCHEMA</td></tr>
<tr><td>table main.finance.invoices</td><td>SELECT</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Result" markdown>

The analyst can read invoices and nothing else in `main`. Watch it in the permissions animation in [section 16.2](#162-how-permissions-inherit): USE privileges open the path, SELECT opens the data.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Grant `ALL PRIVILEGES` on the catalog"* → works but breaks least privilege. *"The analyst can see the table but not query it"* → BROWSE lets people discover objects and read metadata without data access. *"Who owns the table can grant on it"* → yes: owners and users with MANAGE can grant.

</div>

</div>

---

## Key takeaways

- `COMMENT ON` / `ALTER … COMMENT` for descriptions; `SET TAGS` / `UNSET TAGS` for key-value tags (also on columns); query tags via `information_schema.*_tags`.
- Governed tags = controlled values + controlled assignment, and they drive ABAC. Tags themselves never restrict access and aren't secret.
- Privileges flow **down** to current and future children. Reading needs USE CATALOG + USE SCHEMA + SELECT.
- **No deny**: REVOKE on a child doesn't remove a parent's grant. Move the table or grant more narrowly.
- Views run with the owner's rights on base tables. Lineage is automatic and queryable.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="7" markdown>
**Q16.1** A group has `USE CATALOG` on `finance` and `USE SCHEMA, SELECT` on `finance.reporting`. Next month a new table is created in `finance.reporting`. What access does the group have to it?

- A. None until a grant is added on the new table
- B. Metadata only
- C. They can read it immediately, because SELECT on the schema is inherited by future tables
- D. Only if the table owner is a member of the group

??? success "Answer"
    **C.** Schema-level privileges apply to all current and future objects in the schema.
</div>

<div class="mcq" data-answer="A" data-section="7" markdown>
**Q16.2** Analysts were granted SELECT on schema `hr.core`. An admin runs `REVOKE SELECT ON TABLE hr.core.salaries FROM analysts`, but analysts can still query it. What is the correct way to block them from that one table?

- A. Move `salaries` to a schema where analysts have no SELECT, or replace the schema grant with table-level grants
- B. Run the REVOKE again with `CASCADE`
- C. Add a `DENY SELECT` on the table
- D. Remove analysts' `USE CATALOG` privilege

??? success "Answer"
    **A.** Unity Catalog has no deny, and revoke only removes grants made at that level. Removing `USE CATALOG` would block everything in the catalog.
</div>

<div class="mcq" data-answer="B" data-section="7" markdown>
**Q16.3** A data steward wants a report of every column classified as PII across the metastore. Which query source fits?

- A. `DESCRIBE HISTORY` on each table
- B. `system.information_schema.column_tags` filtered on the tag name
- C. `system.billing.usage`
- D. The Spark UI SQL tab

??? success "Answer"
    **B.** Column tags are exposed in the information schema.
</div>

<div class="mcq" data-answer="D" data-section="7" markdown>
**Q16.4** Which statement about tags in Unity Catalog is correct?

- A. Setting a tag `confidential = true` on a table automatically hides it from users without access
- B. Tag values are encrypted and visible only to the owner
- C. Tags can only be set on catalogs and schemas
- D. Tags don't restrict access by themselves; an ABAC policy matching a governed tag is needed to enforce a rule

??? success "Answer"
    **D.** Tags are metadata. They're visible to anyone who can see the object's metadata and can be set on columns too.
</div>

<div class="mcq" data-answer="C" data-section="7" markdown>
**Q16.5** A user has SELECT on view `sales.gold.eu_orders_v` (and USE on its catalog and schema) but no privileges on the base table `sales.silver.orders`. What happens when they query the view?

- A. The query fails because base-table SELECT is required
- B. The query returns the column names only
- C. The query succeeds, because the view accesses the base table with its owner's privileges
- D. The query succeeds only on a cluster in single-user access mode

??? success "Answer"
    **C.** Views use the owner's rights on underlying objects. That's how views expose subsets safely.
</div>

<div class="mcq" data-answer="B" data-section="7" markdown>
**Q16.6** Pipeline-managed tables lose manually added column comments after each update. What is the best fix?

- A. Add the comments again after each run with a job task
- B. Define table and column comments in the pipeline code
- C. Make the tables external
- D. Use tags instead of comments

??? success "Answer"
    **B.** The pipeline owns the table definition. Put comments in the dataset definition so every update applies them.
</div>

<div class="mcq" data-answer="A" data-section="7" markdown>
**Q16.7** Business users should be able to discover what tables exist in the `sales` catalog, read their descriptions, and request access, without reading any data. Which privilege fits?

- A. `BROWSE` on the catalog
- B. `SELECT` on the catalog
- C. `USE CATALOG` only
- D. `MANAGE` on the catalog

??? success "Answer"
    **A.** BROWSE exposes metadata for discovery and access requests without data access.
</div>

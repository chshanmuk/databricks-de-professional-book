---
chapter: "Part 2 · Data ingestion (12%)"
---
# 9. OpenSharing, Clean Rooms and Lakehouse Federation

<span class="obj">2.4</span> Implement OpenSharing (Databricks-to-Databricks and Databricks-to-Open) and Clean Rooms
<span class="obj">2.5</span> Configure Lakehouse Federation with governance and connection credentials

These three features all answer *"how do I use data that lives somewhere else, without building an ETL copy?"*, but in different directions:

| Feature | Direction | Data copied? | Typical question |
|---|---|---|---|
| **OpenSharing** (formerly Delta Sharing) | You **give** data to others (or receive it) | No: recipients read your storage | "Share live tables with a partner" |
| **Clean Rooms** | Several parties **compute together** without seeing each other's raw data | No | "Join our customers with a retailer's without exposing PII" |
| **Lakehouse Federation** | You **query** external databases and catalogs | No: queries are pushed down or tables read in place | "Query PostgreSQL from Databricks under UC governance" |

---

## 9.1 OpenSharing concepts

```mermaid
flowchart LR
  subgraph Provider[Provider: your metastore]
    T1[(main.sales.orders)]
    T2[(main.sales.stores)]
    SH[[SHARE sales_share]]
    T1 --> SH
    T2 --> SH
  end
  SH -->|Databricks-to-Databricks<br/>sharing identifier| R1[Recipient A<br/>Databricks + UC]
  SH -->|Databricks-to-Open<br/>credential file / OIDC| R2[Recipient B<br/>pandas · Spark · Power BI · Tableau…]
```

| Object | Meaning |
|---|---|
| **Share** | A named, read-only collection of assets: tables, views, volumes, notebooks, models, whole schemas |
| **Recipient** | Who can read a share. Either a Databricks metastore (D2D) or an open recipient (token or OIDC). |
| **Provider** | On the recipient side, the object representing who shared with you |

**Databricks-to-Databricks (D2D)**: the recipient has Unity Catalog. You create the recipient from their **sharing identifier** (`<cloud>:<region>:<metastore-uuid>`). No tokens to manage. The recipient mounts the share as a catalog and governs it with their own UC grants. Shared notebooks, volumes, models and views work here.

**Databricks-to-Open (D2O)**: the recipient uses any OpenSharing client. You create the recipient and send them an **activation link**, from which they download a credential file (bearer token), or you configure **OIDC federation** so their identity provider issues short-lived tokens instead of long-lived secrets.

### Provider side

```sql
CREATE SHARE sales_share COMMENT 'Daily sales for partners';

ALTER SHARE sales_share ADD TABLE main.sales.orders
  WITH HISTORY;                                    -- enables time travel, CDF and streaming reads by the recipient
ALTER SHARE sales_share ADD TABLE main.sales.stores
  PARTITION (region = 'EMEA') AS emea.stores;      -- share only a subset, under an alias
ALTER SHARE sales_share ADD SCHEMA main.reference; -- new tables in the schema are shared automatically

CREATE RECIPIENT acme_d2d USING ID 'aws:eu-west-1:4c1b…';     -- D2D
CREATE RECIPIENT acme_open COMMENT 'pandas user';             -- D2O: returns an activation link

GRANT SELECT ON SHARE sales_share TO RECIPIENT acme_d2d;
```

### Recipient side (D2D)

```sql
SHOW PROVIDERS;
CREATE CATALOG acme_sales USING SHARE provider_corp.sales_share;
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG acme_sales TO `analysts`;
SELECT * FROM acme_sales.sales.orders;
```

### Per-recipient filtering

Share a **dynamic view** that filters using recipient properties, so one share serves many partners safely:

```sql
ALTER RECIPIENT acme_d2d SET PROPERTIES ('country' = 'IN');

CREATE VIEW main.sales.orders_by_country AS
SELECT * FROM main.sales.orders
WHERE country = CURRENT_RECIPIENT('country');

ALTER SHARE sales_share ADD VIEW main.sales.orders_by_country;
```

!!! abstract "Internals: how sharing avoids copies"
    When a recipient queries a shared table, the sharing server checks their access and hands back **short-lived, pre-signed URLs** for exactly the files needed (after partition and data-skipping pruning). The recipient reads the files straight from your cloud storage. Consequences: the data is always live; **you** pay storage and any **cross-region or cross-cloud egress**; recipients can't write. For heavy cross-region use, consider replicating the data into a region near the recipient first.

!!! danger "Exam traps"
    - Recipient needs time travel, Change Data Feed or streaming on a shared table → add it **`WITH HISTORY`**.
    - Recipient is on Databricks with UC → **D2D** (sharing identifier, no token). Not on Databricks → **D2O**.
    - "Recipients modify the shared table" → impossible. Shares are read-only.
    - Shared views, notebooks, volumes and models are features for **D2D** recipients.

<iframe class="anim-frame" src="../../assets/animations/sharing-flow.html" loading="lazy" title="Animation: How a share reaches a recipient"></iframe>
<div class="anim-print-note">Animation (online version): A provider creating a share with history, granting it to a recipient, and the recipient mounting it as a catalog.</div>

---

## 9.2 Clean Rooms

A **clean room** lets two or more organisations run **approved analysis** over their combined data while **no party sees another's raw data**.

```mermaid
flowchart TB
  subgraph Retailer
    RT[(customers, purchases)]
  end
  subgraph Brand
    BT[(campaign_exposures)]
  end
  RT -- shared into --> CR
  BT -- shared into --> CR
  subgraph CR[Clean room · serverless · isolated]
    NB[Approved notebook:<br/>overlap & conversion by segment]
  end
  NB --> OUT[(Output table:<br/>aggregates only)]
  OUT --> Brand
```

- Built on OpenSharing: each collaborator **adds tables, views or volumes** to the clean room. Others can see metadata (schemas) but **not the rows**.
- Analysis runs as **notebooks** that collaborators have approved. A notebook can be run by an agreed party and writes **output tables** that only the designated party receives.
- Runs on **serverless** compute in an isolated environment. Every collaborator needs Unity Catalog and serverless.
- Typical uses: advertising measurement, audience overlap, joint fraud detection, healthcare research.

!!! question "How the exam asks"
    *"Two companies want to measure the overlap of their customer bases without exposing customer records to each other."* → **Clean Room** (not a plain share, which would expose the rows).

---

## 9.3 Choosing between sharing options

| Scenario | Choose |
|---|---|
| Give a partner on Databricks live read access to tables, notebooks or models | OpenSharing **D2D** |
| Give a partner using pandas, Power BI or another platform live read access | OpenSharing **D2O** |
| Compute jointly without exposing raw data | **Clean Rooms** |
| Publish datasets for many unknown consumers, free or paid | **Databricks Marketplace** (listings built on sharing) |
| Another business unit on the **same metastore** | Just **UC grants**. No sharing needed. |

---

## 9.4 Lakehouse Federation

Federation lets Unity Catalog govern and query data that **stays in another system**.

### Two flavours

| Flavour | How queries run | Sources | Use |
|---|---|---|---|
| **Query federation** | Databricks sends SQL to the external database (filters and aggregations **pushed down**) over JDBC | PostgreSQL, MySQL, SQL Server, Azure Synapse, Oracle, Teradata, Snowflake, Amazon Redshift, Google BigQuery, other Databricks workspaces… | Occasional queries, joins with lakehouse data, proofs of concept, migration |
| **Catalog federation** | Databricks reads the **table files directly from object storage**, using the foreign catalog only for metadata | Hive metastores, AWS Glue, Snowflake Horizon (Iceberg) and similar | Large-scale reads of tables already in open formats, without load on the foreign engine |

### Objects and SQL

```sql
-- 1. A connection: where and how to authenticate (secrets, never literals)
CREATE CONNECTION pg_sales TYPE postgresql
OPTIONS (
  host 'pg-prod.internal.example.com',
  port '5432',
  user secret('fed', 'pg_user'),
  password secret('fed', 'pg_password')
);

-- 2. A foreign catalog: mirrors one external database as UC catalog/schema/table
CREATE FOREIGN CATALOG pg_sales_cat USING CONNECTION pg_sales
OPTIONS (database 'sales');

-- 3. Govern it like any catalog
GRANT USE CATALOG ON CATALOG pg_sales_cat TO `analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA pg_sales_cat.public TO `analysts`;

-- 4. Query (filters are pushed down to PostgreSQL)
SELECT o.order_id, c.segment
FROM pg_sales_cat.public.orders o
JOIN main.crm.customers c USING (customer_id)
WHERE o.order_date >= current_date() - INTERVAL 7 DAYS;
```

**Governance facts**

| Privilege | On | Lets you |
|---|---|---|
| `CREATE CONNECTION` | metastore | Create connections |
| `USE CONNECTION` | connection | Create foreign catalogs with it (and use it for some features) |
| `CREATE FOREIGN CATALOG` | connection | Create a foreign catalog from it |
| `USE CATALOG` / `USE SCHEMA` / `SELECT` | foreign catalog objects | Query, as with any UC data |

- The **connection holds the credentials**. Users never see them. They only need UC privileges on the foreign catalog.
- Foreign catalogs are **read-only** in query federation.
- Every query appears in **lineage and audit logs** like native tables.
- Queries depend on the source's performance and network. For heavy, repeated workloads, **materialise** the data into Delta (CTAS, a materialized view, or Lakeflow Connect for CDC) instead of federating every query.

!!! danger "Exam trap: federation vs ingestion"
    Federation is for **querying in place**. If the requirement is "dashboards hit this data hundreds of times a day" or "keep history of changes", federation is the wrong primary tool: ingest the data (Lakeflow Connect, CDC, or a materialized view over the foreign table) and query Delta instead.

!!! question "How the exam asks"
    - *"Analysts must query a PostgreSQL database from Databricks without seeing its password."* → UC **connection** with secrets + **foreign catalog** + grants.
    - *"Which privilege lets a user create a foreign catalog from an existing connection?"* → `CREATE FOREIGN CATALOG` on the connection (with the metastore privilege to create catalogs).
    - *"Read thousands of Hive metastore tables stored in S3 without copying, under UC governance."* → **catalog federation** to the Hive metastore.

<iframe class="anim-frame" src="../../assets/animations/federation-pushdown.html" loading="lazy" title="Animation: Federation and pushdown"></iframe>
<div class="anim-print-note">Animation (online version): A federated query sending filters to PostgreSQL, getting back only matching rows, and joining them with a Delta table.</div>

---

## 9.5 Lab

1. In one workspace, create a share with a table `WITH HISTORY`, plus a D2O recipient. Open the activation link and read the table from a local Python session with the open sharing client.
2. Add a dynamic view that filters by `CURRENT_RECIPIENT('country')`. Set different properties on two recipients and compare what each sees.
3. Create a federation connection to a free PostgreSQL instance, then a foreign catalog. Look at a query profile to see the pushed-down filter.

---

## Worked scenarios

Step through each scenario with **Next**, or click a tab. Every one ends with the twist the exam likes to add.

<div class="scenario" data-title="Scenario 9.1: Sharing live sales data with two partners" markdown>

<div class="sc-step" data-label="Problem" markdown>

You must share `gold.daily_sales` with two partners. Partner 1 also uses Databricks with Unity Catalog and wants to stream changes into its own pipelines. Partner 2 uses pandas and Power BI, with no Databricks. Neither may see other tables, and you don't want to copy data.

</div>

<div class="sc-step" data-label="Data" markdown>

<table><thead><tr><th>recipient</th><th>platform</th><th>needs</th></tr></thead><tbody>
<tr><td>Partner 1</td><td>Databricks + UC (another cloud)</td><td>streaming reads, table history</td></tr>
<tr><td>Partner 2</td><td>pandas, Power BI</td><td>a daily read</td></tr>
</tbody></table>

</div>

<div class="sc-step" data-label="Code" markdown>

```sql
CREATE SHARE sales_share;
ALTER SHARE sales_share ADD TABLE gold.daily_sales WITH HISTORY;

-- Partner 1: Databricks-to-Databricks, identified by its metastore
CREATE RECIPIENT partner1 USING ID 'aws:eu-west-1:<metastore-uuid>';
-- Partner 2: open sharing, gets a credential file via an activation link
CREATE RECIPIENT partner2;

GRANT SELECT ON SHARE sales_share TO RECIPIENT partner1;
GRANT SELECT ON SHARE sales_share TO RECIPIENT partner2;
```

</div>

<div class="sc-step" data-label="Run, step by step" markdown>

1. The share is a read-only list of objects. `WITH HISTORY` shares the table's history too, which enables time travel and streaming reads for the recipient.
2. **Partner 1** sees the share as a provider in its metastore and runs `CREATE CATALOG sales FROM SHARE provider.sales_share`. It can now `spark.readStream.table("sales.default.daily_sales")`. No data is copied.
3. **Partner 2** opens the activation link once and downloads a credential file. With the `delta-sharing` Python connector or Power BI's connector, it reads the table over HTTPS.
4. Revoking access is one statement: `REVOKE SELECT ON SHARE sales_share FROM RECIPIENT partner2`.

</div>

<div class="sc-step" data-label="Result" markdown>

Both partners read the live table without copies or ETL. Databricks-to-Databricks gives Partner 1 streaming and governance in its own UC; open sharing reaches tools without Databricks. Cross-cloud reads do incur egress, which you can reduce for heavy readers with replicas or by sharing a smaller aggregate.

</div>

<div class="sc-step" data-label="Exam twist" data-kind="twist" markdown>

*"Share a table with a partner but hide the `margin` column and EU rows."* → share a **view** (or a partition subset), not the table. *"Two companies must join their customer lists without either seeing the other's raw data."* → a **Clean Room**, not a share.

</div>

</div>

---

## Key takeaways

- OpenSharing: **share → recipient → grant**. D2D uses a sharing identifier. D2O uses a credential file or OIDC. Shares are read-only and not copied. You pay egress.
- `WITH HISTORY` enables time travel, CDF and streaming for recipients. `CURRENT_RECIPIENT()` in views filters per recipient.
- Clean Rooms: joint, approved notebooks over combined data, with outputs only and no raw-data exposure.
- Federation: **connection** (credentials via secrets) → **foreign catalog** → UC grants. Query federation pushes SQL down. Catalog federation reads open-format files directly. Read-only.
- Heavy or historical use → ingest into Delta instead of federating.

---

## Practice questions

<div class="mcq" data-answer="C" data-section="2" markdown>
**Q9.1** A partner uses Databricks with Unity Catalog in another account. They need live, read-only access to three tables and a notebook, with no long-lived tokens. What should the provider set up?

- A. A Databricks-to-Open recipient with a credential file
- B. A Clean Room
- C. A Databricks-to-Databricks recipient created from the partner's sharing identifier, granted SELECT on a share containing the assets
- D. A Lakehouse Federation connection from the partner's workspace

??? success "Answer"
    **C.** D2D sharing uses the recipient metastore's identifier and needs no tokens. It also supports sharing notebooks. D2O is for non-Databricks clients.
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q9.2** A recipient wants to read a shared table incrementally with Structured Streaming and query older versions. What must the provider do?

- A. Add the table to the share `WITH HISTORY`
- B. Enable deletion vectors on the table
- C. Grant `MODIFY` on the share
- D. Create a separate share for each table version

??? success "Answer"
    **A.** Sharing with history exposes the table's history, so recipients can time travel, read the Change Data Feed and stream from it.
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q9.3** A retailer and a consumer brand want to compute how many of the brand's ad-exposed users later bought from the retailer. Neither may see the other's customer-level data. What fits best?

- A. Each shares its full customer table with the other through OpenSharing
- B. Lakehouse Federation between their databases
- C. A Marketplace listing
- D. A Clean Room with an approved notebook that writes only aggregated output

??? success "Answer"
    **D.** Clean Rooms allow joint computation over combined data, through approved code only, with output restricted to what both agreed.
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q9.4** One share must serve 40 partners. Each partner may see only rows for its own country. What is the most scalable approach?

- A. Create 40 copies of the table, one per partner
- B. Set a `country` property on each recipient and share a view filtered with `CURRENT_RECIPIENT('country')`
- C. Use row filters that check `current_user()`
- D. Create 40 shares that each contain the full table

??? success "Answer"
    **B.** Recipient properties plus a dynamic view give per-recipient filtering in one share. `current_user()` doesn't identify a sharing recipient.
</div>

<div class="mcq" data-answer="C" data-section="2" markdown>
**Q9.5** Analysts need to query an operational MySQL database from Databricks SQL. The database password must not be visible to them, and access must be governed in Unity Catalog. What should an admin create?

- A. A notebook with the password in a widget
- B. A JDBC table definition in each analyst's notebook, reading credentials from a secret scope
- C. A UC connection (credentials stored from secrets) and a foreign catalog, then grant `USE CATALOG`, `USE SCHEMA` and `SELECT` to analysts
- D. A Delta Sharing recipient for the MySQL database

??? success "Answer"
    **C.** The connection keeps the credentials. The foreign catalog exposes the database as UC objects, governed by normal grants and audited.
</div>

<div class="mcq" data-answer="A" data-section="2" markdown>
**Q9.6** A federated PostgreSQL table backs a dashboard that refreshes every few minutes for hundreds of users, and the production database is suffering. What should the team do?

- A. Materialise the data into Delta (for example a materialized view or incremental ingestion) and point the dashboard at it
- B. Add more `GRANT SELECT` statements
- C. Create a second foreign catalog on the same connection
- D. Switch the share to `WITH HISTORY`

??? success "Answer"
    **A.** Query federation sends every query to the source. For heavy, repeated use, copy the data into the lakehouse once and refresh it incrementally.
</div>

<div class="mcq" data-answer="D" data-section="2" markdown>
**Q9.7** Which statement about OpenSharing is correct?

- A. The recipient gets a full physical copy of the data in its own storage
- B. Recipients can update shared tables if granted `MODIFY`
- C. Shared data is read through the provider's SQL warehouse, so the provider pays for compute
- D. The recipient reads the provider's files directly using short-lived URLs, and the provider pays storage and any cross-region egress

??? success "Answer"
    **D.** The sharing server authorises access and returns pre-signed URLs. The recipient uses its own compute. Shares are read-only.
</div>

<div class="mcq" data-answer="B" data-section="2" markdown>
**Q9.8** A company has thousands of tables in a legacy Hive metastore, stored as Parquet in S3. It wants to query them in Databricks under Unity Catalog governance without copying and without loading a separate query engine. What fits?

- A. Query federation to Redshift
- B. Catalog federation to the Hive metastore
- C. A D2O share
- D. `COPY INTO` each table into Delta

??? success "Answer"
    **B.** Catalog federation reads metadata from the foreign catalog and the files directly from storage, governed by UC. Copying (D) is a migration, not "without copying".
</div>

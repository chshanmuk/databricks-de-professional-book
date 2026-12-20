---
chapter: Start here
---
# What you need: study plan, lab and resources

## 1. What you should already know

The Professional exam assumes you're comfortable with everything on the **Data Engineer Associate** exam: Spark DataFrames, Spark SQL, Delta basics, the medallion architecture, Unity Catalog basics and simple jobs. Chapter 0 refreshes the internals the Professional exam builds on. If Spark DataFrames are new to you, learn them first. This book won't teach `select` and `filter`.

## 2. Your lab

Every code block in this book runs on a real workspace. Use one of these:

| Option | Cost | What you get | What's missing |
|---|---|---|---|
| **Databricks Free Edition** (recommended start) | Free | Serverless notebooks, jobs, Lakeflow Pipelines, SQL warehouse, Unity Catalog, AI functions, system tables (limited) | Classic clusters (so no full Spark UI), some connectors and enterprise features, small quotas |
| **Free trial** on AWS, Azure or GCP | Free for the trial period, then pay as you go | Everything, including classic clusters, Lakeflow Connect, Clean Rooms, ABAC and full system tables | Costs money after the trial. Set a budget alert. |
| Your employer's workspace | — | Real data and scale | Use a personal schema or a sandbox catalog, and follow company rules |

### Setting up Free Edition

1. Sign up for Databricks Free Edition with your personal email.
2. In **Catalog**, create a catalog `book` (or use the default workspace catalog) and a schema `lab`:
   ```sql
   CREATE CATALOG IF NOT EXISTS book;
   CREATE SCHEMA IF NOT EXISTS book.lab;
   CREATE VOLUME IF NOT EXISTS book.lab.landing;  -- for Auto Loader and file exercises
   ```
3. Load sample data. `samples.tpch` and `samples.nyctaxi` are available in most workspaces:
   ```sql
   CREATE TABLE book.lab.orders AS SELECT * FROM samples.tpch.orders;
   ```
4. Install the **Databricks CLI** on your laptop and authenticate:
   ```bash
   # macOS / Linux
   curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh
   databricks auth login --host https://<your-workspace-url>
   databricks current-user me
   ```
5. Install **Python 3.11+**, **Git** and **VS Code** with the Databricks extension. You'll use these in Chapters 1, 6 and 18.

!!! warning "Free Edition limits"
    Free Edition is serverless-only and has daily quotas. When a chapter shows a classic-cluster feature (the Spark UI, cluster logs, init scripts), read the explanation and the screenshots' descriptions. You don't need to run it to pass. Those spots are marked **(trial workspace)**.

## 3. The study plan

This plan assumes about **1.5 hours on weekdays and 4 hours at weekends**, which is roughly 15 hours a week. It takes **six weeks**. With more time, compress it. Don't skip the mock exams.

| Week | Read | Do |
|---|---|---|
| 1 | Ch 0 Foundations, Ch 1 Bundles, Ch 2 UDFs | Build a bundle with a wheel. Write a Pandas UDF and a UC Python function. |
| 2 | Ch 3 Pipelines & Auto Loader, Ch 4 AUTO CDC, Ch 5 Lakeflow Jobs | Build a bronze→silver→gold pipeline with an SCD2 table, orchestrated by a job with If/Else and For Each. |
| 3 | Ch 6 Testing, Ch 7 Stateful streaming, Ch 8 Ingestion, Ch 9 Sharing & Federation | Write pytest tests with `assertDataFrameEqual`. Run a watermarked windowed aggregation. |
| 4 | Ch 10 Manipulation, Ch 11 Data quality, Ch 12 Monitoring | Query `system.billing.usage` and a pipeline event log. Create an alert. |
| 5 | Ch 13 Delta optimization, Ch 14 Query tuning, Ch 15 Security, Ch 16 Governance | Compare partitioning, Z-order and liquid clustering on the same table. Add a row filter and column mask. |
| 6 | Ch 17 Debugging, Ch 18 Deployment, Ch 19 Modeling | **Mock exam 1** (Saturday), review, **Mock exam 2** (Sunday or the following weekend), cheat sheet |

!!! tip "Book the exam at the start"
    Book the exam for the end of week 6 or 7 before you begin. A fixed date makes the plan real. If you're scoring 80%+ on both mocks in week 6, you're ready.

## 4. Booking the exam

- Register through the Databricks certification site (it sends you to the exam delivery partner).
- Choose online proctored or a test center. For online: a quiet room, a clear desk, a webcam, a stable connection, and a system check done the day before.
- Have a government ID ready. The name must match your registration.

## 5. Resources

| Resource | Use it for |
|---|---|
| The official exam guide (Databricks certification page) | The definitive list of objectives. Check it hasn't been updated since October 9, 2026. |
| Databricks documentation | The reference for syntax. Each chapter tells you which topics to look up. |
| Databricks Academy courses named in the guide | A second explanation of the same material |
| This book's [mock exams](../practice/mock-exam-1.md) | Timing practice and finding weak sections |
| Databricks Community forum | Real-world edge cases |

!!! danger "Avoid exam dumps"
    Sites selling "real exam questions" break the certification agreement and can get your certification revoked. They're also often wrong. Learn the material instead.

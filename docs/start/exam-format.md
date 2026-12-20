---
chapter: Start here
---
# The exam at a glance

## Format

| Item | Detail |
|---|---|
| Exam | Databricks Certified Data Engineer Professional |
| Guide version | Exam published and guide updated **October 9, 2026** |
| Questions | **60 scored** multiple-choice questions. There may also be a few unscored questions, which don't count. |
| Time | **120 minutes**, which already includes time for any unscored questions |
| Fee | USD 200 plus applicable taxes |
| Delivery | Online proctored, or at a test center |
| Language | English |
| Test aids | None allowed |
| Prerequisites | None required. Related training is strongly recommended. |
| Experience | About one year of hands-on data engineering on Databricks is recommended |
| Validity | 2 years. To recertify you take the current live exam again. |

That gives you **2 minutes per question**. The questions are mostly scenarios with four or five options, and many options look reasonable. The time goes on reading carefully, not on recall.

!!! info "Passing score"
    Databricks doesn't publish a fixed passing score in the guide. Aim for **80% or more on the mock exams** in this book so you have a margin.

## Section weights

```mermaid
pie showData
    title Share of the exam by section
    "1 Developing code" : 23
    "5 Cost & performance" : 15
    "2 Ingestion" : 12
    "3 Manipulation" : 12
    "4 Monitoring" : 10
    "8 Debug & deploy" : 10
    "6 Security" : 8
    "7 Governance" : 5
    "9 Modeling" : 5
```

| # | Section | Weight | ≈ Questions |
|---|---|---|---|
| 1 | Developing Code for Data Processing using Python and SQL | 23% | 14 |
| 2 | Data Ingestion & Acquisition | 12% | 7 |
| 3 | Data Manipulation | 12% | 7 |
| 4 | Monitoring and Alerting | 10% | 6 |
| 5 | Cost & Performance Optimization | 15% | 9 |
| 6 | Ensuring Data Security and Compliance | 8% | 5 |
| 7 | Data Governance | 5% | 3 |
| 8 | Debugging and Deploying | 10% | 6 |
| 9 | Data Modeling | 5% | 3 |

The question counts are this book's estimate (weight × 60). The real exam won't match them exactly.

## What changed from the older exam

If you studied from material written before late 2025, be careful. The October 2026 guide:

- Uses the **Lakeflow** names throughout: Lakeflow Pipelines, Lakeflow Jobs, Lakeflow Connect.
- Adds **Declarative Automation Bundles** project structure, **dependency troubleshooting on serverless**, and **If/Else and For Each** tasks in jobs.
- Adds **VARIANT**, **AI functions** (`ai_query`), **ABAC with governed tags**, **OpenSharing and Clean Rooms**, **Lakehouse Federation**, **Lakeflow Connect CDC**, **system tables**, **alerts**, **metric views** and **CLUSTER BY AUTO**.
- Covers **Iceberg** as well as Delta for targets and layouts.
- Spends less time on legacy cluster tuning and Hive-metastore concepts.

## The recommended official training

The guide lists one instructor-led course, *Advanced Data Engineering with Databricks*, and four self-paced Databricks Academy courses: *Advanced Techniques with Apache Spark Declarative Pipelines*, *Databricks Data Privacy*, *Databricks Performance Optimization* and *Automated Deployment with Declarative Automation Bundles*. This book covers the same ground. The courses are a good second source if you want one.

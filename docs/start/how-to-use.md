---
chapter: Start here
---
# How to use this book

This book has one job: get you through the Databricks Certified Data Engineer Professional exam on the first attempt, with knowledge you can use at work afterwards.

## The three passes

**Pass 1: learn (about 70% of your time).** Read Part 0, then Parts 1 to 9 in order. Run every code block in a Databricks Free Edition workspace (setup is in [What you need](what-you-need.md)). Step through each animation until you can tell the story without it. Answer the end-of-chapter questions without peeking.

**Pass 2: test (about 20%).** Take [Mock exam 1](../practice/mock-exam-1.md) under real conditions: 120 minutes, no notes, one sitting. The score table at the end breaks your result down by exam section. Re-read the chapters for every section below 70%, then take [Mock exam 2](../practice/mock-exam-2.md).

**Pass 3: consolidate (about 10%).** Learn the [cheat sheet](../practice/cheat-sheet.md) by heart, tick off the [coverage map](coverage-map.md), and read the [exam-day strategy](../practice/exam-day.md).

## Reading the chapters

Every chapter starts with the **objectives it covers**, written like this: <span class="obj">1.4</span> means objective 4 of exam Section 1. The numbering is the book's own. The official guide uses bullets, not numbers, and the [coverage map](coverage-map.md) lines the two up.

Inside a chapter you'll see these boxes:

!!! abstract "Internals"
    How the feature works under the hood. Scenario questions are written so that only someone who knows the internals picks the right answer.

!!! danger "Exam trap"
    A wrong answer the exam likes to offer, and why it's wrong.

!!! question "How the exam asks this"
    The typical shape of a question on this objective, and the keyword that gives away the answer.

!!! example "Lab"
    A hands-on exercise you can run on Free Edition.

## The practice questions

Questions are interactive. Click an option and the book marks it right or wrong, then opens the explanation. Read the explanation even when you got it right: it often explains why each wrong option is wrong, which is exactly how the real exam tests you.

Your chapter scores are saved in your browser, so you can come back and see where you stand.

## Animations

Animations open inside the page. **Next ▶** and **◀ Back** step through them, **▶ Play** runs them automatically, and the arrow keys work too. The printed or PDF version replaces each animation with a note, because the same story is told in the text.

## A note on names

Databricks renamed a lot in 2025 and 2026. The exam uses the **new** names, so this book does too:

| Exam name (current) | You may know it as |
|---|---|
| Lakeflow Spark Declarative Pipelines ("Lakeflow Pipelines") | Delta Live Tables (DLT) |
| AUTO CDC / `create_auto_cdc_flow` | APPLY CHANGES / `apply_changes` |
| Lakeflow Jobs | Databricks Workflows / Jobs |
| Declarative Automation Bundles | Databricks Asset Bundles (DABs) |
| OpenSharing | Delta Sharing |
| Lakeflow Connect | Managed ingestion connectors |
| Data quality monitoring | Lakehouse Monitoring |

The full list is in the [glossary](../appendix/glossary.md).

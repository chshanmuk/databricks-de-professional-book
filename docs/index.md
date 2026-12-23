---
title: Home
hide:
  - navigation
---

<div class="cover" markdown>
<div class="kicker">Exam guide dated October 9, 2026 · 60 scored questions · 120 minutes</div>

<svg viewBox="0 0 520 170" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="Lakehouse layers illustration">
  <defs>
    <linearGradient id="g1" x1="0" x2="1"><stop offset="0" stop-color="#cd7f32"/><stop offset="1" stop-color="#e0a060"/></linearGradient>
    <linearGradient id="g2" x1="0" x2="1"><stop offset="0" stop-color="#b8c2cc"/><stop offset="1" stop-color="#e6ebf0"/></linearGradient>
    <linearGradient id="g3" x1="0" x2="1"><stop offset="0" stop-color="#e8b923"/><stop offset="1" stop-color="#ffe17a"/></linearGradient>
  </defs>
  <polygon points="60,140 460,140 420,118 100,118" fill="url(#g1)"/>
  <text x="260" y="134" text-anchor="middle" font-size="12" font-weight="700" fill="#3a2410">BRONZE · raw, append-only</text>
  <polygon points="100,112 420,112 385,90 135,90" fill="url(#g2)"/>
  <text x="260" y="106" text-anchor="middle" font-size="12" font-weight="700" fill="#2a3340">SILVER · cleaned, conformed</text>
  <polygon points="135,84 385,84 350,62 170,62" fill="url(#g3)"/>
  <text x="260" y="78" text-anchor="middle" font-size="12" font-weight="700" fill="#4a3a00">GOLD · business-ready</text>
  <g fill="none" stroke="#fff" stroke-width="2" opacity=".85">
    <path d="M20,150 C40,120 30,80 60,60" /><path d="M500,150 C480,120 490,80 460,60" />
  </g>
  <circle cx="60" cy="56" r="7" fill="#fff"/><circle cx="460" cy="56" r="7" fill="#fff"/>
  <text x="260" y="40" text-anchor="middle" font-size="13" fill="#fff" font-weight="700">Delta Lake · Unity Catalog · Lakeflow</text>
</svg>

# Databricks Certified Data Engineer Professional

<div class="subtitle">The Complete Study Book</div>

<div class="author"><small>Written by</small>Chadaram Shanmuk</div>
</div>

## What this book is

One place to prepare for, and pass, the **Databricks Certified Data Engineer Professional** exam. It's written against the **exam guide dated October 9, 2026**, and every one of its 45 objectives maps to a chapter. The [coverage map](start/coverage-map.md) shows exactly where each one is taught.

Every topic follows the same five steps:

1. **The concept:** what it is and why it exists.
2. **How it works inside:** the internals the exam's scenario questions depend on.
3. **Runnable code:** PySpark, SQL and YAML you can paste into a Databricks Free Edition workspace.
4. **Traps:** the wrong answers the exam likes to offer, and why they're wrong.
5. **How the exam asks it:** the shape of the question, so you recognise it on the day.

Each chapter ends with practice questions. Click an option to check yourself. The book closes with **two full 60-question timed mock exams**, a **one-page cheat sheet** and an exam-day plan.

!!! tip "Animated diagrams"
    Every chapter has **step-through animations** of the mechanisms the exam tests (38 in all), three **interactive playgrounds** (AUTO CDC with SCD Type 2, window functions, row filters and masks), and a **worked scenario** that walks a real problem through its data, code, run and result, ending with the twist the exam adds. Press **Next ▶** or use your arrow keys. Everything is listed in the [animation gallery](appendix/animations.md).

## How the book is organised

| Part | Exam section | Weight | Chapters |
|---|---|---|---|
| 0 | Foundations (not scored directly, but everything rests on it) | — | [0](chapters/00-foundations.md) |
| 1 | Developing Code for Data Processing using Python and SQL | **23%** | [1](chapters/01-bundles-dependencies.md) · [2](chapters/02-udfs.md) · [3](chapters/03-pipelines-autoloader.md) · [4](chapters/04-auto-cdc-scd.md) · [5](chapters/05-lakeflow-jobs.md) · [6](chapters/06-testing.md) · [7](chapters/07-stateful-streaming.md) |
| 2 | Data Ingestion & Acquisition | 12% | [8](chapters/08-ingestion.md) · [9](chapters/09-sharing-federation.md) |
| 3 | Data Manipulation | 12% | [10](chapters/10-data-manipulation.md) · [11](chapters/11-data-quality.md) |
| 4 | Monitoring and Alerting | 10% | [12](chapters/12-monitoring.md) |
| 5 | Cost & Performance Optimization | 15% | [13](chapters/13-delta-optimization.md) · [14](chapters/14-query-tuning.md) |
| 6 | Ensuring Data Security and Compliance | 8% | [15](chapters/15-security.md) |
| 7 | Data Governance | 5% | [16](chapters/16-governance.md) |
| 8 | Debugging and Deploying | 10% | [17](chapters/17-debugging.md) · [18](chapters/18-deployment.md) |
| 9 | Data Modeling | 5% | [19](chapters/19-data-modeling.md) |

The weights come from the official exam guide. With 60 scored questions, 23% is about **14 questions** on Section 1 and 5% is about **3 questions** on Sections 7 and 9. Spend your time the same way.

## Where to start

- New to the exam? Read [The exam at a glance](start/exam-format.md), then [What you need](start/what-you-need.md) for the study plan and lab setup.
- Short on time? Take [Mock exam 1](practice/mock-exam-1.md) cold, then study the sections where you scored lowest.
- Final week? Use the [cheat sheet](practice/cheat-sheet.md) and the [exam-day strategy](practice/exam-day.md).

!!! note "Independent material"
    This book is original study material written by Chadaram Shanmuk. It isn't affiliated with, sponsored by or endorsed by Databricks. Product names belong to their owners. Databricks renames features often, so the book gives both the current name and the older one (for example *Declarative Automation Bundles*, formerly *Databricks Asset Bundles*). The [glossary](appendix/glossary.md) lists every rename.

---
chapter: "Appendix"
---
# Animation gallery

Every animated diagram in the book, in one place. Use **Next ▶ / ◀ Back** or the arrow keys, or **▶ Play** to run them automatically.

| Animation | What it shows | Chapter |
|---|---|---|
| [Delta transaction log](../assets/animations/delta-log.html) | Commits, copy-on-write, optimistic concurrency, checkpoints, time travel, deletion vectors and VACUUM | [0](../chapters/00-foundations.md) |
| [Auto Loader](../assets/animations/autoloader.html) | File discovery, schema inference, schema evolution modes, rescued data | [3](../chapters/03-pipelines-autoloader.md) |
| [Pipeline refresh](../assets/animations/pipeline-refresh.html) | Incremental updates, streaming tables vs MVs, full refresh risks | [3](../chapters/03-pipelines-autoloader.md) |
| [AUTO CDC and SCD](../assets/animations/auto-cdc.html) | Out-of-order events, deletes, SCD1 vs SCD2 history | [4](../chapters/04-auto-cdc-scd.md) |
| [Job control flow](../assets/animations/job-control-flow.html) | If/else, For each, Run if, failures and repair | [5](../chapters/05-lakeflow-jobs.md) |
| [Watermarks](../assets/animations/watermark.html) | Event-time windows, late data, state cleanup, output modes | [7](../chapters/07-stateful-streaming.md) |
| [Clustering](../assets/animations/clustering.html) | Partitioning vs Z-order vs liquid clustering and data skipping | [13](../chapters/13-delta-optimization.md) |
| [Joins and skew](../assets/animations/joins.html) | Sort-merge vs broadcast joins, skew, AQE | [14](../chapters/14-query-tuning.md) |
| [Permission inheritance](../assets/animations/uc-permissions.html) | USE CATALOG / USE SCHEMA / SELECT, inheritance, no deny | [16](../chapters/16-governance.md) |

<iframe class="anim-frame tall" src="../../assets/animations/joins.html" title="Joins and skew animation" loading="lazy"></iframe>
<div class="anim-print-note">The animations play in the online version of the book.</div>

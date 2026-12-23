"""Insert the new animations, playgrounds and worked scenarios into the chapters (idempotent)."""
import os, re
CH = "docs/chapters"
A = [  # file prefix, section prefix, animation, title, tall, print note, anchor
 ("00", "## 0.1", "spark-execution", "How Spark runs a query", False, "a query becoming a job, stages and tasks, a shuffle between stages, and a collect() that overloads the driver."),
 ("00", "## 0.5", "medallion", "Rows moving through bronze, silver and gold", False, "sample rows landing in bronze, being cleaned and deduplicated into silver with bad rows quarantined, and aggregated into gold."),
 ("01", "## 1.4", "bundle-deploy", "The bundle deploy loop", False, "validate, deploy and run against a dev target, then deploy to prod as a service principal, then destroy."),
 ("01", "## 1.5", "library-install", "How a wheel reaches compute", False, "a wheel built, uploaded and installed on classic compute, serverless environments and with %pip, plus the common failures."),
 ("02", "## 2.4", "udf-arrow", "Row UDF vs pandas UDF", False, "rows crossing to Python one at a time for a row UDF, compared with Arrow batches for a pandas UDF."),
 ("03", "## 3.4", "pipeline-modes", "Pipeline modes and refreshes", False, "triggered vs continuous, development vs production mode, validate, and why a full refresh can lose data."),
 ("04", "## 4.5", "scd2-playground", "AUTO CDC playground: SCD Type 1 vs Type 2", True, "an interactive playground where you send change events, including late ones, and watch SCD1 and SCD2 targets update.", "auto-cdc-playground"),
 ("05", "## 5.3", "task-values", "Job parameters and task values", False, "job parameters reaching tasks, one task setting a task value, a later task reading it, and an If/else branch using it."),
 ("06", "## 6.4", "df-testing", "Comparing DataFrames in tests", False, "a test failing on row order and floating-point noise, then passing with assertDataFrameEqual and a tolerance."),
 ("07", "## 7.5", "stream-join-state", "A stream-stream join and its state", True, "impressions and clicks buffered in the state store, matched within a time bound, and evicted by the watermark."),
 ("07", "## 7.7", "checkpoint-restart", "What a checkpoint does after a crash", False, "offsets, commits and state written per batch, a crash mid-batch, and an exactly-once restart into a Delta sink."),
 ("08", "## 8.3", "ingest-paths", "Choosing an ingestion path", True, "Auto Loader, COPY INTO, Kafka, Lakeflow Connect and Zerobus side by side, with the question that picks each one."),
 ("09", "## 9.1", "sharing-flow", "How a share reaches a recipient", False, "a provider creating a share with history, granting it to a recipient, and the recipient mounting it as a catalog."),
 ("09", "## 9.4", "federation-pushdown", "Federation and pushdown", False, "a federated query sending filters to PostgreSQL, getting back only matching rows, and joining them with a Delta table."),
 ("10", "## 10.1", "window-frames", "Window function playground", True, "an interactive table where you pick a window function and frame, and click a row to see the rows its frame covers.", "window-playground"),
 ("10", "## 10.4", "variant-parse", "Parsing JSON with VARIANT", False, "raw JSON stored as VARIANT, fields read with path syntax and casts, and shredding for faster reads."),
 ("11", "## 11.2", "expectations", "Expectations: warn, drop, fail", False, "four rows meeting warn, drop and fail expectations, a NULL counting as a failure, and the event log counts."),
 ("11", "## 11.3", "quarantine", "The quarantine pattern", False, "one rules dictionary driving both the clean table and the quarantine table."),
 ("12", "## 12.1", "system-tables-cost", "Cost per job from system tables", False, "billing usage joined to list prices and job names to get cost per job."),
 ("12", "## 12.4", "sql-alert", "An SQL alert's life cycle", False, "an alert moving from OK to TRIGGERED, notifying, and returning to OK."),
 ("13", "## 13.3", "deletion-vectors", "Deletion vectors", False, "a delete rewriting a whole file without deletion vectors, compared with a small bitmap with them, and later compaction."),
 ("13", "## 13.7", "change-data-feed", "Change Data Feed", False, "an insert, update and delete producing insert, preimage, postimage and delete rows in the change feed."),
 ("13", "## 13.8", "vacuum-timetravel", "VACUUM and time travel", False, "versions over time, tombstoned files, VACUUM removing them after 7 days, and time travel failing afterwards."),
 ("14", "## 14.5", "aqe", "Adaptive Query Execution", False, "AQE coalescing small shuffle partitions, switching to a broadcast join, and splitting a skewed partition."),
 ("14", "## 14.7", "spill", "Spill", False, "a task's partition outgrowing its memory, spilling to disk, how it shows in the Spark UI, and the fixes."),
 ("15", "## 15.2", "masks-viewer", "Row filters and column masks: who sees what", True, "an interactive table showing what three users see with a row filter and a column mask switched on or off.", "masks-viewer"),
 ("15", "## 15.5", "erasure", "Right to erasure on Delta tables", False, "finding a customer's data, deleting it, purging deletion vectors, vacuuming, and handling streaming readers."),
 ("16", "## 16.1", "tags", "Tags and comments", False, "tags and comments set at catalog, table and column level, found through information_schema and used by policies."),
 ("17", "## 17.2", "oom-diagnosis", "Diagnosing a failed run", False, "an out-of-memory failure traced through the stages tab, task metrics and the query plan to a skewed join key."),
 ("18", "## 18.5", "ci-cd", "CI/CD with bundles", False, "a pull request running tests and a staging deploy, then a merge deploying to prod as a service principal."),
 ("19", "## 19.2", "star-schema", "A star schema on the lakehouse", False, "a fact table with date, product and SCD2 store dimensions, informational keys with RELY, and clustering."),
 ("19", "## 19.3", "mv-refresh", "How a materialized view refreshes", False, "a new row arriving and an incremental refresh recomputing only the affected group."),
]

def chap(prefix):
    return os.path.join(CH, [f for f in os.listdir(CH) if f.startswith(prefix + "-")][0])

def section_end(lines, sec):
    start = next(i for i, l in enumerate(lines) if l.startswith(sec + " ") or l.strip() == sec)
    j = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## ")), len(lines))
    k = j - 1
    while k > start and lines[k].strip() in ("", "---"):
        k -= 1
    return k + 1  # insert after line k

for prefix, sec, name, title, tall, note, *anchor in A:
    p = chap(prefix)
    lines = open(p).read().split("\n")
    if any("animations/%s.html" % name in l for l in lines):
        continue
    at = section_end(lines, sec)
    block = [""]
    if anchor:
        block.append('<a id="%s"></a>' % anchor[0])
        block.append("")
    block.append('<iframe class="anim-frame%s" src="../../assets/animations/%s.html" loading="lazy" title="%s"></iframe>' % (" tall" if tall else "", name, ("Interactive: " if "playground" in title.lower() or "who sees" in title.lower() else "Animation: ") + title))
    block.append('<div class="anim-print-note">%s (online version): %s</div>' % ("Interactive playground" if tall and anchor else "Animation", note[0].upper() + note[1:]))
    lines[at:at] = block
    open(p, "w").write("\n".join(lines))
    print("anim", prefix, name)

for f in sorted(os.listdir("scripts/scenarios/out")):
    prefix = f[:2]
    p = chap(prefix)
    s = open(p).read()
    if "## Worked scenarios" in s:  # replace the existing block
        a = s.index("## Worked scenarios")
        b = s.index("\n---\n\n## ", a) + len("\n---\n\n")
        s = s[:a] + s[b:]
    block = open("scripts/scenarios/out/" + f).read().rstrip() + "\n\n---\n\n"
    m = re.search(r"^## Key takeaways", s, re.M) or re.search(r"^## Practice questions", s, re.M)
    s = s[:m.start()] + block + s[m.start():]
    open(p, "w").write(s)
    print("scenario", prefix)

from dsl import *

# ---------- Ch 13: deletion vectors ----------
items = [
 B("f", 20, 30, 230, 150, "", title="part-001.parquet (1M rows, 128 MB)", color="blue"),
 T("rows", 40, 70, "row 0  ...\nrow 1  ...\nrow 2  id=42  ← DELETE\nrow 3  ...\n...", cls="mono small"),
 B("cow", 290, 20, 240, 90, "Without DVs (copy-on-write)\nrewrite 999,999 rows into\npart-002.parquet; remove part-001", cls="small", color="red"),
 B("dv", 290, 130, 240, 90, "With deletion vectors\nwrite a tiny bitmap: \"row 2 of\npart-001 is deleted\"; keep the file", cls="small", color="green"),
 B("read", 570, 20, 230, 100, "Readers (merge-on-read)\nread part-001 and skip the\nrows marked in the DV", cls="small", color="teal"),
 B("upd", 570, 140, 230, 80, "UPDATE / MERGE with DVs\nmark old row deleted +\nwrite only changed rows", cls="small", color="purple"),
 B("purge", 20, 250, 510, 90, "Later: OPTIMIZE (or Predictive Optimization) rewrites files and drops\nmarked rows. REORG TABLE ... APPLY (PURGE) forces it, e.g. before a\nGDPR VACUUM so deleted rows really disappear from storage.", cls="small", color="amber"),
 B("tp", 570, 240, 230, 100, "Trade-off\nfaster writes, a little\nmore work on read until\ncompaction", cls="small"),
 B("en", 20, 356, 780, 56, "ALTER TABLE t SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)\n(on by default for new tables in recent runtimes)", mono=True, cls="small"),
]
steps = [
 {"cap": "<b>A large file</b> holds a million rows. You delete one of them.", "on": ["f", "rows"], "hl": ["f"]},
 {"cap": "<b>Copy-on-write</b> must rewrite the other 999,999 rows into a new file, because Parquet files can't be edited.", "on": ["cow"], "hl": ["cow"]},
 {"cap": "<b>With deletion vectors</b>, Delta writes a small bitmap saying which rows are gone and keeps the original file.", "on": ["dv"], "dim": ["cow"], "hl": ["dv"]},
 {"cap": "<b>Readers</b> apply the bitmap as they scan, so the deleted row never appears (merge-on-read).", "on": ["read"], "hl": ["read"]},
 {"cap": "<b>Updates and merges</b> use the same trick: mark the old version deleted and write only the new rows.", "on": ["upd"], "hl": ["upd"]},
 {"cap": "<b>Compaction</b> eventually rewrites the files without the marked rows. For privacy deletes, purge, then VACUUM.", "on": ["purge", "tp"], "hl": ["purge"]},
 {"cap": "<b>Turn it on</b> with a table property; most new tables have it already.", "on": ["en"], "hl": ["en"]},
]
page("deletion-vectors", "Deletion vectors: delete without rewriting files", "Copy-on-write vs merge-on-read", 820, 420, items, steps)

# ---------- Ch 13: VACUUM vs time travel ----------
items = [
 T("ax", 20, 30, "table versions over time", cls="big", hide=False),
 L(None, 40, 90, 780, 90),
 C("v0", 80, 90, 14, "blue", "v0"), C("v1", 220, 90, 14, "blue", "v1"), C("v2", 360, 90, 14, "blue", "v2"), C("v3", 500, 90, 14, "blue", "v3"), C("v4", 640, 90, 14, "blue", "v4"),
 T("d0", 60, 125, "Dec 1", cls="small mut", hide=False), T("d1", 200, 125, "Dec 5", cls="small mut", hide=False), T("d2", 340, 125, "Dec 12", cls="small mut", hide=False), T("d3", 480, 125, "Dec 18", cls="small mut", hide=False), T("d4", 620, 125, "Dec 23", cls="small mut", hide=False),
 B("files", 20, 150, 780, 60, "data files: v0 files ... v2 files (removed by v3, still on disk as tombstones) ... current files", cls="small"),
 B("tt", 20, 230, 380, 60, "SELECT * FROM t TIMESTAMP AS OF '2026-12-12'\nneeds the files that made up v2", mono=True, cls="small", center=False, color="teal"),
 B("vac", 420, 230, 380, 60, "VACUUM t   (default RETAIN 168 HOURS = 7 days)\ndeletes unreferenced files older than 7 days", mono=True, cls="small", center=False, color="red"),
 B("cut", 20, 300, 780, 44, "Dec 23 − 7 days = Dec 16. Files removed before Dec 16 (the v2-only files) are deleted. Time travel to v2 now FAILS.", cls="small", color="red"),
 B("keep", 20, 356, 780, 56, "Two separate settings: delta.deletedFileRetentionDuration (how long VACUUM keeps removed files)\nand delta.logRetentionDuration (how long log history is kept, default 30 days). Both limit time travel.", cls="small", center=False),
]
steps = [
 {"cap": "<b>Each commit is a version.</b> Old versions stay readable because their data files are still on disk.", "on": [], "hl": ["v0", "v1", "v2", "v3", "v4"]},
 {"cap": "<b>Removed files are tombstoned, not deleted.</b> An UPDATE on Dec 18 replaced v2's files, but they remain in storage.", "on": ["files"], "hl": ["files"]},
 {"cap": "<b>Time travel</b> to Dec 12 reads v2's files. It works as long as those files exist.", "on": ["tt"], "hl": ["tt", "v2"]},
 {"cap": "<b>VACUUM</b> deletes files that no current version references and that were removed more than the retention period ago (7 days by default).", "on": ["vac"], "hl": ["vac"]},
 {"cap": "<b>Run on Dec 23:</b> files removed before Dec 16 are gone, so version 2 can no longer be read.", "on": ["cut"], "dim": ["v0", "v1", "v2"], "hl": ["cut"]},
 {"cap": "<b>Retention settings</b> decide how far back you can go. Lowering them below 7 days needs a safety check override and can break running readers.", "on": ["keep"], "hl": ["keep"]},
]
page("vacuum-timetravel", "VACUUM and time travel", "Why time travel stops working after VACUUM", 820, 420, items, steps)

# ---------- Ch 13: change data feed ----------
items = [
 B("en", 20, 20, 780, 36, "ALTER TABLE silver.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true)", mono=True, cls="small"),
 B("c1", 20, 80, 250, 46, "v5: INSERT id 3 (Ana, Pune)", mono=True, cls="small", color="green"),
 B("c2", 20, 136, 250, 46, "v6: UPDATE id 1 city → Goa", mono=True, cls="small", color="amber"),
 B("c3", 20, 192, 250, 46, "v7: DELETE id 2", mono=True, cls="small", color="red"),
 TB("feed", 300, 90, ["id", "city", "_change_type", "_commit_version"], [["3", "Pune", "insert", "5"], ["1", "Vizag", "update_preimage", "6"], ["1", "Goa", "update_postimage", "6"], ["2", "Delhi", "delete", "7"]], [40, 70, 150, 130], head="purple", title="table_changes('silver.customers', 5)"),
 B("rd", 20, 270, 380, 70, "spark.readStream.option(\"readChangeFeed\", \"true\")\n  .table(\"silver.customers\")", mono=True, cls="small", center=False, color="teal"),
 B("use", 420, 270, 380, 70, "Downstream: apply only the changes to gold, or\nfeed AUTO CDC; ignore update_preimage rows\nunless you need the old values", cls="small", color="green"),
 B("nb", 20, 350, 780, 66, "CDF records changes only from the version it was enabled. Change files follow the table's\nretention, so VACUUM limits how far back you can read.\nCDF ≠ AUTO CDC: CDF produces changes from a Delta table; AUTO CDC applies a change feed to a target.", cls="small", center=False),
]
steps = [
 {"cap": "<b>Turn on the change data feed</b> on the table you want to read changes from.", "on": ["en"], "hl": ["en"]},
 {"cap": "<b>An insert</b> at version 5 appears as one <code>insert</code> row.", "on": ["c1", "feed"], "hl": ["c1"]},
 {"cap": "<b>An update</b> produces two rows: the old values (<code>update_preimage</code>) and the new ones (<code>update_postimage</code>).", "on": ["c2"], "hl": ["c2"]},
 {"cap": "<b>A delete</b> produces a <code>delete</code> row with the last values.", "on": ["c3"], "hl": ["c3", "feed"]},
 {"cap": "<b>Read it</b> in batch with <code>table_changes</code> or as a stream with <code>readChangeFeed</code>.", "on": ["rd"], "hl": ["rd"]},
 {"cap": "<b>Use it</b> to update downstream tables incrementally instead of recomputing everything.", "on": ["use"], "hl": ["use"]},
 {"cap": "<b>Limits to remember</b>, and the difference between CDF and AUTO CDC.", "on": ["nb"], "hl": ["nb"]},
]
page("change-data-feed", "Change Data Feed: reading what changed", "insert, update_preimage, update_postimage, delete", 820, 420, items, steps)

# ---------- Ch 14: AQE ----------
bars = []
for k, h in enumerate([70, 8, 6, 9, 5, 7, 60, 4]):
    bars.append(B("b%d" % k, 40 + k * 48, 220 - h * 1.6, 36, h * 1.6 + 2, "", color="blue", hide=False))
items = [
 T("t", 20, 28, "200 shuffle partitions after a filter (sizes in MB)", cls="big", hide=False),
] + bars + [
 B("m1", 440, 50, 360, 90, "Coalesce: AQE looks at real shuffle sizes\nafter the map stage and merges small\npartitions into ~64 MB tasks: 200 → 4 tasks", cls="small", color="green"),
 B("m2", 440, 160, 360, 90, "Switch join: one side came out at 8 MB,\nunder the broadcast threshold, so the\nsort-merge join becomes a broadcast join", cls="small", color="teal"),
 B("m3", 440, 270, 360, 90, "Skew: partition 0 is 10x the median and\n> 256 MB, so AQE splits it into several\ntasks (and replicates the other side)", cls="small", color="amber"),
 B("cfg", 20, 290, 400, 120, "spark.sql.adaptive.enabled = true (default)\n...coalescePartitions.enabled\n...skewJoin.enabled\n...advisoryPartitionSizeInBytes = 64MB\nAQE decides at stage boundaries, using\nruntime statistics, not table estimates.", mono=True, cls="small", center=False),
]
steps = [
 {"cap": "<b>Before AQE:</b> a fixed 200 shuffle partitions. After a selective filter most are tiny and two are big.", "on": [], "hl": ["b0", "b6"]},
 {"cap": "<b>Runtime statistics.</b> AQE re-plans after each stage, using the actual sizes it just measured.", "on": ["cfg"], "hl": ["cfg"]},
 {"cap": "<b>Coalesce.</b> Many tiny partitions are merged into a few right-sized tasks, so there are no thousands of 1-second tasks.", "on": ["m1"], "hl": ["m1", "b1", "b2", "b3", "b4", "b5", "b7"]},
 {"cap": "<b>Switch join strategy.</b> If one side turns out small, AQE converts a sort-merge join to a broadcast hash join.", "on": ["m2"], "hl": ["m2"]},
 {"cap": "<b>Split skewed partitions.</b> A partition much bigger than the median is split into several tasks so one task doesn't run for an hour.", "on": ["m3"], "hl": ["m3", "b0", "b6"]},
]
page("aqe", "Adaptive Query Execution in action", "Coalesce, switch joins, split skew", 820, 420, items, steps)

# ---------- Ch 14: spill ----------
items = [
 B("ex", 20, 30, 300, 200, "", title="executor memory (one task's share)", color="blue"),
 B("um", 40, 60, 260, 100, "", title="execution memory", color="teal"),
 B("data", 50, 90, 60, 60, "sort\nbuffer", cls="small", color="amber", solid=True),
 B("disk", 20, 260, 300, 80, "local disk\nspill files", cls="small", color="red"),
 TX("sz", 170, 220, "partition: 300 MB", cls="mono", anchor="middle"),
 B("ui", 360, 30, 440, 120, "Spark UI → stage → task metrics\nSpill (memory): 4.1 GB   Spill (disk): 1.2 GB\nShuffle read: 300 MB per task\nDuration: 3 min (median 20 s)", mono=True, cls="small", center=False, color="amber"),
 B("fix", 360, 170, 440, 170, "Fixes, cheapest first\n1 more, smaller partitions: raise shuffle partitions or let\n  AQE size them (advisoryPartitionSizeInBytes)\n2 fix skew if only some tasks spill\n3 filter and select columns earlier\n4 bigger memory per core (memory-optimized nodes)\n5 Photon uses memory more efficiently", cls="small", center=False, color="green"),
 B("nb", 20, 354, 780, 58, "Spill is not an error: the job finishes, but slower. An OutOfMemoryError happens when\nspilling is not possible (e.g. a huge broadcast, or collect on the driver).", cls="small"),
]
steps = [
 {"cap": "<b>Each task gets a share</b> of executor memory for sorts, aggregations and joins.", "on": ["ex"], "hl": ["um"]},
 {"cap": "<b>A 300 MB shuffle partition</b> needs more memory than the task has.", "on": [], "hl": ["data"], "text": {"sz": "partition: 300 MB → too big"}},
 {"cap": "<b>Spill.</b> Spark writes sorted chunks to local disk and merges them later. It works, but disk is much slower than memory.", "on": [], "move": {"data": [0, 190]}, "hl": ["disk"]},
 {"cap": "<b>How you see it:</b> Spill (memory) and Spill (disk) in the stage's task metrics, often with long task times.", "on": [], "hl": ["ui"]},
 {"cap": "<b>Fixes,</b> starting with the cheapest: smaller partitions, fix skew, read less, then bigger memory per core.", "on": [], "hl": ["fix"]},
 {"cap": "<b>Spill vs OOM:</b> spill slows a job down; out-of-memory errors kill tasks or the driver.", "on": [], "hl": ["nb"]},
]
page("spill", "Spill: when a task runs out of memory", "Symptom, cause and fix", 820, 420, items, steps)

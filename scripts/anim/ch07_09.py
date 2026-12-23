from dsl import *

# ---------- Ch 7: stream-stream join state ----------
items = [
 B("si", 20, 30, 220, 44, "impressions stream", color="blue", solid=True),
 B("sc", 20, 230, 220, 44, "clicks stream", color="purple", solid=True),
 B("st", 290, 30, 250, 250, "", title="state store (impressions kept)", color="amber"),
 B("ia", 310, 60, 210, 34, "ad A  shown 10:00", mono=True, cls="small"),
 B("ib", 310, 104, 210, 34, "ad B  shown 10:05", mono=True, cls="small"),
 B("ic", 310, 148, 210, 34, "ad C  shown 11:30", mono=True, cls="small"),
 B("ca", 20, 290, 220, 34, "click ad A at 10:20", mono=True, cls="small", color="purple"),
 A("j", 242, 300, 330, 80, label="match"),
 B("out", 580, 30, 220, 120, "", title="output", color="green"),
 T("o1", 592, 70, "A  10:00  clicked 10:20", cls="mono small"),
 T("o2", 592, 100, "B  10:05  (no click) NULL", cls="mono small"),
 TX("wm", 290, 310, "watermark: none", cls="mono"),
 B("cond", 20, 350, 780, 64, "impressions.withWatermark(\"shown\", \"10 minutes\")\n.join(clicks.withWatermark(\"clicked\", \"20 minutes\"),\n  expr(\"ad = c_ad AND clicked BETWEEN shown AND shown + INTERVAL 1 HOUR\"), \"leftOuter\")", mono=True, cls="small", center=False),
 B("grow", 580, 170, 220, 110, "No watermark and no\ntime bound: every\nimpression stays in\nstate forever →\nstate grows without limit", cls="small", color="red"),
]
steps = [
 {"cap": "<b>Two streams.</b> We want each impression joined with a click on the same ad within one hour.", "on": [], "hl": ["si", "sc"]},
 {"cap": "<b>Impressions arrive first.</b> Nothing can match yet, so Spark keeps them in the <b>state store</b>.", "on": ["st", "ia", "ib"], "hl": ["ia", "ib"]},
 {"cap": "<b>A click for ad A arrives.</b> It matches the buffered impression and a joined row is emitted. A stays in state, because more clicks could still match.", "on": ["ca", "j", "out", "o1"], "hl": ["ca", "o1"]},
 {"cap": "<b>The danger:</b> without a watermark and a time bound in the join condition, Spark can never prove an impression is finished, so state grows forever.", "on": ["grow"], "hl": ["grow"]},
 {"cap": "<b>Watermarks plus a time-range condition</b> let Spark compute when a row can no longer match and drop it from state.", "on": ["cond"], "off": ["grow"], "hl": ["cond"]},
 {"cap": "Event time moves on and the watermark passes 11:05 + the allowed delay. A's and B's one-hour windows are over, so they leave state. C (11:30) stays.", "text": {"wm": "watermark: 11:20"}, "dim": ["ia", "ib"], "hl": ["ic"]},
 {"cap": "<b>Left outer join:</b> B never got a click, so its row with NULL is emitted only <i>after</i> the watermark proves no click can still come. Outer results are delayed by design.", "on": ["o2"], "off": ["ia", "ib"], "hl": ["o2"]},
]
page("stream-join-state", "Stream-stream joins: what state is kept and when it is dropped", "Watermarks and a time bound keep state finite", 820, 430, items, steps)

# ---------- Ch 7: checkpoints and restart ----------
items = [
 B("ck", 20, 30, 260, 230, "", title="checkpointLocation/", color="amber"),
 B("ko", 40, 60, 220, 34, "offsets/7  (planned range)", mono=True, cls="small"),
 B("kc", 40, 104, 220, 34, "commits/7  (batch done)", mono=True, cls="small"),
 B("ks", 40, 148, 220, 34, "state/  (aggregates, joins)", mono=True, cls="small"),
 B("km", 40, 192, 220, 34, "metadata  (query id)", mono=True, cls="small"),
 B("src", 320, 30, 200, 60, "Kafka partitions 0-2\noffsets 500 → 800", cls="small", color="blue"),
 B("proc", 320, 120, 200, 60, "micro-batch 7\nprocess rows", cls="small", color="purple"),
 B("sink", 320, 210, 200, 60, "Delta sink\nwrites with txn id (q, 7)", cls="small", color="green"),
 B("crash", 560, 120, 240, 60, "Crash after the write,\nbefore commits/7", cls="small", color="red"),
 B("re", 560, 210, 240, 60, "restart: offsets/7 exists, no\ncommit → re-run batch 7", cls="small", color="amber"),
 B("idem", 560, 290, 240, 60, "Delta sees txn (q, 7) already\nwritten → skips: exactly once", cls="small", color="green"),
 B("rules", 20, 290, 520, 110, "Rules the exam tests\n• one checkpoint per query, never shared, never deleted to \"fix\" things\n• changing filters or projections: usually fine with the same checkpoint\n• changing stateful ops (grouping keys, join type, watermark): new checkpoint\n• foreachBatch writes are not idempotent unless you make them so", cls="small", center=False),
]
steps = [
 {"cap": "<b>The checkpoint</b> is a folder that records the query's progress: planned offsets, committed batches, state and the query id.", "on": ["ko", "kc", "ks", "km"], "hl": ["ck"]},
 {"cap": "<b>Before batch 7 runs</b>, Spark writes <code>offsets/7</code>: exactly which source offsets this batch covers. This is the write-ahead log.", "on": [], "hl": ["ko", "src"]},
 {"cap": "<b>The batch runs</b> and the Delta sink writes the result in a commit tagged with the query id and batch id.", "on": [], "hl": ["proc", "sink"]},
 {"cap": "<b>Crash!</b> The data was written but <code>commits/7</code> was not.", "on": ["crash"], "hl": ["crash"]},
 {"cap": "<b>On restart</b> Spark finds <code>offsets/7</code> without a commit and re-runs batch 7 over exactly the same offsets.", "on": ["re"], "hl": ["re", "ko"]},
 {"cap": "<b>The Delta sink is idempotent:</b> it sees that transaction (query, 7) is already in the log and skips the duplicate write. End to end, exactly once.", "on": ["idem"], "hl": ["idem", "kc"]},
 {"cap": "<b>Know which changes need a new checkpoint.</b> Stateless edits are fine; changing stateful operations breaks compatibility with the stored state.", "on": ["rules"], "hl": ["rules"]},
]
page("checkpoint-restart", "Checkpoints: how a stream restarts without losing or duplicating data", "Offsets log, commit log and an idempotent sink", 820, 420, items, steps)

# ---------- Ch 8: ingestion paths ----------
items = [
 B("al", 20, 20, 250, 170, "Auto Loader\nspark.readStream\n  .format(\"cloudFiles\")\n\ntracks seen files in the\ncheckpoint (RocksDB);\nmillions of files; schema\ninference and evolution", cls="small", color="blue"),
 B("ci", 285, 20, 250, 170, "COPY INTO\nSQL, batch, idempotent\n\nskips files it already loaded\n(tracked in table metadata);\nthousands of files;\nre-run safely", cls="small", color="teal"),
 B("kf", 550, 20, 250, 170, "Kafka / Event Hubs / Kinesis\nspark.readStream\n  .format(\"kafka\")\n\ntracks offsets per partition\nin the checkpoint;\nstartingOffsets only applies\nto the FIRST run", cls="small", color="purple"),
 B("lc", 20, 210, 380, 90, "Lakeflow Connect\nmanaged connectors for SaaS apps (Salesforce...)\nand databases (SQL Server CDC): no code, incremental", cls="small", color="green"),
 B("zb", 420, 210, 380, 90, "Zerobus / SQL / REST pushes\napps write rows straight into a Delta table\nwithout a message bus", cls="small", color="amber"),
 B("q", 20, 320, 780, 96, "Pick by question\n• files arriving continuously, many files, schema changes → Auto Loader\n• a SQL user loading a few thousand files on demand → COPY INTO\n• events on a message bus → readStream from Kafka\n• data in a SaaS app or an OLTP database → Lakeflow Connect", cls="small", center=False),
]
steps = [
 {"cap": "<b>Auto Loader</b> incrementally ingests files. It remembers which files it has processed in the stream's checkpoint, so each file is loaded once.", "on": [], "hl": ["al"]},
 {"cap": "<b>COPY INTO</b> is a SQL command. Running it again skips files already loaded into that table, so it is safe to retry.", "on": [], "hl": ["ci"]},
 {"cap": "<b>Message buses</b> are read as streams. Progress is tracked as offsets per partition in the checkpoint; <code>startingOffsets</code> is ignored once a checkpoint exists.", "on": [], "hl": ["kf"]},
 {"cap": "<b>Lakeflow Connect</b> provides managed, incremental connectors for applications and databases, including change data capture.", "on": [], "hl": ["lc"]},
 {"cap": "<b>Push-based ingestion</b> lets producers write directly into tables when there is no file drop or bus.", "on": [], "hl": ["zb"]},
 {"cap": "<b>Exam questions describe the source.</b> Match the source and volume to the tool.", "on": [], "hl": ["q"]},
]
page("ingest-paths", "Choosing an ingestion path", "How each tool tracks what it already loaded", 820, 420, items, steps)

# ---------- Ch 9: sharing ----------
items = [
 B("pv", 20, 20, 250, 260, "", title="Provider workspace (Unity Catalog)", color="blue"),
 B("t1", 40, 60, 210, 34, "sales.orders (table)", mono=True, cls="small"),
 B("t2", 40, 104, 210, 34, "sales.v_orders_eu (view)", mono=True, cls="small"),
 B("t3", 40, 148, 210, 34, "ref.files (volume)", mono=True, cls="small"),
 B("sh", 300, 60, 200, 80, "SHARE orders_share\nADD TABLE sales.orders\nWITH HISTORY", mono=True, cls="small", color="amber"),
 B("rc", 300, 170, 200, 60, "RECIPIENT acme\n(sharing identifier)", mono=True, cls="small", color="amber"),
 B("rv", 540, 20, 260, 260, "", title="Recipient", color="green"),
 B("cat", 560, 60, 220, 60, "CREATE CATALOG acme_in\nUSING SHARE prov.orders_share", mono=True, cls="small"),
 B("rd", 560, 140, 220, 60, "SELECT ... reads the\nprovider's files directly", cls="small"),
 B("open", 560, 220, 220, 50, "non-Databricks: open\nprotocol + token file", cls="small", color="purple"),
 A("a1", 252, 80, 298, 95), A("a2", 400, 142, 400, 168), A("a3", 502, 200, 558, 90),
 B("facts", 20, 300, 780, 110, "Facts the exam checks\n• read-only for the recipient; no copy is made, data stays in the provider's storage\n• WITH HISTORY lets recipients time travel, read the change data feed and stream from the share\n• share a view to filter rows or columns; partition filters or dynamic views limit data per recipient\n• Clean Rooms: several parties run approved code over combined data without seeing each other's raw rows", cls="small", center=False),
]
steps = [
 {"cap": "<b>The provider</b> owns tables, views and volumes in Unity Catalog.", "on": ["t1", "t2", "t3"], "hl": ["pv"]},
 {"cap": "<b>A share</b> is a named collection of those assets. Add a table <code>WITH HISTORY</code> if recipients need time travel, CDF or streaming.", "on": ["sh", "a1"], "hl": ["sh"]},
 {"cap": "<b>A recipient</b> represents the consumer. Databricks recipients are identified by their metastore's sharing identifier; then you grant the share to the recipient.", "on": ["rc", "a2"], "hl": ["rc"]},
 {"cap": "<b>The recipient mounts the share as a catalog</b> and queries it like any other catalog.", "on": ["rv", "cat", "a3"], "hl": ["cat"]},
 {"cap": "<b>No copy.</b> Queries read the provider's current data directly, so recipients always see the latest version.", "on": ["rd"], "hl": ["rd"]},
 {"cap": "<b>Open sharing</b> reaches tools outside Databricks with a credential file and the open protocol.", "on": ["open"], "hl": ["open"]},
 {"cap": "<b>Remember these limits and options</b>; most sharing questions test one of them.", "on": ["facts"], "hl": ["facts"]},
]
page("sharing-flow", "OpenSharing: provider, share, recipient", "Live, read-only access without copying data", 820, 420, items, steps)

# ---------- Ch 9: federation pushdown ----------
items = [
 B("q", 20, 20, 400, 80, "SELECT c.region, sum(o.amount)\nFROM pg_cat.public.orders o JOIN main.crm.customers c\n  ON o.cust_id = c.id\nWHERE o.order_date >= '2026-12-01'  GROUP BY c.region", mono=True, cls="small", center=False),
 B("dbx", 20, 130, 400, 120, "", title="Databricks (SQL warehouse)", color="blue"),
 B("jn", 40, 160, 360, 40, "join + final aggregate run here", cls="small"),
 B("del", 40, 205, 360, 36, "main.crm.customers  (Delta, Unity Catalog)", mono=True, cls="small"),
 B("conn", 460, 20, 340, 60, "CONNECTION pg_prod (host, user, secret)\nFOREIGN CATALOG pg_cat", mono=True, cls="small", color="purple"),
 B("pg", 460, 130, 340, 120, "", title="PostgreSQL (operational DB)", color="amber"),
 B("push", 480, 160, 300, 50, "SELECT ... FROM orders\nWHERE order_date >= '2026-12-01'", mono=True, cls="small"),
 A("down", 422, 120, 458, 150, label="filter pushed down"),
 A("up", 458, 230, 422, 230, label="only matching rows"),
 B("gov", 20, 280, 380, 120, "Governance stays in Unity Catalog\nGRANT SELECT on pg_cat tables, lineage and\naudit logs, without copying data.", cls="small", color="green"),
 B("when", 420, 280, 380, 120, "When to use\nad hoc queries, PoCs, small lookups.\nFor heavy repeated use, ingest (Lakeflow\nConnect) or cache with a materialized view.", cls="small", color="red"),
]
steps = [
 {"cap": "<b>One query, two systems.</b> It joins a PostgreSQL table with a Delta table.", "on": ["dbx", "del", "pg"], "hl": ["q"]},
 {"cap": "<b>A connection</b> stores how to reach PostgreSQL; a <b>foreign catalog</b> exposes its schemas and tables in Unity Catalog.", "on": [], "hl": ["conn"]},
 {"cap": "<b>Pushdown.</b> The filter (and simple projections, sometimes aggregates) is sent to PostgreSQL, so the database does the filtering.", "on": ["down"], "hl": ["push", "down"]},
 {"cap": "<b>Only the matching rows travel back.</b> The join with the Delta table and the final aggregate run in Databricks.", "on": ["up"], "hl": ["jn", "up"]},
 {"cap": "<b>Unity Catalog governs it</b>: grants, lineage and audit work on foreign tables too.", "on": ["gov"], "hl": ["gov"]},
 {"cap": "<b>Federation queries the source every time.</b> For heavy workloads, ingest the data or cache it in a materialized view.", "on": ["when"], "hl": ["when"]},
]
page("federation-pushdown", "Lakehouse Federation: what runs where", "Query a database in place, with pushdown", 820, 420, items, steps)

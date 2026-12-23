from dsl import *

# ---------- Ch 10: VARIANT ----------
items = [
 B("raw", 20, 20, 380, 120, '{"id": 7, "device": {"os": "android",\n  "ver": "15"}, "events": [\n  {"t": "open", "ms": 120},\n  {"t": "buy",  "ms": 900}],\n "promo": null}', mono=True, cls="small", center=False, title="raw JSON string"),
 B("pj", 430, 20, 370, 50, "parse_json(value) AS v\nbinary encoded, typed, fast to query", cls="small", color="purple"),
 B("p1", 430, 90, 370, 34, "v:device.os::string            → android", mono=True, cls="small", color="blue", center=False),
 B("p2", 430, 130, 370, 34, "v:events[1].ms::int             → 900", mono=True, cls="small", color="blue", center=False),
 B("p3", 430, 170, 370, 34, "v:missing.path                  → NULL", mono=True, cls="small", color="blue", center=False),
 B("ex", 20, 230, 380, 80, "SELECT v:id::int AS id, e.value:t::string AS type\nFROM t, LATERAL variant_explode(v:events) e", mono=True, cls="small", center=False, color="teal"),
 TB("res", 430, 240, ["id", "type"], [["7", "open"], ["7", "buy"]], [80, 120], head="teal", title="one row per array element"),
 B("vs", 20, 326, 780, 90, "VARIANT vs STRING vs STRUCT\nSTRING JSON: re-parsed on every query (slow).  STRUCT: fast, but the schema is fixed up front.\nVARIANT: flexible schema and fast; shredding stores common fields as columns.\nUse from_json / schema_of_variant when you need a fixed struct.", cls="small", center=False),
]
steps = [
 {"cap": "<b>Semi-structured events</b> arrive as JSON with nested objects and arrays, and new fields appear over time.", "on": ["raw"], "hl": ["raw"]},
 {"cap": "<b>parse_json</b> turns the string into a VARIANT value: a binary format Spark can navigate without re-parsing text.", "on": ["pj"], "hl": ["pj"]},
 {"cap": "<b>Path syntax</b> <code>v:device.os</code> walks into the value; <code>::string</code> casts the result.", "on": ["p1"], "hl": ["p1"]},
 {"cap": "<b>Arrays are zero-based</b>: <code>events[1]</code> is the second element.", "on": ["p2"], "hl": ["p2"]},
 {"cap": "<b>Missing paths return NULL</b> instead of failing, which is why VARIANT tolerates schema drift.", "on": ["p3"], "hl": ["p3"]},
 {"cap": "<b>variant_explode</b> turns an array into rows, one per element, so you can aggregate events.", "on": ["ex", "res"], "hl": ["ex", "res"]},
 {"cap": "<b>When to choose which type</b>: the exam often asks which representation balances flexibility and performance.", "on": ["vs"], "hl": ["vs"]},
]
page("variant-parse", "Working with VARIANT data", "Parse once, query paths, explode arrays", 820, 420, items, steps)

# ---------- Ch 11: expectation actions ----------
rows = [["1", "20.0", "EU"], ["2", "-5.0", "EU"], ["3", "NULL", "US"], ["4", "12.5", "US"]]
items = [
 TB("in", 20, 40, ["id", "amount", "region"], rows, [50, 80, 80], title="4 incoming rows", rowcolors={1: "red", 2: "red"}),
 B("rule", 20, 170, 210, 60, "@dp.expect*(\"valid_amount\",\n  \"amount > 0\")", mono=True, cls="small", center=False, color="purple"),
 B("w", 260, 20, 170, 40, "expect (warn)", color="amber", solid=True),
 B("d", 445, 20, 170, 40, "expect_or_drop", color="blue", solid=True),
 B("f", 630, 20, 170, 40, "expect_or_fail", color="red", solid=True),
 TB("wo", 260, 80, ["id", "amount"], [["1", "20.0"], ["2", "-5.0"], ["3", "NULL"], ["4", "12.5"]], [50, 120], head="amber", rowcolors={1: "amber", 2: "amber"}),
 TB("do", 445, 80, ["id", "amount"], [["1", "20.0"], ["4", "12.5"]], [50, 120], head="blue"),
 B("fo", 630, 80, 170, 110, "update FAILS\nno rows written;\nthe transaction\nrolls back", cls="small", color="red"),
 B("wm", 260, 200, 170, 60, "4 written\nmetrics: 2 failed", cls="small"),
 B("dm", 445, 200, 170, 60, "2 written, 2 dropped\nmetrics: 2 failed", cls="small"),
 B("fm", 630, 200, 170, 60, "fix data or rule,\nthen re-run", cls="small"),
 B("null", 20, 290, 780, 50, "NULL matters: amount > 0 is NULL (not false) for row 3, and a NULL result counts as a FAILED expectation.", cls="small", color="red"),
 B("ev", 20, 350, 780, 66, "Counts appear in the pipeline UI and the event log\n(event_type = 'flow_progress', details:flow_progress.data_quality.expectations).\nUse @dp.expect_all / expect_all_or_drop to apply a dict of rules at once.", cls="small"),
]
steps = [
 {"cap": "<b>Four rows arrive.</b> Row 2 has a negative amount and row 3 has a NULL amount.", "on": ["in"], "hl": ["in"]},
 {"cap": "<b>One rule, three possible actions.</b> The rule is a SQL boolean expression.", "on": ["rule"], "hl": ["rule"]},
 {"cap": "<b>expect</b> (warn) keeps every row and records how many failed. Use it to watch quality without blocking data.", "on": ["wo", "wm"], "hl": ["w", "wo"]},
 {"cap": "<b>expect_or_drop</b> writes only the rows that pass and counts the dropped ones.", "on": ["do", "dm"], "hl": ["d", "do"]},
 {"cap": "<b>expect_or_fail</b> stops the update at the first failing row; nothing from this update is committed for that table.", "on": ["fo", "fm"], "hl": ["f", "fo"]},
 {"cap": "<b>Watch the NULL.</b> A rule that evaluates to NULL fails the expectation, so row 3 is dropped too. Write <code>amount IS NOT NULL AND amount &gt; 0</code> to be explicit.", "on": ["null"], "hl": ["null"]},
 {"cap": "<b>Where the numbers go:</b> the pipeline UI and the event log, which you can query for dashboards and alerts.", "on": ["ev"], "hl": ["ev"]},
]
page("expectations", "Expectations: warn, drop or fail on the same bad rows", "One rule, three actions", 820, 420, items, steps)

# ---------- Ch 11: quarantine pattern ----------
items = [
 B("src", 20, 30, 180, 60, "bronze.orders\n(raw)", color="amber"),
 B("rules", 230, 20, 360, 80, 'rules = {"valid_amount": "amount > 0",\n "has_id": "id IS NOT NULL"}\nqrule = "NOT(" + " AND ".join(rules.values()) + ")"', mono=True, cls="small", center=False, color="purple"),
 B("flag", 230, 130, 340, 60, "add column is_quarantined =\nNOT (all rules pass)", cls="small"),
 B("good", 612, 40, 188, 60, "silver.orders\nWHERE NOT is_quarantined", cls="small", color="green"),
 B("bad", 612, 140, 188, 60, "silver.orders_quarantine\nWHERE is_quarantined", cls="small", color="red"),
 A("a0", 202, 60, 228, 60, hide=False), A("a1", 400, 102, 400, 128),
 A("a2", 572, 150, 610, 75), A("a3", 572, 170, 610, 170),
 B("fix", 20, 230, 520, 90, "Triage: query the quarantine table, fix upstream or patch rows,\nthen replay them through the normal path. Nothing was lost,\nand the clean table never saw bad data.", cls="small", color="amber"),
 B("vs", 20, 340, 780, 70, "Why not just expect_or_drop?  Dropped rows are only counted, not kept.\nQuarantine keeps the bad rows for analysis and replay, and you can alert on the quarantine table's row count.", cls="small"),
]
steps = [
 {"cap": "<b>Start from raw bronze data.</b> Some rows will break business rules.", "on": [], "hl": ["src"]},
 {"cap": "<b>Keep the rules in one dictionary</b> so the same rules drive both the clean table and the quarantine table.", "on": [], "hl": ["rules"]},
 {"cap": "<b>Flag each row</b> with whether it passes every rule. Here an expectation or a plain column expression both work.", "on": ["a1"], "hl": ["flag"]},
 {"cap": "<b>Route rows.</b> Passing rows go to the clean silver table; failing rows go to a quarantine table, with the reason.", "on": ["a2", "a3"], "hl": ["good", "bad"]},
 {"cap": "<b>Fix and replay.</b> Engineers look at quarantined rows, fix the cause and send the rows back through.", "on": ["fix"], "hl": ["fix"]},
 {"cap": "<b>The exam angle:</b> pick quarantine when bad rows must be kept and investigated, drop when they can be discarded, fail when bad data must stop the pipeline.", "on": ["vs"], "hl": ["vs"]},
]
page("quarantine", "The quarantine pattern", "Keep bad rows aside instead of losing them", 820, 420, items, steps)

# ---------- Ch 12: tracing cost with system tables ----------
items = [
 B("q", 20, 20, 780, 90, "SELECT u.usage_metadata.job_id, j.name, SUM(u.usage_quantity * p.pricing.default) AS usd\nFROM system.billing.usage u\nJOIN system.billing.list_prices p ON u.sku_name = p.sku_name AND u.usage_end_time >= p.price_start_time\n  AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)\nJOIN system.lakeflow.jobs j ON u.usage_metadata.job_id = j.job_id\nWHERE u.usage_date >= current_date() - 30  GROUP BY ALL ORDER BY usd DESC", mono=True, cls="small", center=False),
 B("u", 20, 130, 240, 90, "system.billing.usage\nDBUs per hour, SKU,\nusage_metadata.job_id", cls="small", color="blue"),
 B("p", 290, 130, 240, 90, "system.billing.list_prices\nprice per SKU over time", cls="small", color="teal"),
 B("j", 560, 130, 240, 90, "system.lakeflow.jobs\njob names (SCD2 table:\nlatest row per job)", cls="small", color="purple"),
 TB("r", 20, 250, ["job_id", "name", "usd (30 d)"], [["881", "orders_hourly", "1,920"], ["402", "ml_features", "610"], ["77", "daily_report", "35"]], [80, 160, 120], head="acc", title="result"),
 B("why", 420, 250, 380, 100, "orders_hourly: check system.lakeflow.job_run_timeline\nfor run length and job_task_run_timeline for the\nslow task; then system.compute.clusters for\nits size. Hourly + all-purpose cluster = waste.", cls="small", color="amber", center=False),
 B("other", 20, 366, 780, 50, "Other system tables: access.audit (who did what), access.table_lineage, query.history,\ncompute.node_timeline, storage.predictive_optimization_operations_history", cls="small"),
]
steps = [
 {"cap": "<b>Question:</b> which jobs cost the most in the last 30 days? System tables answer it with SQL.", "on": [], "hl": ["q"]},
 {"cap": "<b>billing.usage</b> records DBUs by SKU and carries the job id in <code>usage_metadata</code>.", "on": [], "hl": ["u"]},
 {"cap": "<b>billing.list_prices</b> turns DBUs into list price. Join on SKU and the time the price was valid.", "on": [], "hl": ["p"]},
 {"cap": "<b>lakeflow.jobs</b> gives readable names. It keeps history, so take the latest row per job in production queries.", "on": [], "hl": ["j"]},
 {"cap": "<b>The result</b> ranks jobs by cost. One hourly job stands out.", "on": ["r"], "hl": ["r"]},
 {"cap": "<b>Drill in</b> with run and task timelines and compute tables to find out why it costs so much.", "on": ["why"], "hl": ["why"]},
 {"cap": "<b>Know the map</b> of system tables; questions name a need and you name the table.", "on": ["other"], "hl": ["other"]},
]
page("system-tables-cost", "Finding the most expensive jobs with system tables", "Usage × price × job names", 820, 420, items, steps)

# ---------- Ch 12: SQL alert ----------
items = [
 B("q", 20, 20, 380, 90, "SELECT count(*) AS failed_runs\nFROM system.lakeflow.job_run_timeline\nWHERE result_state = 'FAILED'\n  AND period_end_time > now() - INTERVAL 1 HOUR", mono=True, cls="small", center=False),
 B("cfg", 430, 20, 370, 90, "Alert: failed_runs > 0\nschedule: every 15 minutes\nnotify: on-call email, Slack destination\nnotify again: when back to normal", cls="small", center=False, color="purple"),
 B("t1", 20, 150, 180, 60, "09:00 check\nfailed_runs = 0", cls="small", color="green"),
 B("t2", 220, 150, 180, 60, "09:15 check\nfailed_runs = 2", cls="small", color="red"),
 B("t3", 420, 150, 180, 60, "09:30 check\nstill 2", cls="small", color="red"),
 B("t4", 620, 150, 180, 60, "10:30 check\nfailed_runs = 0", cls="small", color="green"),
 TX("st", 410, 250, "state: OK", cls="big", anchor="middle"),
 B("n1", 220, 280, 380, 44, "notification sent: TRIGGERED", cls="small", color="red"),
 B("n2", 220, 280, 380, 44, "no repeat while still triggered (unless set)", cls="small", color="amber"),
 B("n3", 220, 280, 380, 44, "back to OK: optional recovery notice", cls="small", color="green"),
 B("al", 20, 350, 780, 60, "Other alerting paths: job notifications (start, success, failure, duration and streaming backlog health rules),\npipeline notifications, and data quality monitoring alerts on drift.", cls="small"),
]
steps = [
 {"cap": "<b>An alert is a SQL query</b> plus a condition. Here: any failed job runs in the last hour.", "on": [], "hl": ["q"]},
 {"cap": "<b>Configure</b> the condition, schedule and notification destinations.", "on": [], "hl": ["cfg"]},
 {"cap": "09:00: the query returns 0. The alert stays OK.", "on": ["t1"], "hl": ["t1"]},
 {"cap": "09:15: two failures. The condition is met, the alert becomes TRIGGERED and notifies.", "on": ["t2", "n1"], "text": {"st": "state: TRIGGERED"}, "hl": ["t2", "n1"]},
 {"cap": "09:30: still failing. By default it does not notify again while it stays triggered.", "on": ["t3", "n2"], "off": ["n1"], "hl": ["t3"]},
 {"cap": "10:30: back to 0. The alert returns to OK and can send a recovery notice.", "on": ["t4", "n3"], "off": ["n2"], "text": {"st": "state: OK"}, "hl": ["t4", "n3"]},
 {"cap": "<b>Pick the right alerting tool</b> for the question: SQL alerts for conditions in data, job notifications for run events.", "on": ["al"], "hl": ["al"]},
]
page("sql-alert", "How a SQL alert behaves over time", "Condition, schedule, notifications", 820, 420, items, steps)

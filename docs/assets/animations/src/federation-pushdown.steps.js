Anim.run({interval:4200,steps:[
{
"cap": "<b>One query, two systems.</b> It joins a PostgreSQL table with a Delta table.",
"on": [
"dbx",
"del",
"pg",
"q"
],
"hl": [
"q"
]
},
{
"cap": "<b>A connection</b> stores how to reach PostgreSQL; a <b>foreign catalog</b> exposes its schemas and tables in Unity Catalog.",
"on": [
"conn"
],
"hl": [
"conn"
]
},
{
"cap": "<b>Pushdown.</b> The filter (and simple projections, sometimes aggregates) is sent to PostgreSQL, so the database does the filtering.",
"on": [
"down",
"push"
],
"hl": [
"push",
"down"
]
},
{
"cap": "<b>Only the matching rows travel back.</b> The join with the Delta table and the final aggregate run in Databricks.",
"on": [
"up",
"jn"
],
"hl": [
"jn",
"up"
]
},
{
"cap": "<b>Unity Catalog governs it</b>: grants, lineage and audit work on foreign tables too.",
"on": [
"gov"
],
"hl": [
"gov"
]
},
{
"cap": "<b>Federation queries the source every time.</b> For heavy workloads, ingest the data or cache it in a materialized view.",
"on": [
"when"
],
"hl": [
"when"
]
}
]});

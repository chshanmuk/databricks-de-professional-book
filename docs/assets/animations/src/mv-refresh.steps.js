Anim.run({interval:4200,steps:[
{
"cap": "<b>A materialized view</b> stores the result of a query and keeps it up to date on refresh.",
"on": [
"mv",
"src",
"res"
],
"hl": [
"mv"
]
},
{
"cap": "<b>A new sale arrives</b> for 1223 at store S1.",
"on": [
"new"
],
"hl": [
"new"
]
},
{
"cap": "<b>Incremental refresh</b> recomputes only the affected group, so 1223/S1 becomes 100.",
"on": [
"inc",
"r3"
],
"hl": [
"inc",
"r3"
]
},
{
"cap": "<b>Some queries can't be incrementalized</b>, so the refresh recomputes everything. The result is still correct, just slower.",
"on": [
"full"
],
"hl": [
"full"
]
},
{
"cap": "<b>Choose how it refreshes</b>: a schedule, when sources change, or from a job.",
"on": [
"sch"
],
"hl": [
"sch"
]
}
]});
